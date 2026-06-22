"""
Event Bus — the central nervous system of the trading system.

WHY AN EVENT BUS?
Instead of modules calling each other directly (tight coupling), they
publish events and subscribe to them. This means:

1. The strategy engine doesn't know the OMS exists — it just publishes
   "I think we should buy AAPL". The risk manager, OMS, logger, and
   notification system all independently react.

2. Adding a new feature (e.g., Discord alerts) means adding ONE subscriber.
   Zero changes to existing code.

3. Testing is trivial — publish an event, assert the subscriber reacted.

BACKENDS
--------
The same ``EventBus`` class supports two backends behind one public API:

- ``memory`` (default): in-process ``asyncio.gather`` — sub-millisecond
  latency, single Python process, single ECS task. This is what we ship
  today with ``desired_count=1``.

- ``redis``: Redis Pub/Sub (REDIS-4). Lets multiple app tasks (or a future
  blue/green deploy with two task generations alive at once) see each
  other's events. Selected by ``settings.event_bus_backend = "redis"``;
  ``main.py`` calls ``event_bus.enable_redis(url)`` during the lifespan
  startup. Subscriber code does NOT change.

FAILURE MODES (Redis backend)
-----------------------------
- ``emit`` while Redis unreachable: log ``emit_publish_failed`` and DROP.
  We never block the trading loop on the bus. There is NO local fallback
  queue and NO buffer-then-flush — events lost during a Redis outage stay
  lost. Subscribers that need durable delivery (e.g. audit, accounting)
  must use the Postgres outbox or a real broker (Kafka/SQS), not this bus.
- ``emit`` payload not JSON-serialisable: log ``emit_serialize_failed``
  and DROP. Caller mistake; we don't crash the producer.
- Reader loop exception: caught, logged ``reader_loop_error``, exponential
  backoff (capped at 30 s) before re-subscribing. ``redis.asyncio`` already
  reconnects the underlying socket on transient failures.
- ``subscribe`` while Redis is up but the channel SUBSCRIBE call fails:
  the handler stays in the local dict; the reader loop's reconnect path
  re-subscribes to all known channels.

SCALING PATH
------------
- Phase 1 (now): ``backend="memory"``, ``desired_count=1``.
- Phase 2: ``backend="redis"`` once we run more than one app task.
  This file is the single change needed; emit/subscribe call sites stay
  identical.
- Phase 3: Kafka/NATS for event sourcing and replay.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections import defaultdict
from collections.abc import Callable, Coroutine
from typing import Any

import structlog

logger = structlog.get_logger()

# Type alias for event handlers — they receive the event data and return nothing
EventHandler = Callable[..., Coroutine[Any, Any, None]]

# Default channel prefix. Keeps trading events isolated from anything else
# that might share the Redis instance (rate limiter keys, locks, caches).
DEFAULT_CHANNEL_PREFIX = "trading.events."


class EventBus:
    """
    Async event bus for in-process or Redis-backed pub/sub communication.

    Default mode is in-process. Call :meth:`enable_redis` at app startup
    to switch to Redis Pub/Sub (REDIS-4). The same instance can be flipped
    back with :meth:`disable_redis` (used by tests and during shutdown).

    Usage:
        bus = EventBus()

        # Subscribe to events
        @bus.on("signal.generated")
        async def handle_signal(signal: Signal):
            print(f"New signal: {signal}")

        # Publish events from anywhere
        await bus.emit("signal.generated", signal=my_signal)

    Event naming convention: "domain.action"
        - signal.generated
        - order.submitted
        - order.filled
        - position.opened
        - position.closed
        - risk.limit_breached
        - market.price_update
    """

    def __init__(self) -> None:
        # Maps event_name → list of async handler functions
        self._subscribers: dict[str, list[EventHandler]] = defaultdict(list)
        self._logger = logger.bind(component="event_bus")
        # --- Redis-mode state (None until enable_redis()) ---
        self._redis_client: Any = None
        self._pubsub: Any = None
        self._reader_task: asyncio.Task[None] | None = None
        self._channel_prefix: str = DEFAULT_CHANNEL_PREFIX
        self._subscribed_channels: set[str] = set()

    # ------------------------------------------------------------------ #
    # Public introspection                                               #
    # ------------------------------------------------------------------ #
    @property
    def backend(self) -> str:
        """``"redis"`` once :meth:`enable_redis` has run, else ``"memory"``."""
        return "redis" if self._redis_client is not None else "memory"

    # ------------------------------------------------------------------ #
    # Subscription API (same for both backends)                          #
    # ------------------------------------------------------------------ #
    def on(self, event_name: str) -> Callable[[EventHandler], EventHandler]:
        """
        Decorator to subscribe a function to an event.

        @bus.on("order.filled")
        async def log_fill(order_id, fill_price):
            ...
        """

        def decorator(handler: EventHandler) -> EventHandler:
            self.subscribe(event_name, handler)
            return handler

        return decorator

    def subscribe(self, event_name: str, handler: EventHandler) -> None:
        """Programmatic subscription (non-decorator style)."""
        self._subscribers[event_name].append(handler)
        self._logger.debug(
            "handler_registered",
            event_name=event_name,
            handler=handler.__qualname__,
        )
        # If we are already in Redis mode, make sure the channel is subscribed.
        if self._pubsub is not None:
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                loop = None
            if loop is not None:
                loop.create_task(self._ensure_subscribed(event_name))

    def unsubscribe(self, event_name: str, handler: EventHandler) -> None:
        """Remove a handler from an event."""
        self._subscribers[event_name].remove(handler)

    # ------------------------------------------------------------------ #
    # emit                                                               #
    # ------------------------------------------------------------------ #
    async def emit(self, event_name: str, **kwargs: Any) -> None:
        """
        Publish an event.

        memory backend: invokes every local handler concurrently with
        ``asyncio.gather``; one handler raising never aborts the others.

        redis backend: serialises ``kwargs`` to JSON and ``PUBLISH``-es to
        ``<channel_prefix><event_name>``. Local handlers are NOT invoked
        synchronously — they fire when the reader loop receives the
        message back from Redis (so behaviour is uniform across all
        subscribers, local and remote). If publish fails, the event is
        DROPPED (see module docstring).
        """
        if self._redis_client is not None:
            await self._emit_redis(event_name, kwargs)
            return
        await self._emit_local(event_name, kwargs)

    async def _emit_local(self, event_name: str, kwargs: dict[str, Any]) -> None:
        handlers = self._subscribers.get(event_name, [])
        if not handlers:
            return

        self._logger.debug(
            "event_emitted",
            event_name=event_name,
            handler_count=len(handlers),
        )

        # Run all handlers concurrently, but catch individual failures
        results = await asyncio.gather(
            *[self._safe_call(handler, event_name, **kwargs) for handler in handlers],
            return_exceptions=True,
        )

        # Log any handler failures (but don't re-raise — other handlers succeeded)
        for i, result in enumerate(results):
            if isinstance(result, Exception):
                self._logger.error(
                    "handler_failed",
                    event_name=event_name,
                    handler=handlers[i].__qualname__,
                    error=str(result),
                )

    async def _emit_redis(self, event_name: str, kwargs: dict[str, Any]) -> None:
        try:
            payload = json.dumps(kwargs, default=str)
        except (TypeError, ValueError) as e:
            self._logger.error("emit_serialize_failed", event_name=event_name, error=str(e))
            return
        channel = self._channel_prefix + event_name
        try:
            await self._redis_client.publish(channel, payload)
        except Exception as e:  # noqa: BLE001 — fail-open by design
            # Drop the event; never block the trading loop on bus availability.
            self._logger.error(
                "emit_publish_failed",
                event_name=event_name,
                channel=channel,
                error=str(e),
            )

    async def _safe_call(self, handler: EventHandler, event_name: str, **kwargs: Any) -> None:
        """Wrap handler call with structured logging."""
        try:
            await handler(**kwargs)
        except Exception as e:
            self._logger.error(
                "handler_exception",
                event_name=event_name,
                handler=handler.__qualname__,
                error=str(e),
                exc_info=True,
            )
            raise

    # ------------------------------------------------------------------ #
    # Redis backend lifecycle                                            #
    # ------------------------------------------------------------------ #
    async def enable_redis(
        self,
        redis_url: str | None = None,
        *,
        channel_prefix: str = DEFAULT_CHANNEL_PREFIX,
        client: Any = None,
    ) -> None:
        """
        Switch this bus to Redis Pub/Sub.

        Idempotent: re-calling on an already-enabled bus is a no-op (the
        existing client and reader task stay). Pre-existing in-process
        subscribers are preserved and their channels are SUBSCRIBE-d on
        the way up.

        Parameters
        ----------
        redis_url:
            URL accepted by ``redis.asyncio.from_url``. Ignored if ``client``
            is provided.
        channel_prefix:
            Optional namespace for channels (default ``trading.events.``).
        client:
            Pre-built async Redis client. Tests use this to inject a
            mock; production uses ``redis_url``.
        """
        if self._redis_client is not None:
            return  # already enabled
        if client is None:
            if redis_url is None:
                raise ValueError("enable_redis requires either redis_url or client")
            import redis.asyncio as aioredis  # type: ignore[import-not-found]

            client = aioredis.from_url(redis_url, decode_responses=True)
        self._channel_prefix = channel_prefix
        self._redis_client = client
        self._pubsub = client.pubsub(ignore_subscribe_messages=True)
        # Subscribe to every event_name that already has a local handler.
        if self._subscribers:
            channels = [self._channel_prefix + name for name in self._subscribers]
            try:
                await self._pubsub.subscribe(*channels)
                self._subscribed_channels.update(channels)
            except Exception as e:  # noqa: BLE001
                self._logger.error("initial_subscribe_failed", error=str(e))
        self._reader_task = asyncio.create_task(self._reader_loop())
        self._logger.info(
            "redis_backend_enabled",
            channel_prefix=channel_prefix,
            initial_channels=len(self._subscribed_channels),
        )

    async def disable_redis(self) -> None:
        """Tear down the Redis backend. Safe to call when not enabled."""
        if self._reader_task is not None:
            self._reader_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._reader_task
            self._reader_task = None
        if self._pubsub is not None:
            with contextlib.suppress(Exception):
                await self._pubsub.aclose()
            self._pubsub = None
        if self._redis_client is not None:
            with contextlib.suppress(Exception):
                await self._redis_client.aclose()
            self._redis_client = None
        self._subscribed_channels.clear()
        self._logger.info("redis_backend_disabled")

    async def _ensure_subscribed(self, event_name: str) -> None:
        if self._pubsub is None:
            return
        channel = self._channel_prefix + event_name
        if channel in self._subscribed_channels:
            return
        try:
            await self._pubsub.subscribe(channel)
            self._subscribed_channels.add(channel)
        except Exception as e:  # noqa: BLE001
            self._logger.error("subscribe_failed", channel=channel, error=str(e))

    async def _reader_loop(self) -> None:
        """
        Pull messages from the pubsub connection and dispatch them through
        the in-process handler registry. Reconnect with exponential backoff
        on any unexpected error.
        """
        backoff = 0.5
        prefix_len = len(self._channel_prefix)
        while True:
            try:
                msg = await self._pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if msg is None:
                    # No message in the polling window — yield and continue.
                    await asyncio.sleep(0)
                    continue
                channel = msg.get("channel")
                data = msg.get("data")
                if isinstance(channel, bytes):
                    channel = channel.decode()
                if isinstance(data, bytes):
                    data = data.decode()
                if not isinstance(channel, str) or not channel.startswith(self._channel_prefix):
                    continue
                event_name = channel[prefix_len:]
                try:
                    kwargs = json.loads(data) if data else {}
                except (ValueError, TypeError) as e:
                    self._logger.error("reader_decode_failed", channel=channel, error=str(e))
                    continue
                if not isinstance(kwargs, dict):
                    self._logger.error(
                        "reader_payload_not_dict",
                        channel=channel,
                        type=type(kwargs).__name__,
                    )
                    continue
                await self._emit_local(event_name, kwargs)
                backoff = 0.5
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001
                self._logger.error("reader_loop_error", error=str(e))
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30.0)
                # Re-subscribe to all known channels after a reconnect.
                if self._pubsub is not None and self._subscribed_channels:
                    with contextlib.suppress(Exception):
                        await self._pubsub.subscribe(*self._subscribed_channels)


# Global singleton — import this from anywhere
# In tests, create a fresh EventBus() instance instead
event_bus = EventBus()
