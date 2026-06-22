"""
Redis-based distributed lock (REDIS-3).

Coordinates exclusive execution across multiple processes / ECS tasks.
Required before scaling ``desired_count > 1`` for any task that must not
run twice in parallel (reconciler loops, cron-style maintenance jobs,
single-leader workers).

Design choices
--------------
- Plain ``SET key value NX EX ttl`` — no Redlock multi-node ceremony.
  We have a single ElastiCache primary; multi-node Redlock would only
  buy us correctness if we also had multiple independent Redis writers,
  which we don't.
- ``value`` is a per-acquisition UUID. Release is a Lua ``GET ... DEL``
  CAS so we never delete someone else's lock if our TTL expired and a
  different owner re-acquired in between.
- TTL is mandatory (default 60s, max-bound checked). A lock without a
  TTL would deadlock the system permanently if the holder crashed
  between acquire and release.
- Acquire is non-blocking by default. Pass ``wait_s`` to spin-poll up to
  N seconds before giving up.
- If Redis is unreachable: fail-open (acquire returns False) and log.
  We do NOT raise — the caller decides whether to skip-the-tick or
  fall back to "best-effort, no coordination". Loud logging makes the
  degraded mode visible in CloudWatch.

COST-4E (issue #164) — Redis-less mode
--------------------------------------
When ``REDIS_URL`` is empty we substitute a per-process
``asyncio.Lock`` keyed by ``namespace:key``. This is correct for ECS
``desired_count=1`` because all callers live in the same event loop.

PROD-MULTI-REPLICA: before scaling any service that uses ``redis_lock``
to ``desired_count > 1``, set ``REDIS_URL`` and run ``cdk deploy
TradingCache`` so the lock is enforced cross-process. Otherwise the
in-process ``asyncio.Lock`` will allow the protected critical section
to execute concurrently on different replicas.

See ``docs/runbook/redis-reenable.md`` for the re-enable procedure.

Usage
-----
.. code-block:: python

    from src.common.lock import redis_lock

    async with redis_lock("reconciler:exit", ttl_s=120) as got:
        if not got:
            return  # another task holds it; skip this tick
        await do_the_work()
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any

import structlog

if TYPE_CHECKING:
    pass

logger = structlog.get_logger()

# Lua release script — atomic compare-and-delete. Avoids the classic race
# where our TTL expired, another acquirer took the lock, and our DEL would
# evict their lock.
_RELEASE_LUA = """
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("del", KEYS[1])
else
    return 0
end
"""

# Bound TTL to a sane range so a typo can't leave a multi-day stuck lock
# nor a sub-second TTL that races the owner's first work step.
_MIN_TTL_S = 1
_MAX_TTL_S = 3600

# Module-level client cache. We reuse the connection pool from
# market_data.service when available; otherwise lazy-init from settings.
_client: Any = None

# COST-4E (issue #164): per-key in-process locks used when Redis is not
# configured. Keyed by ``(loop_id, full_key)`` so unrelated locks do not
# contend AND so the same key acquired from different event loops (only
# happens under TestClient / pytest-asyncio function-scoped loops, never
# in PROD where a single asyncio loop runs forever) gets a fresh Lock
# bound to the active loop instead of reusing one bound to a dead loop
# (which would hang forever on ``acquire``).
# WARNING — PROD-MULTI-REPLICA: this fallback only serializes within a
# single process. Multi-replica deployments MUST set ``REDIS_URL``.
_local_locks: dict[tuple[int, str], asyncio.Lock] = {}


def _get_local_lock(full_key: str) -> asyncio.Lock:
    """Return (creating if necessary) the in-process lock for ``full_key``.

    Keyed by ``(id(running_loop), full_key)`` so each event loop owns its
    own Lock — see the module-level comment on ``_local_locks``.
    """
    try:
        loop_id = id(asyncio.get_running_loop())
    except RuntimeError:
        # No running loop (shouldn't happen since this is only called
        # from within an ``async with`` block). Fall back to a single
        # bucket so behaviour matches the pre-#428 implementation.
        loop_id = 0
    cache_key = (loop_id, full_key)
    lock = _local_locks.get(cache_key)
    if lock is None:
        lock = asyncio.Lock()
        _local_locks[cache_key] = lock
    return lock


def _redis_disabled() -> bool:
    """True iff ``REDIS_URL`` is empty (intentional Redis-less mode)."""
    try:
        from src.config import get_settings

        return not get_settings().redis_url
    except Exception:
        # If config can't load we conservatively treat as "Redis enabled"
        # so the existing fail-open path (returns False) takes over.
        return False


def _get_client() -> Any:
    """Return a cached redis client or None if Redis is not configured."""
    global _client
    if _client is not None:
        return _client
    if _redis_disabled():
        # Don't even attempt to connect — keeps logs quiet in the
        # intentional Redis-less deployment.
        return None
    try:
        import redis

        from src.config import get_settings

        settings = get_settings()
        _client = redis.from_url(
            settings.get_effective_redis_url(),
            decode_responses=True,
            socket_connect_timeout=2,
            socket_timeout=2,
        )
        _client.ping()
        return _client
    except Exception as e:
        logger.warning("redis_lock_client_unavailable", error=str(e))
        _client = None
        return None


def _reset_client_for_tests() -> None:
    """Test hook: drop the cached client so the next call re-inits."""
    global _client
    _client = None
    _local_locks.clear()


def _acquire(key: str, token: str, ttl_s: int) -> bool:
    """Try once to grab the lock. Returns True on success."""
    client = _get_client()
    if client is None:
        return False
    try:
        # SET ... NX EX is atomic: either we set the key (we win) or it
        # already existed (we lose). No TOCTOU.
        return bool(client.set(key, token, nx=True, ex=ttl_s))
    except Exception as e:
        logger.warning("redis_lock_acquire_failed", key=key, error=str(e))
        return False


def _release(key: str, token: str) -> bool:
    """Release the lock iff we still own it (token match). Returns True if released."""
    client = _get_client()
    if client is None:
        return False
    try:
        result = client.eval(_RELEASE_LUA, 1, key, token)
        return bool(result)
    except Exception as e:
        logger.warning("redis_lock_release_failed", key=key, error=str(e))
        return False


@asynccontextmanager
async def redis_lock(
    key: str,
    *,
    ttl_s: int = 60,
    wait_s: float = 0.0,
    poll_interval_s: float = 0.1,
    namespace: str = "trading:lock",
) -> AsyncIterator[bool]:
    """Async context manager that yields True if the lock was acquired.

    Yields False (instead of raising) when:
    - Redis is unreachable
    - Another holder owns the key and ``wait_s`` elapsed before we got it

    The caller is responsible for branching on the yielded value.

    Args:
        key: Logical lock name. Combined with ``namespace`` to form the
            actual Redis key (``namespace:key``).
        ttl_s: Auto-expiry. The lock is released *at the latest* after
            this many seconds even if the holder crashes. Keep it well
            above the worst-case task duration; keep it well below
            "system would notice the stuck task".
        wait_s: Total time to keep retrying the acquire. 0 = single shot.
        poll_interval_s: Sleep between retries.
        namespace: Key prefix. Lets tests and unrelated locks coexist.
    """
    if not (_MIN_TTL_S <= ttl_s <= _MAX_TTL_S):
        raise ValueError(f"ttl_s must be between {_MIN_TTL_S} and {_MAX_TTL_S}")

    full_key = f"{namespace}:{key}"

    # COST-4E (issue #164): Redis-less mode — serialize within this
    # process using ``asyncio.Lock``. PROD-MULTI-REPLICA: switch back to
    # the Redis path by setting ``REDIS_URL`` (see redis-reenable.md).
    #
    # We also take the local-lock path when Redis is configured but
    # unreachable (``_get_client()`` returns None). Without this, every
    # caller would see ``acquired=False`` and skip its work entirely —
    # turning a transient Redis outage into a full traffic block. The
    # local fallback preserves single-process serialization (which is
    # still correct at ``desired_count=1``) and keeps the call site's
    # critical section running. PROD-MULTI-REPLICA: ensure Redis health
    # alarming is in place before scaling out.
    if _redis_disabled() or _get_client() is None:
        local = _get_local_lock(full_key)
        if wait_s > 0:
            try:
                await asyncio.wait_for(local.acquire(), timeout=wait_s)
                acquired_local = True
            except TimeoutError:
                acquired_local = False
        else:
            # Non-blocking single-shot semantics matching the Redis path.
            if local.locked():
                acquired_local = False
            else:
                await local.acquire()
                acquired_local = True
        if acquired_local:
            logger.debug("local_lock_acquired", key=full_key, ttl_s=ttl_s)
        try:
            yield acquired_local
        finally:
            if acquired_local:
                local.release()
        return

    token = uuid.uuid4().hex
    deadline = time.monotonic() + max(0.0, wait_s)
    acquired = False

    while True:
        if _acquire(full_key, token, ttl_s):
            acquired = True
            break
        if time.monotonic() >= deadline:
            break
        await asyncio.sleep(poll_interval_s)

    if acquired:
        logger.debug("redis_lock_acquired", key=full_key, ttl_s=ttl_s)
    try:
        yield acquired
    finally:
        if acquired:
            released = _release(full_key, token)
            if not released:
                # Either Redis went away mid-flight or our TTL expired and
                # someone else owns the key now. Both are recoverable; just
                # surface for ops awareness.
                logger.warning(
                    "redis_lock_release_skipped",
                    key=full_key,
                    reason="not_owner_or_expired",
                )
