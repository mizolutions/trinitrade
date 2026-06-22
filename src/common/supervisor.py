"""Async task supervisor with restart + circuit-breaker.

PRELIVE-P0-3 (#323). Wraps a long-running coroutine factory and
restarts it when it crashes, with a max-restarts-per-window guard to
prevent restart storms.

Used by `src/main.py` to keep critical background tasks alive
(`exit_manager.run`, `_order_reconciliation_loop`, ...). The
`strategy_runner` is supervised separately inside the health monitor
loop because it has its own lifecycle (`start`/`stop`/`_running` flag).

Design notes:

- The factory is called fresh each restart so the coroutine always
  starts from a clean state. Callers must ensure their coroutine is
  idempotent across restart (verified for the two current consumers:
  `exit_manager.run` sets `_running=True` on every entry;
  `_order_reconciliation_loop` is an infinite loop with its own
  per-iteration try/except).
- `asyncio.CancelledError` is re-raised, never swallowed. Shutdown
  must still be able to cancel the supervised task.
- After `max_restarts` failures within `window_s`, the supervisor
  emits `TaskUnrecoverable` and exits. The done_callback on
  `main.py` then surfaces the death to CloudWatch / Telegram via the
  existing `<task>_crashed` log. Operator-actionable: redeploy or
  investigate.
"""

from __future__ import annotations

import asyncio
import time
from collections import deque
from collections.abc import Awaitable, Callable

import structlog

from src.monitoring.metrics import put_metric

logger = structlog.get_logger(__name__)


async def supervise(
    name: str,
    factory: Callable[[], Awaitable[None]],
    *,
    max_restarts: int = 3,
    window_s: float = 60.0,
    backoff_s: float = 1.0,
) -> None:
    """Run ``factory()`` and restart it on crash.

    If the task crashes ``max_restarts`` times within ``window_s``
    seconds, the supervisor gives up and emits
    ``TaskUnrecoverable``.

    Args:
        name: identifier for logs and metrics (dimension ``task``).
        factory: zero-arg async callable returning the task coroutine.
            Re-called on each restart so the task always starts fresh.
        max_restarts: restarts permitted within ``window_s``.
        window_s: rolling window for the restart count.
        backoff_s: sleep before each restart attempt.
    """
    restarts: deque[float] = deque()
    while True:
        try:
            await factory()
            # Clean exit — coroutine returned without raising.
            logger.info("supervised_task_finished", task=name)
            return
        except asyncio.CancelledError:
            logger.info("supervised_task_cancelled", task=name)
            raise
        except Exception as exc:  # noqa: BLE001 — we want to catch all
            now = time.monotonic()
            restarts.append(now)
            while restarts and (now - restarts[0]) > window_s:
                restarts.popleft()
            put_metric("TaskRestart", 1.0, dimensions={"task": name})
            logger.error(
                "supervised_task_crashed",
                task=name,
                error=str(exc),
                error_type=type(exc).__name__,
                restarts_in_window=len(restarts),
            )
            if len(restarts) > max_restarts:
                put_metric("TaskUnrecoverable", 1.0, dimensions={"task": name})
                logger.critical(
                    "supervised_task_unrecoverable",
                    task=name,
                    restarts=len(restarts),
                    window_s=window_s,
                )
                return
            await asyncio.sleep(backoff_s)
