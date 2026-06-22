"""Per-symbol submit lock — prevents the same symbol from being submitted
to the broker by two concurrent code paths.

#428 closes the race condition where two signals (or a signal + a manual
order) targeting the same symbol could race past the strategy runner's
``_pending_buy_symbols`` set (populated only AFTER submit) and both reach
the broker. The lock is acquired BEFORE risk validation and held until
after the broker has acknowledged the submit.

Three call sites are wrapped:

1. ``strategies.runner._evaluate_signal`` (strategy-emitted signals)
2. ``main.inject_signal`` (paper-only synthetic signals)
3. ``main.create_order`` (manual OPS submit, no signal upstream)

Backend: ``src.common.lock.redis_lock`` (Redis NX) or its in-process
``asyncio.Lock`` fallback when ``REDIS_URL`` is empty (single-replica
mode). See ``src/common/lock.py`` for the fallback semantics; the lock
is correct in both modes.

Acquisition policy:
    - ``ttl_s = 10`` — well above the worst-case validate+submit duration
      (~1 s including broker p99), well below "operator should notice
      the stuck task". If the holder crashes, the lock auto-releases.
    - ``wait_s = 0`` — fail-fast. A second concurrent signal for the
      same symbol is rejected immediately with a clear reason, never
      blocks the strategy loop.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from src.common.lock import redis_lock

# Single namespace for all submit locks so monitoring can grep one prefix.
_NAMESPACE = "trading:signal:submit"

# Defaults chosen for the strategy/inject/manual-order critical section.
# Override per-call only when you know what you are doing (e.g. a chaos
# test that wants to hold the lock to assert reject-on-contention).
DEFAULT_TTL_S = 10
DEFAULT_WAIT_S = 0.0


@asynccontextmanager
async def signal_submit_lock(
    symbol: str,
    *,
    ttl_s: int = DEFAULT_TTL_S,
    wait_s: float = DEFAULT_WAIT_S,
) -> AsyncIterator[bool]:
    """Yield ``True`` if the per-symbol submit slot was acquired.

    Yields ``False`` (does not raise) when another caller already holds
    the lock for ``symbol`` — the caller must short-circuit cleanly and
    record the rejection in its own audit path.

    Example::

        async with signal_submit_lock("AAPL") as got:
            if not got:
                logger.info("signal_rejected_concurrent_submit", symbol="AAPL")
                return False
            # validate + submit + persist here
    """
    async with redis_lock(
        key=symbol,
        ttl_s=ttl_s,
        wait_s=wait_s,
        namespace=_NAMESPACE,
    ) as got:
        yield got
