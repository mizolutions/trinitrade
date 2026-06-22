"""Audit retention — RECON-AUDIT-2.

Two-pronged retention strategy:

* **trade_log** — handled at the database layer. The table is a TimescaleDB
  hypertable (since migration ``e5f6a7b8c9d0``) with a 7-year retention
  policy installed via ``add_retention_policy``. The TS background worker
  drops chunks whose youngest row is older than the cutoff. SEC/FINRA
  requires 7-year retention for trade records. We do NOT touch trade_log
  rows from Python — the row trigger ``trade_log_no_modify`` would
  reject any DELETE/UPDATE.

* **signals** — handled here, because ``orders.signal_id`` is an incoming
  FK and TimescaleDB hypertables cannot be FK targets. Only signals that
  were never executed and are older than the retention cutoff are pruned;
  executed signals are preserved indefinitely (they remain linked into
  the audit chain via order → trade_log).

This module exposes pure functions used by ``MaintenanceScheduler``. They
emit ``AuditPruneRowsDropped`` per table and a single ``AuditPruneRun``
heartbeat used by the ``trading-audit-prune-not-running`` CloudWatch
alarm.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import structlog
from sqlalchemy import delete

from src.common.database import SignalModel, async_session_factory
from src.monitoring.metrics import (
    record_audit_prune_rows,
    record_audit_prune_run,
)

logger = structlog.get_logger()

# Default retention windows (days). trade_log is enforced at the DB layer
# (see migration e5f6a7b8c9d0) — the value here is informational only.
SIGNALS_RETENTION_DAYS = 90
TRADE_LOG_RETENTION_DAYS = 7 * 365  # 2555; SEC/FINRA


async def prune_unexecuted_signals(retention_days: int = SIGNALS_RETENTION_DAYS) -> int:
    """Delete signals where ``was_executed=False`` and older than cutoff.

    Returns the number of rows deleted. Executed signals are preserved
    forever; their FK from ``orders`` keeps the audit chain intact.
    """
    cutoff = datetime.now(tz=UTC) - timedelta(days=retention_days)
    stmt = delete(SignalModel).where(
        SignalModel.was_executed.is_(False),
        SignalModel.created_at < cutoff,
    )
    async with async_session_factory() as session:
        result = await session.execute(stmt)
        await session.commit()
    deleted = int(getattr(result, "rowcount", 0) or 0)
    logger.info(
        "audit_prune_signals_completed",
        deleted=deleted,
        cutoff=cutoff.isoformat(),
        retention_days=retention_days,
    )
    return deleted


async def run_retention_pass(
    signals_retention_days: int = SIGNALS_RETENTION_DAYS,
) -> dict[str, int]:
    """Execute one pass of the retention policy.

    Currently prunes unexecuted signals and emits a heartbeat metric.
    trade_log retention is performed by the TimescaleDB background
    worker; we don't (and can't) touch those rows from here.

    Always emits ``AuditPruneRun=1`` even if pruning fails, so the
    "prune-not-running" alarm only fires on missing executions, not on
    transient DB errors which surface elsewhere.

    Returns a dict ``{"signals": N}`` with deletion counts.
    """
    counts: dict[str, int] = {"signals": 0}
    try:
        counts["signals"] = await prune_unexecuted_signals(signals_retention_days)
        record_audit_prune_rows("signals", counts["signals"])
    except Exception as exc:
        logger.error("audit_prune_signals_failed", error=str(exc))
        # Re-emit the heartbeat below; alarms on errors are handled by
        # the global unhandled-error metric filter.
        raise
    finally:
        record_audit_prune_run()
    return counts
