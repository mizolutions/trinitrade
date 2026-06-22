"""Maintenance scheduler — RECON-AUDIT-2.

Owns the daily APScheduler job that runs the audit retention pass. Lives
in its own module (separate from ``StrategyRunner``) so maintenance work
keeps running even if the strategy runner is down for any reason.
"""

from __future__ import annotations

import structlog
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger

from src.audit.retention import run_retention_pass
from src.monitoring.metrics import record_audit_prune_failure

logger = structlog.get_logger()

# Daily at 14:00 UTC = 10:00 ET (EDT) / 09:00 ET (EST). Sits inside the
# COST-2 cost-auto-stop ON window (03:30-22:00 ET MON-FRI) so the cron
# actually fires when the workload is up. Previously 04:00 UTC = 00:00 ET
# which is inside the OFF window every weeknight and all weekend, so
# the job never ran while auto-stop was active (see #213). Weekends
# still skip naturally because the service is down — the matching
# alarm trading-audit-prune-not-running needs the time-window
# suppressor from #214 to avoid a weekend ALARM.
_RETENTION_HOUR_UTC = 14
_RETENTION_MINUTE_UTC = 0


async def _audit_retention_supervised() -> None:
    """Wrap ``run_retention_pass`` so any exception is surfaced to
    CloudWatch via ``AuditPruneFailure`` BEFORE bubbling back up.

    PRELIVE-P1-4 (#330). APScheduler logs the traceback on its own but
    does not emit a metric — the only existing signal was the indirect
    ``trading-audit-prune-not-running`` alarm with a 25 h window. With
    this wrapper, the dedicated 15-min alarm catches a single failed
    run.

    Re-raises so APScheduler's own error handling still logs the
    traceback and (if configured) marks the job for retry.
    """
    try:
        await run_retention_pass()
    except Exception:
        record_audit_prune_failure("audit_retention")
        raise


class MaintenanceScheduler:
    """Wraps a single AsyncIOScheduler dedicated to audit/maintenance jobs.

    Lifecycle: ``start()`` from FastAPI lifespan startup, ``stop()`` from
    shutdown. Idempotent — calling ``start()`` twice is a no-op.
    """

    def __init__(self) -> None:
        self._scheduler: AsyncIOScheduler | None = None
        self._logger = logger.bind(component="maintenance_scheduler")

    @property
    def is_running(self) -> bool:
        return self._scheduler is not None and self._scheduler.running

    def start(self) -> None:
        if self.is_running:
            self._logger.debug("maintenance_scheduler_already_running")
            return
        scheduler = AsyncIOScheduler(timezone="UTC")
        scheduler.add_job(
            _audit_retention_supervised,
            CronTrigger(
                hour=_RETENTION_HOUR_UTC,
                minute=_RETENTION_MINUTE_UTC,
            ),
            id="audit_retention",
            name="Audit retention (signals prune)",
            replace_existing=True,
            misfire_grace_time=3600,
            max_instances=1,
        )
        scheduler.start()
        self._scheduler = scheduler
        self._logger.info(
            "maintenance_scheduler_started",
            jobs=[j.id for j in scheduler.get_jobs()],
        )

    async def stop(self) -> None:
        if not self.is_running:
            return
        assert self._scheduler is not None  # for mypy
        self._scheduler.shutdown(wait=False)
        self._scheduler = None
        self._logger.info("maintenance_scheduler_stopped")


maintenance_scheduler = MaintenanceScheduler()
