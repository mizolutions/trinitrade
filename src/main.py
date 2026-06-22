"""
Main FastAPI Application — the entry point of the trading system.

This file wires everything together: database, brokers, strategies,
risk management, and API endpoints. It follows the "app factory"
pattern — create_app() builds the application, which makes testing
easy (create a fresh app for each test suite).

The application lifecycle:
1. Startup: connect to DB, Redis, brokers, load strategies
2. Running: serve API requests, run scheduled strategy evaluations
3. Shutdown: gracefully disconnect everything, flush logs

In production, Uvicorn runs this with multiple workers behind an ALB.
In development, a single worker with --reload is sufficient.
"""

import asyncio
import hmac
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import UUID

import structlog
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel as PydanticBaseModel
from pydantic import Field as PydanticField
from pydantic import field_validator
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.errors import RateLimitExceeded
from slowapi.util import get_remote_address
from starlette.middleware.base import BaseHTTPMiddleware

from src.audit.audit_service import AuditService
from src.common.database import Base, engine, verify_db_connection
from src.config import Environment, get_settings
from src.execution.adapters.alpaca_broker import AlpacaBroker
from src.execution.adapters.alpaca_broker import AlpacaBroker as AlpacaCryptoBroker
from src.execution.exit_manager import ExitManager

# OBS-stdlog-drift: this import MUST be the FIRST `from src.*` import in this
# module. It configures structlog at import time so that downstream business
# modules (whose constructors call `logger.bind(...)` at module load) get the
# correct production JSON renderer. See src/log_config.py docstring.
from src.log_config import setup_logging  # noqa: F401 — re-exported for tests
from src.market_data.service import MarketDataService
from src.notifications.service import NotificationService
from src.orders.order_manager import OrderManager, OrderNotFoundError
from src.positions.position_manager import PositionManager
from src.reconciliation.exit_reconciler import ExitReconciler
from src.risk.risk_manager import RiskManager
from src.risk.submit_lock import signal_submit_lock
from src.strategies.engine import STRATEGY_REGISTRY
from src.strategies.runner import StrategyRunner

# =============================================================================
# Structured Logging Setup
# =============================================================================
# `setup_logging()` lives in src/log_config.py and runs at IMPORT time of that
# module (which is imported above, before any other business module). It is
# re-exported here so that `src.main.setup_logging` remains a stable patch
# point for tests.


# =============================================================================
# Global instances (initialized during startup)
# =============================================================================

# These are module-level so they can be accessed via FastAPI's dependency injection
alpaca_broker = AlpacaBroker()
# Use Alpaca for crypto too — same API, same account, no extra credentials.
# Alpaca supports 73 crypto pairs including BTC/USD, ETH/USD, SOL/USD.
crypto_broker = AlpacaCryptoBroker()
risk_manager = RiskManager()
order_manager = OrderManager()
position_manager = PositionManager()
audit_service = AuditService()
notification_service = NotificationService()
market_data_service = MarketDataService()
strategy_runner = StrategyRunner(
    broker=alpaca_broker,
    risk_manager=risk_manager,
    market_data_service=market_data_service,
    notification_service=notification_service,
    position_manager=position_manager,
    crypto_broker=crypto_broker,
)
exit_manager = ExitManager(
    broker=alpaca_broker,
    trailing_stop_pct=0.03,  # 3% trailing stop
    max_hold_hours=72,  # Close after 3 days
    profit_target_pct=0.06,  # Take profit at 6%
    check_interval=60,  # Check every 60 seconds
)
# RECON-2: protective-stop reconciler. Each ECS deploy cancels open
# orders in the lifespan shutdown handler, leaving long positions
# naked. On startup this submits a STOP-sell GTC at -stop_pct for any
# long without a pending sell order. Idempotent.
exit_reconciler = ExitReconciler(broker=alpaca_broker)

# Pre-mortem gap #3 (follow-up of PRELIVE-P0-3 #323): handles for the two
# supervised background loops, promoted from `lifespan()` locals to module
# globals so `_health_monitor_loop` can detect a dead task and recreate it
# (a second line of defence for the case `supervise()` itself gives up after
# `max_restarts`, or the loop returns cleanly). `_shutting_down` lets the
# monitor distinguish a deliberate shutdown — which flips `exit_manager._running`
# to False and lets its task finish — from a real crash, so it never fights
# the shutdown sequence by restarting a worker we are tearing down.
_exit_manager_task: asyncio.Task[None] | None = None
_recon_task: asyncio.Task[None] | None = None
_shutting_down: bool = False

logger = structlog.get_logger()

# Rate limiter — uses Redis in production *if* configured, in-memory
# fallback otherwise.
# SEC-03: Prevents brute-force, DoS, and accidental order floods.
_settings_for_limiter = get_settings()
# REDIS-2: pass the URL through unchanged (rediss:// + auth) so slowapi
# uses TLS + AUTH against ElastiCache. The previous scheme-stripping hack
# would have downgraded rediss:// to redis:// and lost the auth token.
# COST-4E (issue #164): when ``REDIS_URL`` is empty we use slowapi's
# built-in ``memory://`` storage. This is correct for ECS
# ``desired_count=1`` because all rate-limit counters live in the same
# process. PROD-MULTI-REPLICA: when scaling to N replicas, set
# ``REDIS_URL`` so the limiter buckets are shared — otherwise the
# effective limit becomes N × configured (each replica counts on its
# own). See ``docs/runbook/redis-reenable.md``.
_redis_storage = _settings_for_limiter.get_effective_redis_url()
_use_redis_limiter = bool(_settings_for_limiter.is_production and _settings_for_limiter.redis_url)
limiter = Limiter(
    key_func=get_remote_address,
    default_limits=["60/minute"],
    storage_uri=_redis_storage if _use_redis_limiter else "memory://",
)


# =============================================================================
# Application Lifecycle
# =============================================================================


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Manages startup and shutdown of the application.

    Startup: initialize all connections and services.
    Shutdown: gracefully close everything.

    Using the lifespan context manager (FastAPI 0.95+) instead of
    the deprecated @app.on_event("startup") pattern.
    """
    settings = get_settings()
    # On startup, clear the shutdown flag (matters when the app object is
    # re-created in the same process, e.g. across test cases).
    global _shutting_down
    _shutting_down = False
    # setup_logging() now runs at module import (see comment above global instances).
    # It is intentionally NOT called here — moving it back into lifespan would
    # re-introduce the OBS-stdlog-drift bug.

    logger.info(
        "application_starting",
        env=settings.app_env.value,
        paper_trading=settings.is_paper_trading,
    )

    # --- Startup ---
    startup_error: str | None = None
    try:
        # 0a. OPS-18: launch the metrics flusher BEFORE anything that emits
        #     metrics. ``put_metric`` is non-blocking now — datums queued
        #     before this point would just sit in memory until the worker
        #     starts, but starting first keeps logs clean.
        from src.monitoring.metrics import start_metrics_flusher

        start_metrics_flusher()

        # 0. Verify database connectivity (retry with backoff for RDS failover)
        #    Non-fatal: the system can operate without DB (strategies run,
        #    orders go to broker).  pool_pre_ping will reconnect when DB
        #    comes back.  Health monitor will alert on DB being down.
        db_ok = await verify_db_connection(max_retries=5, base_delay=2.0)
        if not db_ok:
            logger.error(
                "database_unreachable_at_startup",
                hint="System will start without DB — strategies and broker work, "
                "DB features (audit, persistence) deferred until reconnect",
            )
            await notification_service.notify(
                "<b>WARNING: DB unreachable at startup</b>\n"
                "System starting without database.\n"
                "Strategies and broker will operate normally.\n"
                "DB persistence deferred until reconnect (pool_pre_ping).",
                priority="critical",
            )

        # 1. Create database tables (dev only — Alembic handles production)
        if db_ok and settings.app_env == Environment.DEVELOPMENT:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            logger.info("database_tables_created")

        # 2. Connect to brokers
        if settings.alpaca_api_key:
            try:
                await alpaca_broker.connect()
                logger.info("alpaca_broker_connected")
            except ConnectionError as e:
                error_msg = str(e)
                # Check if it's an auth error
                if "401" in error_msg or "not authorized" in error_msg:
                    alert = (
                        "<b>🟡 Alpaca Auth Issue</b>\n"
                        "Invalid or expired API credentials\n"
                        "System running WITHOUT Alpaca broker (development mode)"
                    )
                elif "timeout" in error_msg.lower():
                    alert = (
                        "<b>⏱️ Alpaca API Timeout</b>\n"
                        "Cannot reach https://api.alpaca.markets\n"
                        "System running WITHOUT Alpaca broker (development mode)"
                    )
                else:
                    alert = (
                        "<b>⚠️ Alpaca Broker Failed</b>\n"
                        f"Error: {error_msg[:100]}\n"
                        "System running WITHOUT Alpaca broker (development mode)"
                    )
                await notification_service.notify(alert, priority="warning")
                logger.warning(
                    "alpaca_connection_failed",
                    error=error_msg,
                    hint="System continues without broker",
                )

        else:
            logger.warning("alpaca_not_configured", hint="Set ALPACA_API_KEY in .env")

        # Crypto uses the same Alpaca API — connect if Alpaca is configured
        if settings.alpaca_api_key:
            try:
                await crypto_broker.connect()
                logger.info("crypto_broker_connected", provider="alpaca")
            except Exception as e:
                alert = (
                    "<b>⚠️ Crypto Broker (Alpaca) Failed</b>\n"
                    f"Error: {str(e)[:100]}\n"
                    "System continues without crypto support"
                )
                await notification_service.notify(alert, priority="warning")
                logger.warning("crypto_connection_failed", error=str(e))

        # 3. Initialize risk manager with current equity
        try:
            account = await alpaca_broker.get_account()
            risk_manager.update_peak_equity(account["equity"])
            logger.info("risk_manager_initialized", equity=str(account["equity"]))
        except Exception:
            logger.warning("risk_manager_init_skipped", reason="Could not fetch account")

        # 4. Subscribe PositionManager to order.filled events
        from src.common.event_bus import event_bus

        event_bus.subscribe("order.filled", position_manager.handle_order_filled)
        event_bus.subscribe("order.cancelled", position_manager.handle_order_cancelled)
        logger.info("position_manager_subscribed")

        # 4a. REDIS-4 (#50): if configured, switch the event bus to the
        #     Redis Pub/Sub backend so multiple app tasks see each other's
        #     events. No-op when event_bus_backend == "memory" (default).
        #     Failure modes (publish errors, reader loop crashes) are
        #     documented in src/common/event_bus.py; emit() never raises.
        if settings.event_bus_backend == "redis":
            try:
                await event_bus.enable_redis(settings.get_effective_redis_url())
                logger.info("event_bus_redis_enabled")
            except Exception as e:
                # Fall back to in-process bus rather than aborting startup.
                logger.error("event_bus_redis_enable_failed", error=str(e))

        # 4b. Subscribe RiskManager to position.closed — tracks daily P&L
        #     and emits risk.daily_loss_limit_hit when threshold is crossed
        risk_manager.subscribe_events()
        logger.info("risk_manager_subscribed")

        # 5. Subscribe AuditService to all system events
        audit_service.subscribe_all()
        logger.info("audit_service_subscribed")

        # 6. Register NotificationService event handlers
        notification_service.register_event_handlers()
        logger.info("notification_service_registered")

        # 7. Initialize market data pipeline
        if settings.alpaca_api_key:
            try:
                market_data_service.connect()
                logger.info("market_data_service_connected")
            except Exception as e:
                error_msg = str(e)
                alert = (
                    "<b>⚠️ Market Data Service Failed</b>\n"
                    f"Error: {error_msg[:100]}\n"
                    "Historical data seeding will be skipped. Strategies can still run."
                )
                await notification_service.notify(alert, priority="warning")
                logger.error("market_data_init_failed", error=error_msg)

        # 8. Start Strategy Runner (scheduled execution)
        #    This MUST succeed — if config loading or scheduling fails, the
        #    system is useless.  DB sync failures inside start() are non-fatal
        #    (strategies still run, just not tracked in DB until next sync).
        await strategy_runner.start()
        logger.info("strategy_runner_started")

        # 8a. RECON-AUDIT-2: start the maintenance scheduler (daily audit
        #     retention pass at 04:00 UTC). Independent from the strategy
        #     runner so retention keeps running even if strategies are
        #     stopped for any reason.
        from src.audit.maintenance_scheduler import maintenance_scheduler

        maintenance_scheduler.start()
        logger.info("maintenance_scheduler_started")

        # 8b. Start Exit Manager (trailing stop, time-based exit, profit target)
        #     Supervised: auto-restart on crash with anti-storm guard
        #     (PRELIVE-P0-3, #323). Without supervision a single mid-loop
        #     exception would leave open positions with no exit arm until
        #     a human noticed via the `exit_manager_crashed` log.
        #     Pre-mortem gap #3: the task handle is now a module global so
        #     `_health_monitor_loop` can recreate it if supervise() gives up.
        _start_exit_manager_task()
        logger.info("exit_manager_started")

        # 9. Seed historical data in background (if DB is empty)
        if settings.alpaca_api_key:
            import asyncio

            seed_task = asyncio.create_task(_seed_historical_data())
            seed_task.add_done_callback(
                lambda t: (
                    logger.error("seed_historical_data_crashed", error=str(t.exception()))
                    if t.exception()
                    else None
                )
            )

        # 9b. REDIS-3: start the WebSocket realtime subscription so price:* keys
        #     are populated and downstream consumers (event_bus, dashboard) get
        #     live updates. Gated behind market_data_realtime_enabled so dev /
        #     tests never open a streaming connection by accident.
        if (
            settings.alpaca_api_key
            and settings.market_data_realtime_enabled
            and market_data_service._redis is not None
        ):
            import asyncio

            symbols = _get_strategy_symbols()
            if symbols:
                realtime_task = asyncio.create_task(market_data_service.start_realtime(symbols))
                realtime_task.add_done_callback(
                    lambda t: (
                        logger.error(
                            "market_data_realtime_crashed",
                            error=str(t.exception()),
                        )
                        if t.exception()
                        else None
                    )
                )
                logger.info("market_data_realtime_started", symbols=symbols)
            else:
                logger.warning("market_data_realtime_skipped", reason="no_active_symbols")

        # 10. Start portfolio metrics publisher (every 5 min)
        if settings.app_env == Environment.PRODUCTION:
            import asyncio

            task = asyncio.create_task(_publish_portfolio_metrics_loop())
            task.add_done_callback(
                lambda t: (
                    logger.error("portfolio_metrics_loop_crashed", error=str(t.exception()))
                    if t.exception()
                    else None
                )
            )
            logger.info("portfolio_metrics_task_created")

        # 11. Start health monitor (checks DB, Redis, Broker every 5 min)
        import asyncio

        health_monitor_task = asyncio.create_task(_health_monitor_loop(notification_service))
        health_monitor_task.add_done_callback(
            lambda t: (
                logger.error("health_monitor_crashed", error=str(t.exception()))
                if t.exception()
                else None
            )
        )

        # 12. Start order reconciliation loop (fixes orphan/stuck orders every 60s)
        #     Supervised: same rationale as exit_manager (PRELIVE-P0-3,
        #     #323). The loop already has a per-iteration try/except,
        #     but a crash *outside* the try (e.g. ImportError, OOM
        #     during sleep) would otherwise kill reconciliation
        #     permanently.
        _start_order_reconciliation_task()
        logger.info("order_reconciliation_started")

        # 12b. Reconcile exit_manager position entry times from order history.
        # Fixes the time-based exit being reset to 0h after every container
        # restart. Best-effort: failures are logged but don't block startup.
        try:
            await _reconcile_exit_manager_state()
        except Exception as e:
            logger.warning("exit_manager_reconcile_failed", error=str(e))

        # 12b'. PRELIVE-P1-2 (#328): force a synchronous reconcile of
        # active orders BEFORE the strategy runner starts emitting signals.
        # Without this, an order that filled between the previous shutdown
        # and this startup (or whose fill event was lost during the cutover)
        # would not be reflected in local state until the periodic loop
        # picks it up ~30-60s later — long enough for the first signal of
        # the day to make decisions on stale position data.
        # Best-effort: errors are logged but never abort startup.
        try:
            recon_fixed, recon_total = await _reconcile_active_orders()
            logger.info(
                "startup_order_reconcile_completed",
                fixed=recon_fixed,
                total=recon_total,
            )
        except Exception as e:
            logger.warning("startup_order_reconcile_failed", error=str(e))

        # 12c. RECON-2: re-arm protective stops for any long position whose
        # exit order was cancelled by the previous shutdown handler.
        # Best-effort: per-position errors are recorded in the report but
        # never abort startup.
        try:
            recon_report = await exit_reconciler.reconcile()
            logger.info(
                "exit_reconciler_completed",
                positions_total=recon_report.positions_total,
                covered=recon_report.positions_covered,
                missing=recon_report.positions_missing_exit,
                created=recon_report.exits_created,
                errors=len(recon_report.errors),
            )
        except Exception as e:
            logger.warning("exit_reconciler_failed", error=str(e))

        # 13. Send startup notification
        await notification_service.notify(
            "<b>System Online</b>\n"
            f"Trading system started at {datetime.now(UTC).strftime('%Y-%m-%d %H:%M UTC')}\n"
            f"Strategies: {strategy_runner.active_strategy_count} active "
            f"/ {strategy_runner.strategy_count} configured\n"
            f"Mode: {'PAPER' if settings.alpaca_paper else 'LIVE'}",
            priority="warning",
        )

        logger.info("application_started")

        yield  # Application is running

    except Exception as exc:
        startup_error = str(exc)
        error_type = type(exc).__name__
        logger.error("startup_failed", error=startup_error, error_type=error_type)

        # Send specific alert about which component failed
        try:
            if "alpaca" in startup_error.lower():
                alert = f"<b>🔴 Startup Failed: Alpaca Broker</b>\n{startup_error[:150]}"
            elif "database" in startup_error.lower():
                alert = f"<b>🔴 Startup Failed: Database</b>\n{startup_error[:150]}"
            elif "strategy" in startup_error.lower():
                alert = f"<b>🔴 Startup Failed: Strategy Runner</b>\n{startup_error[:150]}"
            else:
                alert = f"<b>🔴 Startup Failed: {error_type}</b>\n{startup_error[:150]}"
            await notification_service.notify(alert, priority="critical")
        except Exception as notify_err:
            logger.debug("startup_notification_failed", error=str(notify_err))

        raise

    finally:
        # --- Shutdown ---
        # Pre-mortem gap #3: signal the health monitor BEFORE we flip
        # exit_manager._running, so it never tries to "recover" a worker we are
        # intentionally tearing down.
        _shutting_down = True
        logger.info("application_shutting_down")

        # Send shutdown notification (best-effort) with reason
        try:
            shutdown_time = datetime.now(UTC).strftime("%Y-%m-%d %H:%M UTC")
            reason = f"\nReason: {startup_error}" if startup_error else ""
            await notification_service.notify(
                "<b>System Offline</b>\n"
                f"Trading system shutting down at {shutdown_time}\n"
                f"All strategies stopped.{reason}",
                priority="critical",
            )
        except Exception:
            logger.debug("shutdown_notification_failed")

        market_data_service.stop()
        exit_manager.stop()

        # Cancel all pending orders before disconnecting
        for broker in (alpaca_broker, crypto_broker):
            try:
                open_orders = await broker.get_open_orders()
                for order in open_orders:
                    oid = order.get("broker_order_id")
                    if oid:
                        await broker.cancel_order(oid)
                        logger.info("shutdown_order_cancelled", broker_order_id=oid)
                if open_orders:
                    logger.info("shutdown_orders_cancelled", count=len(open_orders))
            except Exception as e:
                logger.warning("shutdown_cancel_orders_failed", error=str(e))

        await strategy_runner.stop()
        await notification_service.close()
        await alpaca_broker.disconnect()
        await crypto_broker.disconnect()
        await engine.dispose()

        # RECON-AUDIT-2: stop the maintenance scheduler before draining
        # metrics so any final heartbeat from a job that was running
        # during shutdown gets flushed below.
        try:
            from src.audit.maintenance_scheduler import maintenance_scheduler

            await maintenance_scheduler.stop()
        except Exception as e:
            logger.debug("maintenance_scheduler_stop_failed", error=str(e))

        # OPS-18: drain any metrics queued during shutdown sequence so we
        # don't lose the last interval of telemetry on a graceful stop.
        try:
            from src.monitoring.metrics import stop_metrics_flusher

            await stop_metrics_flusher()
        except Exception as e:
            logger.debug("metrics_flusher_stop_failed", error=str(e))

        # REDIS-4 (#50): tear down the Redis-backed event bus if it was
        # enabled at startup. No-op for the in-process backend.
        try:
            from src.common.event_bus import event_bus

            await event_bus.disable_redis()
        except Exception as e:
            logger.debug("event_bus_disable_failed", error=str(e))

        logger.info("application_stopped")


# =============================================================================
# Background Tasks
# =============================================================================


def _start_exit_manager_task() -> asyncio.Task[None]:
    """(Re)create the supervised exit_manager loop on the SAME instance.

    Reusing the existing ``exit_manager`` object preserves its in-memory state
    — trailing-stop high-water marks (``_high_water``), position entry times
    (``_first_seen``, which back the time-based exit), and the STRAT-2
    cancel-storm circuit breaker (``_recent_attempts``). A fresh ``ExitManager()``
    would silently lose all three, so we never reconstruct it; we only attach a
    new supervised task to the existing object. Stores the handle on the module
    global so ``_health_monitor_loop`` can detect a dead task and recreate it.
    """
    global _exit_manager_task
    from src.common.supervisor import supervise

    _exit_manager_task = asyncio.create_task(supervise("exit_manager", exit_manager.run))
    _exit_manager_task.add_done_callback(
        lambda t: (
            logger.error("exit_manager_crashed", error=str(t.exception()))
            if not t.cancelled() and t.exception()
            else None
        )
    )
    return _exit_manager_task


def _start_order_reconciliation_task() -> asyncio.Task[None]:
    """(Re)create the supervised order-reconciliation loop.

    Stateless: each tick reads active orders from the DB and syncs against the
    broker (no cursor / accumulated memory), so a plain recreate is safe. Stores
    the handle on the module global for ``_health_monitor_loop``.
    """
    global _recon_task
    from src.common.supervisor import supervise

    _recon_task = asyncio.create_task(supervise("order_reconciliation", _order_reconciliation_loop))
    _recon_task.add_done_callback(
        lambda t: (
            logger.error("reconciliation_loop_crashed", error=str(t.exception()))
            if not t.cancelled() and t.exception()
            else None
        )
    )
    return _recon_task


async def _health_monitor_loop(notifier: NotificationService) -> None:
    """
    Periodic health monitor — checks critical dependencies every 5 minutes.

    If any check fails, sends a Telegram alert immediately. Tracks state
    so it only alerts on transitions (healthy → unhealthy) and sends a
    recovery notification when the issue resolves.

    Checks:
    1. Database connectivity (SELECT 1)
    2. Redis connectivity (PING)
    3. Broker API reachability (account endpoint)
    4. Strategy runner is still alive (auto-restart if stopped)
    5. Exit manager task is still alive (auto-restart if its supervised
       task died — pre-mortem gap #3)
    6. Order reconciliation task is still alive (auto-restart — gap #3)

    The ``event_bus`` is deliberately NOT supervised here: in the default
    in-process (``memory``) backend it has no background loop to die, and in
    the optional redis backend its ``_reader_loop`` already self-heals
    (catch-all + exponential backoff + re-subscribe). So there is nothing for
    an external monitor to restart.
    """
    import asyncio

    from sqlalchemy import text

    from src.common.database import async_session_factory

    check_interval = 300  # 5 minutes
    previous_failures: set[str] = set()

    # Wait for startup to finish before first check
    await asyncio.sleep(60)

    while True:
        current_failures: set[str] = set()

        # Check 1: Database
        try:
            async with async_session_factory() as session:
                await session.execute(text("SELECT 1"))
        except Exception as e:
            current_failures.add(f"Database: {e}")
            logger.error("health_check_failed", component="database", error=str(e))

        # Check 2: Redis
        try:
            if market_data_service._redis:
                market_data_service._redis.ping()
        except Exception as e:
            current_failures.add(f"Redis: {e}")
            logger.error("health_check_failed", component="redis", error=str(e))

        # Check 3: Broker API (5s timeout — a hung broker shouldn't block the loop)
        try:
            await asyncio.wait_for(alpaca_broker.get_account(), timeout=5.0)
        except TimeoutError:
            current_failures.add("Broker (Alpaca): timeout after 5s")
            logger.error("health_check_failed", component="broker", error="timeout")
        except Exception as e:
            current_failures.add(f"Broker (Alpaca): {e}")
            logger.error("health_check_failed", component="broker", error=str(e))

        # Check 4: Strategy Runner — attempt auto-restart if stopped
        if not strategy_runner._running:
            logger.warning("health_check_strategy_runner_down, attempting_restart")
            try:
                await strategy_runner.start()
                logger.info("strategy_runner_auto_restarted")
            except Exception as restart_err:
                msg = f"Strategy Runner: restart failed: {restart_err}"
                current_failures.add(msg)
                logger.error(
                    "health_check_failed",
                    component="strategy_runner",
                    error=str(restart_err),
                )

        # Check 5: Exit Manager — recreate its supervised task if it died.
        # Pre-mortem gap #3: supervise() restarts on crash but GIVES UP after
        # max_restarts (TaskUnrecoverable); a clean return also ends the task.
        # Either way the task is done() and open positions would have no exit
        # arm. Recreate on the SAME instance (state preserved) and re-seed entry
        # times. Skipped while shutting down so we never fight the teardown.
        if not _shutting_down and _exit_manager_task is not None and _exit_manager_task.done():
            logger.warning("health_check_exit_manager_down_attempting_restart")
            try:
                _start_exit_manager_task()
                # Re-seed _first_seen from order history (idempotent; the
                # in-place restart preserves it — this covers a crash that
                # happened mid-update).
                await _reconcile_exit_manager_state()
                logger.info("exit_manager_auto_restarted")
            except Exception as restart_err:
                current_failures.add(f"Exit Manager: restart failed: {restart_err}")
                logger.error("exit_manager_crashed", error=str(restart_err))

        # Check 6: Order Reconciliation — recreate its supervised task if it
        # died. Stateless loop, so a plain recreate is safe.
        if not _shutting_down and _recon_task is not None and _recon_task.done():
            logger.warning("health_check_reconciliation_down_attempting_restart")
            try:
                _start_order_reconciliation_task()
                logger.info("reconciliation_loop_auto_restarted")
            except Exception as restart_err:
                current_failures.add(f"Order Reconciliation: restart failed: {restart_err}")
                logger.error("reconciliation_loop_crashed", error=str(restart_err))

        # Alert on new failures (transition from healthy → unhealthy)
        new_failures = current_failures - previous_failures
        if new_failures:
            failure_list = "\n".join(f"  ❌ {f}" for f in sorted(new_failures))
            await notifier.notify(
                f"<b>HEALTH ALERT</b>\n"
                f"{datetime.now(UTC).strftime('%Y-%m-%d %H:%M UTC')}\n\n"
                f"Components failing:\n{failure_list}\n\n"
                f"Check system immediately.",
                priority="critical",
            )

        # Alert on recoveries (transition from unhealthy → healthy)
        recovered = previous_failures - current_failures
        if recovered and not current_failures:
            await notifier.notify(
                f"<b>HEALTH RECOVERED</b>\n"
                f"{datetime.now(UTC).strftime('%Y-%m-%d %H:%M UTC')}\n\n"
                f"All components healthy again.",
                priority="warning",
            )
        elif recovered:
            recovery_list = "\n".join(f"  ✅ {r}" for r in sorted(recovered))
            await notifier.notify(
                f"<b>PARTIAL RECOVERY</b>\n"
                f"{datetime.now(UTC).strftime('%Y-%m-%d %H:%M UTC')}\n\n"
                f"Recovered:\n{recovery_list}\n\n"
                f"Still failing:\n" + "\n".join(f"  ❌ {f}" for f in sorted(current_failures)),
                priority="critical",
            )

        previous_failures = current_failures
        await asyncio.sleep(check_interval)


def _get_strategy_symbols() -> list[str]:
    """Collect unique symbols from all active strategies in config."""
    from pathlib import Path

    import yaml

    config_path = Path("config/strategies/default.yml")
    if not config_path.exists():
        return []
    with open(config_path) as f:
        config = yaml.safe_load(f)
    symbols = set()
    for strategy in config.get("strategies", []):
        if strategy.get("status") == "active":
            for sym in strategy.get("symbols", []):
                symbols.add(sym)
    return sorted(symbols)


async def _seed_historical_data() -> None:
    """
    Seed historical bars for active strategy symbols if DB is empty.

    Seeds both daily bars (400 days for SMA indicators) and intraday
    5Min bars (10 days for intraday strategies).
    """
    from datetime import timedelta

    symbols = _get_strategy_symbols()
    if not symbols:
        logger.info("seed_skipped", reason="no active symbols")
        return

    from src.common.models import AssetClass

    # Seed daily bars (for daily strategies — need 500+ for SMA indicators)
    min_daily_bars = 500
    for symbol in symbols:
        try:
            count = await market_data_service.get_bar_count(symbol, timeframe="1Day")
            if count >= min_daily_bars:
                logger.debug("seed_skipped_has_data", symbol=symbol, timeframe="1Day", bars=count)
                continue

            asset_class = AssetClass.CRYPTO if "/" in symbol else AssetClass.STOCK
            logger.info("seeding_historical_data", symbol=symbol, timeframe="1Day", bars=count)
            stored = await market_data_service.fetch_and_store_historical(
                symbol=symbol,
                start=datetime.now(UTC) - timedelta(days=800),
                timeframe="1Day",
                asset_class=asset_class,
            )
            logger.info("seed_complete", symbol=symbol, timeframe="1Day", bars=stored)
        except Exception as e:
            logger.error("seed_failed", symbol=symbol, timeframe="1Day", error=str(e))

    # Seed 5-minute bars (for intraday strategies)
    stock_symbols = [s for s in symbols if "/" not in s]
    for symbol in stock_symbols:
        try:
            count = await market_data_service.get_bar_count(symbol, timeframe="5Min")
            if count > 0:
                logger.debug("seed_skipped_has_data", symbol=symbol, timeframe="5Min", bars=count)
                continue

            logger.info("seeding_historical_data", symbol=symbol, timeframe="5Min")
            stored = await market_data_service.fetch_and_store_historical(
                symbol=symbol,
                start=datetime.now(UTC) - timedelta(days=10),
                timeframe="5Min",
            )
            logger.info("seed_complete", symbol=symbol, timeframe="5Min", bars=stored)
        except Exception as e:
            logger.error("seed_failed", symbol=symbol, timeframe="5Min", error=str(e))


async def _reconcile_active_orders() -> tuple[int, int]:
    """Sync all non-terminal local orders against Alpaca broker status.

    Returns ``(reconciled, total)`` so callers (loop + PRELIVE-P1-2
    startup call, #328) can emit structured outcome logs.
    """
    from uuid import UUID as _UUID

    active_orders = await order_manager.get_active_orders()
    if not active_orders:
        return 0, 0

    reconciled = 0
    for order in active_orders:
        broker_order_id = order.get("broker_order_id")
        if not broker_order_id:
            continue

        order_id = _UUID(order["id"])
        broker = crypto_broker if order.get("asset_class") == "crypto" else alpaca_broker

        try:
            details = await broker.get_order_details(broker_order_id)
            broker_status = details["status"]

            if broker_status.value == order["status"]:
                continue

            fill_data = {}
            if details["filled_qty"] > 0:
                fill_data["filled_qty"] = details["filled_qty"]
            if details["filled_avg_price"] is not None:
                fill_data["filled_price"] = details["filled_avg_price"]

            await order_manager.sync_order_status(order_id, broker_status, **fill_data)
            reconciled += 1
            logger.info(
                "order_reconciled",
                order_id=str(order_id),
                symbol=order.get("symbol"),
                from_status=order["status"],
                to_status=broker_status.value,
            )
        except Exception as e:
            logger.warning(
                "reconcile_order_failed",
                broker_order_id=broker_order_id,
                symbol=order.get("symbol"),
                error=str(e),
            )

    if reconciled > 0:
        logger.info("reconciliation_complete", fixed=reconciled, total=len(active_orders))
    return reconciled, len(active_orders)


async def _order_reconciliation_loop() -> None:  # noqa: D401
    """Sync non-terminal orders against Alpaca every 60 seconds."""
    import asyncio

    from src.monitoring.metrics import record_reconciliation_run

    await asyncio.sleep(30)

    while True:
        try:
            # REDIS-3: distributed lock so we don't double-reconcile if
            # two app tasks ever run in parallel. Fail-open: if Redis is down
            # we skip this tick rather than racing.
            from src.common.lock import redis_lock

            async with redis_lock("recon:active_orders", ttl_s=120) as got:
                if got:
                    await _reconcile_active_orders()
                    # #354: record success only when we actually ran the
                    # reconciliation. Skipped ticks (lock not acquired)
                    # are neither success nor failure.
                    record_reconciliation_run(success=True)
                else:
                    logger.debug("recon_skipped_locked")
        except Exception as e:
            logger.error("reconciliation_loop_error", error=str(e))
            # #354: record failure on any exception in the tick body
            # (including redis_lock acquisition errors). The existing
            # log-derived trading-reconciliation-failures alarm continues
            # to fire on the log line; this metric tracks daily ratio.
            try:
                record_reconciliation_run(success=False)
            except Exception:  # noqa: BLE001, S110 — never let metrics kill the loop
                pass
        await asyncio.sleep(60)


async def _reconcile_exit_manager_state() -> int:
    """
    Backfill exit_manager._first_seen from order history for currently
    open positions. Without this, a container restart resets every
    position's perceived age to now(), bypassing the time-based exit.

    Looks up the most recent filled BUY order per symbol in the local DB
    and uses that timestamp as the position entry time. Symbols without
    a recorded BUY are left for the lazy in-loop fallback.

    Returns number of symbols seeded.
    """
    from datetime import datetime as _dt

    try:
        positions = await alpaca_broker.get_positions()
    except Exception as e:
        logger.warning("exit_reconcile_get_positions_failed", error=str(e))
        return 0

    if not positions:
        return 0

    entry_times: dict[str, _dt] = {}
    for pos in positions:
        symbol = pos["symbol"]
        try:
            recent_buys = await order_manager.list_orders(
                symbol=symbol, side="buy", status="filled", limit=1
            )
        except Exception as e:
            logger.warning("exit_reconcile_list_orders_failed", symbol=symbol, error=str(e))
            continue

        if not recent_buys:
            continue
        ts = recent_buys[0].get("filled_at") or recent_buys[0].get("created_at")
        if ts is None:
            continue
        if isinstance(ts, str):
            try:
                ts = _dt.fromisoformat(ts)
            except ValueError:
                continue
        entry_times[symbol] = ts

    if not entry_times:
        return 0

    seeded = exit_manager.seed_first_seen(entry_times)
    logger.info(
        "exit_manager_state_reconciled",
        positions=len(positions),
        seeded=seeded,
        symbols=list(entry_times.keys()),
    )
    return seeded


async def _publish_portfolio_metrics_loop() -> None:
    """Publish portfolio metrics to CloudWatch every 5 minutes."""
    import asyncio

    from src.monitoring.metrics import (
        record_pnl,
        record_portfolio,
        record_strategy_pnl,
    )

    logger.info("portfolio_metrics_loop_starting")
    await asyncio.sleep(30)  # Wait for broker to be ready

    while True:
        try:
            account = await alpaca_broker.get_account()
            positions = await alpaca_broker.get_positions()
            record_portfolio(
                equity=float(account.get("equity", 0)),
                buying_power=float(account.get("buying_power", 0)),
                positions_count=len(positions),
            )
            # Sync DB positions then publish P&L (otherwise unrealized stays at 0)
            await position_manager.sync_with_broker(positions)
            pnl = await position_manager.get_portfolio_pnl()
            record_pnl(
                realized=float(pnl.get("realized_pnl", 0) or 0),
                unrealized=float(pnl.get("unrealized_pnl", 0) or 0),
            )

            # OBS-3: per-strategy P&L breakdown
            try:
                by_strategy = await position_manager.get_pnl_by_strategy()
                for sname, sp in by_strategy.items():
                    record_strategy_pnl(
                        strategy_name=sname,
                        realized=float(sp.get("realized") or 0),
                        unrealized=float(sp.get("unrealized") or 0),
                    )
            except Exception as e:
                logger.warning("strategy_pnl_metrics_failed", error=str(e))

            logger.info(
                "portfolio_metrics_published",
                equity=str(account.get("equity")),
                positions=len(positions),
                unrealized_pnl=pnl.get("unrealized_pnl"),
                realized_pnl=pnl.get("realized_pnl"),
            )
        except Exception as e:
            logger.error("portfolio_metrics_failed", error=str(e))

        await asyncio.sleep(300)  # 5 minutes


# =============================================================================
# API Key Authentication Middleware
# =============================================================================

# MAIN-AUTH-1: explicit allowlist of unauthenticated paths.
# Any route not in this set AND not starting with /api/ would otherwise be
# unprotected by APIKeyMiddleware. The accompanying test
# tests/unit/test_main_auth_coverage.py enumerates app.routes and fails if a
# new endpoint is added that is neither in this allowlist nor under /api/.
PUBLIC_PATHS: frozenset[str] = frozenset(
    {
        "/health",
        "/health/live",
        "/health/ready",
        "/health/workload",
        "/docs",
        "/redoc",
        "/openapi.json",
        "/docs/oauth2-redirect",
    }
)


class APIKeyMiddleware(BaseHTTPMiddleware):
    """
    Validates API key on every path NOT in :data:`PUBLIC_PATHS`.

    Accepts key via:
      - Header: X-API-Key: <key>
      - Header: Authorization: Bearer <key>

    Historical note: previously this middleware only guarded ``/api/*``. That
    left any non-``/api/`` route added later silently public. Switched to an
    explicit allowlist (MAIN-AUTH-1) to make additions explicit.
    """

    def __init__(self, app, api_key: str) -> None:
        super().__init__(app)
        self._api_key = api_key

    async def dispatch(self, request: Request, call_next):
        if request.url.path not in PUBLIC_PATHS:
            provided = request.headers.get("x-api-key") or ""
            if not provided:
                auth = request.headers.get("authorization") or ""
                if auth.startswith("Bearer "):
                    provided = auth[7:]

            if not hmac.compare_digest(provided, self._api_key):
                logger.warning(
                    "auth_failed",
                    ip=request.client.host if request.client else "unknown",
                    path=str(request.url.path),
                )
                return JSONResponse(
                    status_code=401,
                    content={"detail": "Invalid or missing API key"},
                )

        return await call_next(request)


# =============================================================================
# FastAPI App Factory
# =============================================================================


def create_app() -> FastAPI:
    """
    Build and configure the FastAPI application.

    This factory pattern allows creating different app configurations
    for testing vs. production. Tests can call create_app() with
    mocked dependencies.
    """
    settings = get_settings()

    app = FastAPI(
        title="Trading System API",
        description="Multi-asset algorithmic trading system — Stocks & Crypto",
        version="0.1.0",
        lifespan=lifespan,
        # SEC-11: Disable Swagger/ReDoc in production AND staging.
        # Only available in development to prevent schema exposure.
        docs_url="/docs" if settings.app_env == Environment.DEVELOPMENT else None,
        redoc_url="/redoc" if settings.app_env == Environment.DEVELOPMENT else None,
        # SEC-11: Also disable OpenAPI schema endpoint outside development.
        # Otherwise /openapi.json leaks the full API schema unauthenticated,
        # contradicting the intent of disabling docs_url/redoc_url.
        openapi_url="/openapi.json" if settings.app_env == Environment.DEVELOPMENT else None,
    )

    # Rate limiting (SEC-03)
    # MAIN-LIMITER-1 / #27: `@limiter.limit(...)` decorators applied below
    # accumulate state on the module-level `limiter` every time create_app()
    # runs (most importantly: across tests in the same process). Without
    # clearing the registry first, a single request increments the counter
    # by N (= number of create_app calls so far) and the 5/min budget on
    # /v1/inject_signal trips after the first call. Clearing here makes
    # create_app() idempotent for the limiter.
    limiter._route_limits.clear()
    _marked = getattr(limiter, "_Limiter__marked_for_limiting", None)
    if _marked is not None:
        _marked.clear()
    limiter._dynamic_route_limits.clear()
    app.state.limiter = limiter
    app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)

    # CORS — SEC-10: Never use wildcard "*", even in dev.
    # Explicit origins prevent accidental exposure if dev config leaks to a public server.
    if settings.cors_allowed_origins:
        origins = [o.strip() for o in settings.cors_allowed_origins.split(",") if o.strip()]
    elif settings.is_production:
        logger.warning(
            "cors_no_origins_configured",
            hint="Set CORS_ALLOWED_ORIGINS env var for production",
        )
        origins = []
    else:
        origins = ["http://localhost:3000", "http://localhost:8501", "http://127.0.0.1:3000"]

    app.add_middleware(
        CORSMiddleware,
        allow_origins=origins,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    # API Key authentication — protects every path not in PUBLIC_PATHS.
    # MAIN-AUTH-1: in production, missing api_auth_key MUST hard-fail at
    # startup. Previously only a warning was logged, which meant a misconfigured
    # deploy would silently expose every endpoint to the internet.
    if settings.api_auth_key:
        app.add_middleware(APIKeyMiddleware, api_key=settings.api_auth_key)
    elif settings.is_production:
        logger.error(
            "api_auth_disabled_in_production",
            hint="Set API_AUTH_KEY env var to protect API endpoints",
        )
        raise RuntimeError(
            "API_AUTH_KEY must be set in production (MAIN-AUTH-1). "
            "Refusing to start an unauthenticated production app."
        )

    # Global exception handler — sanitize errors in production
    if settings.is_production:

        @app.exception_handler(Exception)
        async def _sanitize_unhandled_errors(request: Request, exc: Exception):
            logger.error(
                "unhandled_api_error",
                path=request.url.path,
                method=request.method,
                error=str(exc),
                error_type=type(exc).__name__,
            )
            return JSONResponse(
                status_code=500,
                content={"detail": "Internal server error"},
            )

    # Register all route groups
    register_routes(app)

    return app


# =============================================================================
# API Routes
# =============================================================================


_HEALTH_CACHE: dict[str, object] = {"ts": 0.0, "checks": None, "lock": None}
_HEALTH_TTL_SECONDS = 5.0
# #239: agresivo a propósito — si la dep tarda >1s la marcamos como timeout y
# devolvemos degraded en /health/ready, en vez de bloquear el endpoint y
# arrastrar p95 hacia arriba bajo carga.
_HEALTH_DEP_TIMEOUT_SECONDS = 1.0


async def _compute_health_checks() -> dict[str, str]:
    """Compute deep health checks. Used by /health/ready (cached, TTL=5s).

    Each external dep is bounded by `_HEALTH_DEP_TIMEOUT_SECONDS` (1s) so a
    slow downstream cannot stall the readiness probe and degrade ALB p95 under
    load (see #239 / Phase E v3 worklog).
    """
    import asyncio as _asyncio

    checks: dict[str, str] = {}

    # Database
    try:
        from sqlalchemy import text as sa_text

        from src.common.database import async_session_factory

        async def _db_ping() -> None:
            async with async_session_factory() as session:
                await session.execute(sa_text("SELECT 1"))

        await _asyncio.wait_for(_db_ping(), timeout=_HEALTH_DEP_TIMEOUT_SECONDS)
        checks["database"] = "ok"
    except TimeoutError:
        checks["database"] = "timeout"
        logger.error(
            "health_check_db_failed",
            error=f"timeout after {_HEALTH_DEP_TIMEOUT_SECONDS}s",
        )
    except Exception as e:
        checks["database"] = "error"
        logger.error("health_check_db_failed", error=str(e))

    # Redis (sync client → off-loop)
    try:
        if market_data_service._redis:
            await _asyncio.wait_for(
                _asyncio.to_thread(market_data_service._redis.ping),
                timeout=_HEALTH_DEP_TIMEOUT_SECONDS,
            )
            checks["redis"] = "ok"
        else:
            checks["redis"] = "not configured"
    except TimeoutError:
        checks["redis"] = "timeout"
        logger.error(
            "health_check_redis_failed",
            error=f"timeout after {_HEALTH_DEP_TIMEOUT_SECONDS}s",
        )
    except Exception as e:
        checks["redis"] = "error"
        logger.error("health_check_redis_failed", error=str(e))

    # Strategy Runner
    checks["strategy_runner"] = "running" if strategy_runner._running else "stopped"

    # Broker (Alpaca)
    try:
        await _asyncio.wait_for(alpaca_broker.get_account(), timeout=_HEALTH_DEP_TIMEOUT_SECONDS)
        checks["broker"] = "ok"
    except TimeoutError:
        checks["broker"] = "timeout"
        logger.error(
            "health_check_broker_failed", error=f"timeout after {_HEALTH_DEP_TIMEOUT_SECONDS}s"
        )
    except Exception as e:
        checks["broker"] = "error"
        logger.error("health_check_broker_failed", error=str(e))

    # Lock subsystem (PRELIVE-P1-5, #331). Probe the Redis-backed
    # distributed lock by acquiring + releasing a dedicated probe key.
    # NON-CRITICAL: failure marks the payload "degraded" but does NOT
    # flip the HTTP status to 503 — the ALB target group must stay
    # healthy because the rest of the app (order pipeline, strategy
    # runner) tolerates a missing lock by skipping the affected tick.
    # Catches: Redis up but Lua eval rejected, network half-open, or
    # the redis-less in-process fallback wedged on a leaked acquire.
    try:
        from src.common.lock import redis_lock

        async def _lock_probe() -> str:
            async with redis_lock("health:probe", ttl_s=5) as got:
                return "ok" if got else "degraded"

        checks["lock_subsystem"] = await _asyncio.wait_for(
            _lock_probe(), timeout=_HEALTH_DEP_TIMEOUT_SECONDS
        )
    except TimeoutError:
        checks["lock_subsystem"] = "timeout"
        logger.error(
            "health_check_lock_failed",
            error=f"timeout after {_HEALTH_DEP_TIMEOUT_SECONDS}s",
        )
    except Exception as e:
        checks["lock_subsystem"] = "error"
        logger.error("health_check_lock_failed", error=str(e))

    return checks


def register_routes(app: FastAPI) -> None:
    """Register all API route groups on the app."""

    # =========================================================================
    # #239: separación liveness / readiness
    #
    #   /health       → liveness (lightweight, no I/O)         ← nuevo (AC #239)
    #   /health/live  → liveness (alias retrocompat, ALB TG)
    #   /health/ready → readiness (deep check, cached 5s, deps con timeout 1s)
    #
    # Antes (pre-#239) /health hacía el deep check sin cap por dep → bajo carga
    # 160 VUs Phase E v3 marcó p95 = 903 ms, contra el SLO p95 < 300 ms que
    # exige #239. La nueva separación hace que /health responda en O(ms).
    # =========================================================================

    async def _liveness_response():
        """Lightweight liveness probe shared by /health and /health/live."""
        return {"status": "alive"}

    @app.get("/health", tags=["system"])
    async def health_liveness():
        """Liveness probe (#239). Returns 200 si el proceso responde. Sin deps."""
        return await _liveness_response()

    @app.get("/health/live", tags=["system"])
    async def health_live():
        """Alias retrocompat de /health. ALB target group apunta aquí."""
        return await _liveness_response()

    # --- Readiness probe (deep, cached) ---
    @app.get("/health/ready", tags=["system"])
    async def health_ready():
        """
        Deep readiness probe: DB + Redis + StrategyRunner + Broker.
        Resultado cacheado 5 s y compartido entre llamadas concurrentes para
        que un burst de probes no dispare un Alpaca round-trip por request.
        Cada dep está acotada por `_HEALTH_DEP_TIMEOUT_SECONDS` (1 s).
        Devuelve 200 si los críticos (DB + StrategyRunner) están sanos, 503 si no.
        """
        import asyncio as _asyncio
        import time as _time

        from fastapi.responses import JSONResponse

        if _HEALTH_CACHE["lock"] is None:
            _HEALTH_CACHE["lock"] = _asyncio.Lock()

        now = _time.monotonic()
        cached = _HEALTH_CACHE["checks"]
        if cached is not None and (now - _HEALTH_CACHE["ts"]) < _HEALTH_TTL_SECONDS:
            checks = cached  # type: ignore[assignment]
        else:
            async with _HEALTH_CACHE["lock"]:  # type: ignore[arg-type]
                now = _time.monotonic()
                cached = _HEALTH_CACHE["checks"]
                if cached is not None and (now - _HEALTH_CACHE["ts"]) < _HEALTH_TTL_SECONDS:
                    checks = cached  # type: ignore[assignment]
                else:
                    checks = await _compute_health_checks()
                    _HEALTH_CACHE["checks"] = checks
                    _HEALTH_CACHE["ts"] = _time.monotonic()

        # Critical checks: database + strategy must be healthy
        # Optional checks (redis, broker) can fail without affecting the HTTP status
        critical_ok = checks["database"] not in ("error", "stopped", "timeout") and checks[
            "strategy_runner"
        ] not in ("error", "stopped", "timeout")
        all_ok = all(v not in ("error", "stopped", "timeout") for v in checks.values())

        _s = get_settings()
        body = {
            "status": "healthy" if all_ok else "degraded",
            "timestamp": datetime.now(UTC).isoformat(),
            "version": "0.1.0",
            # ``paper_trading`` is the aggregate (OR across brokers) kept for
            # backwards compatibility. ``alpaca_paper`` is the per-broker flag
            # consumed by switch_to_live.sh verification (#435).
            # ``trading_mode`` is the unambiguous human-facing mode for the
            # *equities* broker (Alpaca): it can read "LIVE" while the
            # conservative aggregate ``paper_trading`` is still True because
            # ``coinbase_sandbox`` defaults True even when crypto is not
            # deployed. Read ``alpaca_paper``/``trading_mode`` to answer
            # "is real money at risk on stocks?" (D-14).
            "paper_trading": _s.is_paper_trading,
            "alpaca_paper": _s.alpaca_paper,
            "trading_mode": "PAPER" if _s.alpaca_paper else "LIVE",
            "checks": checks,
        }

        # Return 200 if critical services are healthy, 503 only if critical services fail
        return JSONResponse(content=body, status_code=200 if critical_ok else 503)

    # --- Workload heartbeat probe (#350) ---
    # The /health and /health/ready endpoints fundamentally cannot detect the
    # "vegetative scheduler" failure mode that bit us in #206: APScheduler
    # appears healthy (._running is True, jobs are registered, next_run_time
    # is set) but the event loop has stopped polling its job store, so jobs
    # never actually fire. /health/workload combines APScheduler's claimed
    # state with the *observed* last-fire timestamps maintained by
    # StrategyRunner to surface that case.
    #
    # 503 if:
    #   - strategy_runner is not running, OR
    #   - scheduler has zero jobs, OR
    #   - ANY active job has next_run_time more than (misfire_grace + 60s)
    #     in the past (= scheduler should have fired and didn't).
    # 200 otherwise (with per-job detail in the payload).
    @app.get("/health/workload", tags=["system"])
    async def health_workload():
        """
        Deep workload probe (#350).

        Does NOT replace /health/ready — it adds a layer that specifically
        targets the "scheduler running but loop dead" failure mode.
        Read-only; no I/O outside in-process state and APScheduler metadata.
        """
        from fastapi.responses import JSONResponse

        now = datetime.now(UTC)
        # Grace = 60s of misfire grace + 60s slop. Tight enough to catch a
        # truly stuck scheduler within ~2 min of the next missed fire, loose
        # enough not to flap during a startup/restart.
        grace = timedelta(seconds=120)

        is_running = bool(strategy_runner._running)
        last_run_at = strategy_runner.last_run_at
        per_job_last = strategy_runner.last_run_at_per_job

        jobs_payload: list[dict] = []
        stale_jobs: list[str] = []
        try:
            jobs = strategy_runner._scheduler.get_jobs()
        except Exception as e:  # noqa: BLE001 - probe must never raise
            logger.error("health_workload_get_jobs_failed", error=str(e))
            jobs = []

        for job in jobs:
            next_run = job.next_run_time
            last_observed = per_job_last.get(job.id)
            overdue_by_s: float | None = None
            is_stale = False
            if next_run is not None and next_run < now - grace:
                overdue_by_s = (now - next_run).total_seconds()
                is_stale = True
                stale_jobs.append(job.id)
            jobs_payload.append(
                {
                    "id": job.id,
                    "name": job.name,
                    "next_run": next_run.isoformat() if next_run else None,
                    "last_observed_run": (last_observed.isoformat() if last_observed else None),
                    "overdue_by_s": overdue_by_s,
                    "is_stale": is_stale,
                }
            )

        healthy = is_running and len(jobs) > 0 and not stale_jobs
        body = {
            "status": "healthy" if healthy else "degraded",
            "timestamp": now.isoformat(),
            "scheduler_running": is_running,
            "job_count": len(jobs),
            "last_run_at": last_run_at.isoformat() if last_run_at else None,
            "stale_jobs": stale_jobs,
            "jobs": jobs_payload,
        }

        if not healthy:
            logger.warning(
                "health_workload_degraded",
                scheduler_running=is_running,
                job_count=len(jobs),
                stale_jobs=stale_jobs,
            )
        return JSONResponse(content=body, status_code=200 if healthy else 503)

    # --- Account ---
    @app.get("/api/v1/account", tags=["account"])
    async def get_account():
        """Get account equity, buying power, and cash (unified Alpaca account)."""
        try:
            account = await alpaca_broker.get_account()
            return {
                "account": account,
                "provider": "alpaca",
                "crypto_enabled": True,
            }
        except Exception as e:
            logger.error("get_account_failed", error=str(e))
            raise HTTPException(
                status_code=503, detail="Failed to fetch account from broker"
            ) from e

    # --- Positions ---
    @app.get("/api/v1/positions", tags=["positions"])
    async def get_positions():
        """Get all open positions (stocks + crypto from unified Alpaca account)."""
        positions = []
        try:
            all_positions = await alpaca_broker.get_positions()
            for p in all_positions:
                # Tag as stock or crypto based on symbol format
                p["broker"] = "alpaca"
                p["asset_type"] = "crypto" if "/" in p.get("symbol", "") else "stock"
                for key, val in p.items():
                    if isinstance(val, Decimal):
                        p[key] = str(val)
            positions.extend(all_positions)
        except Exception as e:
            logger.error("fetch_positions_failed", broker="alpaca", error=str(e))

        return {"positions": positions, "count": len(positions)}

    @app.get("/api/v1/positions/pnl", tags=["positions"])
    async def get_portfolio_pnl():
        """Get portfolio P&L: unrealized, realized, and total across all positions."""
        return await position_manager.get_portfolio_pnl()

    @app.get("/api/v1/positions/local", tags=["positions"])
    async def get_local_positions():
        """Get all locally tracked open positions (from our DB, not broker)."""
        positions = await position_manager.get_all_open_positions()
        return {"positions": positions, "count": len(positions)}

    @app.get("/api/v1/positions/closed", tags=["positions"])
    async def get_closed_positions(
        limit: int = Query(50, ge=1, le=200),
        offset: int = Query(0, ge=0),
    ):
        """Get closed positions with realized P&L."""
        positions = await position_manager.get_closed_positions(limit=limit, offset=offset)
        return {"positions": positions, "count": len(positions)}

    @app.post("/api/v1/positions/sync", tags=["positions"])
    async def sync_positions():
        """Sync local positions with broker-reported positions."""
        try:
            broker_positions = await alpaca_broker.get_positions()
            changes = await position_manager.sync_with_broker(broker_positions)
            return {"status": "synced", "changes": changes}
        except Exception as e:
            logger.error("sync_positions_failed", error=str(e))
            raise HTTPException(status_code=500, detail="Failed to sync positions") from e

    # --- Strategies ---
    @app.get("/api/v1/strategies", tags=["strategies"])
    async def list_strategies():
        """List all available trading strategies and their default parameters."""
        strategies = []
        for name, cls in STRATEGY_REGISTRY.items():
            instance = cls()
            strategies.append(
                {
                    "name": name,
                    "class": cls.__name__,
                    "default_parameters": instance.default_parameters,
                    "description": cls.__doc__.strip().split("\n")[0] if cls.__doc__ else "",
                }
            )
        return {"strategies": strategies}

    # --- Risk Status ---
    @app.get("/api/v1/risk/status", tags=["risk"])
    async def get_risk_status():
        """Get current risk manager state including circuit breaker status."""
        return risk_manager.status

    @app.post("/api/v1/risk/reset", tags=["risk"])
    async def reset_risk():
        """Manually reset daily risk counters. USE WITH CAUTION."""
        risk_manager.reset_daily()
        return {"status": "reset", "message": "Daily risk counters have been reset"}

    @app.post("/api/v1/trading/halt", tags=["risk"])
    async def trading_halt(payload: dict | None = None):
        """Emergency stop — block all new signals immediately.

        PRELIVE-P0-2 (#322). Operator kill switch. While halted, every
        new signal is rejected by the risk manager. Open positions are
        NOT cancelled; run ``scripts/rollback_to_paper.sh`` separately
        to flatten.

        Body: ``{"reason": "<short text>"}`` (optional but recommended
        for the audit trail).
        """
        reason = (payload or {}).get("reason", "manual_halt")
        flipped = risk_manager.halt(str(reason))
        try:
            await notification_service.notify(
                f"<b>TRADING HALTED</b>\nReason: {reason}\n"
                f"All new signals will be rejected until /trading/resume.",
                priority="critical",
            )
        except Exception as e:
            logger.warning("halt_notification_failed", error=str(e))
        return {
            "status": "halted",
            "flipped": flipped,
            "reason": reason,
            "circuit_breaker_active": True,
        }

    @app.post("/api/v1/trading/resume", tags=["risk"])
    async def trading_resume():
        """Clear the operator-set halt and resume trading.

        PRELIVE-P0-2 (#322). Does NOT clear daily PnL / drawdown
        counters — if the breaker tripped because of a real loss
        limit, the next signal will immediately re-arm it. Run
        ``/risk/reset`` for a full reset.
        """
        flipped = risk_manager.resume()
        try:
            await notification_service.notify(
                "<b>TRADING RESUMED</b>\nNew signals will be evaluated normally.",
                priority="warning",
            )
        except Exception as e:
            logger.warning("resume_notification_failed", error=str(e))
        return {
            "status": "resumed",
            "flipped": flipped,
            "circuit_breaker_active": risk_manager.status["circuit_breaker_active"],
        }

    @app.get("/api/v1/risk/sectors", tags=["risk"])
    async def get_sector_exposure():
        """Get current sector exposure from open positions."""
        from src.risk.risk_manager import SYMBOL_SECTOR

        positions = []
        try:
            positions = await alpaca_broker.get_positions()
        except Exception as e:
            logger.warning("sector_positions_fetch_failed", error=str(e))

        sector_counts: dict[str, list[str]] = {}
        for p in positions:
            sym = p["symbol"]
            sector = SYMBOL_SECTOR.get(sym, "unknown")
            sector_counts.setdefault(sector, []).append(sym)

        settings = get_settings()
        return {
            "max_per_sector": settings.risk_max_sector_exposure,
            "sectors": {
                sector: {"symbols": syms, "count": len(syms)}
                for sector, syms in sorted(sector_counts.items())
            },
            "total_positions": len(positions),
        }

    # --- Strategy Runner ---
    @app.get("/api/v1/strategies/runner/status", tags=["strategies"])
    async def get_runner_status():
        """Get strategy runner status and scheduled jobs."""
        return {
            "running": strategy_runner.is_running,
            "jobs": strategy_runner.scheduled_jobs,
        }

    @app.get("/api/v1/exit-manager/status", tags=["execution"])
    async def get_exit_manager_status():
        """Get exit manager status, tracked positions, and high-water marks."""
        return exit_manager.status

    @app.post("/api/v1/exit-manager/reconcile", tags=["execution"])
    async def reconcile_exit_manager():
        """
        Re-seed exit manager position entry times from order history.

        Useful after a container restart to restore the perceived age of
        each open position so the time-based exit rule keeps working.
        Returns the number of symbols whose entry time was backfilled.
        """
        seeded = await _reconcile_exit_manager_state()
        return {
            "seeded": seeded,
            "tracked_positions": exit_manager.status["tracked_positions"],
        }

    @app.post("/api/v1/admin/reconcile-exits", tags=["admin"])
    async def reconcile_protective_exits(dry_run: bool = False):
        """
        RECON-2: ensure every long position has an open SELL order at
        the broker. For any long without one, submit a STOP-sell GTC
        at -stop_pct of current price. Idempotent.

        Pass ``?dry_run=true`` to inspect what would be created
        without submitting orders.
        """
        rec = ExitReconciler(broker=alpaca_broker, dry_run=dry_run)
        report = await rec.reconcile()
        return report.as_dict()

    @app.post("/api/v1/strategies/runner/execute", tags=["strategies"])
    @limiter.limit("5/minute")
    async def execute_strategies(request: Request, strategy_name: str | None = None):
        """Manually trigger strategy execution. Optional: filter by name."""
        results = await strategy_runner.run_once(strategy_name)
        return {"status": "executed", "results": results}

    # --- Orders ---
    # Allowed symbols: union of all symbols in config + common ETFs.
    # SEC-07: Rejects orders for unknown symbols before hitting the broker.
    allowed_symbols: set[str] = set()
    for _strat in strategy_runner._strategies:
        for _sym in _strat.get("symbols", []):
            allowed_symbols.add(_sym)
    # Fallback if strategies haven't loaded yet
    if not allowed_symbols:
        allowed_symbols = {
            "AAPL",
            "MSFT",
            "GOOGL",
            "AMZN",
            "META",
            "NVDA",
            "TSLA",
            "SPY",
            "JPM",
            "XOM",
            "BTC/USD",
            "ETH/USD",
            "SOL/USD",
        }

    class ManualOrderRequest(PydanticBaseModel):
        symbol: str
        side: str  # "buy" or "sell"
        quantity: float = PydanticField(gt=0, le=10000)
        order_type: str = "market"  # market, limit, stop
        limit_price: float | None = PydanticField(default=None, gt=0)
        stop_price: float | None = PydanticField(default=None, gt=0)
        time_in_force: str = "day"
        asset_class: str = "stock"

        @field_validator("side")
        @classmethod
        def validate_side(cls, v: str) -> str:
            if v.lower() not in ("buy", "sell"):
                raise ValueError("side must be 'buy' or 'sell'")
            return v.lower()

        @field_validator("order_type")
        @classmethod
        def validate_order_type(cls, v: str) -> str:
            if v.lower() not in ("market", "limit", "stop", "stop_limit"):
                raise ValueError("order_type must be 'market', 'limit', 'stop', or 'stop_limit'")
            return v.lower()

        @field_validator("asset_class")
        @classmethod
        def validate_asset_class(cls, v: str) -> str:
            if v.lower() not in ("stock", "crypto"):
                raise ValueError("asset_class must be 'stock' or 'crypto'")
            return v.lower()

        @field_validator("time_in_force")
        @classmethod
        def validate_tif(cls, v: str) -> str:
            if v.lower() not in ("day", "gtc", "ioc", "fok"):
                raise ValueError("time_in_force must be 'day', 'gtc', 'ioc', or 'fok'")
            return v.lower()

    @app.post("/api/v1/orders", tags=["orders"])
    @limiter.limit("10/minute")
    async def create_order(request: Request, req: ManualOrderRequest):
        """Create a manual order (not from a strategy signal)."""
        # SEC-07: Reject unknown symbols before hitting the broker
        if req.symbol not in allowed_symbols:
            raise HTTPException(
                status_code=422,
                detail=f"Symbol '{req.symbol}' not in allowed list. "
                f"Allowed: {sorted(allowed_symbols)}",
            )

        from src.common.models import (
            AssetClass,
            OrderRequest,
            OrderSide,
            OrderType,
            TimeInForce,
        )

        # #428: per-symbol submit lock — serialises this manual path
        # with strategy runner + /inject so two concurrent submits for
        # the same symbol cannot both reach the broker.
        async with signal_submit_lock(req.symbol) as got_lock:
            if not got_lock:
                raise HTTPException(
                    status_code=409,
                    detail=f"Concurrent submit in progress for {req.symbol}; retry shortly",
                )

            order_request = OrderRequest(
                symbol=req.symbol,
                asset_class=AssetClass(req.asset_class),
                side=OrderSide(req.side),
                order_type=OrderType(req.order_type),
                quantity=Decimal(str(req.quantity)),
                limit_price=Decimal(str(req.limit_price)) if req.limit_price else None,
                stop_price=Decimal(str(req.stop_price)) if req.stop_price else None,
                time_in_force=TimeInForce(req.time_in_force),
                metadata={"source": "manual_api"},
            )

            # Create in OMS
            order_id = await order_manager.create_order(order_request)

            # Submit to broker
            try:
                broker = alpaca_broker if req.asset_class == "stock" else crypto_broker
                response = await broker.submit_order(order_request)
                await order_manager.mark_submitted(order_id, response["broker_order_id"])
                return {
                    "order_id": str(order_id),
                    "broker_order_id": response["broker_order_id"],
                    "status": "submitted",
                }
            except Exception as e:
                await order_manager.mark_rejected(order_id, str(e))
                logger.error("create_order_failed", order_id=str(order_id), error=str(e))
                raise HTTPException(status_code=400, detail="Order submission failed") from e

    @app.get("/api/v1/orders", tags=["orders"])
    async def list_orders(
        symbol: str | None = Query(None),
        status: str | None = Query(None),
        side: str | None = Query(None),
        limit: int = Query(50, ge=1, le=200),
        offset: int = Query(0, ge=0),
    ):
        """List orders with optional filters. Most recent first."""
        orders = await order_manager.list_orders(
            symbol=symbol, status=status, side=side, limit=limit, offset=offset
        )
        return {"orders": orders, "count": len(orders)}

    @app.get("/api/v1/orders/active", tags=["orders"])
    async def get_active_orders():
        """Get all orders that are still in-flight (not terminal)."""
        orders = await order_manager.get_active_orders()
        return {"orders": orders, "count": len(orders)}

    @app.post("/api/v1/orders/reconcile", tags=["orders"])
    async def reconcile_orders():
        """Reconcile all active orders against broker (fixes stuck/orphan orders)."""
        before = await order_manager.get_active_orders()
        await _reconcile_active_orders()
        after = await order_manager.get_active_orders()
        return {
            "status": "reconciled",
            "active_before": len(before),
            "active_after": len(after),
            "fixed": len(before) - len(after),
        }

    @app.get("/api/v1/orders/{order_id}", tags=["orders"])
    async def get_order(order_id: UUID):
        """Get a single order by ID."""
        order = await order_manager.get_order(order_id)
        if order is None:
            raise HTTPException(status_code=404, detail="Order not found")
        return order

    @app.delete("/api/v1/orders/{order_id}", tags=["orders"])
    async def cancel_order(order_id: UUID, reason: str = Query("User requested via API")):
        """Cancel an active order. Returns 400 if already in terminal state."""
        try:
            # Cancel in OMS
            cancelled = await order_manager.cancel_order(order_id, reason=reason)
            if not cancelled:
                raise HTTPException(
                    status_code=400,
                    detail="Order is already in a terminal state",
                )

            # Attempt broker cancellation
            order = await order_manager.get_order(order_id)
            if order and order.get("broker_order_id"):
                try:
                    broker = alpaca_broker if order["asset_class"] == "stock" else crypto_broker
                    await broker.cancel_order(order["broker_order_id"])
                except Exception as e:
                    logger.warning(
                        "broker_cancel_failed",
                        order_id=str(order_id),
                        error=str(e),
                    )

            return {"order_id": str(order_id), "status": "cancelled", "reason": reason}

        except OrderNotFoundError as e:
            raise HTTPException(status_code=404, detail="Order not found") from e

    # --- Trade History (Audit Trail) ---
    @app.get("/api/v1/trades/history", tags=["audit"])
    async def get_trade_history(
        order_id: UUID | None = None,
        event_type: str | None = None,
        limit: int = Query(50, ge=1, le=500),
        offset: int = Query(0, ge=0),
    ):
        """
        Query the audit trail of trade events.
        Supports pagination and filtering by order_id or event_type.
        """
        trades = await audit_service.get_trade_history(
            order_id=order_id,
            event_type=event_type,
            limit=limit,
            offset=offset,
        )
        total = await audit_service.get_trade_history_count(
            order_id=order_id,
            event_type=event_type,
        )
        return {"trades": trades, "total": total, "limit": limit, "offset": offset}

    # --- Signal History ---
    @app.get("/api/v1/signals/history", tags=["audit"])
    async def get_signal_history(
        symbol: str | None = None,
        strategy_id: UUID | None = None,
        action: str | None = None,
        was_executed: bool | None = None,
        limit: int = Query(50, ge=1, le=500),
        offset: int = Query(0, ge=0),
    ):
        """
        Query signal history with filters.
        Filter by symbol, strategy, action (buy/sell), or execution status.
        """
        signals = await audit_service.get_signal_history(
            symbol=symbol,
            strategy_id=strategy_id,
            action=action,
            was_executed=was_executed,
            limit=limit,
            offset=offset,
        )
        total = await audit_service.get_signal_history_count(
            symbol=symbol,
            strategy_id=strategy_id,
            action=action,
            was_executed=was_executed,
        )
        return {"signals": signals, "total": total, "limit": limit, "offset": offset}

    # --- Synthetic Signal Injection (paper-only) ---
    class InjectSignalRequest(PydanticBaseModel):
        symbol: str
        action: str  # "buy" or "sell"
        asset_class: str = "stock"  # "stock" or "crypto"
        confidence: float = PydanticField(default=1.0, ge=0.5, le=1.0)
        suggested_price: float | None = PydanticField(default=None, gt=0)
        stop_loss: float | None = PydanticField(default=None, gt=0)
        take_profit: float | None = PydanticField(default=None, gt=0)

        @field_validator("action")
        @classmethod
        def _v_action(cls, v: str) -> str:
            if v.lower() not in ("buy", "sell"):
                raise ValueError("action must be 'buy' or 'sell'")
            return v.lower()

        @field_validator("asset_class")
        @classmethod
        def _v_asset_class(cls, v: str) -> str:
            if v.lower() not in ("stock", "crypto"):
                raise ValueError("asset_class must be 'stock' or 'crypto'")
            return v.lower()

    async def _update_signal_db(signal_id: UUID, **fields) -> None:
        """Update SignalModel fields by id (used by inject endpoint)."""
        from sqlalchemy import select

        from src.common.database import SignalModel, async_session_factory

        async with async_session_factory() as session:
            result = await session.execute(select(SignalModel).where(SignalModel.id == signal_id))
            db_sig = result.scalar_one_or_none()
            if db_sig is None:
                return
            for k, v in fields.items():
                setattr(db_sig, k, v)
            await session.commit()

    @app.post("/api/v1/signals/inject", tags=["signals"])
    @limiter.limit("5/minute")
    async def inject_signal(request: Request, req: InjectSignalRequest):
        """
        Inject a synthetic signal through the full pipeline (risk -> order -> broker).

        Paper-trading only: returns 403 in LIVE mode. Used for end-to-end
        validation when no strategy has produced a real signal yet.
        """
        if not get_settings().is_paper_trading:
            raise HTTPException(
                status_code=403,
                detail="Signal injection disabled in LIVE mode",
            )

        # SEC-07: enforce symbol whitelist
        if req.symbol not in allowed_symbols:
            raise HTTPException(
                status_code=422,
                detail=f"Symbol '{req.symbol}' not in allowed list. "
                f"Allowed: {sorted(allowed_symbols)}",
            )

        from src.common.database import SignalModel, async_session_factory
        from src.common.models import AssetClass, Signal, SignalAction

        asset_cls = AssetClass(req.asset_class)
        signal = Signal(
            strategy_name="manual_inject",
            symbol=req.symbol,
            asset_class=asset_cls,
            action=SignalAction(req.action),
            confidence=req.confidence,
            suggested_price=Decimal(str(req.suggested_price)) if req.suggested_price else None,
            stop_loss=Decimal(str(req.stop_loss)) if req.stop_loss else None,
            take_profit=Decimal(str(req.take_profit)) if req.take_profit else None,
            metadata={"source": "manual_inject"},
        )

        # Persist signal first (audit trail) — happens regardless of approval
        async with async_session_factory() as session:
            session.add(
                SignalModel(
                    id=signal.id,
                    strategy_id=None,
                    symbol=signal.symbol,
                    asset_class=signal.asset_class.value,
                    action=signal.action.value,
                    confidence=signal.confidence,
                    suggested_price=signal.suggested_price,
                    stop_loss=signal.stop_loss,
                    take_profit=signal.take_profit,
                    metadata_json=signal.metadata,
                )
            )
            await session.commit()

        # #428: per-symbol submit lock — serialises this inject path with
        # the strategy runner and the manual /api/v1/orders endpoint.
        async with signal_submit_lock(req.symbol) as got_lock:
            if not got_lock:
                await _update_signal_db(signal.id, rejection_reason="concurrent_submit_locked")
                raise HTTPException(
                    status_code=409,
                    detail=f"Concurrent submit in progress for {req.symbol}; retry shortly",
                )

            broker = alpaca_broker if req.asset_class == "stock" else crypto_broker

            # Account state
            try:
                account = await broker.get_account()
                equity = Decimal(str(account["equity"]))
            except Exception as e:
                await _update_signal_db(signal.id, rejection_reason=f"broker: {e}"[:200])
                raise HTTPException(status_code=503, detail="Broker unavailable") from e

            # Resolve current price (suggested -> position -> cached -> reject)
            current_price = signal.suggested_price
            if not current_price:
                try:
                    pos = await broker.get_position(req.symbol)
                except Exception:
                    pos = None
                if pos and pos.get("current_price"):
                    current_price = Decimal(str(pos["current_price"]))
            if not current_price:
                cached = market_data_service.get_cached_price(req.symbol)
                if cached:
                    current_price = Decimal(str(cached))
            if not current_price or current_price <= 0:
                await _update_signal_db(signal.id, rejection_reason="no_current_price")
                raise HTTPException(
                    status_code=422,
                    detail=f"Cannot resolve current price for {req.symbol}; "
                    "pass 'suggested_price' explicitly",
                )

            # Open positions for risk validation
            try:
                broker_positions = await broker.get_positions()
            except Exception:
                broker_positions = []

            approved, order_request, reason = await risk_manager.validate_signal(
                signal=signal,
                account_equity=equity,
                current_price=current_price,
                open_positions=broker_positions,
            )

            if not approved or order_request is None:
                await _update_signal_db(signal.id, rejection_reason=(reason or "unknown")[:200])
                return {
                    "signal_id": str(signal.id),
                    "approved": False,
                    "stage": "risk",
                    "rejection_reason": reason,
                    "current_price": str(current_price),
                }

            # Tag order with inject metadata for audit
            order_request.metadata = {
                **(order_request.metadata or {}),
                "source": "manual_inject",
            }

            order_id = await order_manager.create_order(order_request)

            try:
                response = await broker.submit_order(order_request)
                await order_manager.mark_submitted(order_id, response["broker_order_id"])
                await _update_signal_db(signal.id, was_executed=True)
                return {
                    "signal_id": str(signal.id),
                    "approved": True,
                    "stage": "submitted",
                    "order_id": str(order_id),
                    "broker_order_id": response["broker_order_id"],
                    "quantity": str(order_request.quantity),
                    "current_price": str(current_price),
                }
            except Exception as e:
                await order_manager.mark_rejected(order_id, str(e))
                await _update_signal_db(signal.id, rejection_reason=f"broker: {e}"[:200])
                logger.error(
                    "inject_signal_submit_failed",
                    signal_id=str(signal.id),
                    order_id=str(order_id),
                    error=str(e),
                )
                raise HTTPException(status_code=400, detail="Order submission failed") from e

    # --- Notifications ---
    @app.post("/api/v1/notifications/daily-summary", tags=["notifications"])
    async def send_daily_summary():
        """Manually trigger a daily summary notification with positions and P&L."""
        # Sync with broker first so current_price / unrealized_pnl are fresh
        broker_positions = await alpaca_broker.get_positions()
        await position_manager.sync_with_broker(broker_positions)
        positions = await position_manager.get_all_open_positions()
        portfolio_pnl = await position_manager.get_portfolio_pnl()
        await notification_service.send_daily_summary(positions, portfolio_pnl)
        return {"status": "sent", "positions_count": len(positions)}

    # --- Market Data ---
    @app.get("/api/v1/market-data/status", tags=["market-data"])
    async def get_market_data_status():
        """Check how much historical data exists per symbol in the database."""
        symbols = _get_strategy_symbols()
        status = {}
        for symbol in symbols:
            try:
                count = await market_data_service.get_bar_count(symbol)
                cached = market_data_service.get_cached_price(symbol)
                status[symbol] = {
                    "bars_in_db": count,
                    "cached_price": cached,
                }
            except Exception as e:
                logger.error("market_data_status_failed", symbol=symbol, error=str(e))
                status[symbol] = {"error": "failed to query"}
        return {
            "symbols": status,
            "total_symbols": len(symbols),
            "redis_connected": market_data_service._redis is not None,
        }

    @app.post("/api/v1/market-data/fetch", tags=["market-data"])
    async def fetch_historical_data(
        symbol: str = Query(..., description="Ticker symbol (e.g., AAPL)"),
        days: int = Query(400, ge=1, le=1000, description="Days of history to fetch"),
        timeframe: str = Query("1Day", description="Bar size: 1Min, 5Min, 1Hour, 1Day"),
    ):
        """Manually trigger a historical data fetch for a symbol."""
        from datetime import timedelta

        try:
            count = await market_data_service.fetch_and_store_historical(
                symbol=symbol,
                start=datetime.now(UTC) - timedelta(days=days),
                timeframe=timeframe,
            )
            return {"symbol": symbol, "bars_stored": count, "timeframe": timeframe}
        except Exception as e:
            logger.error("fetch_historical_failed", symbol=symbol, error=str(e))
            raise HTTPException(status_code=500, detail="Failed to fetch historical data") from e

    # --- System ---
    @app.get("/api/v1/system/config", tags=["system"])
    async def get_system_config():
        """Get non-sensitive system configuration for the dashboard."""
        import os as _os

        settings = get_settings()
        return {
            "environment": settings.app_env.value,
            "paper_trading": settings.is_paper_trading,
            "alpaca_paper": settings.alpaca_paper,  # per-broker, see #435
            # equities mode, unambiguous (D-14) — read this, not paper_trading
            "trading_mode": "PAPER" if settings.alpaca_paper else "LIVE",
            "alpaca_configured": bool(settings.alpaca_api_key),
            "crypto_provider": "alpaca",  # Unified broker for stocks + crypto
            "risk_limits": {
                "max_position_pct": settings.risk_max_position_pct,
                "max_daily_loss_pct": settings.risk_max_daily_loss_pct,
                "max_drawdown_pct": settings.risk_max_drawdown_pct,
                "max_open_positions": settings.risk_max_open_positions,
            },
            # Surface runtime env vars the dashboard / E2E validator inspects.
            # NUMBA_CACHE_DIR must be writable for pandas_ta to start (SEC-16
            # readonly root filesystem). Exposing it here closes the warning
            # "numba_cache_dir=NOT SET" emitted by scripts/validate_e2e.py
            # even when the var is correctly set in the ECS task definition.
            "runtime": {
                "numba_cache_dir": _os.environ.get("NUMBA_CACHE_DIR"),
            },
        }

    # --- Paper Trading Dashboard ---
    @app.get("/api/v1/trading/summary", tags=["trading"])
    async def get_trading_summary():
        """
        Paper trading dashboard: accumulated trades, P&L, win rate, and stats.
        This is the main endpoint for monitoring Fase 4 paper trading.
        """
        from sqlalchemy import case, func, select

        from src.common.database import (
            OrderModel,
            SignalModel,
            StrategyModel,
            async_session_factory,
        )

        summary: dict = {
            "portfolio": {},
            "signals": {},
            "orders": {},
            "strategies": [],
            "recent_signals": [],
            "recent_orders": [],
        }

        # Portfolio from broker
        try:
            account = await alpaca_broker.get_account()
            positions = await alpaca_broker.get_positions()
            pnl = await position_manager.get_portfolio_pnl()
            initial_equity = 100000.0
            current_equity = float(account.get("equity", initial_equity))
            summary["portfolio"] = {
                "equity": current_equity,
                "buying_power": float(account.get("buying_power", 0)),
                "total_return_pct": round(
                    (current_equity - initial_equity) / initial_equity * 100, 4
                ),
                "open_positions": len(positions),
                "positions": [
                    {
                        "symbol": p.get("symbol"),
                        "qty": p.get("qty"),
                        "side": p.get("side"),
                        "avg_entry": p.get("avg_entry_price"),
                        "current_price": p.get("current_price"),
                        "unrealized_pnl": p.get("unrealized_pl"),
                        "unrealized_pnl_pct": p.get("unrealized_plpc"),
                    }
                    for p in positions
                ],
                "unrealized_pnl": pnl.get("unrealized_pnl", "0"),
                "realized_pnl": pnl.get("realized_pnl", "0"),
            }
        except Exception as e:
            logger.debug("summary_portfolio_failed", error=str(e))

        # Signal stats
        try:
            async with async_session_factory() as session:
                result = await session.execute(
                    select(
                        func.count(SignalModel.id).label("total"),
                        func.count(case((SignalModel.was_executed.is_(True), 1))).label("executed"),
                        func.count(case((SignalModel.rejection_reason.isnot(None), 1))).label(
                            "rejected"
                        ),
                        func.count(case((SignalModel.action == "buy", 1))).label("buy_signals"),
                        func.count(case((SignalModel.action == "sell", 1))).label("sell_signals"),
                    )
                )
                row = result.one()
                summary["signals"] = {
                    "total": row.total,
                    "executed": row.executed,
                    "rejected": row.rejected,
                    "buy": row.buy_signals,
                    "sell": row.sell_signals,
                    "execution_rate": (
                        round(row.executed / row.total * 100, 1) if row.total > 0 else 0
                    ),
                }

                # Recent signals
                recent = await session.execute(
                    select(SignalModel).order_by(SignalModel.created_at.desc()).limit(10)
                )
                for s in recent.scalars():
                    summary["recent_signals"].append(
                        {
                            "time": s.created_at.isoformat() if s.created_at else None,
                            "symbol": s.symbol,
                            "action": s.action,
                            "confidence": str(s.confidence),
                            "executed": s.was_executed,
                            "rejection": s.rejection_reason,
                        }
                    )
        except Exception as e:
            logger.debug("summary_signals_failed", error=str(e))

        # Order stats
        try:
            async with async_session_factory() as session:
                result = await session.execute(
                    select(
                        func.count(OrderModel.id).label("total"),
                        func.count(case((OrderModel.status == "filled", 1))).label("filled"),
                        func.count(case((OrderModel.status == "submitted", 1))).label("pending"),
                        func.count(
                            case(
                                (
                                    OrderModel.status.in_(["cancelled", "rejected", "expired"]),
                                    1,
                                )
                            )
                        ).label("failed"),
                    )
                )
                row = result.one()
                summary["orders"] = {
                    "total": row.total,
                    "filled": row.filled,
                    "pending": row.pending,
                    "failed": row.failed,
                    "fill_rate": (round(row.filled / row.total * 100, 1) if row.total > 0 else 0),
                }

                # Recent orders
                recent_orders = await session.execute(
                    select(OrderModel).order_by(OrderModel.submitted_at.desc()).limit(10)
                )
                for o in recent_orders.scalars():
                    summary["recent_orders"].append(
                        {
                            "time": (o.submitted_at.isoformat() if o.submitted_at else None),
                            "symbol": o.symbol,
                            "side": o.side,
                            "quantity": str(o.quantity),
                            "status": o.status,
                            "broker_order_id": o.broker_order_id,
                        }
                    )
        except Exception as e:
            logger.debug("summary_orders_failed", error=str(e))

        # Per-strategy breakdown
        try:
            async with async_session_factory() as session:
                strategies = await session.execute(
                    select(StrategyModel).order_by(StrategyModel.name)
                )
                for strat in strategies.scalars():
                    sig_count = await session.execute(
                        select(func.count(SignalModel.id)).where(
                            SignalModel.strategy_id == strat.id
                        )
                    )
                    summary["strategies"].append(
                        {
                            "name": strat.name,
                            "type": strat.strategy_type,
                            "status": strat.status,
                            "signals_total": sig_count.scalar() or 0,
                        }
                    )
        except Exception as e:
            logger.debug("summary_strategies_failed", error=str(e))

        return summary

    @app.get("/api/v1/trading/criteria", tags=["trading"])
    async def get_live_criteria():
        """
        Track Fase 4 → Fase 5 go-live criteria.
        All criteria must be met before transitioning to live trading.

        STRAT-1 (#290) re-calibration (2026-05-21):
        The original ``trades_completed`` target of 50 was sized for the
        Sprint 1 multi-strategy intraday universe (7 symbols, 4 strategies,
        ~50 evaluations/day). After the Sprint 1 OOS verdict consolidated
        the paper-shadow run to 3 daily strategies × 1 symbol each running
        once per weekday (see ``config/strategies/default.yml`` and
        ``docs/worklog/2026-04-25-sprint1-verdict.md``), the effective rate
        is ~0.1 fills/week. Reaching 50 fills would take ~10 years and is
        not a meaningful gate for LIVE-tiny ($100 nominal).

        The new target is ``1 fill end-to-end`` — proof that the full
        path *signal → order → broker → fill → position close → reconcile*
        works at least once in paper-shadow. Confidence in the strategy
        themselves comes from Sprint 1 OOS evidence, not from this counter.
        """
        from sqlalchemy import func, select

        from src.common.database import (
            OrderModel,
            SignalModel,
            async_session_factory,
        )

        criteria = {
            "trades_completed": {"target": 1, "current": 0, "met": False},
            "win_rate_pct": {"target": 50.0, "current": 0.0, "met": False},
            "max_drawdown_pct": {"target": 20.0, "current": 0.0, "met": False},
            "system_stable_days": {"target": 14, "current": 0, "met": False},
            "notifications_working": {"target": True, "current": False, "met": False},
            "risk_rejections": {"target": 5, "current": 0, "met": False},
        }

        try:
            # Trades completed (filled orders)
            async with async_session_factory() as session:
                filled = await session.execute(
                    select(func.count(OrderModel.id)).where(OrderModel.status == "filled")
                )
                trade_count = filled.scalar() or 0
                criteria["trades_completed"]["current"] = trade_count
                criteria["trades_completed"]["met"] = trade_count >= 1

                # Risk rejections count
                rejected = await session.execute(
                    select(func.count(SignalModel.id)).where(
                        SignalModel.rejection_reason.isnot(None)
                    )
                )
                reject_count = rejected.scalar() or 0
                criteria["risk_rejections"]["current"] = reject_count
                criteria["risk_rejections"]["met"] = reject_count >= 5

                # Win rate from closed positions
                from src.common.database import PositionModel

                wins = await session.execute(
                    select(func.count(PositionModel.id)).where(
                        PositionModel.is_open.is_(False),
                        PositionModel.realized_pnl > 0,
                    )
                )
                win_count = wins.scalar() or 0
                total_closed = await session.execute(
                    select(func.count(PositionModel.id)).where(
                        PositionModel.is_open.is_(False),
                    )
                )
                closed_count = total_closed.scalar() or 0
                win_rate = round(win_count / closed_count * 100, 1) if closed_count > 0 else 0.0
                criteria["win_rate_pct"]["current"] = win_rate
                criteria["win_rate_pct"]["met"] = win_rate >= 50.0

                # System uptime: days with at least one strategy run
                from src.common.database import TradeLogModel

                days_active = await session.execute(
                    select(func.count(func.distinct(func.date(TradeLogModel.created_at))))
                )
                active_days = days_active.scalar() or 0
                criteria["system_stable_days"]["current"] = active_days
                criteria["system_stable_days"]["met"] = active_days >= 14

        except Exception as e:
            logger.debug("criteria_query_failed", error=str(e))

        # Portfolio metrics from broker
        try:
            account = await alpaca_broker.get_account()
            equity = float(account.get("equity", 100000))
            initial = 100000.0

            # Simple drawdown calculation
            drawdown_pct = round(max(0, (initial - equity) / initial * 100), 2)
            criteria["max_drawdown_pct"]["current"] = drawdown_pct
            criteria["max_drawdown_pct"]["met"] = drawdown_pct < 20.0

        except Exception as e:
            logger.debug("criteria_portfolio_failed", error=str(e))

        # Notification check (if service configured)
        notif_ok = bool(
            notification_service._settings.telegram_bot_token
            and notification_service._settings.telegram_chat_id
        )
        criteria["notifications_working"]["current"] = notif_ok
        criteria["notifications_working"]["met"] = notif_ok

        all_met = all(c["met"] for c in criteria.values())

        return {
            "ready_for_live": all_met,
            "criteria": criteria,
            "summary": (
                f"{sum(1 for c in criteria.values() if c['met'])}/{len(criteria)} criteria met"
            ),
        }

    @app.get("/api/v1/trading/daily-report", tags=["trading"])
    async def get_daily_report():
        """
        Fase 4 daily monitoring report — consolidates all checks
        the plan requires each trading day:
        - System health
        - Signals generated vs orders executed today
        - Open positions and P&L
        - Win rate, profit factor, and drawdown
        - Risk manager state
        """
        from datetime import UTC, datetime

        from sqlalchemy import func, select

        from src.common.database import (
            OrderModel,
            PositionModel,
            SignalModel,
            async_session_factory,
        )

        today_start = datetime.now(UTC).replace(hour=0, minute=0, second=0)

        report: dict = {
            "date": today_start.strftime("%Y-%m-%d"),
            "system": {},
            "today": {},
            "portfolio": {},
            "performance": {},
            "risk": risk_manager.status,
        }

        try:
            async with async_session_factory() as session:
                # Today's signals
                signals_today = await session.execute(
                    select(func.count(SignalModel.id)).where(SignalModel.created_at >= today_start)
                )
                sig_count = signals_today.scalar() or 0

                # Today's orders
                orders_today = await session.execute(
                    select(func.count(OrderModel.id)).where(OrderModel.created_at >= today_start)
                )
                ord_count = orders_today.scalar() or 0

                # Today's fills
                fills_today = await session.execute(
                    select(func.count(OrderModel.id)).where(
                        OrderModel.created_at >= today_start,
                        OrderModel.status == "filled",
                    )
                )
                fill_count = fills_today.scalar() or 0

                # Today's rejections
                rejections_today = await session.execute(
                    select(func.count(SignalModel.id)).where(
                        SignalModel.created_at >= today_start,
                        SignalModel.rejection_reason.isnot(None),
                    )
                )
                rej_count = rejections_today.scalar() or 0

                report["today"] = {
                    "signals_generated": sig_count,
                    "orders_submitted": ord_count,
                    "orders_filled": fill_count,
                    "signals_rejected": rej_count,
                    "conversion_rate": (
                        round(fill_count / sig_count * 100, 1) if sig_count > 0 else 0
                    ),
                }

                # All-time performance: win rate + profit factor
                # Wins = closed positions with positive realized P&L
                wins = await session.execute(
                    select(func.count(PositionModel.id)).where(
                        PositionModel.is_open.is_(False),
                        PositionModel.realized_pnl > 0,
                    )
                )
                win_count = wins.scalar() or 0

                losses = await session.execute(
                    select(func.count(PositionModel.id)).where(
                        PositionModel.is_open.is_(False),
                        PositionModel.realized_pnl <= 0,
                    )
                )
                loss_count = losses.scalar() or 0

                total_closed = win_count + loss_count
                win_rate = round(win_count / total_closed * 100, 1) if total_closed > 0 else 0

                # Gross profit / gross loss for profit factor
                gross_profit = await session.execute(
                    select(func.coalesce(func.sum(PositionModel.realized_pnl), 0)).where(
                        PositionModel.is_open.is_(False),
                        PositionModel.realized_pnl > 0,
                    )
                )
                gp = float(gross_profit.scalar() or 0)

                gross_loss = await session.execute(
                    select(func.coalesce(func.sum(func.abs(PositionModel.realized_pnl)), 0)).where(
                        PositionModel.is_open.is_(False),
                        PositionModel.realized_pnl < 0,
                    )
                )
                gl = float(gross_loss.scalar() or 0)

                profit_factor = round(gp / gl, 2) if gl > 0 else None

                report["performance"] = {
                    "total_closed_trades": total_closed,
                    "wins": win_count,
                    "losses": loss_count,
                    "win_rate_pct": win_rate,
                    "gross_profit": round(gp, 2),
                    "gross_loss": round(gl, 2),
                    "profit_factor": profit_factor,
                }

        except Exception as e:
            logger.debug("daily_report_query_failed", error=str(e))

        # Portfolio from broker
        try:
            account = await alpaca_broker.get_account()
            positions = await alpaca_broker.get_positions()
            report["portfolio"] = {
                "equity": str(account.get("equity", 0)),
                "buying_power": str(account.get("buying_power", 0)),
                "cash": str(account.get("cash", 0)),
                "open_positions": len(positions),
                "positions": [
                    {
                        "symbol": p.get("symbol"),
                        "quantity": str(p.get("quantity", 0)),
                        "unrealized_pnl": str(p.get("unrealized_pnl", 0)),
                    }
                    for p in positions
                ],
            }
        except Exception as e:
            logger.debug("daily_report_portfolio_failed", error=str(e))

        # System health
        report["system"] = {
            "runner_active": strategy_runner._scheduler.running
            if hasattr(strategy_runner, "_scheduler")
            else False,
            "circuit_breaker": risk_manager._circuit_breaker_active,
            "strategies_loaded": len(strategy_runner._strategies),
        }

        return report

    # --- Backtesting ---
    @app.get("/api/v1/backtesting/strategies", tags=["backtesting"])
    async def list_backtest_strategies():
        """List available strategies for backtesting."""
        from src.backtest_engine.backtest_runner import BT_STRATEGY_REGISTRY, OPTIMIZATION_RANGES

        return {
            "strategies": [
                {
                    "name": name,
                    "has_optimization_ranges": name in OPTIMIZATION_RANGES,
                    "parameters": {k: str(v) for k, v in OPTIMIZATION_RANGES.get(name, {}).items()},
                }
                for name in BT_STRATEGY_REGISTRY
            ]
        }

    @app.post("/api/v1/backtesting/run", tags=["backtesting"])
    async def run_backtest(
        symbol: str = Query(..., description="Ticker symbol (e.g. AAPL)"),
        strategy: str = Query(..., description="Strategy name"),
        days: int = Query(default=1100, ge=100, le=3000),
    ):
        """
        Run a backtest for a symbol + strategy combination.
        Returns performance metrics: Sharpe, Max DD, Win Rate, Profit Factor.
        """
        import asyncio

        from src.backtest_engine.backtest_runner import BT_STRATEGY_REGISTRY, BacktestRunner

        if strategy not in BT_STRATEGY_REGISTRY:
            raise HTTPException(
                status_code=400,
                detail=f"Unknown strategy '{strategy}'. "
                f"Available: {list(BT_STRATEGY_REGISTRY.keys())}",
            )

        runner = BacktestRunner(cash=100_000)
        loop = asyncio.get_event_loop()
        try:
            result = await loop.run_in_executor(
                None, lambda: runner.run(symbol, strategy, days=days)
            )
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e)) from None
        except Exception as e:
            logger.error("backtest_failed", symbol=symbol, strategy=strategy, error=str(e))
            raise HTTPException(status_code=500, detail="Backtest execution failed") from None

        return result.to_dict()

    @app.post("/api/v1/backtesting/optimize", tags=["backtesting"])
    async def optimize_strategy(
        symbol: str = Query(..., description="Ticker symbol (e.g. AAPL)"),
        strategy: str = Query(..., description="Strategy name"),
        days: int = Query(default=1100, ge=100, le=3000),
    ):
        """
        Optimize strategy parameters via grid search.
        Returns best parameters and performance metrics.
        """
        import asyncio

        from src.backtest_engine.backtest_runner import (
            OPTIMIZATION_RANGES,
            BacktestRunner,
        )

        if strategy not in OPTIMIZATION_RANGES:
            raise HTTPException(
                status_code=400,
                detail=f"No optimization ranges for '{strategy}'.",
            )

        runner = BacktestRunner(cash=100_000)
        loop = asyncio.get_event_loop()
        try:
            result = await loop.run_in_executor(
                None, lambda: runner.optimize(symbol, strategy, days=days)
            )
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e)) from None
        except Exception as e:
            logger.error("optimization_failed", symbol=symbol, strategy=strategy, error=str(e))
            raise HTTPException(status_code=500, detail="Optimization execution failed") from None

        return {
            **result.to_dict(),
            "optimized_params": result.params,
        }

    @app.post("/api/v1/backtesting/suite", tags=["backtesting"])
    async def run_backtest_suite(
        strategies: list[str] | None = None,
        symbols: list[str] | None = None,
        days: int = Query(default=1100, ge=100, le=3000),
    ):
        """
        Run backtests across all symbol × strategy combinations.
        Returns results sorted by Sharpe Ratio descending.
        """
        import asyncio

        from src.backtest_engine.backtest_runner import (
            BT_STRATEGY_REGISTRY,
            WATCHLIST_STOCKS,
            BacktestRunner,
        )

        symbols = symbols or WATCHLIST_STOCKS
        strategies = strategies or list(BT_STRATEGY_REGISTRY.keys())

        runner = BacktestRunner(cash=100_000)
        loop = asyncio.get_event_loop()
        try:
            results = await loop.run_in_executor(
                None,
                lambda: runner.run_suite(symbols=symbols, strategies=strategies, days=days),
            )
        except Exception as e:
            raise HTTPException(status_code=500, detail=f"Suite failed: {e}") from None

        return {
            "total_backtests": len(results),
            "results": [r.to_dict() for r in results],
        }

    @app.post("/api/v1/backtesting/walk-forward", tags=["backtesting"])
    async def run_walk_forward(
        strategy_type: str = Query(..., description="Strategy key"),
        symbol: str = Query(..., description="Ticker symbol"),
        n_splits: int = Query(default=4, ge=2, le=10),
        train_pct: float = Query(default=0.7, ge=0.5, le=0.9),
        days: int = Query(default=1100, ge=200, le=3000),
    ):
        """
        Walk-forward analysis: optimize on train windows, validate on test windows.
        Detects overfitting by checking if optimized parameters work on unseen data.
        """
        import asyncio

        from src.backtest_engine.backtest_runner import BacktestRunner

        runner = BacktestRunner(cash=100_000)
        loop = asyncio.get_event_loop()
        try:
            result = await loop.run_in_executor(
                None,
                lambda: runner.walk_forward(
                    symbol=symbol,
                    strategy_name=strategy_type,
                    n_splits=n_splits,
                    train_pct=train_pct,
                    days=days,
                ),
            )
        except Exception as e:
            raise HTTPException(status_code=500, detail=f"Walk-forward failed: {e}") from None

        return result

    @app.post("/api/v1/backtesting/apply-params", tags=["backtesting"])
    async def apply_optimized_params(
        strategy_name: str = Query(
            ..., description="YAML strategy name (e.g. 'RSI Mean Reversion - Daily')"
        ),
        params: dict = None,
    ):
        """
        Apply optimized parameters to a strategy in default.yml.
        Run /backtesting/optimize first, then apply the best params here.
        """
        import yaml

        config_path = "config/strategies/default.yml"
        try:
            with open(config_path) as f:
                config = yaml.safe_load(f)
        except FileNotFoundError:
            raise HTTPException(status_code=404, detail="Strategy config file not found") from None

        # Find the strategy by name
        found = False
        for strat in config.get("strategies", []):
            if strat["name"] == strategy_name:
                old_params = dict(strat.get("parameters", {}))
                strat["parameters"].update(params or {})
                found = True

                with open(config_path, "w") as f:
                    yaml.dump(config, f, default_flow_style=False, sort_keys=False)

                logger.info(
                    "strategy_params_updated",
                    strategy=strategy_name,
                    old_params=old_params,
                    new_params=strat["parameters"],
                )
                return {
                    "strategy": strategy_name,
                    "old_params": old_params,
                    "new_params": strat["parameters"],
                    "note": "Restart strategy runner to apply changes",
                }

        if not found:
            available = [s["name"] for s in config.get("strategies", [])]
            raise HTTPException(
                status_code=404,
                detail=f"Strategy '{strategy_name}' not found. Available: {available}",
            )

    # --- Monitoring ---
    @app.get("/api/v1/monitoring/status", tags=["monitoring"])
    async def get_monitoring_status():
        """Get trading system operational status."""
        from sqlalchemy import func, select, text

        from src.common.database import (
            SignalModel,
            StrategyModel,
            async_session_factory,
        )

        status: dict = {
            "strategies": [],
            "market_data": {},
            "portfolio": {},
            "signals_24h": 0,
        }

        try:
            async with async_session_factory() as session:
                result = await session.execute(select(StrategyModel))
                for s in result.scalars():
                    status["strategies"].append(
                        {
                            "name": s.name,
                            "type": s.strategy_type,
                            "status": s.status.value,
                            "symbols": s.symbols,
                        }
                    )
        except Exception as e:
            logger.debug("monitoring_strategies_failed", error=str(e))

        try:
            async with async_session_factory() as session:
                result = await session.execute(
                    text("SELECT md.timeframe, COUNT(*) FROM market_data md GROUP BY md.timeframe")
                )
                for row in result:
                    status["market_data"][row[0]] = row[1]
        except Exception as e:
            logger.debug("monitoring_market_data_failed", error=str(e))

        try:
            account = await alpaca_broker.get_account()
            positions = await alpaca_broker.get_positions()
            status["portfolio"] = {
                "equity": str(account.get("equity", 0)),
                "buying_power": str(account.get("buying_power", 0)),
                "open_positions": len(positions),
            }
        except Exception as e:
            logger.debug("monitoring_portfolio_failed", error=str(e))

        try:
            async with async_session_factory() as session:
                result = await session.execute(
                    select(func.count(SignalModel.id)).where(
                        SignalModel.created_at >= datetime.now(UTC) - timedelta(hours=24)
                    )
                )
                status["signals_24h"] = result.scalar() or 0
        except Exception as e:
            logger.debug("monitoring_signals_failed", error=str(e))

        return status


# =============================================================================
# Create the app instance — this is what Uvicorn imports
# =============================================================================

app = create_app()


if __name__ == "__main__":
    import uvicorn

    settings = get_settings()
    host = "0.0.0.0" if settings.app_env == Environment.DEVELOPMENT else "127.0.0.1"
    uvicorn.run(
        "src.main:app",
        host=host,
        port=8000,
        reload=True,  # Auto-reload on code changes (dev only)
        log_level="info",
    )
