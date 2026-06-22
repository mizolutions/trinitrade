"""
Strategy Runner — the heartbeat of the trading system.

This module is the orchestrator that makes everything work together:
1. Loads strategy configurations from YAML
2. Schedules strategy execution via APScheduler
3. Fetches market data for each symbol
4. Runs strategy.analyze() to detect signals
5. Validates signals through the Risk Manager
6. Submits approved orders to the broker
7. Persists signals and orders in the database
8. Emits events for audit trail and notifications

The pipeline for each scheduled run:
    Timer fires → fetch OHLCV → strategy.analyze() → Signal?
    → risk_manager.validate_signal() → OrderRequest?
    → broker.submit_order() → persist to DB → emit events

Each step is logged with structlog for full observability.
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import time
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pandas as pd
import structlog
import yaml
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from sqlalchemy import select, text

from src.common.database import (
    MarketDataModel,
    OrderModel,
    SignalModel,
    StrategyModel,
    SymbolModel,
    async_session_factory,
)
from src.common.event_bus import event_bus
from src.common.models import (
    AssetClass,
    OrderStatus,
    Signal,
    StrategyStatus,
)
from src.execution.adapters.alpaca_broker import BrokerPort
from src.execution.adapters.alpaca_trade_stream import AlpacaTradeStream
from src.market_data.service import MarketDataService
from src.monitoring.metrics import (
    record_market_data,
    record_order,
    record_order_submit_outcome,
    record_pnl,
    record_risk_check_outcome,
    record_run_to_signal_latency,
    record_signal,
    record_signal_evaluated,
    record_signal_rejected,
    record_strategy_run,
    record_strategy_symbols_resolved,
)
from src.risk.risk_manager import RiskManager
from src.risk.submit_lock import signal_submit_lock
from src.strategies.engine import get_strategy

logger = structlog.get_logger()

# A6: bucket durations used to decide if the latest bar in a fetched
# DataFrame is still "open" (in formation). Strategies that compute
# crossings on `iloc[-1] / iloc[-2]` over an unclosed bar see the
# trigger flicker on/off as the bar updates, generating phantom signals.
# Filtering at the runner is cheaper than auditing every strategy and
# keeps `engine.py` strategy-pure.
_TIMEFRAME_DURATIONS: dict[str, timedelta] = {
    "1Min": timedelta(minutes=1),
    "5Min": timedelta(minutes=5),
    "15Min": timedelta(minutes=15),
    "30Min": timedelta(minutes=30),
    "1Hour": timedelta(hours=1),
    "4Hour": timedelta(hours=4),
    "1Day": timedelta(days=1),
}


def _safe_metric(fn, *args, **kwargs) -> None:
    """Call a metric/recorder fn, swallowing all exceptions.

    Centralises the OBS-1/OBS-2/TRADING-P3 ``try/except: pass`` pattern
    used 6+ times across the runner — never let metrics break trading.
    """
    try:
        fn(*args, **kwargs)
    except Exception:  # noqa: BLE001,S110 — intentional silent metric path
        pass


class StrategyRunner:
    """
    Orchestrates strategy execution on a schedule.

    Loads strategies from YAML config, schedules them via APScheduler,
    and runs the full pipeline: data → signal → risk → order → persist.

    Usage:
        runner = StrategyRunner(
            broker=alpaca_broker,
            risk_manager=risk_manager,
            market_data_service=market_data_service,
        )
        await runner.start()   # loads config, schedules jobs
        await runner.stop()    # shuts down scheduler
    """

    def __init__(
        self,
        broker: BrokerPort,
        risk_manager: RiskManager,
        market_data_service: MarketDataService,
        config_path: str = "config/strategies/default.yml",
        notification_service=None,
        position_manager=None,
        crypto_broker: BrokerPort | None = None,
    ) -> None:
        self._broker = broker
        self._crypto_broker = crypto_broker
        self._risk_manager = risk_manager
        self._market_data = market_data_service
        self._config_path = config_path
        self._notification_service = notification_service
        self._position_manager = position_manager
        self._scheduler = AsyncIOScheduler(timezone="UTC")
        self._strategies: list[dict] = []
        self._strategy_db_ids: dict[str, UUID] = {}  # name → DB UUID
        self._running = False
        self._logger = logger.bind(component="strategy_runner")

        # #350: workload heartbeat. Records the wall-clock timestamp of the
        # last completed strategy run, globally and per job_id. The /health/
        # workload endpoint consumes this together with APScheduler's
        # ``next_run_time`` to detect the "vegetative scheduler" failure
        # mode that bit us in #206 (jobs scheduled, scheduler never fires).
        self._last_run_at: datetime | None = None
        self._last_run_at_per_job: dict[str, datetime] = {}

        # Track symbols with pending buy orders to prevent duplicates across
        # strategies that run in the same time window.  Entries expire after
        # 5 minutes so stale state doesn't block future runs.
        self._pending_buy_symbols: dict[str, datetime] = {}  # symbol → timestamp

        # CAP-5: Process-local cache for OHLCV lookups. Several strategies in
        # the same scheduler tick query the same (symbol, timeframe, lookback)
        # tuple — once is enough. TTL conservatively short so end-of-day bar
        # additions are visible without manual invalidation.
        self._bars_cache: dict[tuple[str, int, str], tuple[float, pd.DataFrame]] = {}
        self._bars_cache_ttl_s: float = 60.0
        self._bars_cache_hits: int = 0
        self._bars_cache_misses: int = 0

        # OPS-20 P3: WebSocket-based fill notification.
        # ``_fill_events[broker_order_id] = asyncio.Event`` is populated by
        # ``_register_pending_fill`` *only when* the trade-update stream is
        # active. ``_track_fill_price`` awaits the event before falling back
        # to legacy polling. Default-off keeps the unit test surface
        # untouched (tests construct the runner directly with no stream).
        self._trade_stream: AlpacaTradeStream | None = None
        self._fill_events: dict[str, asyncio.Event] = {}

    async def start(self) -> None:
        """Load config, register strategies in DB, schedule jobs, and start.

        Config loading and scheduling are critical — if these fail, the runner
        cannot operate and the error propagates.  DB sync is best-effort: the
        runner can schedule and execute strategies without the DB being available
        (signals/orders will be persisted when the DB recovers).
        """
        # If the scheduler is already running (e.g. auto-restart from health
        # monitor), shut it down first so we can rebuild cleanly.
        if self._running:
            self._scheduler.shutdown(wait=False)
            self._running = False
            self._scheduler = AsyncIOScheduler(timezone="UTC")

        self._strategies = self._load_config()
        self._logger.info(
            "config_loaded",
            total_strategies=len(self._strategies),
            active=[s["name"] for s in self._strategies if s["status"] == "active"],
        )

        # Register strategies in DB (best-effort — scheduler works without it)
        try:
            await self._sync_strategies_to_db()
        except Exception as e:
            self._logger.warning("strategies_db_sync_skipped", error=str(e))

        # Schedule each active strategy
        scheduled = 0
        for strategy_config in self._strategies:
            if strategy_config["status"] != "active":
                self._logger.info(
                    "strategy_skipped",
                    name=strategy_config["name"],
                    status=strategy_config["status"],
                )
                continue

            self._schedule_strategy(strategy_config)
            scheduled += 1

        if scheduled == 0:
            self._logger.warning("no_active_strategies_found")

        # Schedule daily summary notification at 4:30 PM ET (20:30 UTC)
        if self._notification_service and self._position_manager:
            self._scheduler.add_job(
                self._send_daily_summary,
                CronTrigger(hour=20, minute=30, day_of_week="0-4"),
                id="daily_summary",
                name="Daily Summary Notification",
                misfire_grace_time=300,
            )

        self._scheduler.start()
        self._running = True
        self._logger.info("strategy_runner_started", jobs=len(self._scheduler.get_jobs()))

        # OPS-20 P3: launch the trade-update WebSocket so fill detection
        # is push-based instead of polling. Best-effort — if the stream
        # cannot start (no creds, network), polling fallback still works.
        if self._trade_stream is None:
            self._trade_stream = AlpacaTradeStream(self._on_trade_update)
        try:
            started = await self._trade_stream.start()
            if not started:
                self._trade_stream = None
        except Exception as e:  # noqa: BLE001 — stream failure must not block runner
            self._logger.warning("trade_stream_start_failed", error=str(e))
            self._trade_stream = None

    async def stop(self) -> None:
        """Gracefully shut down the scheduler."""
        if self._trade_stream is not None:
            await self._trade_stream.stop()
            self._trade_stream = None
        if self._running:
            self._scheduler.shutdown(wait=False)
            self._running = False
            self._logger.info("strategy_runner_stopped")

    @property
    def is_running(self) -> bool:
        return self._running

    @property
    def strategy_count(self) -> int:
        """Total strategies loaded from config (active + inactive)."""
        return len(self._strategies)

    @property
    def active_strategy_count(self) -> int:
        """Strategies actually scheduled for execution (status == active)."""
        return sum(1 for s in self._strategies if s["status"] == "active")

    @property
    def last_run_at(self) -> datetime | None:
        """Wall-clock UTC of the most recent scheduler-driven run (any job).

        Updated at the top of ``_execute_strategy`` (before the advisory
        lock check), so it reflects "the APScheduler loop is firing",
        not "this replica won the lock". Consumed by ``/health/workload``
        (#350).
        """
        return self._last_run_at

    @property
    def last_run_at_per_job(self) -> dict[str, datetime]:
        """Snapshot of last-fire timestamps keyed by APScheduler job_id."""
        return dict(self._last_run_at_per_job)

    @property
    def scheduled_jobs(self) -> list[dict]:
        """Return info about all scheduled jobs for the dashboard."""
        return [
            {
                "id": job.id,
                "name": job.name,
                "next_run": job.next_run_time.isoformat() if job.next_run_time else None,
            }
            for job in self._scheduler.get_jobs()
        ]

    # =========================================================================
    # Config Loading
    # =========================================================================

    def _load_config(self) -> list[dict]:
        """Load strategy configurations from YAML file."""
        config_file = Path(self._config_path)
        if not config_file.exists():
            self._logger.error("config_not_found", path=self._config_path)
            return []

        with open(config_file) as f:
            config = yaml.safe_load(f)

        return config.get("strategies", [])

    # =========================================================================
    # Scheduling
    # =========================================================================

    @staticmethod
    def _unix_dow_to_apscheduler(token: str) -> str:
        """Translate a Unix-cron day-of-week field to APScheduler convention.

        Unix cron:    0=Sun, 1=Mon, ..., 5=Fri, 6=Sat (7=Sun alias).
        APScheduler:  0=Mon, 1=Tue, ..., 5=Sat, 6=Sun.

        Without this translation, ``30 21 * * 1-5`` (Mon-Fri in Unix cron)
        is interpreted by APScheduler as Tue-Sat, which silently shifts the
        firing window by one day and skips Monday entirely. APScheduler's
        ``CronTrigger.from_crontab`` does NOT fix this in 3.11.x — only
        weekday names (mon, tue, ...) are guaranteed-portable across both
        worlds. This helper preserves the Unix convention used in our YAML
        configs and leaves wildcards, steps and weekday-name forms intact.
        """
        lower = token.lower()
        if (
            token in {"*", "?"}
            or any(c in token for c in "*/")
            or any(d in lower for d in ("mon", "tue", "wed", "thu", "fri", "sat", "sun"))
        ):
            return token

        unix_to_aps = {0: 6, 1: 0, 2: 1, 3: 2, 4: 3, 5: 4, 6: 5, 7: 6}

        def _translate_one(expr: str) -> str:
            if "-" in expr:
                a, b = expr.split("-", 1)
                if not (a.isdigit() and b.isdigit()):
                    return expr
                start, end = unix_to_aps[int(a)], unix_to_aps[int(b)]
                if start <= end:
                    return f"{start}-{end}"
                names = ["mon", "tue", "wed", "thu", "fri", "sat", "sun"]
                wraparound = list(range(start, 7)) + list(range(0, end + 1))
                return ",".join(names[i] for i in wraparound)
            if expr.isdigit():
                return str(unix_to_aps[int(expr)])
            return expr

        return ",".join(_translate_one(p) for p in token.split(","))

    def _schedule_strategy(self, strategy_config: dict) -> None:
        """Register a strategy as an APScheduler cron job."""
        cron_expr = strategy_config.get("schedule", "*/5 * * * *")
        parts = cron_expr.split()

        trigger = CronTrigger(
            minute=parts[0],
            hour=parts[1],
            day=parts[2],
            month=parts[3],
            day_of_week=self._unix_dow_to_apscheduler(parts[4]),
            timezone="UTC",
        )

        job_id = f"strategy_{strategy_config['type']}_{strategy_config['name']}"

        self._scheduler.add_job(
            self._execute_strategy,
            trigger=trigger,
            id=job_id,
            name=strategy_config["name"],
            kwargs={"strategy_config": strategy_config},
            replace_existing=True,
            misfire_grace_time=60,
            max_instances=1,
        )

        self._logger.info(
            "strategy_scheduled",
            name=strategy_config["name"],
            type=strategy_config["type"],
            schedule=cron_expr,
            symbols=strategy_config.get("symbols", []),
        )

    # =========================================================================
    # Execution Pipeline
    # =========================================================================

    # CAP-1b: cluster-wide single-flight via Postgres advisory lock.
    # Without this, two trading-app replicas (autoscale > 1) would both
    # fire the same APScheduler cron and submit duplicate orders. We wrap
    # `_execute_strategy_inner` with `pg_try_advisory_lock(<key>)` so the
    # second replica gets False and skips silently.
    @staticmethod
    def _strategy_lock_key(strategy_name: str) -> int:
        h = hashlib.blake2b(strategy_name.encode("utf-8"), digest_size=8).digest()
        n = int.from_bytes(h, "big", signed=False)
        # bigint is signed 64; wrap into signed range.
        return n - (1 << 64) if n >= (1 << 63) else n

    async def _execute_strategy(self, strategy_config: dict) -> None:
        """
        APScheduler entrypoint. Acquires a per-strategy Postgres advisory
        lock so only one replica runs this strategy at a time, then
        delegates to `_execute_strategy_inner`.
        """
        strategy_name = strategy_config["name"]
        # #350: stamp "scheduler did fire" BEFORE the lock check so we still
        # update the heartbeat even when another replica owns the run.
        now_ts = datetime.now(UTC)
        self._last_run_at = now_ts
        strategy_type = strategy_config.get("type", "unknown")
        job_id = f"strategy_{strategy_type}_{strategy_name}"
        self._last_run_at_per_job[job_id] = now_ts
        lock_key = self._strategy_lock_key(strategy_name)
        async with async_session_factory() as lock_session:
            try:
                got_lock = (
                    await lock_session.execute(
                        text("SELECT pg_try_advisory_lock(:k)"), {"k": lock_key}
                    )
                ).scalar()
            except Exception as e:
                self._logger.warning(
                    "advisory_lock_check_failed",
                    strategy=strategy_name,
                    error=str(e),
                )
                # On DB error fall back to running the strategy: a duplicate
                # is preferable to a silent miss with a single replica.
                got_lock = True

            if not got_lock:
                self._logger.info(
                    "strategy_run_skipped_lock_busy",
                    strategy=strategy_name,
                    note="another replica is running this strategy",
                )
                return

            try:
                await self._execute_strategy_inner(strategy_config)
            finally:
                try:
                    await lock_session.execute(
                        text("SELECT pg_advisory_unlock(:k)"), {"k": lock_key}
                    )
                except Exception as e:
                    self._logger.warning(
                        "advisory_lock_release_failed",
                        strategy=strategy_name,
                        error=str(e),
                    )

    async def _execute_strategy_inner(self, strategy_config: dict) -> None:
        """
        Execute a strategy for all its symbols. This is called by APScheduler.

        Pipeline per symbol:
        1. Fetch recent OHLCV data
        2. Run strategy.analyze()
        3. If signal generated → validate with risk manager
        4. If approved → submit order to broker
        5. Persist signal and order to DB
        6. Emit events
        """
        strategy_name = strategy_config["name"]
        strategy_type = strategy_config["type"]
        symbols = strategy_config.get("symbols", [])
        parameters = strategy_config.get("parameters", {})

        run_id = str(uuid4())[:8]
        run_logger = self._logger.bind(
            run_id=run_id,
            strategy=strategy_name,
        )

        run_start = time.monotonic()

        run_logger.info(
            "strategy_run_starting",
            type=strategy_type,
            symbol_count=len(symbols),
        )

        # Create the strategy instance
        try:
            strategy = get_strategy(strategy_type, parameters)
        except ValueError as e:
            run_logger.error("strategy_creation_failed", error=str(e))
            return

        # Get account info for risk manager (prefer stock broker for equity)
        try:
            account = await self._broker.get_account()
            equity = account["equity"]
            self._risk_manager.update_peak_equity(equity)
        except Exception as e:
            run_logger.error("account_fetch_failed", error=str(e))
            return

        # Get open positions for risk checks.
        # Alpaca returns stocks + crypto in a single get_positions() call.
        positions = []
        try:
            positions = await self._broker.get_positions()
        except Exception as e:
            run_logger.error("positions_fetch_failed", error=str(e))

        # Process each symbol
        signals_generated = 0
        orders_submitted = 0

        # OBS-4: emit symbol count per strategy. Lets us alarm on
        # active strategies that resolved zero symbols (empty inner loop)
        # which the SignalsEvaluated vegetative alarm cannot detect.
        _safe_metric(record_strategy_symbols_resolved, strategy_name, len(symbols))

        # OPS-19 (P2): process symbols concurrently. Each symbol is independent
        # at the data-fetch + analyze + risk + submit level (they touch
        # different broker endpoints and the risk manager's positions snapshot
        # was captured *before* the loop, identical semantics to the previous
        # sequential version).
        #
        # Concurrency is capped via STRATEGY_SYMBOL_CONCURRENCY (env, default
        # 8) so we don't fan out N symbols × M HTTP calls into the broker
        # rate limiter all at once.
        max_concurrency = int(os.getenv("STRATEGY_SYMBOL_CONCURRENCY", "8"))
        sem = asyncio.Semaphore(max(1, max_concurrency))

        results = await asyncio.gather(
            *[
                self._process_symbol_guarded(
                    sem=sem,
                    symbol=symbol,
                    strategy=strategy,
                    strategy_config=strategy_config,
                    equity=equity,
                    positions=positions,
                    run_logger=run_logger,
                    strategy_name=strategy_name,
                )
                for symbol in symbols
            ],
            return_exceptions=False,
        )
        for signal, order_submitted in results:
            if signal:
                signals_generated += 1
            if order_submitted:
                orders_submitted += 1

        run_duration_ms = (time.monotonic() - run_start) * 1000
        record_strategy_run(strategy_name, run_duration_ms, signals_generated)

        run_logger.info(
            "strategy_run_completed",
            symbols_processed=len(symbols),
            signals_generated=signals_generated,
            orders_submitted=orders_submitted,
            duration_ms=round(run_duration_ms),
        )

    async def _process_symbol_guarded(
        self,
        *,
        sem: asyncio.Semaphore,
        symbol: str,
        strategy,
        strategy_config: dict,
        equity: Decimal,
        positions: list[dict],
        run_logger,
        strategy_name: str,
    ) -> tuple[Signal | None, bool]:
        """Per-symbol wrapper used by the gather() fan-out (OPS-19).

        Owns: broker routing, the OBS-2 vegetative-tick metric, the
        broad-except guard so one failing symbol cannot abort the run.
        Concurrency is bounded by ``sem`` so we never overwhelm the broker
        rate limiter when ``len(symbols)`` is large.
        """
        async with sem:
            _eval_outcome = "error"
            try:
                # Route to correct broker by asset class
                is_crypto = "/" in symbol
                broker = self._crypto_broker if is_crypto and self._crypto_broker else self._broker

                signal, order_submitted = await self._process_symbol(
                    strategy=strategy,
                    symbol=symbol,
                    strategy_config=strategy_config,
                    equity=equity,
                    positions=positions,
                    run_logger=run_logger,
                    broker=broker,
                )
                _eval_outcome = "signal" if signal else "no_signal"
                return signal, order_submitted
            except Exception as e:  # noqa: BLE001 — keep other symbols going
                run_logger.error(
                    "symbol_processing_failed",
                    symbol=symbol,
                    error=str(e),
                    exc_info=True,
                )
                return None, False
            finally:
                # OBS-2: emit one tick per evaluation regardless of outcome
                # to detect a vegetative runner. Never let metrics break trading.
                _safe_metric(record_signal_evaluated, strategy_name, symbol, _eval_outcome)

    async def _process_symbol(
        self,
        strategy,
        symbol: str,
        strategy_config: dict,
        equity: Decimal,
        positions: list[dict],
        run_logger,
        broker: BrokerPort | None = None,
    ) -> tuple[Signal | None, bool]:
        """
        Process a single symbol through the full pipeline.
        Returns (signal_or_none, order_was_submitted).
        """
        # #355: SLO-12 run-to-signal latency. Stamped at the very top so
        # the measurement covers data fetch + analysis + persistence path
        # up to the signal emission. Only emitted when a signal is
        # actually generated (see below).
        _process_start = time.monotonic()

        # Determine asset class from symbol format
        asset_class = AssetClass.CRYPTO if "/" in symbol else AssetClass.STOCK

        # Step 1: Fetch OHLCV data
        df = await self._fetch_data_for_strategy(symbol, strategy_config, run_logger)
        if df is None or df.empty:
            run_logger.debug("no_data_available", symbol=symbol)
            return None, False

        run_logger.debug("data_fetched", symbol=symbol, rows=len(df))

        # Step 2: Run strategy analysis
        signal = await strategy.analyze(symbol, asset_class, df)
        if signal is None:
            run_logger.debug("no_signal", symbol=symbol)
            return None, False

        run_logger.info(
            "signal_generated",
            symbol=symbol,
            action=signal.action.value,
            confidence=signal.confidence,
        )

        # Record metric + persist signal to DB
        strategy_name = strategy_config["name"]
        record_signal(strategy_name, symbol, signal.action.value)
        # #355: SLO-12 run-to-signal latency in milliseconds. Measured
        # only for non-HOLD signals; no_signal/no_data paths return
        # earlier and do not emit (latency would be meaningless).
        _safe_metric(
            record_run_to_signal_latency,
            strategy_name,
            symbol,
            (time.monotonic() - _process_start) * 1000,
        )
        strategy_db_id = self._strategy_db_ids.get(strategy_name)
        if strategy_db_id is None:
            run_logger.warning(
                "strategy_db_id_missing",
                strategy=strategy_name,
                hint="DB sync may have failed — signal will persist without strategy FK",
            )
        await self._persist_signal(signal, strategy_db_id)

        # Emit signal event
        await event_bus.emit(
            "signal.generated",
            signal=signal,
            strategy=strategy_config["name"],
        )

        # #428: per-symbol submit lock to close the race where two
        # concurrent signals for the same symbol both reach the broker.
        # Wraps Step 3 (pending dedup) through Step 4 (submit + persist)
        # so the entire critical section is serialised per symbol across
        # ALL submit sources (strategies, /inject, manual ops orders).
        # Backend: Redis NX (or asyncio.Lock fallback when REDIS_URL is
        # empty). TTL=10s, wait=0s — see src/risk/submit_lock.py.
        async with signal_submit_lock(symbol) as got_lock:
            if not got_lock:
                reason = f"Concurrent submit for {symbol} — locked by another caller"
                record_signal_rejected(strategy_config["name"], reason)
                run_logger.info("signal_rejected_submit_locked", symbol=symbol, reason=reason)
                await self._update_signal_rejection(signal, reason)
                return signal, False

            # Step 3: Check for pending buy orders (cross-strategy dedup)
            # Expire stale pending entries (older than 5 minutes)
            cutoff = datetime.now(UTC) - timedelta(minutes=5)
            self._pending_buy_symbols = {
                s: t for s, t in self._pending_buy_symbols.items() if t > cutoff
            }

            if signal.action.value == "buy" and symbol in self._pending_buy_symbols:
                reason = f"Pending buy order already exists for {symbol}"
                record_signal_rejected(strategy_config["name"], reason)
                run_logger.info("signal_rejected_pending_dup", symbol=symbol, reason=reason)
                await self._update_signal_rejection(signal, reason)
                return signal, False

            # Step 4: Validate with Risk Manager
            current_price = Decimal(str(df.iloc[-1]["close"]))

            approved, order_request, reason = await self._risk_manager.validate_signal(
                signal=signal,
                account_equity=equity,
                current_price=current_price,
                open_positions=positions,
            )

            # TRADING-P3: emit one RiskCheckOutcome per validate_signal call so we
            # can see which check (if any) is squashing signals when the funnel
            # collapses to orders=0. Never let metrics break trading.
            _safe_metric(
                record_risk_check_outcome,
                strategy_config["name"],
                symbol,
                reason or "unknown",
            )

            if not approved:
                record_signal_rejected(strategy_config["name"], reason or "unknown")
                run_logger.info(
                    "signal_rejected_by_risk",
                    symbol=symbol,
                    reason=reason,
                )
                await self._update_signal_rejection(signal, reason)
                await event_bus.emit(
                    "signal.rejected",
                    signal=signal,
                    reason=reason,
                )
                return signal, False

            # Step 4: Submit order to broker
            # OrderRequest.id serves as idempotency key — retries reuse the same ID,
            # so the broker deduplicates and won't create duplicate orders (SEC-14).
            run_logger.info(
                "submitting_order",
                symbol=symbol,
                side=order_request.side.value,
                quantity=str(order_request.quantity),
                client_order_id=str(order_request.id),
            )

            target_broker = broker or self._broker
            broker_response = await self._submit_with_retry(
                target_broker, order_request, signal, symbol, strategy_config["name"], run_logger
            )
            if broker_response is None:
                return signal, False

            # Mark symbol as having a pending buy to prevent duplicates
            if signal.action.value == "buy":
                self._pending_buy_symbols[symbol] = datetime.now(UTC)

            record_order(strategy_config["name"], symbol, "submitted")
            # TRADING-P3: emit success outcome alongside legacy record_order
            _safe_metric(record_order_submit_outcome, strategy_config["name"], symbol, "submitted")
            run_logger.info(
                "order_submitted",
                symbol=symbol,
                broker_order_id=broker_response.get("broker_order_id"),
                status=broker_response.get("status"),
            )

            # Persist order to DB
            await self._persist_order(order_request, broker_response)

            # Emit order event
            await event_bus.emit(
                "order.submitted",
                order=order_request,
                broker_response=broker_response,
            )

            # Track fill price for slippage analysis (fire-and-forget)
            signal_price = Decimal(str(df.iloc[-1]["close"]))
            broker_order_id = broker_response.get("broker_order_id")
            if broker_order_id:
                # OPS-20 P3: arm the WebSocket fast-path BEFORE spawning the
                # tracker so the fill event is never missed by registering late.
                self._register_pending_fill(broker_order_id)
                asyncio.create_task(
                    self._track_fill_price(
                        target_broker,
                        broker_order_id,
                        symbol,
                        signal_price,
                        strategy_config["name"],
                        stop_price=getattr(order_request, "stop_price", None),
                    )
                )

            return signal, True

    async def _submit_with_retry(
        self,
        target_broker: BrokerPort,
        order_request: Any,
        signal: Signal,
        symbol: str,
        strategy_name: str,
        run_logger,
        max_retries: int = 3,
    ) -> dict | None:
        """Submit order with bounded retries + exponential backoff.

        Returns the broker response on success, ``None`` on terminal failure.
        On terminal failure: emits TRADING-P3 broker_failed metric, emits the
        ``order.failed`` event, and updates the signal with the rejection reason.
        """
        for attempt in range(1, max_retries + 1):
            try:
                return await target_broker.submit_order(order_request)
            except Exception as e:  # noqa: BLE001 — broker SDK exceptions are heterogeneous
                is_last = attempt == max_retries
                run_logger.warning(
                    "order_submission_retry" if not is_last else "order_submission_failed",
                    symbol=symbol,
                    attempt=attempt,
                    max_retries=max_retries,
                    client_order_id=str(order_request.id),
                    error=str(e),
                )
                if is_last:
                    _safe_metric(
                        record_order_submit_outcome, strategy_name, symbol, "broker_failed"
                    )
                    await event_bus.emit("order.failed", order=order_request, error=str(e))
                    await self._update_signal_rejection(signal, f"broker_rejected: {e}")
                    return None
                # Exponential backoff: 1s, 2s
                await asyncio.sleep(2 ** (attempt - 1))
        return None

    # =========================================================================
    # Data Fetching
    # =========================================================================

    async def _fetch_data_for_strategy(
        self,
        symbol: str,
        strategy_config: dict,
        run_logger,
    ) -> pd.DataFrame | None:
        """
        Fetch OHLCV data from the database for strategy analysis.

        Uses the market_data table (TimescaleDB hypertable) to get
        recent bars. Falls back to fetching from the provider if DB
        has insufficient data.
        """
        # Determine how much data we need based on strategy parameters
        params = strategy_config.get("parameters", {})
        timeframe = strategy_config.get("timeframe", "1Day")
        sma_period = params.get("sma_period", params.get("slow_period", 200))
        min_bars = sma_period + 10  # Minimum bars needed for strategy indicators

        # Lookback depends on timeframe: daily needs more calendar days
        if timeframe == "1Day":
            lookback_days = max(sma_period + 50, 300)
        else:
            # Intraday: 5Min bars = 78/day, need sma_period bars
            lookback_days = max((min_bars // 70) + 5, 10)

        try:
            df = await self._query_market_data(symbol, lookback_days, timeframe)

            # Fallback: if DB has insufficient data, fetch from provider
            if df is None or len(df) < min_bars:
                existing = len(df) if df is not None else 0
                run_logger.info(
                    "insufficient_db_data_fetching",
                    symbol=symbol,
                    existing_bars=existing,
                    min_required=min_bars,
                    timeframe=timeframe,
                )
                asset_class = AssetClass.CRYPTO if "/" in symbol else AssetClass.STOCK
                try:
                    await self._market_data.fetch_and_store_historical(
                        symbol=symbol,
                        start=datetime.now(UTC) - timedelta(days=lookback_days),
                        timeframe=timeframe,
                        asset_class=asset_class,
                    )
                    df = await self._query_market_data(
                        symbol, lookback_days, timeframe, use_cache=False
                    )
                except Exception as e:
                    run_logger.error("fallback_fetch_failed", symbol=symbol, error=str(e))

            if df is None or df.empty:
                run_logger.debug("no_data_available", symbol=symbol)
                return None

            df = self._drop_unclosed_bar(df, timeframe, symbol, run_logger)
            if df is None or df.empty:
                run_logger.debug("no_data_after_unclosed_bar_filter", symbol=symbol)
                return None

            record_market_data(symbol, timeframe, len(df))
            return df

        except Exception as e:
            run_logger.error("data_fetch_failed", symbol=symbol, error=str(e))
            return None

    def _drop_unclosed_bar(
        self,
        df: pd.DataFrame,
        timeframe: str,
        symbol: str,
        run_logger,
    ) -> pd.DataFrame:
        """A6: drop the last bar if it's still in formation.

        Crossing-based strategies (RSI/SMA/MACD/BB) compare ``iloc[-1]``
        vs ``iloc[-2]``. When ``iloc[-1]`` is the live, partially-formed
        bar, the cross flickers as the bar updates intraday — generating
        phantom signals (and phantom volume readings for the volume
        filter, which compares partial volume against historical full-bar
        medians).

        Opt-in via env ``STRATEGIES_DROP_UNCLOSED_BAR=1`` (default off so
        existing tests/fixtures with synthetic timestamps at ``now``
        keep their row counts). Recommended in production.
        """
        if os.getenv("STRATEGIES_DROP_UNCLOSED_BAR", "0") != "1":
            return df
        bucket = _TIMEFRAME_DURATIONS.get(timeframe)
        if bucket is None or df.empty:
            return df
        try:
            last_ts = df.index[-1]
            # Normalize last_ts to a tz-aware UTC datetime for comparison.
            if hasattr(last_ts, "to_pydatetime"):
                last_dt = last_ts.to_pydatetime()
            else:
                last_dt = last_ts  # already a datetime
            if last_dt.tzinfo is None:
                last_dt = last_dt.replace(tzinfo=UTC)
            now = datetime.now(UTC)
            # Bar covers [last_dt, last_dt + bucket). Unclosed iff bucket
            # boundary is in the future.
            if last_dt + bucket > now:
                run_logger.debug(
                    "unclosed_bar_dropped",
                    symbol=symbol,
                    timeframe=timeframe,
                    last_bar_ts=last_dt.isoformat(),
                )
                return df.iloc[:-1]
        except Exception as e:  # noqa: BLE001 — never let timestamp parsing kill the run
            run_logger.warning(
                "unclosed_bar_filter_skipped",
                symbol=symbol,
                timeframe=timeframe,
                error=str(e),
            )
        return df

    async def _query_market_data(
        self,
        symbol: str,
        lookback_days: int,
        timeframe: str = "1Day",
        *,
        use_cache: bool = True,
    ) -> pd.DataFrame | None:
        """Query OHLCV data from the market_data table, filtered by timeframe.

        CAP-5: results are cached process-locally for _bars_cache_ttl_s
        seconds keyed by (symbol, lookback_days, timeframe). Set
        use_cache=False to bypass (the post-fetch fallback path does this
        because new bars have just been inserted and a fresh read is required).
        """
        cache_key = (symbol, lookback_days, timeframe)
        now = time.monotonic()
        if use_cache:
            entry = self._bars_cache.get(cache_key)
            if entry is not None:
                ts, df = entry
                # Strict `<` so that ttl_s == 0.0 means "no caching": when the
                # call site sets ttl to zero (e.g. tests, or a runtime knob
                # to disable cache without code changes) `now - ts` is also
                # zero on a fast monotonic clock and `<=` would treat the
                # entry as fresh forever within a single tick. CI flake
                # surfaced this on busy runners where two `time.monotonic()`
                # calls inside the same test returned the same value.
                if now - ts < self._bars_cache_ttl_s:
                    self._bars_cache_hits += 1
                    return df.copy()
                # expired
                self._bars_cache.pop(cache_key, None)
            self._bars_cache_misses += 1

        df = await self._query_market_data_uncached(symbol, lookback_days, timeframe)
        if use_cache and df is not None:
            self._bars_cache[cache_key] = (now, df.copy())
        return df

    async def _query_market_data_uncached(
        self, symbol: str, lookback_days: int, timeframe: str = "1Day"
    ) -> pd.DataFrame | None:
        """Raw OHLCV read — no cache. Used as the storage backend for CAP-5."""
        async with async_session_factory() as session:
            result = await session.execute(
                select(
                    MarketDataModel.time,
                    MarketDataModel.open,
                    MarketDataModel.high,
                    MarketDataModel.low,
                    MarketDataModel.close,
                    MarketDataModel.volume,
                )
                .join(SymbolModel, MarketDataModel.symbol_id == SymbolModel.id)
                .where(SymbolModel.ticker == symbol)
                .where(MarketDataModel.timeframe == timeframe)
                .where(MarketDataModel.time >= datetime.now(UTC) - timedelta(days=lookback_days))
                .order_by(MarketDataModel.time.asc())
            )
            rows = result.all()

        if not rows:
            return None

        df = pd.DataFrame(rows, columns=["time", "open", "high", "low", "close", "volume"])
        df.set_index("time", inplace=True)
        df = df.astype(float)
        return df

    def _bars_cache_stats(self) -> dict[str, int]:
        """Return cumulative cache counters (used by TEST-3 / observability)."""
        return {
            "hits": self._bars_cache_hits,
            "misses": self._bars_cache_misses,
            "size": len(self._bars_cache),
        }

    # =========================================================================
    # Persistence
    # =========================================================================

    async def _persist_signal(self, signal: Signal, strategy_id: UUID | None = None) -> None:
        """Save a generated signal to the database."""
        try:
            async with async_session_factory() as session:
                db_signal = SignalModel(
                    id=signal.id,
                    strategy_id=strategy_id,
                    symbol=signal.symbol,
                    asset_class=signal.asset_class.value,
                    action=signal.action.value,
                    confidence=signal.confidence,
                    suggested_price=signal.suggested_price,
                    stop_loss=signal.stop_loss,
                    take_profit=signal.take_profit,
                    metadata_json=signal.metadata,
                )
                session.add(db_signal)
                await session.commit()
        except Exception as e:
            self._logger.error(
                "signal_persist_failed",
                error=str(e),
                error_type=type(e).__name__,
                signal_id=str(signal.id),
                symbol=signal.symbol,
                strategy_id=str(strategy_id) if strategy_id else "None",
            )

    async def _update_signal_rejection(self, signal: Signal, reason: str) -> None:
        """Mark a signal as rejected in the database."""
        try:
            async with async_session_factory() as session:
                result = await session.execute(
                    select(SignalModel).where(SignalModel.id == signal.id)
                )
                db_signal = result.scalar_one_or_none()
                if db_signal:
                    db_signal.rejection_reason = reason
                    await session.commit()
        except Exception as e:
            self._logger.error("signal_rejection_update_failed", error=str(e))

    async def _persist_order(self, order, broker_response: dict) -> None:
        """Save a submitted order to the database."""
        try:
            broker_order_id = broker_response.get("broker_order_id")
            if not broker_order_id:
                self._logger.warning(
                    "order_missing_broker_id",
                    order_id=str(order.id),
                    response_keys=list(broker_response.keys()),
                )

            async with async_session_factory() as session:
                db_order = OrderModel(
                    id=order.id,
                    signal_id=order.signal_id,
                    broker_order_id=broker_order_id,
                    symbol=order.symbol,
                    asset_class=order.asset_class.value,
                    side=order.side.value,
                    order_type=order.order_type.value,
                    status=broker_response.get("status", OrderStatus.SUBMITTED.value),
                    quantity=order.quantity,
                    limit_price=order.limit_price,
                    stop_price=order.stop_price,
                    time_in_force=order.time_in_force.value,
                    submitted_at=datetime.now(UTC),
                    metadata_json=order.metadata,
                )
                session.add(db_order)
                await session.commit()
        except Exception as e:
            self._logger.error(
                "order_persist_failed",
                error=str(e),
                error_type=type(e).__name__,
                order_id=str(order.id),
                symbol=order.symbol,
                signal_id=str(order.signal_id) if order.signal_id else "None",
            )

    async def _track_fill_price(
        self,
        broker,
        broker_order_id: str,
        symbol: str,
        signal_price: Decimal,
        strategy_name: str,
        *,
        stop_price: Decimal | None = None,
    ) -> None:
        """
        Fast-path (OPS-20): if the trade-update WebSocket is active, await
        the per-order ``asyncio.Event`` (sub-second). Falls back to the
        legacy 5×2s polling loop on timeout, on stream-not-active, or for
        non-Alpaca brokers (crypto adapter is REST-only).

        Runs as a fire-and-forget task after order submission.

        ``stop_price`` (optional, B2): when provided, ``_handle_fill`` will
        compute the post-fill risk inflation. Tests that call this method
        with the legacy 5-arg signature are unaffected (kwarg-only).
        """
        fast_event = self._fill_events.pop(broker_order_id, None)
        if fast_event is not None:
            try:
                await asyncio.wait_for(fast_event.wait(), timeout=10.0)
            except TimeoutError:
                self._logger.debug(
                    "fill_event_timeout_falling_back_to_poll",
                    broker_order_id=broker_order_id,
                )
            else:
                await self._handle_fill(
                    broker,
                    broker_order_id,
                    symbol,
                    signal_price,
                    strategy_name,
                    stop_price=stop_price,
                )
                return

        for _ in range(5):
            await asyncio.sleep(2)
            try:
                status = await broker.get_order_status(broker_order_id)
            except Exception as poll_err:  # noqa: BLE001
                self._logger.debug("fill_poll_failed", error=str(poll_err))
                continue
            if status == OrderStatus.FILLED:
                await self._handle_fill(
                    broker,
                    broker_order_id,
                    symbol,
                    signal_price,
                    strategy_name,
                    stop_price=stop_price,
                )
                return
            if status.is_terminal:
                return  # Cancelled/rejected — no fill to track

    def _register_pending_fill(self, broker_order_id: str) -> None:
        """Arm the WebSocket fast-path for ``broker_order_id`` (OPS-20).

        No-op when the trade stream is not active so unit tests that
        construct the runner directly remain on the legacy polling path.
        """
        if self._trade_stream is None:
            return
        self._fill_events[broker_order_id] = asyncio.Event()

    async def _on_trade_update(self, data: Any) -> None:
        """Alpaca TradingStream callback (OPS-20).

        ``data`` is an alpaca-py ``TradeUpdate`` whose ``order`` field
        carries the server-side id we use as ``broker_order_id``. We only
        signal on terminal fills — partial-fills are ignored so
        ``_handle_fill`` runs once with the final filled_avg_price.
        """
        try:
            event = getattr(data, "event", None)
            order = getattr(data, "order", None)
            if event != "fill" or order is None:
                return
            broker_order_id = str(getattr(order, "id", "") or "")
            ev = self._fill_events.get(broker_order_id)
            if ev is not None:
                ev.set()
        except Exception as e:  # noqa: BLE001 — callback runs in the WS task; never raise
            self._logger.debug("trade_update_dispatch_failed", error=str(e))

    async def _handle_fill(
        self,
        broker,
        broker_order_id: str,
        symbol: str,
        signal_price: Decimal,
        strategy_name: str,
        *,
        stop_price: Decimal | None = None,
    ) -> None:
        """Fetch fill price from broker, log slippage, persist to DB. Best-effort.

        B2 (post-fill risk inflation): when ``stop_price`` is provided, also
        compute how much the actual fill stretched the per-trade risk vs.
        what the RiskManager nominally allocated. The original sizing assumed
        ``signal_price``; the real per-share risk is
        ``abs(fill_price - stop_price)``. If the fill drifted further from
        the stop than the signal did, the trade silently consumes more of
        the account's risk budget than the nominal 1%. We log loud and
        persist ``risk_inflation_pct`` to ``order.metadata_json``.
        """
        if not (hasattr(broker, "_trading_client") and broker._trading_client):
            return
        try:
            order_detail = broker._trading_client.get_order_by_id(broker_order_id)
            fill_price = Decimal(str(order_detail.filled_avg_price))
        except Exception as e:  # noqa: BLE001
            self._logger.debug("fill_price_fetch_failed", error=str(e))
            return

        slippage = fill_price - signal_price
        slippage_bps = (slippage / signal_price) * 10000
        record_order(strategy_name, symbol, "filled")
        self._logger.info(
            "slippage_tracked",
            symbol=symbol,
            strategy=strategy_name,
            signal_price=str(signal_price),
            fill_price=str(fill_price),
            slippage=str(slippage),
            slippage_bps=round(float(slippage_bps), 2),
            broker_order_id=broker_order_id,
        )

        # B2: post-fill risk inflation check (observability only — does not
        # cancel/re-issue the order). The real mitigation lives in B1
        # (risk_max_slippage_bps) which caps the fill upfront.
        risk_inflation_pct: float | None = None
        if stop_price is not None and stop_price > 0:
            try:
                nominal_risk_per_share = abs(signal_price - stop_price)
                actual_risk_per_share = abs(fill_price - stop_price)
                if nominal_risk_per_share > 0:
                    inflation = (
                        actual_risk_per_share - nominal_risk_per_share
                    ) / nominal_risk_per_share
                    risk_inflation_pct = round(float(inflation) * 100, 2)
                    if risk_inflation_pct > 10.0:
                        self._logger.warning(
                            "post_fill_risk_inflation",
                            symbol=symbol,
                            strategy=strategy_name,
                            signal_price=str(signal_price),
                            fill_price=str(fill_price),
                            stop_price=str(stop_price),
                            nominal_risk_per_share=str(nominal_risk_per_share),
                            actual_risk_per_share=str(actual_risk_per_share),
                            risk_inflation_pct=risk_inflation_pct,
                            hint=(
                                "Sizing assumed signal_price; real risk per share "
                                "is wider. Enable risk_max_slippage_bps (B1) to cap."
                            ),
                            broker_order_id=broker_order_id,
                        )
            except (InvalidOperation, ZeroDivisionError, TypeError) as e:
                self._logger.debug(
                    "risk_inflation_calc_failed",
                    error=str(e),
                    broker_order_id=broker_order_id,
                )

        # H1 (#612): the canonical order.filled payload, captured below and
        # emitted AFTER the row commits. None = nothing to emit (order row
        # missing, or this call did not transition the order → idempotent).
        fill_event: dict[str, Any] | None = None
        try:
            async with async_session_factory() as session:
                result = await session.execute(
                    select(OrderModel).where(OrderModel.broker_order_id == broker_order_id)
                )
                db_order = result.scalar_one_or_none()
                if db_order:
                    # Capture the pre-fill status BEFORE overwriting it. An
                    # already-terminal row means a duplicate _handle_fill (e.g.
                    # WS fast-path then a stray poll) — skip the emit so the
                    # position opens exactly once.
                    from_status = db_order.status
                    already_terminal = OrderStatus(from_status).is_terminal
                    db_order.filled_avg_price = fill_price
                    db_order.filled_quantity = Decimal(str(order_detail.filled_qty))
                    db_order.filled_at = datetime.now(UTC)
                    db_order.status = OrderStatus.FILLED.value
                    if db_order.metadata_json is None:
                        db_order.metadata_json = {}
                    db_order.metadata_json["slippage_bps"] = round(float(slippage_bps), 2)
                    if risk_inflation_pct is not None:
                        db_order.metadata_json["risk_inflation_pct"] = risk_inflation_pct
                    await session.commit()
                    if not already_terminal:
                        fill_event = {
                            "order_id": db_order.id,
                            "symbol": db_order.symbol,
                            "from_status": from_status,
                            "to_status": OrderStatus.FILLED.value,
                            "filled_quantity": str(db_order.filled_quantity),
                            "filled_avg_price": str(fill_price),
                        }
        except Exception as e:  # noqa: BLE001
            self._logger.debug("slippage_db_update_failed", error=str(e))

        # H1 (#612): emit order.filled so PositionManager.handle_order_filled
        # (subscribed in src/main.py) fires open_position with the real
        # strategy attribution and the real fill price. Without this, the
        # automated fill path finalised the order row but emitted nothing, so
        # the position was only ever materialised by the 5-min sync_with_broker
        # poll as strategy_name="broker_sync" (attribution + realized-P&L lost).
        # Mirrors the OMS _transition emit signature. Emitted AFTER commit so
        # the handler re-reads the FILLED row. Best-effort: a bus failure must
        # not break the fill path (slippage is already persisted above).
        if fill_event is not None:
            try:
                await event_bus.emit("order.filled", **fill_event)
            except Exception as e:  # noqa: BLE001 — emit must never break trading
                self._logger.warning(
                    "order_filled_emit_failed",
                    error=str(e),
                    broker_order_id=broker_order_id,
                )

    async def _sync_strategies_to_db(self) -> None:
        """Sync YAML strategy configs to the strategies table."""
        try:
            async with async_session_factory() as session:
                for config in self._strategies:
                    # Check if strategy exists
                    result = await session.execute(
                        select(StrategyModel).where(StrategyModel.name == config["name"])
                    )
                    existing = result.scalar_one_or_none()

                    status_map = {
                        "active": StrategyStatus.ACTIVE.value,
                        "paused": StrategyStatus.PAUSED.value,
                        "stopped": StrategyStatus.STOPPED.value,
                    }

                    if existing:
                        existing.parameters = config.get("parameters", {})
                        existing.status = status_map.get(
                            config.get("status", "paused"),
                            StrategyStatus.PAUSED.value,
                        )
                        existing.symbols = config.get("symbols", [])
                    else:
                        new_strategy = StrategyModel(
                            id=uuid4(),
                            name=config["name"],
                            strategy_type=config["type"],
                            parameters=config.get("parameters", {}),
                            status=status_map.get(
                                config.get("status", "paused"),
                                StrategyStatus.PAUSED.value,
                            ),
                            symbols=config.get("symbols", []),
                        )
                        session.add(new_strategy)

                # Mark strategies not in YAML as stopped
                yaml_names = {c["name"] for c in self._strategies}
                all_result = await session.execute(select(StrategyModel))
                for s in all_result.scalars():
                    self._strategy_db_ids[s.name] = s.id
                    if s.name not in yaml_names and s.status != StrategyStatus.STOPPED.value:
                        s.status = StrategyStatus.STOPPED.value
                        self._logger.info("strategy_stopped_not_in_config", name=s.name)

                await session.commit()
                self._logger.info("strategies_synced_to_db", count=len(self._strategies))
        except Exception as e:
            self._logger.error("strategies_sync_failed", error=str(e))

    # =========================================================================
    # Daily Summary
    # =========================================================================

    async def _send_daily_summary(self) -> None:
        """Send daily summary notification after market close."""
        try:
            broker_positions = await self._broker.get_positions()
            await self._position_manager.sync_with_broker(broker_positions)
            positions = await self._position_manager.get_all_open_positions()
            pnl = await self._position_manager.get_portfolio_pnl()
            record_pnl(
                realized=float(pnl.get("realized_pnl", 0) or 0),
                unrealized=float(pnl.get("unrealized_pnl", 0) or 0),
            )
            await self._notification_service.send_daily_summary(positions, pnl)
            self._logger.info("daily_summary_sent", positions=len(positions))
        except Exception as e:
            self._logger.error("daily_summary_failed", error=str(e))

    # =========================================================================
    # Manual Execution (for testing / on-demand)
    # =========================================================================

    async def run_once(self, strategy_name: str | None = None) -> dict:
        """
        Run strategies once immediately (for testing or manual triggers).
        If strategy_name is provided, run only that strategy.
        Returns summary of the run.
        """
        results = {"signals": 0, "orders": 0, "errors": 0}

        targets = self._strategies
        if strategy_name:
            targets = [s for s in targets if s["name"] == strategy_name]

        for config in targets:
            if config["status"] not in ("active", "paused"):
                continue
            try:
                await self._execute_strategy(config)
                # Note: detailed counts are logged per run
            except Exception as e:
                results["errors"] += 1
                self._logger.error("manual_run_failed", name=config["name"], error=str(e))

        return results
