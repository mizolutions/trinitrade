"""
Risk Management Module — the most important code in the entire system.

A trading system without risk management is a gambling system. This
module sits between signals and order execution, acting as a gatekeeper
that can reject, resize, or approve every trade.

The philosophy: it's MUCH better to miss a profitable trade than to
take a catastrophic loss. Every check here is designed to prevent
the worst-case scenario, not optimize the best case.

Risk checks run in order (fail-fast):
1. Circuit breakers (global kill switches)
2. Daily loss limit
3. Max drawdown
4. Max open positions
5. Duplicate position check
6. Price validation
7. Position sizing (1% fixed fractional × confidence)
8. Concentration limits (max % per position)
8.5 Minimum executable notional (broker floor, #639; #568 bump policy)
9. Sector exposure (max positions per sector)
"""

import threading
from datetime import UTC, datetime
from decimal import ROUND_CEILING, ROUND_DOWN, Decimal

import structlog

from src.common.event_bus import event_bus
from src.common.models import AssetClass, OrderRequest, OrderSide, OrderType, Signal, TimeInForce
from src.config import get_settings

logger = structlog.get_logger()

# Sector classification for correlation-aware risk management.
# Highly correlated symbols in the same sector count against a shared limit.
SYMBOL_SECTOR: dict[str, str] = {
    # Technology
    "AAPL": "technology",
    "MSFT": "technology",
    "GOOGL": "technology",
    "META": "technology",
    "NVDA": "semiconductors",
    "AMZN": "consumer_tech",
    "TSLA": "automotive_ev",
    # Diversification
    "SPY": "index_etf",
    "QQQ": "index_etf",
    "JPM": "financials",
    "XOM": "energy",
    "AMD": "semiconductors",
    # Crypto (treated as one sector)
    "BTC/USD": "crypto",
    "ETH/USD": "crypto",
    "SOL/USD": "crypto",
}


class RiskManager:
    """
    Validates signals and calculates position sizes.

    Every signal passes through validate_signal() before becoming
    an order. If any risk check fails, the signal is rejected with
    a clear reason — logged for later analysis.

    The risk manager also maintains circuit breakers: global conditions
    that pause ALL trading when triggered (daily loss limit, consecutive
    losses, etc.).
    """

    def __init__(self) -> None:
        self._settings = get_settings()
        self._logger = logger.bind(component="risk_manager")

        # Circuit breaker state — resets daily at market open
        self._daily_pnl: Decimal = Decimal("0")
        self._daily_trades: int = 0
        self._consecutive_losses: int = 0
        self._circuit_breaker_active: bool = False
        self._peak_equity: Decimal = Decimal("0")
        self._last_reset: datetime = datetime.now(UTC)

        # Two-flag pattern for daily loss alert:
        # _daily_loss_alerted: True once the limit is crossed today (prevents repeat alerts)
        # _daily_loss_alert_pending: True until the async caller reads & emits the event
        self._daily_loss_alerted: bool = False
        self._daily_loss_alert_pending: bool = False

        # PRELIVE-P1-1 (#327): serialise mutations of counter state so the
        # invariant `_daily_pnl == sum(record_trade_result.pnl)` holds even
        # when callers come in from multiple threads (asyncio.to_thread, the
        # APScheduler worker pool, or an operator-injected REPL call during
        # an incident). In pure single-threaded asyncio sync `+=` is already
        # atomic, so this is defence-in-depth against future refactors and
        # cross-thread use, not a fix for an observed production bug.
        # RLock so a coroutine that already holds the lock can call into
        # another locked method without deadlocking.
        self._lock: threading.RLock = threading.RLock()

    def subscribe_events(self) -> None:
        """Subscribe to position events to track daily P&L in real time."""
        event_bus.subscribe("position.closed", self._on_position_closed)
        event_bus.subscribe("position.reduced", self._on_position_closed)

    async def _on_position_closed(self, **kwargs) -> None:
        """Update daily P&L and emit alert if daily loss limit is crossed."""
        try:
            realized_pnl = Decimal(str(kwargs.get("realized_pnl", "0")))
        except Exception:  # noqa: BLE001 — caller arg can be anything (legacy event payload)
            return

        self.record_trade_result(realized_pnl)

        if self._daily_loss_alert_pending:
            # Consume the flag and emit the alert event
            self._daily_loss_alert_pending = False
            account_equity = self._peak_equity if self._peak_equity > 0 else Decimal("100000")
            max_daily_loss = account_equity * Decimal(str(self._settings.risk_max_daily_loss_pct))
            await event_bus.emit(
                "risk.daily_loss_limit_hit",
                daily_pnl=str(self._daily_pnl),
                limit=str(max_daily_loss),
                limit_pct=str(self._settings.risk_max_daily_loss_pct),
            )

    async def validate_signal(
        self,
        signal: Signal,
        account_equity: Decimal,
        current_price: Decimal,
        open_positions: list[dict],
        atr_value: Decimal | None = None,
    ) -> tuple[bool, OrderRequest | None, str]:
        """
        The main entry point: validate a signal and produce an order (or rejection).

        Returns:
            (approved, order_request, reason)
            - If approved: (True, OrderRequest, "approved")
            - If rejected: (False, None, "reason for rejection")

        This method is deliberately verbose in its logging — when you're
        debugging why a trade wasn't taken at 3am, you'll thank yourself.
        """
        active_positions = [p for p in open_positions if p.get("is_open", True)]

        # BUG-RISK-A: fail-closed on invalid equity. Without this, a stale or
        # broker-error account_equity of 0/negative makes max_daily_loss = 0
        # and the daily-loss check trips spuriously (or the sizing math goes
        # negative). Reject the signal cleanly instead of polluting state.
        if account_equity is None or account_equity <= 0:
            reason = f"Invalid account_equity: {account_equity}"
            self._logger.warning(
                "signal_rejected",
                reason=reason,
                signal_id=str(signal.id),
                symbol=signal.symbol,
            )
            return False, None, reason

        # === PRE-TRADE CHECKS 1-6 (fail-fast, in order) ===
        reason = await self._run_pretrade_checks(
            signal, account_equity, current_price, active_positions
        )
        if reason is not None:
            return False, None, reason

        # === CHECK 7: Position Sizing ===
        quantity, position_reason = self._calculate_position_size(
            account_equity=account_equity,
            current_price=current_price,
            atr_value=atr_value,
            signal=signal,
        )
        if quantity <= 0:
            return False, None, f"Position size too small: {position_reason}"

        # === CHECK 8: Concentration Limit (resize down instead of rejecting) ===
        max_position_value = account_equity * Decimal(str(self._settings.risk_max_position_pct))
        position_value = quantity * current_price
        resized_for_concentration = False
        original_quantity = quantity
        if position_value > max_position_value:
            quantity = max_position_value / current_price
            resized_for_concentration = True
            self._logger.info(
                "position_resized",
                symbol=signal.symbol,
                original_value=str(position_value),
                max_allowed=str(max_position_value),
                new_quantity=str(quantity),
            )

        # === CHECK 8.5: Minimum executable notional (#639 / #568 policy) ===
        # The broker rejects orders below a minimum cost basis (Alpaca: $1,
        # error 40310000). With small capital the 1%-of-equity sizing can fall
        # under that floor; the first organic fire (2026-06-11, NVDA @ ~$0.61
        # notional) was approved here and then failed 3x at the broker.
        # Evaluated AFTER the concentration resize, since that can only lower
        # the notional. Policy (RISK_ALLOW_MIN_NOTIONAL_BUMP, #568 / ADR-012):
        #   reject (default): clean up-front reject, preserving #639.
        #   bump: raise the quantity to the smallest lot that clears the floor,
        #         but only when that still fits the concentration cap; else
        #         reject (can't execute safely with this capital at this price).
        min_notional = Decimal(str(self._settings.risk_min_order_notional))
        final_notional = quantity * current_price
        bumped_for_min_notional = False
        if final_notional < min_notional:
            bumped_quantity = (
                self._bump_to_min_notional(current_price, min_notional)
                if self._settings.risk_allow_min_notional_bump
                else Decimal("0")
            )
            bumped_notional = bumped_quantity * current_price
            if bumped_quantity > 0 and bumped_notional <= max_position_value:
                # original_quantity already holds the CHECK-7 sizing output (a
                # successful bump implies the concentration resize did NOT run,
                # since that only triggers when notional > max_position_value).
                self._logger.info(
                    "position_bumped_to_min_notional",
                    symbol=signal.symbol,
                    original_quantity=str(quantity),
                    bumped_quantity=str(bumped_quantity),
                    notional=str(bumped_notional),
                    min_notional=str(min_notional),
                )
                quantity = bumped_quantity
                final_notional = bumped_notional
                bumped_for_min_notional = True
            else:
                if self._settings.risk_allow_min_notional_bump:
                    reason = (
                        f"Order notional {final_notional:.2f} below broker minimum "
                        f"{min_notional:.2f}; bump would exceed concentration cap "
                        f"{max_position_value:.2f} (insufficient capital at this price)"
                    )
                else:
                    reason = (
                        f"Order notional {final_notional:.2f} below broker minimum "
                        f"{min_notional:.2f} (insufficient capital for this price)"
                    )
                self._logger.info(
                    "signal_rejected",
                    reason=reason,
                    signal_id=str(signal.id),
                    symbol=signal.symbol,
                    notional=str(final_notional),
                    min_notional=str(min_notional),
                )
                return False, None, reason

        # === CHECK 9: Sector Exposure ===
        signal_sector = SYMBOL_SECTOR.get(signal.symbol, "unknown")
        if reason := self._check_sector_exposure(signal, signal_sector, active_positions):
            return False, None, reason

        # === ALL CHECKS PASSED — build OrderRequest ===
        order = self._build_order(
            signal,
            current_price,
            quantity,
            atr_value,
            position_reason,
            signal_sector,
            account_equity=account_equity,
            resized_for_concentration=resized_for_concentration,
            original_quantity=original_quantity,
            bumped_for_min_notional=bumped_for_min_notional,
        )
        self._logger.info(
            "signal_approved",
            symbol=signal.symbol,
            side=order.side.value,
            quantity=str(quantity),
            position_value=str(quantity * current_price),
            stop_loss=str(order.stop_price) if order.stop_price else "none",
        )
        return True, order, "approved"

    # ----------------------------------------------------------- Pre-trade checks
    async def _run_pretrade_checks(
        self,
        signal: Signal,
        account_equity: Decimal,
        current_price: Decimal,
        active_positions: list[dict],
    ) -> str | None:
        """Run checks 1–6 in order; return rejection reason or ``None`` if all pass."""
        # CHECK 1: Circuit Breakers
        if self._circuit_breaker_active:
            reason = "Circuit breaker active \u2014 all trading paused"
            self._logger.warning("signal_rejected", reason=reason, signal_id=str(signal.id))
            return reason

        # CHECK 2: Daily Loss Limit
        # BUG-RISK-B: a negative risk_max_daily_loss_pct (config corruption or
        # bad env override) would invert the comparison and the circuit breaker
        # would never fire. Clamp to absolute value so the guard is one-sided.
        daily_loss_pct = abs(Decimal(str(self._settings.risk_max_daily_loss_pct)))
        max_daily_loss = account_equity * daily_loss_pct
        if self._daily_pnl < -max_daily_loss:
            self._circuit_breaker_active = True
            reason = f"Daily loss limit reached: {self._daily_pnl} < -{max_daily_loss}"
            self._logger.warning("circuit_breaker_triggered", reason=reason)
            await event_bus.emit("risk.circuit_breaker", reason=reason)
            return reason

        # CHECK 3: Max Drawdown
        if self._peak_equity > 0:
            drawdown = (self._peak_equity - account_equity) / self._peak_equity
            max_dd = Decimal(str(self._settings.risk_max_drawdown_pct))
            if drawdown > max_dd:
                self._circuit_breaker_active = True
                reason = f"Max drawdown exceeded: {drawdown:.2%} > {max_dd:.2%}"
                self._logger.warning("circuit_breaker_triggered", reason=reason)
                await event_bus.emit("risk.circuit_breaker", reason=reason)
                return reason

        # CHECK 4: Max Open Positions
        max_count = self._settings.risk_max_open_positions
        if len(active_positions) >= max_count:
            reason = f"Max open positions reached: {len(active_positions)}/{max_count}"
            self._logger.info(
                "signal_rejected", reason=reason, signal_id=str(signal.id), symbol=signal.symbol
            )
            return reason

        # CHECK 5: Duplicate / Short-sell guard
        existing = next((p for p in active_positions if p["symbol"] == signal.symbol), None)
        action = signal.action.value
        if existing and action == "buy":
            reason = f"Already have an open position in {signal.symbol}"
            self._logger.info(
                "signal_rejected", reason=reason, signal_id=str(signal.id), symbol=signal.symbol
            )
            return reason
        if not existing and action == "sell":
            # Alpaca rejects fractional short sells (code 42210000). We don't support shorting.
            reason = f"No open position to sell in {signal.symbol}"
            self._logger.info(
                "signal_rejected", reason=reason, signal_id=str(signal.id), symbol=signal.symbol
            )
            return reason

        # CHECK 6: Price Validation
        if current_price <= 0:
            self._logger.info(
                "signal_rejected",
                reason="invalid_current_price",
                signal_id=str(signal.id),
                symbol=signal.symbol,
                current_price=str(current_price),
            )
            return "Invalid current price: must be > 0"

        return None

    def _check_sector_exposure(
        self, signal: Signal, signal_sector: str, active_positions: list[dict]
    ) -> str | None:
        """Check sector concentration; return reason or ``None``."""
        if signal.action.value != "buy" or signal_sector == "unknown":
            return None
        sector_count = sum(
            1 for p in active_positions if SYMBOL_SECTOR.get(p["symbol"], "") == signal_sector
        )
        max_sector = self._settings.risk_max_sector_exposure
        if sector_count >= max_sector:
            reason = (
                f"Sector exposure limit: {sector_count}/{max_sector} "
                f"positions in '{signal_sector}' sector"
            )
            self._logger.info(
                "signal_rejected", reason=reason, signal_id=str(signal.id), symbol=signal.symbol
            )
            return reason
        return None

    def _build_order(
        self,
        signal: Signal,
        current_price: Decimal,
        quantity: Decimal,
        atr_value: Decimal | None,
        position_reason: str,
        signal_sector: str,
        *,
        account_equity: Decimal | None = None,
        resized_for_concentration: bool = False,
        original_quantity: Decimal | None = None,
        bumped_for_min_notional: bool = False,
    ) -> OrderRequest:
        """Construct the OrderRequest after all checks pass."""
        # Default stop-loss: 2x ATR below entry; take-profit: 3x ATR above (1.5R).
        stop_loss_price = signal.stop_loss
        if stop_loss_price is None and atr_value:
            stop_loss_price = current_price - (atr_value * 2)
        take_profit_price = signal.take_profit
        if take_profit_price is None and atr_value:
            take_profit_price = current_price + (atr_value * 3)

        side = OrderSide.BUY if signal.action.value == "buy" else OrderSide.SELL

        # B4: validate stop/TP are on the correct side of entry. A strategy
        # passing inconsistent levels (e.g. BUY with stop above entry) would
        # otherwise be sent to the broker as-is. Drop bad values + log so
        # the system trades naked rather than with an inverted bracket that
        # triggers immediately and locks in a loss.
        if side == OrderSide.BUY:
            if stop_loss_price is not None and stop_loss_price >= current_price:
                self._logger.warning(
                    "invalid_stop_dropped",
                    symbol=signal.symbol,
                    side="buy",
                    current_price=str(current_price),
                    stop_loss=str(stop_loss_price),
                    reason="stop_loss must be < entry for BUY",
                )
                stop_loss_price = None
            if take_profit_price is not None and take_profit_price <= current_price:
                self._logger.warning(
                    "invalid_take_profit_dropped",
                    symbol=signal.symbol,
                    side="buy",
                    current_price=str(current_price),
                    take_profit=str(take_profit_price),
                    reason="take_profit must be > entry for BUY",
                )
                take_profit_price = None
        else:  # SELL
            if stop_loss_price is not None and stop_loss_price <= current_price:
                self._logger.warning(
                    "invalid_stop_dropped",
                    symbol=signal.symbol,
                    side="sell",
                    current_price=str(current_price),
                    stop_loss=str(stop_loss_price),
                    reason="stop_loss must be > entry for SELL",
                )
                stop_loss_price = None
            if take_profit_price is not None and take_profit_price >= current_price:
                self._logger.warning(
                    "invalid_take_profit_dropped",
                    symbol=signal.symbol,
                    side="sell",
                    current_price=str(current_price),
                    take_profit=str(take_profit_price),
                    reason="take_profit must be < entry for SELL",
                )
                take_profit_price = None

        # For crypto, use GTC; for stocks, use DAY
        tif = TimeInForce.GTC if signal.asset_class == AssetClass.CRYPTO else TimeInForce.DAY

        # Slippage guard: when risk_max_slippage_bps > 0, convert MARKET to a
        # marketable LIMIT so the broker can't fill us further than the
        # configured tolerance. The 1%-of-equity sizing assumes ~current price;
        # an unbounded MARKET fill in a thin book breaks that contract.
        slippage_bps = float(getattr(self._settings, "risk_max_slippage_bps", 0.0) or 0.0)
        order_type = OrderType.MARKET
        limit_price: Decimal | None = None
        if slippage_bps > 0:
            tol = current_price * Decimal(str(slippage_bps)) / Decimal("10000")
            limit_price = current_price + tol if side == OrderSide.BUY else current_price - tol
            order_type = OrderType.LIMIT

        # B5: when concentration check resized the order down, the effective
        # risk-per-trade is no longer the nominal 1%. Recompute it so dashboards
        # and downstream PnL reconciliation see the truth. The #568 bump-to-min
        # path raises it ABOVE nominal, so recompute there too.
        adjusted = resized_for_concentration or bumped_for_min_notional
        if adjusted and account_equity and account_equity > 0:
            position_value = quantity * current_price
            risk_per_trade_pct = float(position_value / account_equity)
        else:
            risk_per_trade_pct = 0.01

        metadata: dict = {
            "strategy": signal.strategy_name,
            "confidence": float(signal.confidence),
            "confidence_scale": round(0.5 + signal.confidence * 0.5, 3),
            "stop_loss": float(stop_loss_price) if stop_loss_price else None,
            "take_profit": float(take_profit_price) if take_profit_price else None,
            "risk_per_trade_pct": risk_per_trade_pct,
            "sizing_method": position_reason,
            "sector": signal_sector,
            "slippage_cap_bps": slippage_bps if slippage_bps > 0 else None,
        }
        if resized_for_concentration:
            metadata["resized_for_concentration"] = True
            metadata["original_quantity"] = (
                str(original_quantity) if original_quantity is not None else None
            )
        if bumped_for_min_notional:
            metadata["bumped_for_min_notional"] = True
            metadata["original_quantity"] = (
                str(original_quantity) if original_quantity is not None else None
            )

        return OrderRequest(
            signal_id=signal.id,
            symbol=signal.symbol,
            asset_class=signal.asset_class,
            side=side,
            order_type=order_type,
            quantity=quantity,
            limit_price=limit_price,
            stop_price=stop_loss_price,
            take_profit_price=take_profit_price,
            time_in_force=tif,
            metadata=metadata,
        )

    def _calculate_position_size(
        self,
        account_equity: Decimal,
        current_price: Decimal,
        atr_value: Decimal | None,
        signal: Signal,
    ) -> tuple[Decimal, str]:
        """
        Calculate position size using 1% Fixed Fractional method with ATR,
        scaled by signal confidence.

        Base risk: 1% of equity per trade.
        Confidence scaling: position *= lerp(0.5, 1.0, confidence)
          - confidence 0.5 (minimum) → 50% of base size
          - confidence 0.75 → 75% of base size
          - confidence 1.0 → 100% of base size

        This means:
        - Wide stops (volatile stock) → smaller position
        - Tight stops (stable stock) → larger position
        - Weak signals → half size; strong signals → full size
        - Account grows → positions grow proportionally
        """
        risk_amount = account_equity * Decimal("0.01")  # 1% of equity

        # Scale risk by confidence: map [0.0, 1.0] → [0.5, 1.0]
        confidence = Decimal(str(signal.confidence))
        confidence_scale = Decimal("0.5") + confidence * Decimal("0.5")
        risk_amount = risk_amount * confidence_scale

        # BUG-RISK-D: position size MUST round down. Default ROUND_HALF_EVEN can
        # round 0.0015 → 0.002 and silently exceed the 1%-of-equity contract.
        # ROUND_DOWN guarantees the resulting position is <= computed risk.
        if atr_value and atr_value > 0:
            # ATR-based: risk_amount / (stop_distance)
            stop_distance = atr_value * 2  # 2x ATR stop
            quantity = risk_amount / stop_distance
            sizing_method = f"atr_confidence_{float(confidence_scale):.2f}"
            return quantity.quantize(Decimal("0.001"), rounding=ROUND_DOWN), sizing_method
        else:
            # Fallback: risk_amount / current_price (simple % of equity)
            if current_price <= 0:
                return Decimal("0"), "invalid_price"
            quantity = risk_amount / current_price
            sizing_method = f"equity_pct_confidence_{float(confidence_scale):.2f}"
            return quantity.quantize(Decimal("0.001"), rounding=ROUND_DOWN), sizing_method

    def _bump_to_min_notional(self, current_price: Decimal, min_notional: Decimal) -> Decimal:
        """Smallest 0.001-lot quantity whose notional clears ``min_notional``.

        #568 policy helper (CHECK 8.5, bump mode). Rounds the raw quantity UP to
        the 0.001 lot step that ``_calculate_position_size`` quantizes to, so the
        resulting ``quantity * current_price`` lands at or just above the broker
        floor (never under it). Returns 0 for a non-positive price. The caller is
        responsible for the concentration guard — this only computes the lot.
        """
        if current_price <= 0:
            return Decimal("0")
        lot = Decimal("0.001")
        raw_lots = (min_notional / current_price) / lot
        return raw_lots.to_integral_value(rounding=ROUND_CEILING) * lot

    def record_trade_result(self, pnl: Decimal) -> None:
        """
        Update risk state after a trade completes.
        Call this when an order fills to maintain circuit breaker state.

        After calling this, check `daily_loss_alert_pending` and emit the
        'risk.daily_loss_limit_hit' event if True (the caller must be async).
        """
        # PRELIVE-P1-1 (#327): hold the lock for the entire critical section
        # so the counter, consecutive-losses streak, daily-loss flag, and
        # circuit-breaker flag all update as one atomic transition. Releasing
        # mid-update would let a concurrent caller observe a half-updated
        # state (e.g. counter incremented but streak reset still pending).
        with self._lock:
            self._daily_pnl += pnl
            self._daily_trades += 1

            if pnl < 0:
                self._consecutive_losses += 1
            else:
                self._consecutive_losses = 0

            # Check daily loss limit — alert once per day when threshold is first crossed
            account_equity = self._peak_equity if self._peak_equity > 0 else Decimal("100000")
            max_daily_loss = account_equity * Decimal(str(self._settings.risk_max_daily_loss_pct))
            if self._daily_pnl < -max_daily_loss and not self._daily_loss_alerted:
                self._daily_loss_alerted = True
                self._daily_loss_alert_pending = True
                self._logger.warning(
                    "daily_loss_limit_crossed",
                    daily_pnl=str(self._daily_pnl),
                    limit=str(max_daily_loss),
                )

            # 5 consecutive losses triggers circuit breaker
            if self._consecutive_losses >= 5:
                self._circuit_breaker_active = True
                self._logger.warning(
                    "circuit_breaker_triggered",
                    reason=f"5 consecutive losses, daily P&L: {self._daily_pnl}",
                )

    def update_peak_equity(self, equity: Decimal) -> None:
        """Track peak equity for drawdown calculation.

        RISK-PEAK: ignore non-positive equity. A bogus 0/negative value (broker
        outage, deserialization bug) would otherwise either no-op silently when
        peak is already higher (acceptable) or, if called before any peak is
        set, leave peak at 0 forever — disabling the drawdown check entirely.
        """
        if equity is None or equity <= 0:
            self._logger.warning("update_peak_equity_ignored", equity=str(equity))
            return
        # PRELIVE-P1-1 (#327): compare-and-set must be atomic so two
        # concurrent equity reports cannot race past each other and leave
        # `_peak_equity` set to the lower of the two values.
        with self._lock:
            if equity > self._peak_equity:
                self._peak_equity = equity

    @property
    def daily_loss_alert_pending(self) -> bool:
        """True if daily loss limit was crossed and not yet consumed.

        BUG-RISK-E: previously this had a side-effect (auto-reset on read),
        which races with the `_on_position_closed` consumer. Two callers
        observing the property would see True+False non-deterministically.
        Now it is a pure read; callers must call ``consume_daily_loss_alert()``
        when they take ownership of emitting the event.
        """
        return self._daily_loss_alert_pending

    def consume_daily_loss_alert(self) -> bool:
        """Atomically take ownership of the pending daily-loss alert.

        Returns True exactly once after the limit is crossed, False thereafter
        until the next ``reset_daily()``. Single-consumer contract — the caller
        that gets True is responsible for emitting the alert event.
        """
        if self._daily_loss_alert_pending:
            self._daily_loss_alert_pending = False
            return True
        return False

    def reset_daily(self) -> None:
        """Reset daily counters — call at market open."""
        # PRELIVE-P1-1 (#327): hold the lock so a fill arriving at the
        # exact same instant as the daily reset cannot leave the counter
        # in a state where the new pnl was applied to the old day.
        with self._lock:
            self._daily_pnl = Decimal("0")
            self._daily_trades = 0
            self._consecutive_losses = 0
            self._circuit_breaker_active = False
            self._daily_loss_alerted = False
            self._daily_loss_alert_pending = False
            self._last_reset = datetime.now(UTC)
        self._logger.info("daily_risk_counters_reset")

    def halt(self, reason: str) -> bool:
        """Emergency stop — set the circuit breaker.

        PRELIVE-P0-2 (#322). Fast-path kill switch for operators. While
        active, every new signal is rejected at CHECK 1 in
        ``check_signal``. Open positions are NOT touched; the operator
        runs ``scripts/rollback_to_paper.sh`` or the broker's cancel-all
        endpoint separately if they also want to flatten.

        Returns ``True`` if the call flipped the flag, ``False`` if the
        breaker was already active (idempotent — safe to retry).
        """
        was_active = self._circuit_breaker_active
        self._circuit_breaker_active = True
        if not was_active:
            self._logger.warning("trading_halted_by_operator", reason=reason)
        return not was_active

    def resume(self) -> bool:
        """Clear the circuit breaker after an operator halt.

        PRELIVE-P0-2 (#322). Counterpart to ``halt``. Does NOT clear
        daily PnL / drawdown state — if the breaker tripped because of
        a real loss-limit hit, the next ``check_signal`` call will
        immediately re-arm it. Call ``reset_daily`` if a full reset is
        intended.

        Returns ``True`` if the call cleared the flag, ``False`` if it
        was already cleared.
        """
        was_active = self._circuit_breaker_active
        self._circuit_breaker_active = False
        if was_active:
            self._logger.warning("trading_resumed_by_operator")
        return was_active

    @property
    def status(self) -> dict:
        """Current risk manager state — useful for dashboard display."""
        return {
            "circuit_breaker_active": self._circuit_breaker_active,
            "daily_pnl": str(self._daily_pnl),
            "daily_trades": self._daily_trades,
            "consecutive_losses": self._consecutive_losses,
            "peak_equity": str(self._peak_equity),
            "last_reset": self._last_reset.isoformat(),
        }
