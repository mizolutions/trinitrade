"""
Order Management System (OMS) — manages the full lifecycle of trade orders.

This is the state machine that tracks every order from creation to
completion. Each state transition is validated, persisted, and
broadcast via events.

State Machine:
    PENDING ──submit──▶ SUBMITTED ──accept──▶ ACCEPTED ──fill──▶ FILLED
                  │                     │                 │
                  └──reject──▶ REJECTED │    ├──partial──▶ PARTIAL_FILL ──▶ FILLED
                                        │                 │
                                        └──cancel──▶ CANCELLED
                                                          ▲
                                        ──expire──▶ EXPIRED
                                                          ▲
                                        (from any active state)

Valid transitions are explicitly defined — any illegal transition
(e.g., FILLED → PENDING) raises an error immediately.

Design decisions:
- State transitions are explicit methods, not a generic set_status()
- Every transition emits an event (audit trail, notifications)
- All DB writes happen inside the transition methods
- The OMS does NOT talk to brokers — the caller does that
"""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID, uuid4

import structlog
from sqlalchemy import select

from src.common.database import OrderModel, TradeLogModel, async_session_factory
from src.common.event_bus import event_bus
from src.common.models import (
    OrderRequest,
    OrderStatus,
)

logger = structlog.get_logger()

# =============================================================================
# Valid State Transitions
# =============================================================================

VALID_TRANSITIONS: dict[OrderStatus, set[OrderStatus]] = {
    OrderStatus.PENDING: {
        OrderStatus.SUBMITTED,
        OrderStatus.REJECTED,
        OrderStatus.CANCELLED,
    },
    OrderStatus.SUBMITTED: {
        OrderStatus.ACCEPTED,
        OrderStatus.FILLED,
        OrderStatus.PARTIALLY_FILLED,
        OrderStatus.REJECTED,
        OrderStatus.CANCELLED,
    },
    OrderStatus.ACCEPTED: {
        OrderStatus.FILLED,
        OrderStatus.PARTIALLY_FILLED,
        OrderStatus.CANCELLED,
        OrderStatus.EXPIRED,
    },
    OrderStatus.PARTIALLY_FILLED: {
        # BUG-OM-E (companion): brokers may emit multiple partial fills before
        # the final FILLED — allow PARTIAL→PARTIAL so each chunk can be
        # accumulated by mark_partially_filled().
        OrderStatus.PARTIALLY_FILLED,
        OrderStatus.FILLED,
        OrderStatus.CANCELLED,
    },
    # Terminal states — no transitions out
    OrderStatus.FILLED: set(),
    OrderStatus.CANCELLED: set(),
    OrderStatus.REJECTED: set(),
    OrderStatus.EXPIRED: set(),
}


class InvalidTransitionError(Exception):
    """Raised when attempting an illegal state transition."""


class OrderNotFoundError(Exception):
    """Raised when an order is not found in the database."""


class InvalidFillError(Exception):
    """Raised when a fill payload is invalid (negative qty/price, over-fill)."""


# =============================================================================
# Order Manager
# =============================================================================


class OrderManager:
    """
    Manages the lifecycle of trade orders.

    Usage:
        om = OrderManager()

        # Create a new order from a risk-approved request
        order_id = await om.create_order(order_request)

        # Submit to broker (after broker.submit_order succeeds)
        await om.mark_submitted(order_id, broker_order_id="abc-123")

        # Broker confirms fill
        await om.mark_filled(order_id, filled_qty=10, filled_price=Decimal("150.25"))

        # Or cancel
        await om.cancel_order(order_id, reason="User requested")
    """

    def __init__(self) -> None:
        self._logger = logger.bind(component="order_manager")
        # CAP-4: short-lived cache for the default list_orders() page (the
        # dashboard hot path). Keyed by (limit, offset) when no filters are
        # set; filtered queries bypass the cache.
        # BUG-OM-F: cap entries to avoid unbounded growth from arbitrary
        # (limit, offset) combinations. The dashboard uses ~1-2 distinct keys.
        self._list_cache: dict[tuple[int, int], list[dict]] = {}
        self._list_cache_ts: dict[tuple[int, int], float] = {}
        self._list_cache_ttl: float = 1.5
        self._list_cache_max_entries: int = 8
        self._list_lock: object | None = None  # asyncio.Lock, lazy

    # =========================================================================
    # Order Creation
    # =========================================================================

    async def create_order(self, request: OrderRequest) -> UUID:
        """
        Create a new order from a risk-approved OrderRequest.
        Persists to DB with status PENDING and emits order.created event.
        Returns the order ID.
        """
        order_id = request.id

        async with async_session_factory() as session:
            db_order = OrderModel(
                id=order_id,
                signal_id=request.signal_id,
                symbol=request.symbol,
                asset_class=request.asset_class.value,
                side=request.side.value,
                order_type=request.order_type.value,
                status=OrderStatus.PENDING.value,
                quantity=request.quantity,
                limit_price=request.limit_price,
                stop_price=request.stop_price,
                time_in_force=request.time_in_force.value,
                metadata_json=request.metadata,
            )
            session.add(db_order)
            await session.commit()

        self._logger.info(
            "order_created",
            order_id=str(order_id),
            symbol=request.symbol,
            side=request.side.value,
            type=request.order_type.value,
            quantity=str(request.quantity),
        )

        await self._log_event(
            order_id,
            "created",
            {
                "symbol": request.symbol,
                "side": request.side.value,
                "order_type": request.order_type.value,
                "quantity": str(request.quantity),
                "limit_price": str(request.limit_price) if request.limit_price else None,
            },
        )

        await event_bus.emit(
            "order.created",
            order_id=order_id,
            symbol=request.symbol,
            side=request.side.value,
            quantity=str(request.quantity),
        )

        return order_id

    # =========================================================================
    # State Transitions
    # =========================================================================

    async def mark_submitted(self, order_id: UUID, broker_order_id: str) -> None:
        """
        Transition: PENDING → SUBMITTED
        Called after the broker accepts the order.
        """
        await self._transition(
            order_id=order_id,
            to_status=OrderStatus.SUBMITTED,
            updates={
                "broker_order_id": broker_order_id,
                "submitted_at": datetime.now(UTC),
            },
            event_name="order.submitted",
            event_data={"broker_order_id": broker_order_id},
        )

    async def mark_accepted(self, order_id: UUID) -> None:
        """
        Transition: SUBMITTED → ACCEPTED
        Broker confirms the order is working on the exchange.
        """
        await self._transition(
            order_id=order_id,
            to_status=OrderStatus.ACCEPTED,
            event_name="order.accepted",
        )

    async def mark_partially_filled(
        self,
        order_id: UUID,
        filled_qty: Decimal,
        filled_price: Decimal,
    ) -> None:
        """
        Transition: SUBMITTED/ACCEPTED → PARTIALLY_FILLED

        ``filled_qty`` is the size of THIS partial fill (not the cumulative
        total). The OMS accumulates it onto ``filled_quantity`` and recomputes
        ``filled_avg_price`` as the volume-weighted average across all fills
        seen so far for this order.

        BUG-OM-D: validates positive qty/price and rejects cumulative
        over-fills (with the same 0.1% slack used by ``mark_filled``).
        BUG-OM-E: previously SET filled_quantity = filled_qty, silently
        clobbering earlier partial fills (3-share fill followed by 4-share
        fill stored as 4, not 7). Now accumulates.
        """
        if filled_qty <= 0:
            raise InvalidFillError(f"filled_qty must be positive, got {filled_qty}")
        if filled_price <= 0:
            raise InvalidFillError(f"filled_price must be positive, got {filled_price}")

        order = await self.get_order(order_id)
        if order is None:
            raise OrderNotFoundError(f"Order {order_id} not found")

        order_qty = Decimal(str(order["quantity"]))
        prev_filled = Decimal(str(order.get("filled_quantity") or "0"))
        prev_avg = (
            Decimal(str(order["filled_avg_price"]))
            if order.get("filled_avg_price")
            else Decimal("0")
        )
        new_total = prev_filled + filled_qty

        # BUG-OM-D: cumulative over-fill guard, 0.1% slack for float noise.
        max_qty = order_qty * Decimal("1.001")
        if new_total > max_qty:
            raise InvalidFillError(
                f"Over-fill rejected on partial: cumulative={new_total} "
                f"exceeds order quantity={order_qty} (max with 0.1% slack: {max_qty})"
            )

        # BUG-OM-E: volume-weighted average across all partials.
        if prev_filled > 0:
            new_avg = (prev_filled * prev_avg + filled_qty * filled_price) / new_total
        else:
            new_avg = filled_price

        await self._transition(
            order_id=order_id,
            to_status=OrderStatus.PARTIALLY_FILLED,
            updates={
                "filled_quantity": new_total,
                "filled_avg_price": new_avg,
            },
            event_name="order.partially_filled",
            event_data={
                "fill_quantity": str(filled_qty),
                "fill_price": str(filled_price),
                "cumulative_filled_quantity": str(new_total),
                "cumulative_avg_price": str(new_avg),
            },
        )

    async def mark_filled(
        self,
        order_id: UUID,
        filled_qty: Decimal,
        filled_price: Decimal,
    ) -> None:
        """
        Transition: SUBMITTED/ACCEPTED/PARTIALLY_FILLED → FILLED (terminal)
        The order has been completely filled.

        BUG-OM-B guard: rejects over-fills (filled_qty > order.quantity)
        with a small 0.1%% slack for float-rounding. Pulls the current
        order quantity from the DB before delegating to _transition.
        """
        if filled_qty <= 0:
            raise InvalidFillError(f"filled_qty must be positive, got {filled_qty}")
        if filled_price <= 0:
            raise InvalidFillError(f"filled_price must be positive, got {filled_price}")
        order = await self.get_order(order_id)
        if order is not None:
            order_qty = Decimal(str(order["quantity"]))
            # Allow 0.1%% tolerance for float-to-decimal rounding noise.
            max_qty = order_qty * Decimal("1.001")
            if filled_qty > max_qty:
                raise InvalidFillError(
                    f"Over-fill rejected: filled_qty={filled_qty} exceeds "
                    f"order quantity={order_qty} (max with 0.1%% slack: {max_qty})"
                )
        await self._transition(
            order_id=order_id,
            to_status=OrderStatus.FILLED,
            updates={
                "filled_quantity": filled_qty,
                "filled_avg_price": filled_price,
                "filled_at": datetime.now(UTC),
            },
            event_name="order.filled",
            event_data={
                "filled_quantity": str(filled_qty),
                "filled_avg_price": str(filled_price),
            },
        )

    async def mark_rejected(self, order_id: UUID, reason: str) -> None:
        """
        Transition: PENDING/SUBMITTED → REJECTED (terminal)
        The broker refused the order.
        """
        await self._transition(
            order_id=order_id,
            to_status=OrderStatus.REJECTED,
            updates={"error_message": reason},
            event_name="order.rejected",
            event_data={"reason": reason},
        )

    async def cancel_order(self, order_id: UUID, reason: str = "User requested") -> bool:
        """
        Transition: any active state → CANCELLED (terminal)
        Returns True if cancelled, False if already in terminal state.
        """
        order = await self.get_order(order_id)
        if order is None:
            raise OrderNotFoundError(f"Order {order_id} not found")

        current_status = OrderStatus(order["status"])
        if current_status.is_terminal:
            self._logger.info(
                "cancel_skipped_terminal",
                order_id=str(order_id),
                status=current_status.value,
            )
            return False

        await self._transition(
            order_id=order_id,
            to_status=OrderStatus.CANCELLED,
            updates={
                "cancelled_at": datetime.now(UTC),
                "error_message": reason,
            },
            event_name="order.cancelled",
            event_data={"reason": reason},
        )
        return True

    async def mark_expired(self, order_id: UUID) -> None:
        """
        Transition: ACCEPTED → EXPIRED (terminal)
        The order's time-in-force window has passed.
        """
        await self._transition(
            order_id=order_id,
            to_status=OrderStatus.EXPIRED,
            event_name="order.expired",
        )

    # =========================================================================
    # Queries
    # =========================================================================

    async def get_order(self, order_id: UUID) -> dict | None:
        """Get a single order by ID. Returns dict or None."""
        async with async_session_factory() as session:
            result = await session.execute(select(OrderModel).where(OrderModel.id == order_id))
            order = result.scalar_one_or_none()
            if order is None:
                return None
            return self._to_dict(order)

    async def get_order_by_broker_id(self, broker_order_id: str) -> dict | None:
        """Look up an order by the broker's order ID."""
        async with async_session_factory() as session:
            result = await session.execute(
                select(OrderModel).where(OrderModel.broker_order_id == broker_order_id)
            )
            order = result.scalar_one_or_none()
            if order is None:
                return None
            return self._to_dict(order)

    async def list_orders(
        self,
        symbol: str | None = None,
        status: str | None = None,
        side: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[dict]:
        """
        List orders with optional filters. Returns most recent first.

        The unfiltered default page (no symbol/status/side) is cached for
        ``self._list_cache_ttl`` seconds with single-flight coalescing — that
        path is the dashboard hot loop and dominates list_orders() traffic.
        Filtered queries skip the cache.
        """
        import asyncio as _asyncio
        import time as _time

        key = (limit, offset)
        is_default = symbol is None and status is None and side is None

        if is_default:
            now = _time.monotonic()
            cached = self._list_cache.get(key)
            ts = self._list_cache_ts.get(key, 0.0)
            if cached is not None and (now - ts) < self._list_cache_ttl:
                return cached
            if self._list_lock is None:
                self._list_lock = _asyncio.Lock()

        async def _fetch() -> list[dict]:
            async with async_session_factory() as session:
                query = select(OrderModel)
                if symbol:
                    query = query.where(OrderModel.symbol == symbol)
                if status:
                    query = query.where(OrderModel.status == status)
                if side:
                    query = query.where(OrderModel.side == side)
                query = query.order_by(OrderModel.created_at.desc())
                query = query.limit(limit).offset(offset)
                result = await session.execute(query)
                orders = result.scalars().all()
                return [self._to_dict(o) for o in orders]

        if not is_default:
            return await _fetch()

        async with self._list_lock:  # type: ignore[arg-type]
            now = _time.monotonic()
            cached = self._list_cache.get(key)
            ts = self._list_cache_ts.get(key, 0.0)
            if cached is not None and (now - ts) < self._list_cache_ttl:
                return cached
            result_list = await _fetch()
            # BUG-OM-F: evict the oldest entry when over capacity to prevent
            # unbounded memory growth from many distinct (limit, offset) keys.
            if (
                len(self._list_cache) >= self._list_cache_max_entries
                and key not in self._list_cache
            ):
                oldest_key = min(self._list_cache_ts, key=self._list_cache_ts.get)  # type: ignore[arg-type]
                self._list_cache.pop(oldest_key, None)
                self._list_cache_ts.pop(oldest_key, None)
            self._list_cache[key] = result_list
            self._list_cache_ts[key] = _time.monotonic()
            return result_list

    async def get_active_orders(self) -> list[dict]:
        """Get all orders that are still in-flight (not terminal)."""
        terminal = [s.value for s in OrderStatus if s.is_terminal]
        async with async_session_factory() as session:
            result = await session.execute(
                select(OrderModel)
                .where(OrderModel.status.notin_(terminal))
                .order_by(OrderModel.created_at.desc())
            )
            orders = result.scalars().all()
            return [self._to_dict(o) for o in orders]

    # =========================================================================
    # Sync with Broker
    # =========================================================================

    async def sync_order_status(
        self, order_id: UUID, broker_status: OrderStatus, **fill_data
    ) -> None:
        """
        Sync local order status with broker's reported status.
        Called by the order status polling loop or WebSocket updates.
        """
        order = await self.get_order(order_id)
        if order is None:
            return

        current = OrderStatus(order["status"])
        if current == broker_status:
            return  # Already in sync

        if current.is_terminal:
            return  # Don't overwrite terminal states

        if broker_status in (OrderStatus.FILLED, OrderStatus.PARTIALLY_FILLED):
            # BUG-OM-A: a broker payload (or buggy poller) reporting FILLED
            # without a fill block must NOT promote the order to FILLED with
            # qty=0 @ price=0; that corrupts the local state and downstream
            # P&L. Require both fields to be present and positive; otherwise
            # log a warning and skip the transition (the next poll/notify
            # carrying real fill data will retry).
            filled_qty = fill_data.get("filled_qty")
            filled_price = fill_data.get("filled_price")
            if (
                filled_qty is None
                or filled_price is None
                or Decimal(filled_qty) <= 0
                or Decimal(filled_price) <= 0
            ):
                self._logger.warning(
                    "sync_skipped_missing_fill_data",
                    order_id=str(order_id),
                    broker_status=broker_status.value,
                    filled_qty=str(filled_qty) if filled_qty is not None else None,
                    filled_price=str(filled_price) if filled_price is not None else None,
                )
                return
            if broker_status == OrderStatus.FILLED:
                await self.mark_filled(
                    order_id,
                    filled_qty=Decimal(filled_qty),
                    filled_price=Decimal(filled_price),
                )
            else:
                await self.mark_partially_filled(
                    order_id,
                    filled_qty=Decimal(filled_qty),
                    filled_price=Decimal(filled_price),
                )
        elif broker_status == OrderStatus.CANCELLED:
            await self.cancel_order(order_id, reason="Cancelled by broker")
        elif broker_status == OrderStatus.REJECTED:
            await self.mark_rejected(order_id, reason="Rejected by broker")
        elif broker_status == OrderStatus.ACCEPTED:
            await self.mark_accepted(order_id)
        elif broker_status == OrderStatus.EXPIRED:
            await self.mark_expired(order_id)

    # =========================================================================
    # Internal Helpers
    # =========================================================================

    async def _transition(
        self,
        order_id: UUID,
        to_status: OrderStatus,
        updates: dict | None = None,
        event_name: str | None = None,
        event_data: dict | None = None,
    ) -> None:
        """
        Execute a state transition: validate → update DB → log → emit event.
        This is the core method — all public transition methods delegate here.

        BUG-OM-G: uses SELECT ... FOR UPDATE to acquire a row-level lock
        before reading the current status. Without it, two concurrent handlers
        for the same order_id (e.g. broker WS update + status poller) can
        each read state A, each validate A→B / A→C as legal, and the last
        write silently wins — losing the audit trail of the lost transition.
        """
        async with async_session_factory() as session:
            result = await session.execute(
                select(OrderModel).where(OrderModel.id == order_id).with_for_update()
            )
            order = result.scalar_one_or_none()

            if order is None:
                raise OrderNotFoundError(f"Order {order_id} not found")

            from_status = OrderStatus(order.status)

            # Validate transition
            valid_targets = VALID_TRANSITIONS.get(from_status, set())
            if to_status not in valid_targets:
                raise InvalidTransitionError(
                    f"Cannot transition from {from_status.value} → {to_status.value}. "
                    f"Valid targets: {[s.value for s in valid_targets]}"
                )

            # Apply updates
            order.status = to_status.value
            if updates:
                for key, value in updates.items():
                    setattr(order, key, value)

            await session.commit()

            # Refresh to populate server-computed columns (updated_at via
            # onupdate=func.now()) inside the async greenlet. Without this,
            # _to_dict() triggers a lazy reload that runs a sync ping outside
            # the greenlet and raises MissingGreenlet -> 500. (BUG-3)
            await session.refresh(order)
            order_dict = self._to_dict(order)

        self._logger.info(
            "order_transition",
            order_id=str(order_id),
            symbol=order_dict["symbol"],
            from_status=from_status.value,
            to_status=to_status.value,
        )

        # Audit log
        await self._log_event(
            order_id,
            to_status.value,
            {
                "from_status": from_status.value,
                "to_status": to_status.value,
                **(event_data or {}),
            },
        )

        # Emit event
        if event_name:
            await event_bus.emit(
                event_name,
                order_id=order_id,
                symbol=order_dict["symbol"],
                from_status=from_status.value,
                to_status=to_status.value,
                **(event_data or {}),
            )

    async def _log_event(self, order_id: UUID, event_type: str, event_data: dict) -> None:
        """Write an entry to the trade_log audit table.

        OBS-OM-1: when the audit log itself fails (e.g. DB outage), we don't
        want to roll back the order transition that already committed. But
        we MUST surface this — silent audit gaps are the worst kind. Emit
        an 'audit.degraded' event so a CW alarm can fire.
        """
        try:
            async with async_session_factory() as session:
                log_entry = TradeLogModel(
                    id=uuid4(),
                    order_id=order_id,
                    event_type=event_type,
                    event_data=event_data,
                )
                session.add(log_entry)
                await session.commit()
        except Exception as e:  # noqa: BLE001 — DB layer can raise many subtypes
            self._logger.error(
                "audit_log_failed",
                order_id=str(order_id),
                event_type=event_type,
                error=str(e),
            )
            try:
                await event_bus.emit(
                    "audit.degraded",
                    order_id=str(order_id),
                    event_type=event_type,
                    error=str(e),
                )
            except Exception:  # noqa: BLE001,S110 — event bus failure must not mask the original
                pass

    @staticmethod
    def _to_dict(order: OrderModel) -> dict:
        """Convert an OrderModel to a plain dict for API responses."""
        return {
            "id": str(order.id),
            "signal_id": str(order.signal_id) if order.signal_id else None,
            "broker_order_id": order.broker_order_id,
            "symbol": order.symbol,
            "asset_class": order.asset_class,
            "side": order.side,
            "order_type": order.order_type,
            "status": order.status,
            "quantity": str(order.quantity),
            "limit_price": str(order.limit_price) if order.limit_price else None,
            "stop_price": str(order.stop_price) if order.stop_price else None,
            "filled_quantity": str(order.filled_quantity),
            "filled_avg_price": str(order.filled_avg_price) if order.filled_avg_price else None,
            "time_in_force": order.time_in_force,
            "submitted_at": order.submitted_at.isoformat() if order.submitted_at else None,
            "filled_at": order.filled_at.isoformat() if order.filled_at else None,
            "cancelled_at": order.cancelled_at.isoformat() if order.cancelled_at else None,
            "error_message": order.error_message,
            "created_at": order.created_at.isoformat() if order.created_at else None,
            "updated_at": order.updated_at.isoformat() if order.updated_at else None,
        }
