"""
Audit Service — centralized event logging for compliance and analysis.

This service subscribes to ALL system events via EventBus and persists
them in the trade_log table. It provides a single source of truth for:
- What happened (event type)
- When it happened (timestamp)
- Why it happened (event data with context)

SEC/FINRA require 7-year retention of trade records. This service
ensures every action is captured regardless of where it originated.

Architecture:
    EventBus ──▶ AuditService.handle_event() ──▶ trade_log table
                                              ──▶ structlog JSON output

The service also provides query methods for the /trades/history
and /signals/history endpoints.

Events captured:
    - order.*     → Order lifecycle (created, submitted, filled, cancelled, etc.)
    - signal.*    → Strategy signals (generated, approved, rejected)
    - position.*  → Position changes (opened, closed, updated)
    - risk.*      → Risk events (circuit breaker, limit breach)
    - system.*    → System events (startup, shutdown, errors)
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime
from decimal import Decimal
from enum import Enum
from uuid import UUID, uuid4

import structlog
from pydantic import BaseModel
from sqlalchemy import func, select, text

from src.common.database import (
    SignalModel,
    TradeLogModel,
    async_session_factory,
)
from src.common.event_bus import event_bus

logger = structlog.get_logger()

# SEC-12 race fix (#432): bigint key for pg_advisory_xact_lock used to
# serialize trade_log hash-chain writes. Concurrent writers without this
# lock can both read the same prev_hash and produce a broken chain
# (verified empirically: 10 historical divergences in PROD trade_log
# since 2026-04-25, all in moments of concurrent activity).
# Value is the ASCII bytes "AUDITCHA" interpreted as int64 — arbitrary
# but stable across processes so all writers contend on the same lock.
_AUDIT_CHAIN_LOCK_KEY = 0x4155444954434841


# All events the AuditService listens to
AUDITED_EVENTS = [
    "order.created",
    "order.submitted",
    "order.accepted",
    "order.filled",
    "order.partially_filled",
    "order.cancelled",
    "order.rejected",
    "order.expired",
    "order.failed",
    "signal.generated",
    "signal.approved",
    "signal.rejected",
    "position.opened",
    "position.closed",
    "position.reduced",
    "position.updated",
    "risk.circuit_breaker",
    "risk.limit_breach",
]


class AuditService:
    """
    Centralized audit logging service.

    Subscribes to system events and persists them for compliance.
    Also provides query methods for trade and signal history.

    Usage:
        audit = AuditService()
        audit.subscribe_all()  # Wire up EventBus listeners

        # Query history
        trades = await audit.get_trade_history(symbol="AAPL", limit=50)
        signals = await audit.get_signal_history(strategy="rsi_mean_reversion")
    """

    def __init__(self) -> None:
        self._logger = logger.bind(component="audit_service")

    # =========================================================================
    # EventBus Subscription
    # =========================================================================

    def subscribe_all(self) -> None:
        """Subscribe to all audited events on the EventBus."""
        for event_name in AUDITED_EVENTS:
            event_bus.subscribe(event_name, self._handle_event_factory(event_name))

        self._logger.info(
            "audit_subscribed",
            event_count=len(AUDITED_EVENTS),
        )

    def _handle_event_factory(self, event_name: str):
        """Create a handler closure for a specific event type."""

        async def handler(**kwargs):
            await self._record_event(event_name, kwargs)

        return handler

    # =========================================================================
    # Event Recording
    # =========================================================================

    async def _record_event(self, event_type: str, event_data: dict) -> None:
        """
        Record an event to the trade_log table and structured log.

        Every event gets:
        1. Persisted to trade_log (durable, queryable)
        2. Logged via structlog (real-time monitoring)

        SEC-12: Each event includes a SHA-256 hash chained to the previous
        event's hash, making the audit trail tamper-evident.
        """
        # Extract order_id if present (trade_log FK)
        order_id = event_data.get("order_id")

        # Serialize any non-JSON-safe types
        clean_data = self._serialize_event_data(event_data)

        # Structured log for real-time monitoring
        self._logger.info(
            "audit_event",
            event_type=event_type,
            order_id=str(order_id) if order_id else None,
            **{k: v for k, v in clean_data.items() if k != "order_id"},
        )

        # Persist to trade_log table
        try:
            async with async_session_factory() as session:
                # SEC-12 race fix (#432): serialize hash-chain writes via
                # PG advisory lock (transaction-scoped, auto-released on
                # commit/rollback). Without it, two concurrent writers
                # can both read the same prev_hash and produce a broken
                # chain. No-op on SQLite (used by unit/integration
                # tests) where serialization happens implicitly.
                async with session.begin():
                    if session.get_bind().dialect.name == "postgresql":
                        await session.execute(
                            text("SELECT pg_advisory_xact_lock(:key)"),
                            {"key": _AUDIT_CHAIN_LOCK_KEY},
                        )
                    # SEC-12: Fetch the last event's hash to build the chain
                    prev_hash = await self._get_last_event_hash(session)
                    event_hash = self._compute_event_hash(prev_hash, event_type, clean_data)

                    log_entry = TradeLogModel(
                        id=uuid4(),
                        order_id=order_id if isinstance(order_id, UUID) else None,
                        event_type=event_type,
                        event_data=clean_data,
                        event_hash=event_hash,
                    )
                    session.add(log_entry)
                # session.begin() context commits on exit; releases the
                # advisory lock atomically with the chain extension.
        except Exception as e:
            # Audit logging should NEVER crash the system
            self._logger.error(
                "audit_persist_failed",
                event_type=event_type,
                error=str(e),
            )

    @staticmethod
    def _serialize_event_data(data: dict) -> dict:
        """Convert non-JSON-safe types (UUID, Decimal, datetime, Pydantic, Enum) to strings."""
        clean = {}
        for key, value in data.items():
            if isinstance(value, UUID):
                clean[key] = str(value)
            elif isinstance(value, Decimal):
                clean[key] = str(value)
            elif isinstance(value, datetime):
                clean[key] = value.isoformat()
            elif isinstance(value, BaseModel):
                clean[key] = value.model_dump(mode="json")
            elif isinstance(value, Enum):
                clean[key] = value.value
            elif isinstance(value, dict):
                clean[key] = AuditService._serialize_event_data(value)
            else:
                clean[key] = value
        return clean

    # =========================================================================
    # SEC-12: Hash Chain Integrity
    # =========================================================================

    @staticmethod
    async def _get_last_event_hash(session) -> str:
        """Fetch the most recent event_hash from trade_log, or 'GENESIS' if empty."""
        result = await session.execute(
            select(TradeLogModel.event_hash)
            .where(TradeLogModel.event_hash.is_not(None))
            .order_by(TradeLogModel.created_at.desc())
            .limit(1)
        )
        last_hash = result.scalar_one_or_none()
        return last_hash or "GENESIS"

    @staticmethod
    def _compute_event_hash(previous_hash: str, event_type: str, event_data: dict) -> str:
        """Compute SHA-256(previous_hash + event_type + canonical JSON of event_data)."""
        canonical = json.dumps(event_data, sort_keys=True, default=str)
        payload = f"{previous_hash}|{event_type}|{canonical}"
        return hashlib.sha256(payload.encode()).hexdigest()

    # =========================================================================
    # Trade History Queries
    # =========================================================================

    async def get_trade_history(
        self,
        order_id: UUID | None = None,
        event_type: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[dict]:
        """
        Query the trade_log audit table with optional filters.

        Returns events ordered by most recent first.
        """
        async with async_session_factory() as session:
            query = select(TradeLogModel)

            if order_id:
                query = query.where(TradeLogModel.order_id == order_id)
            if event_type:
                query = query.where(TradeLogModel.event_type == event_type)

            query = query.order_by(TradeLogModel.created_at.desc()).limit(limit).offset(offset)

            result = await session.execute(query)
            logs = result.scalars().all()
            return [self._log_to_dict(log) for log in logs]

    async def get_trade_history_count(
        self,
        order_id: UUID | None = None,
        event_type: str | None = None,
    ) -> int:
        """Count total trade log entries matching filters."""
        async with async_session_factory() as session:
            query = select(func.count(TradeLogModel.id))

            if order_id:
                query = query.where(TradeLogModel.order_id == order_id)
            if event_type:
                query = query.where(TradeLogModel.event_type == event_type)

            result = await session.execute(query)
            return result.scalar_one()

    # =========================================================================
    # Signal History Queries
    # =========================================================================

    async def get_signal_history(
        self,
        symbol: str | None = None,
        strategy_id: UUID | None = None,
        action: str | None = None,
        was_executed: bool | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[dict]:
        """
        Query the signals table with optional filters.

        Returns signals ordered by most recent first.
        """
        async with async_session_factory() as session:
            query = select(SignalModel)

            if symbol:
                query = query.where(SignalModel.symbol == symbol)
            if strategy_id:
                query = query.where(SignalModel.strategy_id == strategy_id)
            if action:
                query = query.where(SignalModel.action == action)
            if was_executed is not None:
                query = query.where(SignalModel.was_executed.is_(was_executed))

            query = query.order_by(SignalModel.created_at.desc()).limit(limit).offset(offset)

            result = await session.execute(query)
            signals = result.scalars().all()
            return [self._signal_to_dict(s) for s in signals]

    async def get_signal_history_count(
        self,
        symbol: str | None = None,
        strategy_id: UUID | None = None,
        action: str | None = None,
        was_executed: bool | None = None,
    ) -> int:
        """Count total signals matching filters."""
        async with async_session_factory() as session:
            query = select(func.count(SignalModel.id))

            if symbol:
                query = query.where(SignalModel.symbol == symbol)
            if strategy_id:
                query = query.where(SignalModel.strategy_id == strategy_id)
            if action:
                query = query.where(SignalModel.action == action)
            if was_executed is not None:
                query = query.where(SignalModel.was_executed.is_(was_executed))

            result = await session.execute(query)
            return result.scalar_one()

    # =========================================================================
    # Serialization
    # =========================================================================

    @staticmethod
    def _log_to_dict(log: TradeLogModel) -> dict:
        """Convert a TradeLogModel to a dict for API responses."""
        return {
            "id": str(log.id),
            "order_id": str(log.order_id) if log.order_id else None,
            "event_type": log.event_type,
            "event_data": log.event_data,
            "event_hash": log.event_hash,
            "created_at": log.created_at.isoformat() if log.created_at else None,
        }

    @staticmethod
    def _signal_to_dict(signal: SignalModel) -> dict:
        """Convert a SignalModel to a dict for API responses."""
        return {
            "id": str(signal.id),
            "strategy_id": str(signal.strategy_id),
            "symbol": signal.symbol,
            "asset_class": signal.asset_class,
            "action": signal.action,
            "confidence": str(signal.confidence),
            "suggested_price": str(signal.suggested_price) if signal.suggested_price else None,
            "stop_loss": str(signal.stop_loss) if signal.stop_loss else None,
            "take_profit": str(signal.take_profit) if signal.take_profit else None,
            "was_executed": signal.was_executed,
            "rejection_reason": signal.rejection_reason,
            "metadata": signal.metadata_json,
            "created_at": signal.created_at.isoformat() if signal.created_at else None,
        }
