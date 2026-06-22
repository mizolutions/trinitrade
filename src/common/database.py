"""
Database layer using async SQLAlchemy with TimescaleDB.

Architecture decision: We use ONE database for everything (TimescaleDB).
TimescaleDB is a PostgreSQL extension, so we get:
- Full SQL + JOINs for relational data (users, orders, strategies)
- Hypertables with automatic time-partitioning for market data
- Continuous aggregates for auto-computed candle timeframes
- 90-95% compression on historical data

The async engine means our FastAPI endpoints don't block while waiting
for database queries — critical when we're also processing WebSocket
market data in the same event loop.
"""

from collections.abc import AsyncGenerator
from datetime import datetime
from decimal import Decimal
from uuid import UUID, uuid4

from sqlalchemy import (
    Boolean,
    DateTime,
    Enum,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship

from src.common.models import (
    AssetClass,
    OrderSide,
    OrderStatus,
    OrderType,
    SignalAction,
    StrategyStatus,
    TimeInForce,
)
from src.config import get_settings

# =============================================================================
# Database Engine & Session Factory
# =============================================================================


def create_engine():
    """Create async database engine with production-ready pool settings."""
    settings = get_settings()
    return create_async_engine(
        settings.database_url,
        echo=settings.database_echo,
        pool_size=10,  # Connections kept open (adjust based on load)
        max_overflow=20,  # Extra connections allowed during spikes
        pool_timeout=30,  # Wait max 30s for a free connection
        pool_recycle=3600,  # Recycle connections every hour (prevents stale)
        pool_pre_ping=True,  # Test connection before using (handles DB restarts)
    )


engine = create_engine()


async def verify_db_connection(max_retries: int = 5, base_delay: float = 2.0) -> bool:
    """
    Verify database connectivity with retry + exponential backoff.

    Call this at startup to fail fast if the DB is unreachable, or to
    wait for RDS to become available after a failover/maintenance window.
    """
    import asyncio

    import structlog

    log = structlog.get_logger()

    for attempt in range(1, max_retries + 1):
        try:
            async with engine.connect() as conn:
                await conn.execute(text("SELECT 1"))
            log.info("db_connection_verified", attempt=attempt)
            return True
        except Exception as e:
            if attempt == max_retries:
                log.error(
                    "db_connection_failed",
                    attempts=max_retries,
                    error=str(e),
                )
                return False
            delay = base_delay * (2 ** (attempt - 1))
            log.warning(
                "db_connection_retry",
                attempt=attempt,
                max_retries=max_retries,
                delay=delay,
                error=str(e),
            )
            await asyncio.sleep(delay)


# Session factory — creates new database sessions
# expire_on_commit=False means we can access attributes after commit
# without triggering a lazy load (important for async)
async_session_factory = async_sessionmaker(
    engine,
    class_=AsyncSession,
    expire_on_commit=False,
)


async def get_db_session() -> AsyncGenerator[AsyncSession, None]:
    """
    FastAPI dependency that provides a database session per request.

    Usage in endpoints:
        @app.get("/orders")
        async def list_orders(db: AsyncSession = Depends(get_db_session)):
            ...
    """
    async with async_session_factory() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise


# =============================================================================
# Base Model — all our tables inherit from this
# =============================================================================


class Base(DeclarativeBase):
    """
    Base class for all database models.

    Every table gets: id (UUID), created_at, updated_at.
    The tenant_id column is nullable now (single-tenant MVP) but will
    become NOT NULL when we add multi-tenancy for SaaS. Adding it now
    means zero schema migration pain later.
    """

    pass


class TimestampMixin:
    """Adds created_at and updated_at to any model."""

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )


# =============================================================================
# Database Models — organized by domain
# =============================================================================


class SymbolModel(Base, TimestampMixin):
    """
    Tradeable symbols (AAPL, BTC/USD, etc.)

    Centralizes symbol metadata. Instead of storing "AAPL" as a string
    in every table, we use a foreign key. This lets us add metadata
    (exchange, sector, market hours) without changing other tables.
    """

    __tablename__ = "symbols"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    ticker: Mapped[str] = mapped_column(String(20), unique=True, nullable=False)
    name: Mapped[str] = mapped_column(String(200), nullable=True)
    asset_class: Mapped[str] = mapped_column(
        Enum(AssetClass, name="asset_class_enum", create_constraint=True),
        nullable=False,
    )
    exchange: Mapped[str] = mapped_column(String(20), nullable=True)  # NYSE, NASDAQ, COINBASE
    is_active: Mapped[bool] = mapped_column(Boolean, default=True)

    # SaaS-ready: nullable now, NOT NULL later
    tenant_id: Mapped[UUID | None] = mapped_column(PG_UUID(as_uuid=True), nullable=True)


class StrategyModel(Base, TimestampMixin):
    """
    Trading strategy configuration.

    Each strategy has a name (matching a Python class), parameters
    stored as JSON, and a status. This allows enabling/disabling
    strategies and tuning parameters without code changes.
    """

    __tablename__ = "strategies"

    id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    name: Mapped[str] = mapped_column(String(100), nullable=False)
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    strategy_type: Mapped[str] = mapped_column(String(50), nullable=False)  # Class name
    parameters: Mapped[dict] = mapped_column(JSONB, default=dict)
    status: Mapped[str] = mapped_column(
        Enum(StrategyStatus, name="strategy_status_enum"),
        default=StrategyStatus.PAUSED,
    )
    symbols: Mapped[list] = mapped_column(JSONB, default=list)  # ["AAPL", "BTC/USD"]

    tenant_id: Mapped[UUID | None] = mapped_column(PG_UUID(as_uuid=True), nullable=True)

    # Relationships
    signals = relationship("SignalModel", back_populates="strategy", lazy="selectin")


class SignalModel(Base, TimestampMixin):
    """
    Trading signals generated by strategies.

    Every signal is persisted for audit trail and backtesting comparison.
    We track which signals were acted upon vs. filtered by risk management.
    """

    __tablename__ = "signals"

    id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    strategy_id: Mapped[UUID | None] = mapped_column(
        PG_UUID(as_uuid=True), ForeignKey("strategies.id"), nullable=True
    )
    symbol: Mapped[str] = mapped_column(String(20), nullable=False)
    asset_class: Mapped[str] = mapped_column(String(10), nullable=False)
    action: Mapped[str] = mapped_column(
        Enum(SignalAction, name="signal_action_enum"), nullable=False
    )
    confidence: Mapped[Decimal] = mapped_column(Numeric(5, 4), nullable=False)
    suggested_price: Mapped[Decimal | None] = mapped_column(Numeric(20, 8), nullable=True)
    stop_loss: Mapped[Decimal | None] = mapped_column(Numeric(20, 8), nullable=True)
    take_profit: Mapped[Decimal | None] = mapped_column(Numeric(20, 8), nullable=True)
    was_executed: Mapped[bool] = mapped_column(Boolean, default=False)
    rejection_reason: Mapped[str | None] = mapped_column(String(200), nullable=True)
    metadata_json: Mapped[dict] = mapped_column(JSONB, default=dict)

    tenant_id: Mapped[UUID | None] = mapped_column(PG_UUID(as_uuid=True), nullable=True)

    # Relationships
    strategy = relationship("StrategyModel", back_populates="signals")

    __table_args__ = (
        Index("ix_signals_symbol_created", "symbol", "created_at"),
        Index("ix_signals_strategy_created", "strategy_id", "created_at"),
    )


class OrderModel(Base, TimestampMixin):
    """
    Trade orders — the core business entity.

    Every state transition is tracked. When an order goes from
    SUBMITTED → FILLED, we update the status and store the fill
    details. The broker_order_id links our order to the broker's
    order for reconciliation.
    """

    __tablename__ = "orders"

    id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    signal_id: Mapped[UUID | None] = mapped_column(
        PG_UUID(as_uuid=True), ForeignKey("signals.id"), nullable=True
    )
    broker_order_id: Mapped[str | None] = mapped_column(String(100), nullable=True)
    symbol: Mapped[str] = mapped_column(String(20), nullable=False)
    asset_class: Mapped[str] = mapped_column(String(10), nullable=False)
    side: Mapped[str] = mapped_column(Enum(OrderSide, name="order_side_enum"), nullable=False)
    order_type: Mapped[str] = mapped_column(Enum(OrderType, name="order_type_enum"), nullable=False)
    status: Mapped[str] = mapped_column(
        Enum(OrderStatus, name="order_status_enum"),
        default=OrderStatus.PENDING,
        nullable=False,
    )
    quantity: Mapped[Decimal] = mapped_column(Numeric(20, 8), nullable=False)
    limit_price: Mapped[Decimal | None] = mapped_column(Numeric(20, 8), nullable=True)
    stop_price: Mapped[Decimal | None] = mapped_column(Numeric(20, 8), nullable=True)
    filled_quantity: Mapped[Decimal] = mapped_column(Numeric(20, 8), default=0)
    filled_avg_price: Mapped[Decimal | None] = mapped_column(Numeric(20, 8), nullable=True)
    time_in_force: Mapped[str] = mapped_column(
        Enum(TimeInForce, name="time_in_force_enum"), default=TimeInForce.DAY
    )
    submitted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    filled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    cancelled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)
    metadata_json: Mapped[dict] = mapped_column(JSONB, default=dict)

    tenant_id: Mapped[UUID | None] = mapped_column(PG_UUID(as_uuid=True), nullable=True)

    __table_args__ = (
        Index("ix_orders_symbol_status", "symbol", "status"),
        Index("ix_orders_created", "created_at"),
        Index("ix_orders_broker_id", "broker_order_id"),
    )


class PositionModel(Base, TimestampMixin):
    """
    Open and closed trading positions.

    A position is the economic reality: "I own 100 shares of AAPL
    at an average cost of $150." Orders are the mechanism to change
    positions; positions are the result.
    """

    __tablename__ = "positions"

    id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    symbol: Mapped[str] = mapped_column(String(20), nullable=False)
    asset_class: Mapped[str] = mapped_column(String(10), nullable=False)
    side: Mapped[str] = mapped_column(Enum(OrderSide, name="position_side_enum"), nullable=False)
    quantity: Mapped[Decimal] = mapped_column(Numeric(20, 8), nullable=False)
    avg_entry_price: Mapped[Decimal] = mapped_column(Numeric(20, 8), nullable=False)
    current_price: Mapped[Decimal | None] = mapped_column(Numeric(20, 8), nullable=True)
    unrealized_pnl: Mapped[Decimal] = mapped_column(Numeric(20, 8), default=0)
    realized_pnl: Mapped[Decimal] = mapped_column(Numeric(20, 8), default=0)
    stop_loss: Mapped[Decimal | None] = mapped_column(Numeric(20, 8), nullable=True)
    take_profit: Mapped[Decimal | None] = mapped_column(Numeric(20, 8), nullable=True)
    strategy_name: Mapped[str | None] = mapped_column(String(100), nullable=True)
    is_open: Mapped[bool] = mapped_column(Boolean, default=True)
    opened_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    closed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    tenant_id: Mapped[UUID | None] = mapped_column(PG_UUID(as_uuid=True), nullable=True)

    __table_args__ = (Index("ix_positions_open", "is_open", "symbol"),)


class MarketDataModel(Base):
    """
    OHLCV market data — stored as a TimescaleDB hypertable.

    This is the ONLY table that uses TimescaleDB features. The hypertable
    auto-partitions by time (default: 7-day chunks), continuous aggregates
    compute higher timeframes, and compression shrinks old data 90-95%.

    The timeframe column distinguishes bar granularity (1Day, 5Min, 1Min).
    """

    __tablename__ = "market_data"

    time: Mapped[datetime] = mapped_column(DateTime(timezone=True), primary_key=True)
    symbol_id: Mapped[int] = mapped_column(Integer, ForeignKey("symbols.id"), primary_key=True)
    timeframe: Mapped[str] = mapped_column(String(10), primary_key=True, server_default="1Day")
    open: Mapped[Decimal] = mapped_column(Numeric(20, 8), nullable=False)
    high: Mapped[Decimal] = mapped_column(Numeric(20, 8), nullable=False)
    low: Mapped[Decimal] = mapped_column(Numeric(20, 8), nullable=False)
    close: Mapped[Decimal] = mapped_column(Numeric(20, 8), nullable=False)
    volume: Mapped[Decimal] = mapped_column(Numeric(20, 4), nullable=False)

    __table_args__ = (Index("ix_market_data_symbol_tf_time", "symbol_id", "timeframe", "time"),)


class TradeLogModel(Base, TimestampMixin):
    """
    Audit log for every trade execution.

    SEC/FINRA require 7-year retention of trade records. This table
    is append-only — we never update or delete rows. It captures
    everything needed to reconstruct any trade's lifecycle.

    SEC-12: Each event stores a SHA-256 hash that chains to the previous
    event's hash (event_hash). A DB trigger prevents UPDATE/DELETE,
    making the audit trail tamper-evident.
    """

    __tablename__ = "trade_log"

    id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    order_id: Mapped[UUID | None] = mapped_column(
        PG_UUID(as_uuid=True), ForeignKey("orders.id"), nullable=True
    )
    event_type: Mapped[str] = mapped_column(String(50), nullable=False)  # submitted, filled, etc.
    event_data: Mapped[dict] = mapped_column(JSONB, nullable=False)
    # SEC-12: Hash chain for tamper-evident audit trail.
    # Each hash = SHA-256(previous_hash + event_type + event_data_json).
    # NULL for pre-existing rows; first new row chains from "GENESIS".
    event_hash: Mapped[str | None] = mapped_column(String(64), nullable=True)

    tenant_id: Mapped[UUID | None] = mapped_column(PG_UUID(as_uuid=True), nullable=True)

    __table_args__ = (Index("ix_trade_log_order", "order_id", "created_at"),)
