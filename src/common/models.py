"""
Common domain types shared across the entire trading system.

These are the "lingua franca" of the application — every module speaks
these types. By defining them in one place, we avoid circular imports
and ensure consistency. If you change OrderSide here, every module
that uses it gets the update automatically.

Design decision: We use Python enums (not string literals) because
typos in strings cause silent bugs in trading systems. Enum.BUY vs
"buy" vs "Buy" vs "BUY" — with enums, the IDE catches it immediately.
"""

from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator

# =============================================================================
# Core Enums — used everywhere
# =============================================================================


class AssetClass(StrEnum):
    """What kind of asset are we trading?"""

    STOCK = "stock"
    CRYPTO = "crypto"
    OPTION = "option"  # Future expansion


class OrderSide(StrEnum):
    """Buy or sell. Keep it simple."""

    BUY = "buy"
    SELL = "sell"


class OrderType(StrEnum):
    """
    How do we want the order executed?
    Start with MARKET and LIMIT — they cover 90% of use cases.
    """

    MARKET = "market"
    LIMIT = "limit"
    STOP = "stop"
    STOP_LIMIT = "stop_limit"
    TRAILING_STOP = "trailing_stop"


class OrderStatus(StrEnum):
    """
    Finite State Machine for order lifecycle.

    The happy path: PENDING → SUBMITTED → ACCEPTED → FILLED
    The sad paths: → REJECTED, → CANCELLED, → EXPIRED

    This mirrors Alpaca's order statuses closely, but we add PENDING
    as our internal state before submission to the broker.
    """

    PENDING = "pending"  # Created locally, not yet sent to broker
    SUBMITTED = "submitted"  # Sent to broker, waiting for acknowledgement
    ACCEPTED = "accepted"  # Broker accepted, working on exchange
    PARTIALLY_FILLED = "partially_filled"
    FILLED = "filled"  # Terminal: order complete
    CANCELLED = "cancelled"  # Terminal: we or broker cancelled
    REJECTED = "rejected"  # Terminal: broker refused
    EXPIRED = "expired"  # Terminal: time-in-force expired

    @property
    def is_terminal(self) -> bool:
        """Once in a terminal state, the order never changes again."""
        return self in {
            OrderStatus.FILLED,
            OrderStatus.CANCELLED,
            OrderStatus.REJECTED,
            OrderStatus.EXPIRED,
        }

    @property
    def is_active(self) -> bool:
        """Order is still 'in flight' — might fill, might cancel."""
        return not self.is_terminal


class TimeInForce(StrEnum):
    """How long should the order remain active?"""

    DAY = "day"  # Cancel at end of trading day
    GTC = "gtc"  # Good-til-cancelled (crypto default)
    IOC = "ioc"  # Immediate-or-cancel
    FOK = "fok"  # Fill-or-kill (all or nothing)


class SignalAction(StrEnum):
    """What is a strategy telling us to do?"""

    BUY = "buy"
    SELL = "sell"
    HOLD = "hold"  # No action — maintain current position


class StrategyStatus(StrEnum):
    """Is the strategy actively generating signals?"""

    ACTIVE = "active"
    PAUSED = "paused"
    STOPPED = "stopped"
    ERROR = "error"


# =============================================================================
# Core DTOs (Data Transfer Objects) — immutable messages between modules
# =============================================================================


class Signal(BaseModel):
    """
    A trading signal emitted by a strategy.

    This is the bridge between the strategy engine ("what should we do?")
    and the risk manager + OMS ("should we do it? how?").

    Signals are informational — they don't execute anything. The risk
    manager may reject them, resize them, or approve them as-is.
    """

    id: UUID = Field(default_factory=uuid4)
    timestamp: datetime = Field(default_factory=lambda: datetime.now(UTC))
    strategy_name: str
    symbol: str  # e.g., "AAPL" or "BTC/USD"
    asset_class: AssetClass
    action: SignalAction
    confidence: float = Field(ge=0.0, le=1.0, default=0.5)
    suggested_price: Decimal | None = None
    stop_loss: Decimal | None = None
    take_profit: Decimal | None = None
    metadata: dict = Field(default_factory=dict)  # Strategy-specific data (indicators, etc.)

    model_config = ConfigDict(frozen=True)  # Signals are immutable once created


class OrderRequest(BaseModel):
    """
    A validated order ready for submission to a broker.

    This is created AFTER risk management approves a Signal.
    The Order module creates this, the Execution module sends it.
    """

    id: UUID = Field(default_factory=uuid4)
    signal_id: UUID | None = None  # Which signal triggered this?
    symbol: str
    asset_class: AssetClass
    side: OrderSide
    order_type: OrderType = OrderType.MARKET
    quantity: Decimal
    limit_price: Decimal | None = None
    stop_price: Decimal | None = None
    take_profit_price: Decimal | None = None
    time_in_force: TimeInForce = TimeInForce.DAY
    metadata: dict = Field(default_factory=dict)


class PriceUpdate(BaseModel):
    """
    A real-time price update from a market data feed.

    This is the most frequent message in the system — optimize for
    small memory footprint and fast serialization.
    """

    symbol: str
    asset_class: AssetClass
    price: Decimal
    bid: Decimal | None = None
    ask: Decimal | None = None
    volume: Decimal | None = None
    timestamp: datetime = Field(default_factory=lambda: datetime.now(UTC))

    # BUG-MD-TZ-1: reject naive datetimes. Postgres TIMESTAMPTZ silently
    # interprets a naive ts using session timezone, which leads to off-by-N-hour
    # bugs that only surface in backtests months later. Force callers to pass
    # tz-aware UTC. Coerce non-UTC tz-aware to UTC (alpaca-py occasionally
    # returns America/New_York for some endpoints).
    @field_validator("timestamp", mode="after")
    @classmethod
    def _ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            raise ValueError(
                "PriceUpdate.timestamp must be timezone-aware (UTC). Got naive datetime."
            )
        if v.utcoffset() != UTC.utcoffset(None):
            return v.astimezone(UTC)
        return v


class OHLCV(BaseModel):
    """One candlestick bar of market data."""

    symbol: str
    timestamp: datetime
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal
    asset_class: AssetClass = AssetClass.STOCK

    # BUG-MD-TZ-1: see PriceUpdate above. Same rationale.
    @field_validator("timestamp", mode="after")
    @classmethod
    def _ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            raise ValueError("OHLCV.timestamp must be timezone-aware (UTC). Got naive datetime.")
        if v.utcoffset() != UTC.utcoffset(None):
            return v.astimezone(UTC)
        return v
