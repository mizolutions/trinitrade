"""
Strategy Engine — where trading ideas become executable signals.

ARCHITECTURE:
Each strategy is a Python class that inherits from BaseStrategy.
The StrategyEngine manages all active strategies, feeds them market
data, and collects their signals.

To add a new strategy:
1. Create a class that inherits BaseStrategy
2. Implement analyze() — receives OHLCV data, returns a Signal or None
3. Register it in the strategy registry

The engine runs on a schedule (via APScheduler): every minute for
intraday strategies, every hour for swing strategies, etc.
"""

from abc import ABC, abstractmethod
from decimal import Decimal

import pandas as pd
import pandas_ta as ta
import structlog

from src.common.models import AssetClass, Signal, SignalAction
from src.common.ta_utils import safe_ta_call

logger = structlog.get_logger()


def _quantize_price(value: float | Decimal) -> Decimal:
    """
    Round a price to the tick size Alpaca's broker accepts (STRAT-1 #290).

    Alpaca rejects orders whose `limit_price` / `take_profit` / `stop_loss`
    contains a sub-penny increment for equities priced at or above $1.00
    (error code 42210000 "sub-penny increment does not fulfill ..."). For
    equities priced below $1.00 the broker accepts up to 4 decimals.

    Previously we serialized prices with 8 decimals (Decimal/numeric column
    width), which round-tripped fractional cents like 309.61125 directly
    into the broker payload. This helper applies the broker's tick rule
    before persistence so signals/orders always submit-ready.

    Crypto symbols (handled by CryptoBroker) keep their own precision.
    """
    v = float(value)
    decimals = 2 if abs(v) >= 1.0 else 4
    return Decimal(str(round(v, decimals)))


class BaseStrategy(ABC):
    """
    Abstract base class for all trading strategies.

    Every strategy must implement:
    - analyze(): Takes a DataFrame of OHLCV data, returns a Signal or None
    - name: Human-readable name for logging and dashboard

    Strategies should be STATELESS between calls — all state lives
    in the DataFrame (indicators) or in the database. This makes
    testing trivial: pass in data, assert the output.
    """

    def __init__(self, parameters: dict | None = None) -> None:
        self.parameters = parameters or {}
        self._logger = logger.bind(strategy=self.name)

    @property
    @abstractmethod
    def name(self) -> str:
        """Human-readable strategy name."""
        ...

    @property
    def default_parameters(self) -> dict:
        """Override to provide default parameters for the strategy."""
        return {}

    def get_param(self, key: str, default=None):
        """Get a parameter with fallback to defaults."""
        return self.parameters.get(key, self.default_parameters.get(key, default))

    def _passes_volume_filter(self, df: pd.DataFrame, symbol: str) -> bool:
        """
        Check if current volume is above its 20-period rolling median.

        Low volume signals are unreliable — breakouts on thin volume
        tend to reverse. This filter skips signals when volume is
        below the median, reducing false signals in quiet markets.

        A7: switched from SMA to median because a single news-spike bar
        contaminates the SMA for 20 bars, leaving the filter blocking
        valid signals in the post-spike window. Median is unaffected by
        a lone outlier.

        Disable per-strategy with parameter `use_volume_filter: false`.
        """
        if not self.get_param("use_volume_filter", True):
            return True

        if "volume" not in df.columns:
            return True  # No volume data — skip filter

        if len(df) < 21:
            return True  # Not enough data for a 20-bar median — skip filter

        vol_med_series = df["volume"].rolling(window=20, min_periods=20).median()
        avg_volume = vol_med_series.iloc[-1]
        if pd.isna(avg_volume):
            return True  # Not enough data for median — skip filter

        current_volume = df.iloc[-1]["volume"]

        if current_volume < avg_volume:
            self._logger.debug(
                "volume_filter_blocked",
                symbol=symbol,
                current_vol=round(float(current_volume)),
                avg_vol=round(float(avg_volume)),
            )
            return False

        return True

    def _passes_adx_filter(self, df: pd.DataFrame, symbol: str) -> bool:
        """
        Market regime filter using ADX (Average Directional Index).

        ADX measures trend strength (NOT direction):
          - ADX < 20: ranging/choppy market → skip signals (high whipsaw risk)
          - ADX 20-25: weak trend → proceed with caution
          - ADX > 25: strong trend → good environment for signals

        Disable per-strategy with parameter `use_adx_filter: false`.
        Set threshold via `adx_threshold` (default: 20).
        Set length via `adx_length` (default: 14).

        A3: ``length`` is now parametrized end-to-end and the column is
        resolved by prefix so a custom length doesn't silently disable
        the filter (the previous hardcoded ``ADX_14`` lookup would miss).
        """
        if not self.get_param("use_adx_filter", True):
            return True

        length = int(self.get_param("adx_length", 14))
        adx_df = safe_ta_call(ta.adx, df["high"], df["low"], df["close"], length=length)
        if adx_df is None:
            return True

        adx_col = next(
            (c for c in adx_df.columns if c.startswith(f"ADX_{length}") or c.startswith("ADX_")),
            None,
        )
        if adx_col is None:
            return True

        adx_value = adx_df[adx_col].iloc[-1]
        if pd.isna(adx_value):
            return True

        threshold = self.get_param("adx_threshold", 20)
        if adx_value < threshold:
            self._logger.debug(
                "adx_filter_blocked",
                symbol=symbol,
                adx=round(float(adx_value), 1),
                threshold=threshold,
            )
            return False

        return True

    @abstractmethod
    async def analyze(
        self,
        symbol: str,
        asset_class: AssetClass,
        df: pd.DataFrame,
    ) -> Signal | None:
        """
        Analyze market data and optionally generate a signal.

        Args:
            symbol: The ticker symbol (e.g., "AAPL", "BTC/USD")
            asset_class: Whether this is a stock or crypto
            df: DataFrame with columns: open, high, low, close, volume
                Index is datetime. Must have at least 50 rows for
                most indicators to work properly.

        Returns:
            Signal if the strategy wants to trade, None otherwise.
            Returning None means "HOLD" — no action needed.
        """
        ...


class RSIMeanReversionStrategy(BaseStrategy):
    """
    RSI Mean Reversion — the recommended first strategy.

    CONCEPT:
    RSI (Relative Strength Index) measures if a stock is overbought
    or oversold on a scale of 0-100. When RSI drops below 30, the
    stock is likely oversold (panic selling) and due for a bounce.
    When RSI rises above 70, it's likely overbought.

    RULES:
    - BUY when RSI(14) crosses below 30 (oversold)
    - SELL when RSI(14) crosses above 70 (overbought)
    - Confirmation: price must be above 200 SMA (only buy in uptrends)

    WHY THIS STRATEGY FIRST:
    - High win rate (60-75% on daily stocks)
    - Small, frequent winners (psychologically easier)
    - Well-studied with decades of backtesting data
    - Simple to implement and understand
    - Works best on established stocks (exactly our target)

    KNOWN LIMITATIONS:
    - Doesn't work in strong trends (stocks keep going up past RSI 70)
    - Worse performance in crypto bull markets (momentum works better)
    - Needs sufficient history (at least 200 bars for the SMA filter)
    """

    @property
    def name(self) -> str:
        return "rsi_mean_reversion"

    @property
    def default_parameters(self) -> dict:
        return {
            "rsi_period": 14,
            "rsi_oversold": 30,  # Buy threshold
            "rsi_overbought": 70,  # Sell threshold
            "sma_period": 200,  # Trend filter
            "use_trend_filter": True,  # Only buy in uptrends
            "use_adx_filter": False,  # Mean reversion works in ranging markets
        }

    async def analyze(
        self,
        symbol: str,
        asset_class: AssetClass,
        df: pd.DataFrame,
    ) -> Signal | None:
        """
        Run RSI analysis on the provided data.

        The logic is deliberately simple — complexity doesn't
        correlate with profitability in trading.
        """
        # Validate we have enough data
        sma_period = self.get_param("sma_period", 200)
        if len(df) < sma_period + 10:
            self._logger.debug(
                "insufficient_data",
                symbol=symbol,
                rows=len(df),
                required=sma_period + 10,
            )
            return None

        if not self._passes_volume_filter(df, symbol):
            return None

        # Calculate indicators
        rsi_period = self.get_param("rsi_period", 14)
        df["rsi"] = safe_ta_call(ta.rsi, df["close"], length=rsi_period)
        df["sma_200"] = safe_ta_call(ta.sma, df["close"], length=sma_period)

        # Get the latest values
        current = df.iloc[-1]
        previous = df.iloc[-2]

        rsi_now = current["rsi"]
        rsi_prev = previous["rsi"]
        price = current["close"]
        sma = current["sma_200"]

        # Skip if indicators aren't ready (NaN during warmup)
        if pd.isna(rsi_now) or pd.isna(sma):
            return None

        oversold = self.get_param("rsi_oversold", 30)
        overbought = self.get_param("rsi_overbought", 70)
        use_trend_filter = self.get_param("use_trend_filter", True)

        # === BUY SIGNAL: RSI crosses below oversold + price above SMA ===
        if rsi_now < oversold and rsi_prev >= oversold:
            # Trend filter: only buy if price is above 200 SMA (uptrend)
            if use_trend_filter and price < sma:
                self._logger.debug(
                    "buy_filtered_by_trend",
                    symbol=symbol,
                    rsi=round(rsi_now, 2),
                    price=round(price, 2),
                    sma_200=round(sma, 2),
                )
                return None

            # A2: confidence linear in distance below the oversold threshold,
            # normalized to the threshold itself so the formula adapts when
            # rsi_oversold is reparametrized.
            #   ratio = (oversold - rsi) / oversold   in [0, 1]
            #   confidence = 0.5 + 0.5 * ratio        in [0.5, 1.0]
            # Examples (oversold=30): RSI 30 -> 0.5, RSI 20 -> 0.67,
            # RSI 15 -> 0.75, RSI 0 -> 1.0.
            ratio = max(0.0, (oversold - float(rsi_now)) / max(float(oversold), 1.0))
            confidence = min(1.0, 0.5 + 0.5 * ratio)

            self._logger.info(
                "buy_signal_generated",
                symbol=symbol,
                rsi=round(rsi_now, 2),
                confidence=round(confidence, 3),
                price=round(price, 2),
            )

            return Signal(
                strategy_name=self.name,
                symbol=symbol,
                asset_class=asset_class,
                action=SignalAction.BUY,
                confidence=confidence,
                suggested_price=_quantize_price(price),
                metadata={
                    "rsi": round(float(rsi_now), 2),
                    "sma_200": round(float(sma), 2),
                    "trigger": "rsi_oversold_cross",
                },
            )

        # === SELL SIGNAL: RSI crosses above overbought ===
        if rsi_now > overbought and rsi_prev <= overbought:
            # A2: symmetric to the BUY side. Distance above overbought
            # normalized by (100 - overbought) so the formula stays
            # consistent when the threshold is retuned.
            span = max(100.0 - float(overbought), 1.0)
            ratio = max(0.0, (float(rsi_now) - float(overbought)) / span)
            confidence = min(1.0, 0.5 + 0.5 * ratio)

            self._logger.info(
                "sell_signal_generated",
                symbol=symbol,
                rsi=round(rsi_now, 2),
                confidence=round(confidence, 3),
            )

            return Signal(
                strategy_name=self.name,
                symbol=symbol,
                asset_class=asset_class,
                action=SignalAction.SELL,
                confidence=confidence,
                suggested_price=_quantize_price(price),
                metadata={
                    "rsi": round(float(rsi_now), 2),
                    "trigger": "rsi_overbought_cross",
                },
            )

        # No signal — hold current position
        return None


class SMACrossoverStrategy(BaseStrategy):
    """
    Simple Moving Average Crossover — classic trend-following strategy.

    BUY when fast SMA crosses above slow SMA (golden cross).
    SELL when fast SMA crosses below slow SMA (death cross).

    This is a trend-following strategy — it wins big on trends
    but whipsaws in sideways markets. Pair it with RSI mean
    reversion for diversification.
    """

    @property
    def name(self) -> str:
        return "sma_crossover"

    @property
    def default_parameters(self) -> dict:
        return {
            "fast_period": 20,  # 20-day SMA
            "slow_period": 50,  # 50-day SMA
            "use_adx_filter": True,  # Skip signals in ranging markets
            "adx_threshold": 20,
        }

    async def analyze(
        self,
        symbol: str,
        asset_class: AssetClass,
        df: pd.DataFrame,
    ) -> Signal | None:
        fast = self.get_param("fast_period", 20)
        slow = self.get_param("slow_period", 50)

        if len(df) < slow + 5:
            return None

        if not self._passes_volume_filter(df, symbol):
            return None

        if not self._passes_adx_filter(df, symbol):
            return None

        df["sma_fast"] = safe_ta_call(ta.sma, df["close"], length=fast)
        df["sma_slow"] = safe_ta_call(ta.sma, df["close"], length=slow)

        current = df.iloc[-1]
        previous = df.iloc[-2]

        if pd.isna(current["sma_fast"]) or pd.isna(current["sma_slow"]):
            return None

        fast_now = current["sma_fast"]
        slow_now = current["sma_slow"]
        fast_prev = previous["sma_fast"]
        slow_prev = previous["sma_slow"]
        price = current["close"]

        # Golden cross: fast crosses above slow
        if fast_prev <= slow_prev and fast_now > slow_now:
            sma_metadata = {
                "sma_fast": round(float(fast_now), 2),
                "sma_slow": round(float(slow_now), 2),
            }
            return Signal(
                strategy_name=self.name,
                symbol=symbol,
                asset_class=asset_class,
                action=SignalAction.BUY,
                confidence=self._sma_confidence(fast_now, slow_now),
                suggested_price=_quantize_price(price),
                metadata=sma_metadata,
            )

        # Death cross: fast crosses below slow
        if fast_prev >= slow_prev and fast_now < slow_now:
            sma_metadata = {
                "sma_fast": round(float(fast_now), 2),
                "sma_slow": round(float(slow_now), 2),
            }
            return Signal(
                strategy_name=self.name,
                symbol=symbol,
                asset_class=asset_class,
                action=SignalAction.SELL,
                confidence=self._sma_confidence(fast_now, slow_now),
                suggested_price=_quantize_price(price),
                metadata=sma_metadata,
            )

        return None

    @staticmethod
    def _sma_confidence(fast: float, slow: float) -> float:
        """A8: scale confidence by relative SMA separation.

        Marginal crosses (fast/slow within 0.05% of each other) get the
        floor 0.5 — they are noise-prone and the risk manager will size
        them accordingly. A 1% separation maps to ~0.85; 2%+ saturates
        to 1.0. This keeps a constant 0.6 from feeding equal capital to
        every cross regardless of magnitude.
        """
        slow_f = abs(float(slow))
        if slow_f <= 0:
            return 0.5
        sep = abs(float(fast) - float(slow)) / slow_f
        return float(min(1.0, max(0.5, 0.5 + sep * 35.0)))


class BollingerBandsStrategy(BaseStrategy):
    """
    Bollinger Bands Mean Reversion — volatility-based strategy.

    CONCEPT:
    Bollinger Bands consist of a middle SMA and upper/lower bands at
    ±N standard deviations. When price touches the lower band, the
    asset is statistically oversold; upper band means overbought.

    RULES (mean-reversion / re-entry):
    - BUY when prior bar closed BELOW the lower band AND current bar
      closes back inside the channel (>= lower band) — oversold bounce
      confirmed by re-entry, not breakout continuation.
    - SELL when prior bar closed ABOVE the upper band AND current bar
      closes back inside the channel (<= upper band) — overbought
      reversal confirmed.
    - Confirmation: %B indicator and bandwidth for squeeze detection

    Complements RSI: Bollinger reacts to volatility while RSI reacts
    to momentum. Together they reduce false signals.
    """

    @property
    def name(self) -> str:
        return "bollinger_bands"

    @property
    def default_parameters(self) -> dict:
        return {
            "bb_period": 20,
            "bb_std": 2.0,
            "use_squeeze_filter": True,
            "squeeze_threshold": 0.04,  # Bandwidth below this = squeeze
            "use_adx_filter": False,  # Mean reversion works in ranging markets
        }

    async def analyze(
        self,
        symbol: str,
        asset_class: AssetClass,
        df: pd.DataFrame,
    ) -> Signal | None:
        period = self.get_param("bb_period", 20)
        std = self.get_param("bb_std", 2.0)

        if len(df) < period + 10:
            return None

        if not self._passes_volume_filter(df, symbol):
            return None

        bb = safe_ta_call(ta.bbands, df["close"], length=period, std=std)
        if bb is None:
            return None

        # bbands returns columns prefixed by BBL/BBM/BBU/BBB/BBP. Older
        # pandas_ta versions formatted them as ``BBL_{period}_{std}``;
        # newer versions (>= 0.4.x) append an offset suffix to produce
        # ``BBL_{period}_{std}_{offset}``. Resolve by prefix-match so the
        # strategy is forward-compatible.
        def _resolve(prefix: str) -> str | None:
            for c in bb.columns:
                if c.startswith(prefix):
                    return c
            return None

        bbl_col = _resolve(f"BBL_{period}_{std}")
        bbu_col = _resolve(f"BBU_{period}_{std}")
        bbm_col = _resolve(f"BBM_{period}_{std}")
        # %B (BBP) was resolved here pre-Bottleneck-#7 to attach as a column;
        # the analyze path now reads price/band positions directly from
        # `bb_last` and `df`, so BBP is no longer needed at this layer.
        bbb_col = _resolve(f"BBB_{period}_{std}")  # Bandwidth

        if bbl_col is None or bbu_col is None or bbm_col is None:
            return None

        # Bottleneck #7: read the last two bars directly from `bb` and `df`
        # instead of cloning the whole OHLCV window with df.copy() just to
        # attach indicator columns we never persist. Saves an O(n) copy per
        # tick × symbol on the hot path.
        bb_last = bb.iloc[-1]
        bb_prev = bb.iloc[-2]
        close_last = float(df["close"].iloc[-1])
        close_prev = float(df["close"].iloc[-2])

        price = close_last
        lower = bb_last[bbl_col]
        upper = bb_last[bbu_col]
        mid = bb_last[bbm_col]
        prev_lower = bb_prev[bbl_col]
        prev_upper = bb_prev[bbu_col]

        if pd.isna(lower) or pd.isna(upper):
            return None

        # Squeeze filter: skip signals during very low volatility
        use_squeeze = self.get_param("use_squeeze_filter", True)
        squeeze_thresh = self.get_param("squeeze_threshold", 0.04)
        if use_squeeze and bbb_col is not None:
            bbb_now = bb_last.get(bbb_col)
            if bbb_now is not None and not pd.isna(bbb_now) and bbb_now < squeeze_thresh:
                self._logger.debug("bb_squeeze_detected", symbol=symbol)
                return None

        metadata = {
            "bb_lower": round(float(lower), 2),
            "bb_upper": round(float(upper), 2),
            "bb_mid": round(float(mid), 2),
            "price": round(float(price), 2),
        }

        # BUY: prior bar closed below the lower band, current bar re-enters
        # the channel (mean-reversion bounce, NOT breakout continuation).
        if close_prev < prev_lower and price >= lower:
            # Breach depth: how far the prior bar closed below the lower band,
            # normalized by the band width. Deeper breach → stronger oversold
            # → higher confidence on the bounce.
            band_width = float(upper) - float(lower)
            breach_depth = (float(prev_lower) - close_prev) / band_width if band_width > 0 else 0.0
            return self._build_bb_signal(
                symbol,
                asset_class,
                action=SignalAction.BUY,
                price=price,
                breach_depth=breach_depth,
                metadata=metadata,
                stop_loss=_quantize_price(lower - (upper - lower) * 0.1),
                take_profit=_quantize_price(mid),
                trigger="bb_lower_reentry",
            )

        # SELL: prior bar closed above the upper band, current bar re-enters
        # the channel (mean-reversion reversal).
        if close_prev > prev_upper and price <= upper:
            band_width = float(upper) - float(lower)
            breach_depth = (close_prev - float(prev_upper)) / band_width if band_width > 0 else 0.0
            return self._build_bb_signal(
                symbol,
                asset_class,
                action=SignalAction.SELL,
                price=price,
                breach_depth=breach_depth,
                metadata=metadata,
                stop_loss=None,
                take_profit=_quantize_price(mid),
                trigger="bb_upper_reentry",
            )

        return None

    def _build_bb_signal(
        self,
        symbol: str,
        asset_class: AssetClass,
        *,
        action: SignalAction,
        price: float,
        breach_depth: float,
        metadata: dict,
        stop_loss: Decimal | None,
        take_profit: Decimal,
        trigger: str,
    ) -> Signal:
        # Confidence scales with how deep the prior bar pierced the band
        # (in band-widths). 0 → 0.55, 0.5 band-widths → 1.0.
        confidence = min(1.0, max(0.5, 0.55 + max(breach_depth, 0.0) * 0.9))
        log_event = (
            "buy_signal_generated" if action is SignalAction.BUY else "sell_signal_generated"
        )
        self._logger.info(
            log_event, symbol=symbol, trigger=trigger, confidence=round(confidence, 3)
        )
        return Signal(
            strategy_name=self.name,
            symbol=symbol,
            asset_class=asset_class,
            action=action,
            confidence=confidence,
            suggested_price=_quantize_price(price),
            stop_loss=stop_loss,
            take_profit=take_profit,
            metadata={**metadata, "trigger": trigger},
        )


class MACDStrategy(BaseStrategy):
    """
    MACD (Moving Average Convergence Divergence) — momentum strategy.

    CONCEPT:
    MACD measures the relationship between two EMAs. When the MACD
    line crosses above the signal line, momentum is turning bullish.
    The histogram shows the strength of the trend.

    RULES:
    - BUY when MACD crosses above signal line AND histogram is positive
    - SELL when MACD crosses below signal line AND histogram is negative
    - Confirmation: histogram must be growing (increasing momentum)

    Complements mean reversion strategies: MACD catches trends that
    RSI and Bollinger miss. Best in trending markets.
    """

    @property
    def name(self) -> str:
        return "macd"

    @property
    def default_parameters(self) -> dict:
        return {
            "fast_period": 12,
            "slow_period": 26,
            "signal_period": 9,
            "use_histogram_filter": True,
            "use_adx_filter": True,  # Skip signals in ranging markets
            "adx_threshold": 20,
        }

    async def analyze(
        self,
        symbol: str,
        asset_class: AssetClass,
        df: pd.DataFrame,
    ) -> Signal | None:
        fast = self.get_param("fast_period", 12)
        slow = self.get_param("slow_period", 26)
        signal_p = self.get_param("signal_period", 9)

        if len(df) < slow + signal_p + 5:
            return None

        if not self._passes_volume_filter(df, symbol):
            return None

        if not self._passes_adx_filter(df, symbol):
            return None

        macd_df = safe_ta_call(ta.macd, df["close"], fast=fast, slow=slow, signal=signal_p)
        if macd_df is None:
            return None

        macd_col = f"MACD_{fast}_{slow}_{signal_p}"
        signal_col = f"MACDs_{fast}_{slow}_{signal_p}"
        hist_col = f"MACDh_{fast}_{slow}_{signal_p}"

        for col in [macd_col, signal_col, hist_col]:
            if col not in macd_df.columns:
                return None

        # Bottleneck #7: read the last two bars directly from `macd_df` and
        # `df` instead of cloning the whole OHLCV window with df.copy() just
        # to attach indicator columns we never persist.
        macd_last = macd_df.iloc[-1]
        macd_prev_row = macd_df.iloc[-2]

        if pd.isna(macd_last[macd_col]) or pd.isna(macd_last[signal_col]):
            return None

        macd_now = macd_last[macd_col]
        signal_now = macd_last[signal_col]
        hist_now = macd_last[hist_col]
        macd_prev = macd_prev_row[macd_col]
        signal_prev = macd_prev_row[signal_col]
        hist_prev = macd_prev_row[hist_col]
        price = float(df["close"].iloc[-1])

        # A4: scale histogram strength by ATR (volatility), not by `price * 1%`.
        # The old denominator (price * 0.01) made confidence price-dependent:
        # high-priced assets always got low confidence, sub-dollar assets
        # always saturated to 1.0. ATR is the natural per-bar move scale.
        atr_df = safe_ta_call(ta.atr, df["high"], df["low"], df["close"], length=14)
        atr_value: float | None = None
        if atr_df is not None:
            try:
                atr_last = atr_df.iloc[-1]
                if not pd.isna(atr_last) and float(atr_last) > 0:
                    atr_value = float(atr_last)
            except (IndexError, TypeError, ValueError):
                atr_value = None

        use_hist = self.get_param("use_histogram_filter", True)

        metadata = {
            "macd": round(float(macd_now), 4),
            "signal": round(float(signal_now), 4),
            "histogram": round(float(hist_now), 4),
            "price": round(float(price), 2),
        }

        # BUY: MACD crosses above signal line
        if macd_prev <= signal_prev and macd_now > signal_now:
            # A5: filter requires positive AND growing histogram. The old
            # check ``hist_now <= hist_prev`` could pass when hist_prev was
            # large-negative and hist_now small-negative (still bearish but
            # "growing"), or fail near the cross where hist_now ~ 0 and the
            # comparison was numerically unstable.
            if use_hist:
                if pd.isna(hist_now) or hist_now <= 0:
                    return None
                if not pd.isna(hist_prev) and hist_now <= hist_prev:
                    return None
            return self._build_macd_signal(
                symbol,
                asset_class,
                SignalAction.BUY,
                price,
                hist_now,
                metadata,
                trigger="macd_bullish_cross",
                atr_value=atr_value,
            )

        # SELL: MACD crosses below signal line
        if macd_prev >= signal_prev and macd_now < signal_now:
            # A5: symmetric — require negative AND deepening histogram.
            if use_hist:
                if pd.isna(hist_now) or hist_now >= 0:
                    return None
                if not pd.isna(hist_prev) and hist_now >= hist_prev:
                    return None
            return self._build_macd_signal(
                symbol,
                asset_class,
                SignalAction.SELL,
                price,
                hist_now,
                metadata,
                trigger="macd_bearish_cross",
                atr_value=atr_value,
            )

        return None

    def _build_macd_signal(
        self,
        symbol: str,
        asset_class: AssetClass,
        action: SignalAction,
        price: float,
        hist_now: float,
        metadata: dict,
        *,
        trigger: str,
        atr_value: float | None = None,
    ) -> Signal:
        # A4: normalize histogram by ATR (volatility), with a price-based
        # fallback that's clamped to avoid the cheap-asset blow-up the old
        # ``max(price*0.01, 0.01)`` formula caused.
        if atr_value and atr_value > 0:
            denom = atr_value
        else:
            denom = max(abs(float(price)) * 0.01, abs(float(price)) * 1e-4, 1e-9)
        hist_strength = abs(float(hist_now)) / denom
        confidence = min(1.0, max(0.5, 0.5 + hist_strength * 0.3))
        log_event = (
            "buy_signal_generated" if action is SignalAction.BUY else "sell_signal_generated"
        )
        self._logger.info(
            log_event, symbol=symbol, trigger=trigger, confidence=round(confidence, 3)
        )
        return Signal(
            strategy_name=self.name,
            symbol=symbol,
            asset_class=asset_class,
            action=action,
            confidence=confidence,
            suggested_price=_quantize_price(price),
            metadata={**metadata, "trigger": trigger},
        )


class TrendRegimeStrategy(BaseStrategy):
    """
    Time-series (absolute) momentum / trend overlay — EDGE-H001 (CONTROL_TOWER
    §7 Vía B). Long while the asset is in an established up-trend, flat (cash)
    otherwise.

    Economic thesis: time-series momentum / trend-following is one of the most
    robustly documented anomalies *out-of-sample* across decades and asset
    classes (Faber 2007; Moskowitz-Ooi-Pedersen 2012; AQR "A Century of Evidence
    on Trend-Following"). The edge is **risk management** — truncating the left
    tail (avoiding sustained drawdowns) — NOT return prediction, so it should
    surface as lower MaxDD + higher Sharpe, not necessarily higher CAGR.

    Rule (long/flat, daily):
      - BUY  when Close confirms an up-cross of SMA(N): the bar before the window
             was at/below the SMA and the last ``confirm_bars`` closes are above.
      - SELL when Close confirms a down-cross of SMA(N) (mirror) → step to cash.

    Deliberately a **pure** overlay: no volume/ADX filter (the trend itself is
    the regime filter). See docs/design/EDGE-H001-trend-regime-overlay.md. This
    strategy is RESEARCH-ONLY until a GO verdict (ADR-015); it must stay
    ``status: inactive`` in the live config so it never loads into the LIVE
    deploy path.
    """

    @property
    def name(self) -> str:
        return "trend_regime"

    @property
    def default_parameters(self) -> dict[str, int]:
        return {
            "sma_period": 200,  # classic long-term trend length, fixed a priori
            "confirm_bars": 1,  # bars the new state must persist before acting
        }

    async def analyze(
        self,
        symbol: str,
        asset_class: AssetClass,
        df: pd.DataFrame,
    ) -> Signal | None:
        period = int(self.get_param("sma_period", 200))
        confirm = max(1, int(self.get_param("confirm_bars", 1)))

        # Need the SMA window + `confirm` post-cross bars + one pre-cross bar.
        if len(df) < period + confirm + 1:
            return None

        df["sma_trend"] = safe_ta_call(ta.sma, df["close"], length=period)

        # The `confirm` most-recent bars plus the bar immediately before them.
        recent = df.iloc[-(confirm + 1) :]
        closes = recent["close"].to_numpy()
        smas = recent["sma_trend"].to_numpy()
        if pd.isna(smas).any():
            return None

        pre_close, pre_sma = float(closes[0]), float(smas[0])
        conf_closes, conf_smas = closes[1:], smas[1:]
        price = float(closes[-1])
        sma_now = float(smas[-1])

        # Confirmed up-cross: was at/below the SMA, now `confirm` closes above it.
        up = pre_close <= pre_sma and bool((conf_closes > conf_smas).all())
        # Confirmed down-cross: was at/above the SMA, now `confirm` closes below.
        down = pre_close >= pre_sma and bool((conf_closes < conf_smas).all())

        if up or down:
            action = SignalAction.BUY if up else SignalAction.SELL
            return Signal(
                strategy_name=self.name,
                symbol=symbol,
                asset_class=asset_class,
                action=action,
                confidence=self._trend_confidence(price, sma_now),
                suggested_price=_quantize_price(price),
                metadata={
                    "sma_period": period,
                    "sma": round(sma_now, 2),
                    "confirm_bars": confirm,
                },
            )
        return None

    @staticmethod
    def _trend_confidence(price: float, sma: float) -> float:
        """Scale confidence by how far price sits from the SMA (relative).

        A cross that clears the SMA by a wide margin is a stronger trend signal
        than one hugging it: 0% separation -> floor 0.5; ~6% -> saturates 1.0.
        """
        s = abs(float(sma))
        if s <= 0:
            return 0.5
        sep = abs(float(price) - float(sma)) / s
        return float(min(1.0, max(0.5, 0.5 + sep * 8.0)))


# =============================================================================
# EDGE-H002 — volatility-targeting weight law (shared, pure, testable)
# =============================================================================
# The economic core of the vol-targeting overlay (Moreira-Muir): scale exposure
# inversely to realized volatility to target a constant risk level. Long-only,
# no leverage (cap 1.0) — the cash-account-honest variant. See
# docs/design/EDGE-H002-volatility-targeting-overlay.md. Reused by the live
# research strategy below AND the VolTargetBT backtest adapter so both engines
# share one law (and one set of unit tests).


def annualized_realized_vol(close: pd.Series, lookback: int) -> float | None:
    """Annualized realized volatility of daily simple returns over ``lookback``
    bars (``std(returns) * sqrt(252)``). Returns ``None`` when there is not
    enough data to form the window.
    """
    if lookback < 2 or len(close) < lookback + 1:
        return None
    returns = close.pct_change()
    sigma = returns.iloc[-lookback:].std()
    if pd.isna(sigma):
        return None
    annualized: float = float(sigma) * (252.0**0.5)
    return annualized


def vol_target_weight(
    realized_vol: float | None,
    target_vol: float,
    max_weight: float = 1.0,
) -> float:
    """EDGE-H002 weight law: ``w = clip(sigma_target / realized_vol, 0, max_weight)``.

    - Fully invested (``max_weight``) when realized vol is at/below target.
    - De-risked toward cash as realized vol rises above target.
    - ``max_weight=1.0`` => no leverage (cash account).
    - Degenerate calm (``realized_vol`` is ``None``/``0``/``NaN``) => ``max_weight``
      (nothing to de-risk against).
    """
    if realized_vol is None or pd.isna(realized_vol) or realized_vol <= 0:
        return float(max_weight)
    return float(min(max_weight, max(0.0, target_vol / realized_vol)))


class VolTargetStrategy(BaseStrategy):
    """
    Volatility-targeting overlay (EDGE-H002, CONTROL_TOWER §7 Vía B).

    Economic thesis: realized volatility is persistent/forecastable while
    expected returns do not rise proportionally with it (Moreira-Muir,
    *Volatility-Managed Portfolios*), so down-weighting exposure when vol is high
    raises risk-adjusted return. The edge is **risk management** (lower MaxDD +
    higher Sharpe), not return prediction.

    **This is a position-SIZING overlay, not a discrete BUY/SELL signal
    generator.** Its honest live home is `RiskManager` position sizing; this
    `BaseStrategy` is a **thin research-only** surface (registered for symmetry,
    kept `status: inactive` so it never loads into LIVE) that computes and logs
    the target weight `w = clip(sigma*/sigma_realized, 0, 1)` for observability,
    and intentionally emits **no** `Signal` (returns `None`). The actual edge is
    validated by the `VolTargetBT` backtest adapter via the §7 harness. See
    docs/design/EDGE-H002-volatility-targeting-overlay.md.
    """

    @property
    def name(self) -> str:
        return "vol_target"

    @property
    def default_parameters(self) -> dict[str, float]:
        return {
            "sigma_target": 0.15,  # 15% annualized risk target (fixed a priori)
            "vol_lookback": 20.0,  # 20-day realized-vol window
            "max_weight": 1.0,  # no leverage (cash account)
        }

    async def analyze(
        self,
        symbol: str,
        asset_class: AssetClass,
        df: pd.DataFrame,
    ) -> Signal | None:
        lookback = int(self.get_param("vol_lookback", 20))
        sigma_target = float(self.get_param("sigma_target", 0.15))
        max_weight = float(self.get_param("max_weight", 1.0))

        sigma = annualized_realized_vol(df["close"], lookback)
        if sigma is None:
            return None

        weight = vol_target_weight(sigma, sigma_target, max_weight)
        # Observability only — the weight feeds a future RiskManager sizing
        # policy, not a discrete order. No Signal is emitted by design.
        self._logger.info(
            "vol_target_weight",
            symbol=symbol,
            realized_vol=round(sigma, 4),
            sigma_target=sigma_target,
            target_weight=round(weight, 4),
        )
        return None


# =============================================================================
# Strategy Registry — maps strategy names to classes
# =============================================================================

STRATEGY_REGISTRY: dict[str, type[BaseStrategy]] = {
    "rsi_mean_reversion": RSIMeanReversionStrategy,
    "sma_crossover": SMACrossoverStrategy,
    "bollinger_bands": BollingerBandsStrategy,
    "macd": MACDStrategy,
    "trend_regime": TrendRegimeStrategy,
    "vol_target": VolTargetStrategy,
}


def get_strategy(name: str, parameters: dict | None = None) -> BaseStrategy:
    """Factory function to create a strategy by name."""
    strategy_class = STRATEGY_REGISTRY.get(name)
    if not strategy_class:
        raise ValueError(f"Unknown strategy: '{name}'. Available: {list(STRATEGY_REGISTRY.keys())}")
    return strategy_class(parameters=parameters)
