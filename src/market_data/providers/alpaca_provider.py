"""
Alpaca Market Data Provider — REST historical bars + WebSocket real-time.

This provider uses the alpaca-py SDK to:
1. Fetch historical OHLCV bars via REST (StockHistoricalDataClient)
2. Stream real-time bars via WebSocket (StockDataStream)

Architecture: This is a "provider" in the Port/Adapter pattern. The
MarketDataService (service.py) calls this provider — it doesn't know
or care that we're using Alpaca underneath. Swapping to a different
data source means writing a new provider, zero changes to the service.

Rate limits (Alpaca free tier):
- REST: 200 req/min
- WebSocket: unlimited messages, max 1 connection per API key
- Data feed: "iex" (free, 15-min delayed for non-subscribers)
           or "sip" (paid, real-time consolidated tape)
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal

import structlog

from src.common.models import OHLCV, AssetClass, PriceUpdate
from src.config import get_settings

# SEC-15: Constants for WebSocket data validation.
# Reject prices that are clearly bogus — prevents bad data from triggering
# erroneous trades via the exit manager or risk manager.
_WS_MAX_PRICE = Decimal("1_000_000")  # No single share/coin above $1M
_WS_MIN_PRICE = Decimal("0.0001")  # Must be positive (crypto can be fractions of a cent)
_WS_MAX_TIMESTAMP_DRIFT_SECONDS = 300  # Reject data older than 5 minutes

logger = structlog.get_logger()


class AlpacaMarketDataProvider:
    """
    Fetches stock and crypto market data from Alpaca's data API.

    REST methods are synchronous (alpaca-py SDK is sync for data clients),
    so we call them from async code using run_in_executor when needed.
    """

    def __init__(self) -> None:
        self._data_client = None
        self._crypto_client = None
        self._stream_client = None
        self._logger = logger.bind(provider="alpaca_market_data")

    def connect(self) -> None:
        """Initialize the Alpaca data clients (REST) for stocks and crypto."""
        from alpaca.data.historical import CryptoHistoricalDataClient, StockHistoricalDataClient

        settings = get_settings()

        if not settings.alpaca_api_key:
            raise ValueError(
                "ALPACA_API_KEY not set. Get keys at "
                "https://app.alpaca.markets/paper/dashboard/overview"
            )

        self._data_client = StockHistoricalDataClient(
            api_key=settings.alpaca_api_key,
            secret_key=settings.alpaca_secret_key,
        )

        self._crypto_client = CryptoHistoricalDataClient(
            api_key=settings.alpaca_api_key,
            secret_key=settings.alpaca_secret_key,
        )

        self._logger.info(
            "data_client_connected",
            feed=settings.alpaca_feed,
            crypto_enabled=True,
        )

    def fetch_historical_bars(
        self,
        symbol: str,
        start: datetime,
        end: datetime | None = None,
        timeframe: str = "1Min",
    ) -> list[OHLCV]:
        """
        Fetch historical OHLCV bars from Alpaca REST API.

        Args:
            symbol: Ticker symbol (e.g., "AAPL")
            start: Start datetime (timezone-aware or naive UTC)
            end: End datetime (defaults to now)
            timeframe: Bar size — "1Min", "5Min", "15Min", "1Hour", "1Day"

        Returns:
            List of OHLCV objects sorted by timestamp ascending.

        Note: Alpaca returns max ~10,000 bars per request. For longer
        ranges, the SDK handles pagination automatically.
        """
        from alpaca.data.requests import CryptoBarsRequest, StockBarsRequest
        from alpaca.data.timeframe import TimeFrame, TimeFrameUnit

        if not self._data_client:
            raise RuntimeError("Provider not connected. Call connect() first.")

        # Parse timeframe string to Alpaca's TimeFrame object
        timeframe_map = {
            "1Min": TimeFrame(1, TimeFrameUnit.Minute),
            "5Min": TimeFrame(5, TimeFrameUnit.Minute),
            "15Min": TimeFrame(15, TimeFrameUnit.Minute),
            "1Hour": TimeFrame(1, TimeFrameUnit.Hour),
            "1Day": TimeFrame(1, TimeFrameUnit.Day),
        }
        tf = timeframe_map.get(timeframe)
        if tf is None:
            raise ValueError(
                f"Unsupported timeframe: {timeframe}. Valid: {list(timeframe_map.keys())}"
            )

        is_crypto = "/" in symbol

        self._logger.info(
            "fetching_historical_bars",
            symbol=symbol,
            start=start.isoformat(),
            end=end.isoformat() if end else "now",
            timeframe=timeframe,
            asset_type="crypto" if is_crypto else "stock",
        )

        if is_crypto:
            request = CryptoBarsRequest(
                symbol_or_symbols=symbol,
                timeframe=tf,
                start=start,
                end=end,
            )
            bars_response = self._crypto_client.get_crypto_bars(request)
            asset_class = AssetClass.CRYPTO
        else:
            settings = get_settings()
            request = StockBarsRequest(
                symbol_or_symbols=symbol,
                timeframe=tf,
                start=start,
                end=end,
                feed=settings.alpaca_feed,
            )
            bars_response = self._data_client.get_stock_bars(request)
            asset_class = AssetClass.STOCK

        # Convert Alpaca bars to our OHLCV DTOs
        bars = bars_response.data.get(symbol, [])
        result = []
        for bar in bars:
            result.append(
                OHLCV(
                    symbol=symbol,
                    timestamp=bar.timestamp,
                    open=Decimal(str(bar.open)),
                    high=Decimal(str(bar.high)),
                    low=Decimal(str(bar.low)),
                    close=Decimal(str(bar.close)),
                    volume=Decimal(str(bar.volume)),
                    asset_class=asset_class,
                )
            )

        self._logger.info(
            "historical_bars_fetched",
            symbol=symbol,
            bar_count=len(result),
            first=result[0].timestamp.isoformat() if result else None,
            last=result[-1].timestamp.isoformat() if result else None,
        )

        return result

    def fetch_historical_bars_multi(
        self,
        symbols: list[str],
        start: datetime,
        end: datetime | None = None,
        timeframe: str = "1Min",
    ) -> dict[str, list[OHLCV]]:
        """
        Fetch historical bars for multiple symbols in a single API call.

        More efficient than calling fetch_historical_bars() per symbol
        because Alpaca batches the request server-side.

        Returns:
            Dict mapping symbol → list of OHLCV bars.
        """
        from alpaca.data.requests import CryptoBarsRequest, StockBarsRequest
        from alpaca.data.timeframe import TimeFrame, TimeFrameUnit

        if not self._data_client:
            raise RuntimeError("Provider not connected. Call connect() first.")

        timeframe_map = {
            "1Min": TimeFrame(1, TimeFrameUnit.Minute),
            "5Min": TimeFrame(5, TimeFrameUnit.Minute),
            "15Min": TimeFrame(15, TimeFrameUnit.Minute),
            "1Hour": TimeFrame(1, TimeFrameUnit.Hour),
            "1Day": TimeFrame(1, TimeFrameUnit.Day),
        }
        tf = timeframe_map.get(timeframe)
        if tf is None:
            raise ValueError(f"Unsupported timeframe: {timeframe}")

        # Split symbols into stocks and crypto
        stock_symbols = [s for s in symbols if "/" not in s]
        crypto_symbols = [s for s in symbols if "/" in s]

        self._logger.info(
            "fetching_multi_historical_bars",
            symbols=symbols,
            stocks=len(stock_symbols),
            crypto=len(crypto_symbols),
            timeframe=timeframe,
        )

        result: dict[str, list[OHLCV]] = {}

        # Fetch stock bars
        if stock_symbols:
            settings = get_settings()
            request = StockBarsRequest(
                symbol_or_symbols=stock_symbols,
                timeframe=tf,
                start=start,
                end=end,
                feed=settings.alpaca_feed,
            )
            bars_response = self._data_client.get_stock_bars(request)
            for sym in stock_symbols:
                bars = bars_response.data.get(sym, [])
                result[sym] = [
                    OHLCV(
                        symbol=sym,
                        timestamp=bar.timestamp,
                        open=Decimal(str(bar.open)),
                        high=Decimal(str(bar.high)),
                        low=Decimal(str(bar.low)),
                        close=Decimal(str(bar.close)),
                        volume=Decimal(str(bar.volume)),
                        asset_class=AssetClass.STOCK,
                    )
                    for bar in bars
                ]

        # Fetch crypto bars
        if crypto_symbols:
            request = CryptoBarsRequest(
                symbol_or_symbols=crypto_symbols,
                timeframe=tf,
                start=start,
                end=end,
            )
            bars_response = self._crypto_client.get_crypto_bars(request)
            for sym in crypto_symbols:
                bars = bars_response.data.get(sym, [])
                result[sym] = [
                    OHLCV(
                        symbol=sym,
                        timestamp=bar.timestamp,
                        open=Decimal(str(bar.open)),
                        high=Decimal(str(bar.high)),
                        low=Decimal(str(bar.low)),
                        close=Decimal(str(bar.close)),
                        volume=Decimal(str(bar.volume)),
                        asset_class=AssetClass.CRYPTO,
                    )
                    for bar in bars
                ]

        total = sum(len(v) for v in result.values())
        self._logger.info(
            "multi_historical_bars_fetched",
            symbols=symbols,
            total_bars=total,
        )

        return result

    async def subscribe_realtime(
        self,
        symbols: list[str],
        on_bar: Callable | None = None,
        on_quote: Callable | None = None,
    ) -> None:
        """
        Subscribe to real-time bar and/or quote updates via WebSocket.

        Args:
            symbols: List of tickers to subscribe to (e.g., ["AAPL", "MSFT"])
            on_bar: Async callback(OHLCV) for completed 1-minute bars
            on_quote: Async callback(PriceUpdate) for real-time quotes

        This method blocks — run it in a background task:
            asyncio.create_task(provider.subscribe_realtime(["AAPL"], on_bar=...))
        """
        from alpaca.data.live import StockDataStream

        settings = get_settings()

        if not settings.alpaca_api_key:
            raise ValueError("ALPACA_API_KEY not set.")

        self._stream_client = StockDataStream(
            api_key=settings.alpaca_api_key,
            secret_key=settings.alpaca_secret_key,
            feed=settings.alpaca_feed,
        )

        if on_bar:

            async def _handle_bar(bar):
                # SEC-15: Validate WebSocket bar data before processing
                close_price = Decimal(str(bar.close))
                if not (_WS_MIN_PRICE <= close_price <= _WS_MAX_PRICE):
                    self._logger.warning(
                        "ws_bar_rejected_price",
                        symbol=bar.symbol,
                        close=str(close_price),
                        reason="price out of valid range",
                    )
                    return
                if bar.timestamp and hasattr(bar.timestamp, "timestamp"):
                    age = abs(datetime.now(UTC).timestamp() - bar.timestamp.timestamp())
                    if age > _WS_MAX_TIMESTAMP_DRIFT_SECONDS:
                        self._logger.warning(
                            "ws_bar_rejected_stale",
                            symbol=bar.symbol,
                            age_seconds=int(age),
                        )
                        return

                ohlcv = OHLCV(
                    symbol=bar.symbol,
                    timestamp=bar.timestamp,
                    open=Decimal(str(bar.open)),
                    high=Decimal(str(bar.high)),
                    low=Decimal(str(bar.low)),
                    close=close_price,
                    volume=Decimal(str(bar.volume)),
                    asset_class=AssetClass.STOCK,
                )
                await on_bar(ohlcv)

            self._stream_client.subscribe_bars(_handle_bar, *symbols)

        if on_quote:

            async def _handle_quote(quote):
                # SEC-15: Validate WebSocket quote data before processing
                price = Decimal(str(quote.ask_price or quote.bid_price or 0))
                if price > 0 and not (_WS_MIN_PRICE <= price <= _WS_MAX_PRICE):
                    self._logger.warning(
                        "ws_quote_rejected_price",
                        symbol=quote.symbol,
                        price=str(price),
                    )
                    return
                if quote.timestamp and hasattr(quote.timestamp, "timestamp"):
                    age = abs(datetime.now(UTC).timestamp() - quote.timestamp.timestamp())
                    if age > _WS_MAX_TIMESTAMP_DRIFT_SECONDS:
                        self._logger.warning(
                            "ws_quote_rejected_stale",
                            symbol=quote.symbol,
                            age_seconds=int(age),
                        )
                        return

                price_update = PriceUpdate(
                    symbol=quote.symbol,
                    asset_class=AssetClass.STOCK,
                    price=price,
                    bid=Decimal(str(quote.bid_price)) if quote.bid_price else None,
                    ask=Decimal(str(quote.ask_price)) if quote.ask_price else None,
                    timestamp=quote.timestamp,
                )
                await on_quote(price_update)

            self._stream_client.subscribe_quotes(_handle_quote, *symbols)

        self._logger.info(
            "realtime_subscribing",
            symbols=symbols,
            bars=on_bar is not None,
            quotes=on_quote is not None,
            feed=settings.alpaca_feed,
        )

        # This blocks — runs the WebSocket event loop
        self._stream_client.run()

    def stop_realtime(self) -> None:
        """Stop the WebSocket stream."""
        if self._stream_client:
            self._stream_client.stop()
            self._stream_client = None
            self._logger.info("realtime_stopped")
