"""
Market Data Service — orchestrates data ingestion, storage, and distribution.

This is the single entry point for all market data operations. Other modules
(strategies, backtesting, API endpoints) call this service — they never talk
to providers or the database directly.

Responsibilities:
1. Fetch historical bars via provider → batch insert into TimescaleDB
2. Stream real-time data via WebSocket → cache in Redis + emit events
3. Ensure symbols exist in the symbols table before inserting market data

Data flow:
    Alpaca API → AlpacaProvider → MarketDataService → TimescaleDB
                                                    → Redis (latest prices)
                                                    → EventBus (price updates)
"""

import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import structlog
from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.common.database import MarketDataModel, SymbolModel, async_session_factory
from src.common.event_bus import event_bus
from src.common.models import OHLCV, AssetClass, PriceUpdate
from src.market_data.providers.alpaca_provider import AlpacaMarketDataProvider

logger = structlog.get_logger()


class MarketDataService:
    """
    Orchestrates market data ingestion and distribution.

    Usage:
        service = MarketDataService()
        service.connect()

        # Fetch and store historical data
        count = await service.fetch_and_store_historical("AAPL", start, end)

        # Start real-time streaming (runs in background)
        await service.start_realtime(["AAPL", "MSFT"])
    """

    def __init__(self) -> None:
        self._provider = AlpacaMarketDataProvider()
        self._redis = None
        # COST-4E (issue #164): in-process price cache used when Redis is
        # not configured. Behaviour is identical to the Redis path for
        # ``desired_count=1`` (single-replica) deployments because there is
        # only one consumer of the cache. When the service is scaled to
        # multiple replicas in prod, restore the shared Redis cache so all
        # replicas see the same latest tick — see
        # ``docs/runbook/redis-reenable.md``.
        # Sized to comfortably hold the active universe (~100 symbols) plus
        # headroom; TTL mirrors the previous Redis ``setex(60)``.
        from cachetools import TTLCache

        self._local_price_cache: TTLCache = TTLCache(maxsize=10_000, ttl=60)
        self._logger = logger.bind(service="market_data")

    def connect(self) -> None:
        """Initialize the market data provider and (optionally) Redis client."""
        self._provider.connect()
        self._connect_redis()
        self._logger.info("market_data_service_connected")

    def _connect_redis(self) -> None:
        """Initialize Redis client for caching latest prices.

        COST-4E (issue #164): Redis is optional. If ``REDIS_URL`` is empty
        we skip the connect entirely and rely on the in-process
        ``_local_price_cache``. This keeps the dev/single-replica prod
        deployments cheaper (no ElastiCache cluster) while preserving the
        Redis code path for the future multi-replica scale-out — to
        re-enable, set ``REDIS_URL`` and run ``cdk deploy TradingCache``.
        """
        from src.config import get_settings

        settings = get_settings()
        if not settings.redis_url:
            # PROD-MULTI-REPLICA: when scaling ECS ``desired_count > 1``,
            # set ``REDIS_URL`` so all replicas share the same latest-price
            # cache (otherwise each replica has its own stale view).
            self._logger.info(
                "redis_disabled_using_local_cache",
                hint="Set REDIS_URL to re-enable shared Redis cache (multi-replica)",
            )
            self._redis = None
            return

        try:
            import redis

            # REDIS-2: use the auth-injected URL. Log scheme + host only so
            # the token never reaches CloudWatch.
            redis_url = settings.get_effective_redis_url()
            self._redis = redis.from_url(
                redis_url,
                decode_responses=True,
                socket_connect_timeout=5,
                socket_timeout=5,
                retry_on_timeout=True,
                health_check_interval=30,
            )
            self._redis.ping()
            from urllib.parse import urlparse

            _p = urlparse(settings.redis_url)
            self._logger.info("redis_connected", scheme=_p.scheme, host=_p.hostname, port=_p.port)
        except Exception as e:
            self._logger.warning(
                "redis_connection_failed",
                error=str(e),
                hint="Real-time price caching disabled. Redis not required for historical data.",
            )
            self._redis = None

    # =========================================================================
    # Bar-sequence audit (MD-GAP-1, MD-OOO-1)
    # =========================================================================

    # Map timeframe string → expected gap between consecutive bars.
    # Daily bars are session-bounded, so weekend gaps are normal — only flag
    # gaps STRICTLY greater than the expected stride for intraday timeframes.
    _TIMEFRAME_DELTA: dict[str, timedelta] = {
        "1Min": timedelta(minutes=1),
        "5Min": timedelta(minutes=5),
        "15Min": timedelta(minutes=15),
        "1Hour": timedelta(hours=1),
    }

    def _audit_bar_sequence(self, bars: list[OHLCV], *, timeframe: str) -> None:
        """Emit structured events when a bar batch has gaps or is out of order.

        Audit-only: does NOT mutate the batch. Upsert PK + timestamp validators
        already make ingestion safe; this surfaces provider quirks (missing
        intraday bars, jumbled deliveries) that would otherwise be invisible.

        Daily/weekly timeframes are skipped because session-aware gap detection
        requires a calendar (MD-CA-1 territory).
        """
        if len(bars) < 2:
            return
        symbol = bars[0].symbol
        # Out-of-order: any bar whose timestamp is <= its predecessor.
        ooo_count = sum(
            1 for a, b in zip(bars, bars[1:], strict=False) if b.timestamp <= a.timestamp
        )
        if ooo_count:
            self._logger.warning(
                "bars_out_of_order",
                symbol=symbol,
                timeframe=timeframe,
                ooo_count=ooo_count,
                batch_size=len(bars),
            )
        # Gap detection: only for intraday timeframes with a known stride.
        expected = self._TIMEFRAME_DELTA.get(timeframe)
        if expected is None:
            return
        sorted_bars = sorted(bars, key=lambda b: b.timestamp)
        gaps: list[tuple[datetime, datetime]] = []
        for a, b in zip(sorted_bars, sorted_bars[1:], strict=False):
            delta = b.timestamp - a.timestamp
            if delta > expected:
                gaps.append((a.timestamp, b.timestamp))
        if gaps:
            self._logger.warning(
                "bars_gap_detected",
                symbol=symbol,
                timeframe=timeframe,
                gap_count=len(gaps),
                first_gap_from=gaps[0][0].isoformat(),
                first_gap_to=gaps[0][1].isoformat(),
                batch_size=len(bars),
            )

    # =========================================================================
    # Symbol management
    # =========================================================================

    async def ensure_symbol_exists(
        self, session: AsyncSession, ticker: str, asset_class: AssetClass = AssetClass.STOCK
    ) -> int:
        """
        Ensure a symbol exists in the symbols table and return its ID.

        Uses INSERT ... ON CONFLICT DO NOTHING for idempotency.
        This is called before inserting market data to satisfy the FK constraint.
        """
        # Try to find existing symbol
        result = await session.execute(select(SymbolModel.id).where(SymbolModel.ticker == ticker))
        symbol_id = result.scalar_one_or_none()

        if symbol_id is not None:
            return symbol_id

        # Upsert: INSERT or return existing — always returns an ID
        stmt = (
            pg_insert(SymbolModel)
            .values(
                ticker=ticker,
                asset_class=asset_class,
                is_active=True,
            )
            .on_conflict_do_update(
                index_elements=["ticker"],
                set_={"is_active": True},
            )
            .returning(SymbolModel.id)
        )
        result = await session.execute(stmt)
        symbol_id = result.scalar_one()

        await session.flush()
        return symbol_id

    # =========================================================================
    # Historical data: fetch from provider → batch insert into TimescaleDB
    # =========================================================================

    async def fetch_and_store_historical(
        self,
        symbol: str,
        start: datetime,
        end: datetime | None = None,
        timeframe: str = "1Min",
        asset_class: AssetClass = AssetClass.STOCK,
    ) -> int:
        """
        Fetch historical bars from provider and store in TimescaleDB.

        Args:
            symbol: Ticker (e.g., "AAPL")
            start: Start date
            end: End date (defaults to now)
            timeframe: Bar size ("1Min", "5Min", "1Hour", "1Day")
            asset_class: Asset class for the symbol

        Returns:
            Number of bars stored.
        """
        # Fetch from Alpaca (sync SDK call, run in executor to not block)
        loop = asyncio.get_event_loop()
        bars = await loop.run_in_executor(
            None,
            lambda: self._provider.fetch_historical_bars(symbol, start, end, timeframe),
        )

        if not bars:
            self._logger.warning("no_bars_returned", symbol=symbol, start=start)
            return 0

        # Store in DB
        count = await self._batch_insert_bars(bars, asset_class, timeframe=timeframe)
        return count

    async def fetch_and_store_historical_multi(
        self,
        symbols: list[str],
        start: datetime,
        end: datetime | None = None,
        timeframe: str = "1Min",
        asset_class: AssetClass = AssetClass.STOCK,
    ) -> dict[str, int]:
        """
        Fetch and store historical bars for multiple symbols.

        More efficient than calling fetch_and_store_historical() per symbol
        because it uses a single API call for all symbols.

        Returns:
            Dict mapping symbol → number of bars stored.
        """
        loop = asyncio.get_event_loop()
        all_bars = await loop.run_in_executor(
            None,
            lambda: self._provider.fetch_historical_bars_multi(symbols, start, end, timeframe),
        )

        result: dict[str, int] = {}
        for sym, bars in all_bars.items():
            if bars:
                count = await self._batch_insert_bars(bars, asset_class, timeframe=timeframe)
                result[sym] = count
            else:
                result[sym] = 0

        total = sum(result.values())
        self._logger.info(
            "multi_historical_stored",
            symbols=list(result.keys()),
            total_bars=total,
            per_symbol=result,
        )

        return result

    async def _batch_insert_bars(
        self,
        bars: list[OHLCV],
        asset_class: AssetClass = AssetClass.STOCK,
        batch_size: int = 5000,
        timeframe: str = "1Day",
    ) -> int:
        """
        Batch insert OHLCV bars into the market_data hypertable.

        Uses PostgreSQL's INSERT ... ON CONFLICT DO UPDATE (upsert) to
        handle duplicate timestamps gracefully. This means re-fetching
        data for the same period is safe — it updates instead of failing.

        Inserts in batches of 5000 rows for memory efficiency.
        """
        if not bars:
            return 0

        # BUG-MD-B guard: this method derives symbol_id once from
        # bars[0].symbol and applies it to every row. A mixed-symbol
        # batch would silently mis-attribute non-leading bars. Reject.
        symbols = {b.symbol for b in bars}
        if len(symbols) > 1:
            raise ValueError(
                f"_batch_insert_bars requires single-symbol batch, got {sorted(symbols)}"
            )

        # MD-OOO-1 / MD-GAP-1: audit-only observability over the batch.
        # We do NOT reject or sort; the upsert PK absorbs duplicates and
        # out-of-order writes. But silent gaps/jumbled batches are usually
        # provider bugs worth surfacing in CW.
        self._audit_bar_sequence(bars, timeframe=timeframe)

        total_inserted = 0

        async with async_session_factory() as session:
            # Ensure symbol exists and get its ID
            symbol = bars[0].symbol
            symbol_id = await self.ensure_symbol_exists(session, symbol, asset_class)

            # Process in batches
            for i in range(0, len(bars), batch_size):
                batch = bars[i : i + batch_size]

                values = [
                    {
                        "time": bar.timestamp,
                        "symbol_id": symbol_id,
                        "timeframe": timeframe,
                        "open": bar.open,
                        "high": bar.high,
                        "low": bar.low,
                        "close": bar.close,
                        "volume": bar.volume,
                    }
                    for bar in batch
                ]

                # Upsert: on duplicate (time, symbol_id, timeframe), update OHLCV
                stmt = pg_insert(MarketDataModel).values(values)
                stmt = stmt.on_conflict_do_update(
                    index_elements=["time", "symbol_id", "timeframe"],
                    set_={
                        "open": stmt.excluded.open,
                        "high": stmt.excluded.high,
                        "low": stmt.excluded.low,
                        "close": stmt.excluded.close,
                        "volume": stmt.excluded.volume,
                    },
                )

                await session.execute(stmt)
                total_inserted += len(batch)

            await session.commit()

        self._logger.info(
            "bars_stored",
            symbol=symbol,
            count=total_inserted,
            first=bars[0].timestamp.isoformat(),
            last=bars[-1].timestamp.isoformat(),
        )

        return total_inserted

    # =========================================================================
    # Real-time data: WebSocket → Redis cache + EventBus
    # =========================================================================

    async def start_realtime(self, symbols: list[str]) -> None:
        """
        Start real-time market data streaming for given symbols.

        This runs in the background. Each completed 1-minute bar is:
        1. Inserted into TimescaleDB (market_data hypertable)
        2. Cached in Redis as latest price

        Each quote update is:
        1. Cached in Redis (price:{SYMBOL})
        2. Published via event_bus ("market.price_update")

        Usage:
            asyncio.create_task(service.start_realtime(["AAPL", "MSFT"]))
        """
        self._logger.info("starting_realtime", symbols=symbols)

        await self._provider.subscribe_realtime(
            symbols=symbols,
            on_bar=self._handle_realtime_bar,
            on_quote=self._handle_realtime_quote,
        )

    async def _handle_realtime_bar(self, bar: OHLCV) -> None:
        """Handle a completed 1-minute bar from the WebSocket."""
        # Store in TimescaleDB
        try:
            await self._batch_insert_bars([bar])
        except Exception as e:
            self._logger.error(
                "realtime_bar_store_failed",
                symbol=bar.symbol,
                error=str(e),
            )

        # Update Redis cache
        self._cache_price(bar.symbol, bar.close, bar.volume)

    async def _handle_realtime_quote(self, quote: PriceUpdate) -> None:
        """Handle a real-time quote from the WebSocket."""
        # Cache in Redis
        self._cache_price(quote.symbol, quote.price, quote.volume)

        # Emit event for other modules (strategies, dashboard, etc.)
        await event_bus.emit(
            "market.price_update",
            price_update=quote,
        )

    # =========================================================================
    # Redis caching for latest prices
    # =========================================================================

    def _cache_price(
        self,
        symbol: str,
        price: Decimal,
        volume: Decimal | None = None,
    ) -> None:
        """
        Cache the latest price in Redis.

        Key pattern: price:{SYMBOL}
        Value: JSON with price, volume, and timestamp
        TTL: 60 seconds (stale data auto-expires)

        Other modules can read this for instant price lookups without
        hitting the database:
            redis.get("price:AAPL") → {"price": "175.50", "volume": "1234", ...}

        COST-4E (issue #164): when Redis is disabled the value is stored in
        the in-process ``_local_price_cache`` (``cachetools.TTLCache``)
        instead. Same JSON shape, same 60s TTL, same key.
        """
        import json
        from datetime import datetime

        key = f"price:{symbol}"
        value = json.dumps(
            {
                "price": str(price),
                "volume": str(volume) if volume is not None else None,
                "updated_at": datetime.now(UTC).isoformat(),
            }
        )

        if self._redis is None:
            # PROD-MULTI-REPLICA: this path is per-process; in a
            # multi-replica deployment each task would have its own view.
            # Re-enable Redis when scaling out (see redis-reenable.md).
            self._local_price_cache[key] = value
            return

        try:
            self._redis.setex(key, 60, value)
        except Exception as e:
            self._logger.warning(
                "redis_cache_failed",
                symbol=symbol,
                error=str(e),
            )

    def get_cached_price(self, symbol: str) -> dict | None:
        """
        Get the latest cached price.

        Returns None if not cached or backing store unavailable.

        REDIS-3: emits ``RedisCacheHit`` / ``RedisCacheMiss`` count metrics
        so the CloudWatch dashboard can compute hit-ratio (m1/(m1+m2)).
        Metric names retained for dashboard compatibility even when the
        backing store is the in-process TTLCache (COST-4E, issue #164).
        """
        import json

        from src.monitoring.metrics import put_metric

        key = f"price:{symbol}"

        if self._redis is None:
            value = self._local_price_cache.get(key)
            if value:
                put_metric("RedisCacheHit", 1, dimensions={"Key": "price"})
                return json.loads(value)
            put_metric("RedisCacheMiss", 1, dimensions={"Key": "price"})
            return None

        try:
            value = self._redis.get(key)
            if value:
                put_metric("RedisCacheHit", 1, dimensions={"Key": "price"})
                return json.loads(value)
            put_metric("RedisCacheMiss", 1, dimensions={"Key": "price"})
        except Exception:
            logger.debug("redis_price_fetch_failed", symbol=symbol)
        return None

    # =========================================================================
    # Query helpers
    # =========================================================================

    async def get_bar_count(self, symbol: str | None = None, timeframe: str | None = None) -> int:
        """Count bars in the market_data table, optionally filtered by symbol/timeframe."""
        async with async_session_factory() as session:
            query = "SELECT count(*) FROM market_data md"
            params: dict = {}
            conditions = []

            if symbol:
                query += " JOIN symbols s ON s.id = md.symbol_id"
                conditions.append("s.ticker = :symbol")
                params["symbol"] = symbol

            if timeframe:
                conditions.append("md.timeframe = :timeframe")
                params["timeframe"] = timeframe

            if conditions:
                query += " WHERE " + " AND ".join(conditions)

            result = await session.execute(text(query), params)
            return result.scalar_one()

    def stop(self) -> None:
        """Stop all real-time streams and close connections."""
        self._provider.stop_realtime()
        if self._redis:
            self._redis.close()
        self._logger.info("market_data_service_stopped")
