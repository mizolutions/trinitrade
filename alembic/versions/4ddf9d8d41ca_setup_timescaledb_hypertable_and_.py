"""setup timescaledb hypertable and aggregates

Revision ID: 4ddf9d8d41ca
Revises: f272f55780aa
Create Date: 2026-03-31 21:55:13.083056

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = '4ddf9d8d41ca'
down_revision: Union[str, None] = 'f272f55780aa'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def _has_timescaledb(connection) -> bool:
    """Check if TimescaleDB extension is available.

    BOOT-1 / RECON-AUDIT-2-HOTFIX pattern (2026-05-08): production RDS
    Postgres does not ship the TimescaleDB extension. Without this gate
    every `create_hypertable` / `add_compression_policy` call aborts and
    blocks every later revision. Mirrors `a1b2c3d4e5f6` and `e5f6a7b8c9d0`.
    """
    result = connection.execute(
        sa.text("SELECT 1 FROM pg_extension WHERE extname = 'timescaledb'")
    )
    return result.scalar() is not None


def upgrade() -> None:
    connection = op.get_bind()
    if not _has_timescaledb(connection):
        print(
            "[migration 4ddf9d8d41ca] TimescaleDB not installed — "
            "skipping hypertable, continuous aggregates and compression setup"
        )
        return

    # Convert market_data to a TimescaleDB hypertable (7-day chunks)
    op.execute(
        "SELECT create_hypertable('market_data', 'time', "
        "chunk_time_interval => INTERVAL '7 days', "
        "if_not_exists => TRUE)"
    )

    # Continuous Aggregate: 5-minute candles
    op.execute("""
        CREATE MATERIALIZED VIEW IF NOT EXISTS market_data_5m
        WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
        SELECT
            time_bucket('5 minutes', time) AS time,
            symbol_id,
            FIRST(open, time) AS open,
            MAX(high) AS high,
            MIN(low) AS low,
            LAST(close, time) AS close,
            SUM(volume) AS volume
        FROM market_data
        GROUP BY time_bucket('5 minutes', time), symbol_id
        WITH NO DATA
    """)

    # Continuous Aggregate: 1-hour candles
    op.execute("""
        CREATE MATERIALIZED VIEW IF NOT EXISTS market_data_1h
        WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
        SELECT
            time_bucket('1 hour', time) AS time,
            symbol_id,
            FIRST(open, time) AS open,
            MAX(high) AS high,
            MIN(low) AS low,
            LAST(close, time) AS close,
            SUM(volume) AS volume
        FROM market_data
        GROUP BY time_bucket('1 hour', time), symbol_id
        WITH NO DATA
    """)

    # Continuous Aggregate: daily candles
    op.execute("""
        CREATE MATERIALIZED VIEW IF NOT EXISTS market_data_1d
        WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
        SELECT
            time_bucket('1 day', time) AS time,
            symbol_id,
            FIRST(open, time) AS open,
            MAX(high) AS high,
            MIN(low) AS low,
            LAST(close, time) AS close,
            SUM(volume) AS volume
        FROM market_data
        GROUP BY time_bucket('1 day', time), symbol_id
        WITH NO DATA
    """)

    # Enable compression on market_data (90-95% storage reduction)
    op.execute("""
        ALTER TABLE market_data SET (
            timescaledb.compress,
            timescaledb.compress_segmentby = 'symbol_id',
            timescaledb.compress_orderby = 'time DESC'
        )
    """)
    op.execute(
        "SELECT add_compression_policy('market_data', INTERVAL '7 days')"
    )


def downgrade() -> None:
    connection = op.get_bind()
    if not _has_timescaledb(connection):
        # Nothing was created; nothing to drop.
        return

    op.execute("SELECT remove_compression_policy('market_data', if_exists => true)")
    op.execute("""
        ALTER TABLE market_data SET (
            timescaledb.compress = false
        )
    """)
    op.execute("DROP MATERIALIZED VIEW IF EXISTS market_data_1d CASCADE")
    op.execute("DROP MATERIALIZED VIEW IF EXISTS market_data_1h CASCADE")
    op.execute("DROP MATERIALIZED VIEW IF EXISTS market_data_5m CASCADE")
    # Note: cannot revert hypertable to regular table
