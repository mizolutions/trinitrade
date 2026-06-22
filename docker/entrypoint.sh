#!/usr/bin/env bash
# =============================================================================
# ECS Container Entrypoint
# =============================================================================
# 1. Detect if DB was created by create_all (no alembic_version table)
# 2. If so, stamp Alembic to current head (one-time migration)
# 3. Run Alembic migrations (create/update DB tables)
# 4. Start Uvicorn (FastAPI app)
# =============================================================================
set -e

# SEC-DB-1: bootstrap the trading_app PG role + sync its password from
# Secrets Manager BEFORE running alembic. Alembic itself connects as
# the admin role (ADMIN_DB_*) so it does not depend on trading_app.
# Once bootstrap returns, the runtime app can authenticate as
# trading_app with the freshly-synced password.
echo "[entrypoint] Bootstrapping DB role (SEC-DB-1)..."
python -m src.scripts.bootstrap_db_role

echo "[entrypoint] Running database migrations..."

# Check if DB has our tables but no alembic_version (legacy from create_all)
NEEDS_STAMP=$(python -c "
import asyncio
from sqlalchemy import text
from src.common.database import engine
async def check():
    try:
        async with engine.connect() as c:
            r1 = await c.execute(text(\"SELECT to_regclass('public.alembic_version')\"))
            has_alembic = r1.scalar() is not None
            r2 = await c.execute(text(\"SELECT to_regclass('public.orders')\"))
            has_tables = r2.scalar() is not None
            print('yes' if (has_tables and not has_alembic) else 'no')
    except Exception:
        print('no')
asyncio.run(check())
" 2>/dev/null || echo "no")

if [ "$NEEDS_STAMP" = "yes" ]; then
    echo "[entrypoint] Existing DB detected (no alembic_version), stamping to head..."
    alembic stamp head 2>&1
fi

# RECON-AUDIT-2-HOTFIX (2026-05-08): fail-fast on alembic upgrade errors.
#
# Previously this line ended in `|| echo "[entrypoint] WARNING: ..."` which
# masked migration failures and let the container start with a stale schema
# / missing GRANTs. That bug caused the SEC-DB-1 trading_app role to be
# created (by bootstrap_db_role above) without any privileges, because the
# grants live in revision f1a2b3c4d5e6 which was blocked behind a failing
# revision e5f6a7b8c9d0 (TimescaleDB call on a non-TS RDS instance). Result:
# every reconciler tick raised InsufficientPrivilegeError on `orders`.
#
# The container now exits non-zero on migration failure, which causes ECS
# to mark the task UNHEALTHY and roll back the deploy, surfacing the issue
# at deploy time instead of at trade-execution time.
if ! alembic upgrade head 2>&1; then
    echo "[entrypoint] FATAL: alembic upgrade head failed — refusing to start." >&2
    echo "[entrypoint] Check migration logs above; do NOT redeploy until the" >&2
    echo "[entrypoint] root cause is fixed. The previous behavior of starting" >&2
    echo "[entrypoint] anyway hid SEC-DB-1 and RECON-AUDIT-2 outages." >&2
    exit 1
fi

echo "[entrypoint] Starting application..."
exec uvicorn src.main:app --host 0.0.0.0 --port 8000 --workers 1
