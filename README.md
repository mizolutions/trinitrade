# Trinitrade

> **A production-grade algorithmic-trading platform, operated as a reliability problem.**
> Built and run end-to-end by a single engineer — from market-data ingestion to order submission against a live,
> real-money brokerage account — on AWS, fully Infrastructure-as-Code.
>
> 📄 **Full case study:** [mizolutions.com/trinitrade](https://mizolutions.com/trinitrade)

`Cloud (AWS)` · `ECS Fargate` · `RDS PostgreSQL` · `AWS CDK` · `GitHub Actions + OIDC + CodeBuild` · `Grafana` · `CloudWatch` · `Python 3.12 / FastAPI` · `Alpaca API`

---

## What this is (and what it isn't)

Trinitrade is a complete trading system with the same building blocks a real fund would use — market data,
strategies, risk management, order execution, position/P&L tracking, a tamper-evident audit trail, and full
observability.

**It is not a money-making bot, and I can prove I was rigorous about that.** A pre-registered research program
tested **7 distinct strategy families** and honestly concluded **none beat simply holding the market** — and then
*stopped*, by a rule fixed in advance. The engineering is the product; the **intellectual honesty is the
headline** (see [§ The honest result](#-the-honest-result-i-proved-there-was-no-edge--and-stopped)).

> This repository is a **curated, sanitized** snapshot for portfolio purposes. It contains no credentials, account
> IDs, or balances.
>
> **Known defects.** A post-closure audit found eight latent defects in the money path; five are visible in the
> files published here. They are listed, unfixed, in [§ Known defects](#known-defects-post-closure-audit).

---

## Architecture

```mermaid
flowchart TB
    U["👤 Operator / clients"]
    GH["GitHub Actions"]
    subgraph AWS["AWS us-east-1 — single account, all IaC (CDK)"]
        R53["Route53 DNS + ACM TLS"]
        subgraph VPC["VPC"]
            ALB["Application Load Balancer"]
            subgraph PRIV["Private subnets"]
                ECS["ECS Fargate task<br/>FastAPI app · single replica"]
                RDS["RDS PostgreSQL"]
            end
        end
        CW["CloudWatch<br/>metrics · logs · alarms"]
        GRAF["Grafana · 11 dashboards"]
        SCHED["EventBridge scheduler<br/>cost-auto-stop"]
        CB["CodeBuild<br/>self-hosted runner + deploys"]
    end
    ALPACA["Alpaca API · broker"]
    TG["Telegram / Discord"]
    U --> R53 --> ALB --> ECS
    ECS --> RDS
    ECS -->|orders| ALPACA
    ECS --> CW --> GRAF
    CW -->|alarm| TG
    SCHED -->|scale→0 nights/weekends| ECS
    GH -->|OIDC, no static keys| CB -->|cdk deploy| ECS
```

**The three real challenges** (not latency — this is a low-frequency, daily-signal system):
1. **Safety** — it touches real money, so failures must be *contained by design*, not just caught by a test.
2. **Cost discipline** — 24/7 cloud infra against a tiny capital base inverts the economics; cost is a
   first-class engineering constraint.
3. **Intellectual honesty** — proving or disproving an edge without fooling yourself is harder than the platform.

---

## Engineering highlights

<details>
<summary><b>Cost vs resilience, encoded — Fargate Spot + on-demand base (CDK)</b></summary>

```python
# infra/stacks/compute_stack.py
self.service = ecs.FargateService(
    self, "TradingService", cluster=self.cluster, task_definition=task_def,
    desired_count=app_desired_count,                       # 1 replica → idempotent order submit
    circuit_breaker=ecs.DeploymentCircuitBreaker(rollback=True),
    capacity_provider_strategies=[
        ecs.CapacityProviderStrategy("FARGATE",      base=1, weight=0),   # 1 task ALWAYS on-demand
        ecs.CapacityProviderStrategy("FARGATE_SPOT", weight=1),           # extra capacity rides Spot
    ],
)
```
Ran on Spot to cut cost — until a weekend Spot-capacity shortage interrupted the only task and caused a **53-hour
silent outage**. Fix: pin one task on-demand (`base=1`), Spot only above it, plus a `RunningTaskCount < 1` alarm.
~$3.50/mo for no more weekend outages.
</details>

<details>
<summary><b>Keyless CI deploy via OIDC (GitHub Actions)</b></summary>

```yaml
permissions:
  id-token: write          # short-lived OIDC token — NO static AWS keys
  contents: read
env:
  ROLE_ARN: arn:aws:iam::<ACCOUNT_ID>:role/github-actions-trading-codebuild-trigger
jobs:
  detect:
    runs-on: [codebuild-trading-gha-runner-v3-${{ github.run_id }}-${{ github.run_attempt }}]  # ephemeral runner
```
No long-lived cloud credentials in CI; the trust policy is restricted to `refs/heads/main`, so PRs and tags
cannot deploy.
</details>

<details>
<summary><b>Designed for TimescaleDB, ran on plain PostgreSQL — hypertable + continuous aggregate (SQL)</b></summary>

```sql
SELECT create_hypertable('market_data', 'time',
       chunk_time_interval => INTERVAL '7 days', if_not_exists => TRUE);  -- auto-partition by time

CREATE MATERIALIZED VIEW market_data_5m WITH (timescaledb.continuous) AS
SELECT time_bucket('5 minutes', time) AS time, symbol_id,
       FIRST(open, time) AS open, MAX(high) AS high, MIN(low) AS low,
       LAST(close, time) AS close, SUM(volume) AS volume
FROM market_data GROUP BY 1, symbol_id;                                  -- pre-computed OHLCV bars
```
Range queries over time + aggregations = relational, not key-value (so not DynamoDB). The schema was designed for
TimescaleDB: hypertables + continuous aggregates would keep it fast as the dataset grows, with no manual sharding.

**What production actually ran: plain PostgreSQL.** RDS does not ship the TimescaleDB extension, so the migration
checks for it and skips the hypertable, continuous-aggregate and compression setup when it is missing
(`_has_timescaledb` in `alembic/versions/4ddf9d8d41ca_setup_timescaledb_hypertable_and_.py`). TimescaleDB ran only
in local development and CI. Production stored bars for a handful of symbols, so plain tables were enough; the
design above was never exercised in production.
</details>

<details>
<summary><b>Health probes that can't hang — every dependency capped at 1s (Python)</b></summary>

```python
# src/main.py — deep readiness check (cached 5s; each dep capped at 1s)
try:
    await asyncio.wait_for(_db_ping(), timeout=_HEALTH_DEP_TIMEOUT_SECONDS)  # 1.0s
    checks["database"] = "ok"
except TimeoutError:
    checks["database"] = "timeout"   # a probe NEVER hangs waiting for recovery
```
Split into a dependency-free **liveness** probe (fast yes/no for the load balancer) and a deep **readiness** probe
(DB + broker + lock subsystem), each wrapped in a 1-second timeout.
</details>

<details>
<summary><b>Tamper-evident audit hash-chain — serialized writes (Python)</b></summary>

```python
# src/audit/audit_service.py
async with session.begin():
    if dialect == "postgresql":
        await session.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": _AUDIT_CHAIN_LOCK_KEY})
    prev_hash  = await self._get_last_event_hash(session)
    event_hash = self._compute_event_hash(prev_hash, event_type, clean_data)   # H(data ‖ prev)
```
Every trade-log row chains to the previous one's hash. Concurrent writers could fork the chain, so writes are
serialized with a transaction-scoped advisory lock; a scheduled verifier recomputes the chain and alarms on
divergence.
</details>

<details>
<summary><b>The #1 cost lever — auto-stop scheduler (CDK)</b></summary>

```python
# infra/stacks/scheduler_stack.py — EventBridge Scheduler (America/New_York, DST-aware)
CRON_STOP  = "cron(0 22 ? * MON-FRI *)"    # 22:00 ET → scale services to 0 + stop RDS
CRON_START = "cron(30 3 ? * MON-FRI *)"    # 03:30 ET → scale to 1 + start RDS
# Global SSM kill-switch /trading/auto-stop/enabled; per-service opt-out tag.
```
The market is closed nights/weekends, so the system scales to zero and stops the database off-hours — ≈$0 when
off — with a kill-switch, because automation that turns things off needs a manual override.

This shutdown is also behind defect D1 in [§ Known defects](#known-defects-post-closure-audit): on its way down
the app cancelled every open order, including entry orders queued for the next open.
</details>

---

## The money path

```mermaid
sequenceDiagram
    participant S as Strategy
    participant R as Risk Manager
    participant O as Order Service
    participant A as Alpaca API
    participant P as Positions / P&L
    participant Au as Audit hash-chain
    S->>R: signal (buy / sell)
    R->>R: daily-loss · drawdown · concentration checks
    R-->>S: approved / rejected
    R->>O: submit (idempotent)
    O->>A: POST /orders
    A-->>O: fill
    O->>P: update position + P&L
    O->>Au: append hash-linked log row
```

This is the designed path. Live, it was exercised only as far as `POST /orders`: no order was ever filled (see
[§ Known defects](#known-defects-post-closure-audit)).

---

## Observability & SRE

- **Grafana: 11 dashboards** — infrastructure, the money path, and SLOs.
- **Alarms** on latency / 5xx / heartbeat, **composite + off-hours-gated** so a deliberately-off system doesn't
  page at 3am.
- **Multi-channel fan-out** (Telegram/Discord) treated as its own failure surface.
- **Tamper-evident audit hash-chain** with a scheduled verifier.

```mermaid
flowchart LR
    APP["App"] --> CW["CloudWatch<br/>metrics + logs"]
    CW --> AL["Alarms<br/>latency / 5xx / heartbeat"]
    CW --> GR["Grafana · 11 dashboards"]
    AL -->|composite · off-hours gated| SNS["SNS"] --> LAM["Fan-out Lambda"]
    LAM --> TGc["Telegram"]
    LAM --> DCc["Discord"]
```

---

## Evidence (sanitized)

**Cost-aware by design.** A dedicated Cost Explorer dashboard tracks spend, forecast, and budget. The dominant
line item is **CI (CodeBuild)**, not runtime — proof that the off-hours auto-stop (Fargate Spot + EventBridge
Scheduler) keeps ECS/RDS spend low when the market is closed.

![AWS cost dashboard — MTD spend, end-of-month forecast, and spend-by-service breakdown](assets/04-aws-cost.jpg)

<details>
<summary>More dashboards (Grafana, sanitized)</summary>

| | |
|---|---|
| ![Dashboards list](assets/01-dashboards-list.jpg) | ![Incident overview](assets/02-incident-overview.jpg) |
| ![SLOs](assets/03-slo.jpg) | ![Compute](assets/05-infra-compute.jpg) |
| ![Data tier](assets/06-infra-data.jpg) | ![Network](assets/07-infra-network.jpg) |
| ![Health checks](assets/09-healthchecks.jpg) | ![Market data](assets/10-market-data.jpg) |

</details>

---

## 🎯 The honest result: I proved there was no edge — and stopped

```mermaid
flowchart TD
    PRE["Pre-register hypothesis<br/>(freeze rule in git, dated)"] --> RUN["Run backtest ONCE"]
    RUN --> C{"Meets pre-set criteria?"}
    C -->|No| NOGO["NO-GO (documented as ADR)"]
    C -->|Yes| B["Bias controls:<br/>survivorship-free · look-ahead · beta-hedge"]
    B --> V{"Survives?"}
    V -->|No| NOGO
    V -->|Yes| FWD["Forward validation → capital"]
    NOGO --> STOP["Stop-rule: 7/7 NO-GO → conclude honestly"]
```

A **pre-registered, multiple-comparisons-aware** research program tested 7 strategy families (trend,
volatility-targeting, dual-momentum, cross-sectional momentum, cross-asset time-series momentum,
mean-reversion/pairs, event-driven/PEAD). Every hypothesis was **frozen in a git commit before it ran**, with
pre-stated criteria and a **stop-rule**. Bias controls used survivorship-free point-in-time data and look-ahead
guards.

**All 7 were NO-GO vs passive SPY.** One looked promising (a post-earnings drift, *t* ≈ 5.7) until a **$0 control
test** showed the "edge" was market beta in disguise, not harvestable alpha. So I concluded the program with a
capstone decision and **stopped**, rather than curve-fitting a loser into a false win.

> The same discipline that stops me from p-hacking a backtest is the discipline that stops me from shipping a
> "probably fine" change to production. A clean, well-documented negative is a **success of method**.

---

## Known defects (post-closure audit)

Five months after the project closed, I re-read the money path end to end (signal → risk → order → fill → exit)
in the full private codebase. The files cited below are published here byte for byte. That codebase passes its
gates (lint, type-check ratchet, 1,672 tests). The read-through still found **eight latent defects** that neither
the tests nor live operation had exposed. They are documented and **not fixed**: the system is retired and will
not run again.

**Why nothing surfaced live.** In 14 live sessions the broker never accepted an order. The one organic signal
produced an order below the broker's $1 minimum, which was rejected. No order was ever filled live; fills happened
only in paper trading. Almost every defect below lives after the point "order accepted".

| # | Defect | Evidence | Where, in this repo |
|---|---|---|---|
| D1 | The nightly auto-stop shuts the app down, and on shutdown the app cancels every open order. Strategies fired after the close, so their day orders waited for the next open and could not survive the night. | Reading | `src/main.py:518`, `infra/stacks/scheduler_stack.py:71`, `src/risk/risk_manager.py:456` |
| D2 | Backtest and live run different implementations of each strategy: entry rule, filters, exits, sizing and fill timing all differ. Backtest results do not describe what ran live. | Reading | Live half only: `src/strategies/engine.py:590` |
| D3 | The SMA strategy evaluates without refreshing its bars. Nothing ingests daily bars periodically, and the fallback download triggers when bars are missing, not when they are stale. | Probe | `src/strategies/runner.py:870`, `src/main.py:783` |
| D4 | Fractional positions get no broker-side stop: the entry is downgraded to a simple order and the stop reconciler skips fractional quantities. | Reading | Not published |
| D5 | Fill slippage is never persisted: the code mutates a JSONB column in place, which SQLAlchemy does not track. The unit test covers the one case that works. | Probe | `src/strategies/runner.py:1353`, `src/common/database.py:310` |
| D6 | Realtime 1-minute bars would be stored as daily bars (default `timeframe`). Latent: the stream needs Redis, which was off in production. | Reading | `src/market_data/service.py:424` and `:311` |
| D7 | Risk state (peak equity, daily P&L, circuit breaker) lives in memory and is lost on the daily restart, so the drawdown limit only measured falls within one session. | Reading | `src/main.py:261`, `src/risk/risk_manager.py:621` |
| D8 | The in-process trailing stop never arms: the high-water mark is only written inside a comparison against its own default. The tests seed it by hand. | Probe | Not published |

D4 and D8 combine: with the small capital deployed, every position would have been fractional, so it would have
had no stop-loss at the broker or in the process — only a time exit, a profit target or an opposite signal.

**What this changes.** It limits what the live run proved: the trading path was exercised up to order submission,
never through a fill, and the backtests of the strategies that ran live measured adapters that differ from the
live code. The audit read the money path only; it did not review the infrastructure, observability or research
sections, apart from the database correction above.

*Probe* = reproduced against the real code. *Reading* = deduced from the code, with no broker or infrastructure
left to check against.

---

## Repository layout (curated)

```
infra/stacks/     AWS CDK stacks (19 in production)
src/              FastAPI app: strategies, risk, orders, positions, audit, market_data
docker/           multi-stage, non-root container
alembic/          DB migrations (incl. TimescaleDB hypertable setup, skipped where the extension is missing)
docs/             architecture decision records (ADRs) + diagrams
```

*Decisions are documented as **Architecture Decision Records** (27 of them) — including the decision to stop.*

---

## License

MIT (or operator's choice — TBD).
