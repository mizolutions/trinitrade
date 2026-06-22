# Trinitrade

> **A production-grade algorithmic-trading platform, operated as a reliability problem.**
> Built and run end-to-end by a single engineer — from market-data ingestion to live order execution with real
> capital — on AWS, fully Infrastructure-as-Code.
>
> 📄 **Full case study:** [mizolutions.com/trinitrade](https://mizolutions.com/trinitrade)

`Cloud (AWS)` · `ECS Fargate` · `RDS / TimescaleDB` · `AWS CDK` · `GitHub Actions + OIDC + CodeBuild` · `Grafana` · `CloudWatch` · `Python 3.12 / FastAPI` · `Alpaca API`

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
                RDS["RDS PostgreSQL<br/>+ TimescaleDB"]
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
<summary><b>Why TimescaleDB — hypertable + continuous aggregate (SQL)</b></summary>

```sql
SELECT create_hypertable('market_data', 'time',
       chunk_time_interval => INTERVAL '7 days', if_not_exists => TRUE);  -- auto-partition by time

CREATE MATERIALIZED VIEW market_data_5m WITH (timescaledb.continuous) AS
SELECT time_bucket('5 minutes', time) AS time, symbol_id,
       FIRST(open, time) AS open, MAX(high) AS high, MIN(low) AS low,
       LAST(close, time) AS close, SUM(volume) AS volume
FROM market_data GROUP BY 1, symbol_id;                                  -- pre-computed OHLCV bars
```
Range queries over time + aggregations = relational, not key-value (so not DynamoDB); hypertables + continuous
aggregates keep it fast as the dataset grows, with no manual sharding (which plain RDS would force).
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

## Repository layout (curated)

```
infra/stacks/     AWS CDK stacks (19 in production)
src/              FastAPI app: strategies, risk, orders, positions, audit, market_data
docker/           multi-stage, non-root container
alembic/          DB migrations (incl. TimescaleDB hypertable setup)
docs/             architecture decision records (ADRs) + diagrams
```

*Decisions are documented as **Architecture Decision Records** (27 of them) — including the decision to stop.*

---

## License

MIT (or operator's choice — TBD).
