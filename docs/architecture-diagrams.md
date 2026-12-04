> the site) and the **curated, sanitized code snippets** that make the case study tangible.
>
> **Curation rule:** every artifact proves ONE engineering decision. Snippets are **recortados + anotados**, never
> full-file dumps. **Sanitize** account IDs, ARNs, balances, real endpoints before publishing.

---

## PART A — Diagrams (Mermaid)

### A1. AWS topology (maps to §2 "Architecture")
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

### A2. Network / VPC (maps to §2 — your "diagrama de red")
```mermaid
flowchart TB
    IGW["Internet Gateway"]
    subgraph VPC["VPC 10.0.0.0/16 — multi-AZ"]
        subgraph PUB["Public subnets"]
            ALB["ALB<br/>SG: 443 ← internet"]
        end
        subgraph PRIVS["Private subnets"]
            TASK["Fargate task<br/>SG: app-port ← ALB-SG only"]
            DB["RDS<br/>SG: 5432 ← task-SG only"]
        end
    end
    IGW --- ALB
    ALB -->|app port| TASK
    TASK -->|5432| DB
```
*Decision shown: least-privilege security groups — nothing talks to the DB except the task; nothing reaches the
task except the ALB.*

### A3. The money path (maps to §4 — sequence)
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

### A4. CI/CD — keyless OIDC deploy (maps to §2 / §5)
```mermaid
flowchart LR
    DEV["git push → main"] --> GHA["GitHub Actions"]
    GHA -->|"OIDC token<br/>(no static AWS keys)"| OIDC["IAM OIDC trust role"]
    OIDC --> CB["CodeBuild<br/>self-hosted runner"]
    CB --> D1["cdk deploy app"]
    CB --> D2["build + push image → ECR"]
    CB --> D3["deploy dashboards / docs / grafana"]
```
*Decision shown: no long-lived cloud credentials in CI — short-lived OIDC tokens only.*

### A5. Cost-auto-stop (maps to §2 — the #1 cost lever)
```mermaid
stateDiagram-v2
    [*] --> OFF
    OFF --> ON: Mon-Fri wake — scale→1 + start RDS
    ON --> OFF: 22:00 ET — scale→0 + stop RDS
    OFF --> OFF: nights + weekends (~$0)
```

### A6. Tamper-evident audit hash-chain (maps to §4)
```mermaid
flowchart LR
    G["Genesis"] --> R1["Row 1<br/>h₁ = H(data₁ ‖ prev)"]
    R1 --> R2["Row 2<br/>h₂ = H(data₂ ‖ h₁)"]
    R2 --> R3["Row 3<br/>h₃ = H(data₃ ‖ h₂)"]
    R3 --> V["Scheduled verifier<br/>recomputes chain → alarm on divergence"]
```

### A7. Observability fan-out (maps to §4)
```mermaid
flowchart LR
    APP["App"] --> CW["CloudWatch<br/>metrics + logs"]
    CW --> AL["Alarms<br/>latency / 5xx / heartbeat"]
    CW --> GR["Grafana · 11 dashboards"]
    AL -->|composite · off-hours gated| SNS["SNS"]
    SNS --> LAM["Fan-out Lambda"]
    LAM --> TGc["Telegram"]
    LAM --> DCc["Discord"]
```

### A8. The research discipline funnel (maps to §6 — the differentiator)
```mermaid
flowchart TD
    PRE["Pre-register hypothesis<br/>(freeze rule in git, dated)"] --> RUN["Run backtest ONCE"]
    RUN --> C{"Meets pre-set<br/>criteria?"}
    C -->|No| NOGO["NO-GO (documented as ADR)"]
    C -->|Yes| B["Bias controls:<br/>survivorship-free · look-ahead · beta-hedge"]
    B --> V{"Survives?"}
    V -->|No| NOGO
    V -->|Yes| FWD["Forward validation → capital"]
    NOGO --> STOP["Stop-rule: 7/7 NO-GO → conclude honestly"]
```

---

## PART B — Curated code snippets (extract + sanitize from the repo)

> For each: the file it comes from, the ~10-20 line highlight to show, the decision it proves, and what to redact.
> **These get pulled from the real repo in the next pass** (so they're authentic, not invented).

| # | Artifact | Source file | Decision it proves | Sanitize |
|---|---|---|---|---|
| **B1** | **CDK capacity provider** (Fargate base + Spot) | `infra/stacks/compute_stack.py` | Cost/resilience trade-off as code | account id |
| **B2** | **Cost-auto-stop scheduler** | `infra/stacks/scheduler_stack.py` | The #1 cost lever, declaratively | — |
| **B3** | **Keyless CI deploy** (OIDC) | `.github/workflows/deploy-on-push.yml` | No static AWS keys in CI | account id, repo OIDC sub |
| **B4** | **Dockerfile** (multi-stage, non-root, healthcheck) | `docker/Dockerfile` | Secure, slim container hygiene | — |
| **B5** | **TimescaleDB hypertable + continuous aggregate** | `scripts/init_db.sql` / migration | Schema designed for TimescaleDB; production RDS ran plain PostgreSQL (the migration skips the setup) | — |
| **B6** | **Split health probe with timeout** | `src/api/health*.py` | Probes never hang (1s cap per dep) | — |
| **B7** | **Audit advisory lock** | `src/audit/*.py` | Serialized hash-chain (concurrency fix) | — |
| **B8** | **Data integrity guard** (−50%/day flag) | research evaluator / ingestion | Bad data ≠ confident-but-wrong results | — |
| **B9** | **An ADR header** (frozen pre-registration) | `docs/adr/023-*.md` | Decisions are documented + dated | account id (rare) |

**How to present them in the site (avoid overwhelming):**
- Default-collapsed "Show the code" `<details>` / tabs — the reader sees the diagram + one-line takeaway, and
  *opts in* to the code.
- Syntax-highlighted (Astro/Shiki, already in the stack), with a 1-line caption stating the decision.
- Never more than ~20 lines per snippet; link "full file on GitHub" to the (sanitized) public repo.

---

## PART C — Suggested page layout (scannable → deep)

1. Hero: one-line positioning + the AWS topology diagram (A1).
2. Exec summary (§1) + the 3 real challenges.
3. Architecture (§2) → diagrams A1, A2, A5 + snippets B1, B2.
4. Data pipeline (§3) → snippet B5 + integrity note B8.
5. Money path (§4 first half) → diagram A3 + snippet B6.
6. Observability & SRE (§4 second half) → diagrams A6, A7 + snippet B7.
7. CI/CD & resilience (§2/§5) → diagram A4 + snippets B3, B4 + the incident list.
8. **The honest research result (§6)** → diagram A8 + the 7-NO-GO table + snippet B9. *(The closer.)*
9. Evidence gallery: sanitized Grafana screenshots (capture BEFORE decommission).

> **Density control:** ~1 diagram + at most 1-2 code snippets per section. The text carries the narrative; the
> visuals are proof, not decoration.
