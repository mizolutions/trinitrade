#!/usr/bin/env python3
"""
CDK App — Trading System Infrastructure.

Deploys 6 stacks in order:
1. NetworkStack    — VPC, subnets, security groups
2. DatabaseStack   — RDS PostgreSQL (free tier)
3. CacheStack      — ElastiCache Redis (free tier)
4. ComputeStack    — ECS Fargate + ALB + ECR
5. MonitoringStack — CloudWatch dashboard + alarms
6. DashboardStack  — Streamlit + Grafana on ECS

Deploy all:   cdk deploy --all --require-approval broadening
Deploy one:   cdk deploy TradingNetwork
Destroy all:  cdk destroy --all

Deploying from the corporate Mac? Stacks with assets (Lambda zips,
Docker images) will fail with HTTP 503 on s3:PutObject. See
``docs/runbook/cdk-from-corp-network.md``.
"""

import aws_cdk as cdk
from stacks.audit_verify_stack import AuditVerifyStack
from stacks.backup_stack import BackupStack
from stacks.bastion_stack import BastionStack
from stacks.build_stack import BuildStack

# COST-4E (issue #164) PR-C: ``CacheStack`` import retained for the
# re-enable path described in ``docs/runbook/redis-reenable.md``. The
# stack is not instantiated below — see the "Stack 3" section.
from stacks.cache_stack import CacheStack  # noqa: F401  (re-enable path)
from stacks.cdk_deploy_stack import TradingCdkDeployStack
from stacks.chaos_schedule_stack import TradingChaosScheduleStack
from stacks.compute_stack import ComputeStack
from stacks.cost_analytics_stack import CostAnalyticsStack
from stacks.cost_budget_stack import CostBudgetStack
from stacks.dashboard_stack import DashboardStack
from stacks.database_stack import DatabaseStack
from stacks.deploy_stack import TradingDeployStack, build_buildspecs
from stacks.dns_apex_stack import DnsApexStack
from stacks.dns_stack import DnsStack
from stacks.ecr_lifecycle_stack import EcrLifecycleStack
from stacks.github_oidc_stack import GithubOidcStack
from stacks.logging_stack import LoggingStack
from stacks.monitoring_stack import MonitoringStack
from stacks.naming import resource_name
from stacks.network_stack import NetworkStack
from stacks.preflight_schedule_stack import TradingPreflightScheduleStack
from stacks.rotation_stack import RotationStack
from stacks.scheduler_stack import SchedulerStack
from stacks.security_stack import SecurityStack
from stacks.wake_stack import WakeStack

app = cdk.App()

# Account/region resolved from CDK env vars so the same app can deploy to
# prod (<ACCOUNT_ID>, miz0.com) or to a sandbox (e.g. RealHandsOnLabs)
# without code edits. CDK_DEFAULT_ACCOUNT/REGION are set by the CDK CLI
# from the active AWS credentials. Falls back to prod for backward compat.
import os as _os

env = cdk.Environment(
    account=_os.environ.get("CDK_DEFAULT_ACCOUNT", "<ACCOUNT_ID>"),
    region=_os.environ.get("CDK_DEFAULT_REGION", "us-east-1"),
)

# === Global tagging (TAG-1/2/3) ===
# Applied at app level so every CFN-managed resource (incl. BuildStack which
# previously had none) inherits a consistent tag set. Required for cost
# allocation queries (Project), blast-radius scoping (Environment), and
# provenance (ManagedBy/Repo). Stack-level Tags.of(self).add("Project")
# was removed to avoid duplication.
cdk.Tags.of(app).add("Project", "trading-system")
cdk.Tags.of(app).add("Environment", "production")
cdk.Tags.of(app).add("ManagedBy", "cdk")
cdk.Tags.of(app).add("Repo", "mizolutions/trading-system")

# --- Configuration from CDK context ---
# Environment selector (used by both the DNS cert wildcard and the
# fail-fast guard below). Defaults to "prod" — anything else opts out
# of the strict context check (e.g. local synth in dev).
env_name = app.node.try_get_context("env_name") or "prod"

# #176 — context lookup is per-env. ``cdk.json`` contains an ``envs``
# block keyed by env_name; values inside it are the same keys this app
# has always read (certificate_arn, api_domain, …). Resolution order
# for ``_ctx(key)``:
#   1. ``--context key=value`` on the CLI (top-level override)
#   2. ``envs.<env_name>.<key>`` block in cdk.json
# This lets ``cdk deploy -c env_name=sandbox`` work without touching the
# prod values, and keeps prod synth byte-identical to the pre-#176 setup.
_envs_block = app.node.try_get_context("envs") or {}
_env_ctx = _envs_block.get(env_name, {}) if isinstance(_envs_block, dict) else {}


def _ctx(key: str):
    v = app.node.try_get_context(key)
    if v is not None:
        return v
    return _env_ctx.get(key)


# Pass via: cdk deploy -c env_name=<env> -c certificate_arn=arn:aws:acm:...
certificate_arn = _ctx("certificate_arn")
# SEC-CERT-FIX: dedicated cert for the API ALB (trading-alb / api.miz0.com).
# Falls back to certificate_arn for backward compat, but if the value passed
# in certificate_arn does not include api.miz0.com in its SANs, browsers /
# strict TLS clients (e.g. requests with verify=True) will fail with
# CERTIFICATE_VERIFY_FAILED. Always set api_certificate_arn explicitly when
# api_domain is set.
api_certificate_arn = _ctx("api_certificate_arn") or certificate_arn
# SEC-SG-2: public FQDN for the API ALB (e.g. trader.miz0.com). When set
# together with certificate_arn, dashboards call the API over https://<api_domain>
# instead of http://<raw-alb-dns> (which would 301-redirect to an invalid cert).
api_domain = _ctx("api_domain")
# SEC-SG-2 follow-up: Host-based routing on the dashboard ALB.
# When `grafana_domain` is provided alongside `certificate_arn`, the dashboard
# ALB routes Host=grafana_domain -> Grafana TG (root path), default -> Streamlit.
# `streamlit_domain` is reserved for future use (currently default catch-all).
streamlit_domain = _ctx("streamlit_domain")
grafana_domain = _ctx("grafana_domain")
# DOC-SITE-1 (#43): MkDocs static site behind basic-auth on the dashboard ALB.
# When `docs_domain` is provided alongside `docs_certificate_arn`, the
# dashboard ALB routes Host=docs_domain -> docs FargateService (nginx).
docs_domain = _ctx("docs_domain")
docs_certificate_arn = _ctx("docs_certificate_arn")
cors_allowed_origins = _ctx("cors_allowed_origins") or ""
notification_email = _ctx("notification_email") or ""
# LIVE-TINY (live-switch.md §4 / Gate-C): position sizing knob exposed
# as CDK context so the Stage 2→3 ramp (5% → nominal) is a reviewable
# git commit on `cdk.json` + `cdk deploy TradingCompute` rather than an
# out-of-band env-var hack. Default `0.05` matches src/config.py
# `risk_max_position_pct` (Field default, 0.001 ≤ x ≤ 0.25). The value
# is forwarded to the ECS container as RISK_MAX_POSITION_PCT env var by
# ComputeStack. See docs/runbook/live-switch.md §3.1.
_risk_max_position_pct_raw = _ctx("risk_max_position_pct")
if _risk_max_position_pct_raw is None or _risk_max_position_pct_raw == "":
    risk_max_position_pct = "0.05"
else:
    try:
        _v = float(_risk_max_position_pct_raw)
    except (TypeError, ValueError) as exc:
        raise RuntimeError(
            f"risk_max_position_pct context must be a float, got {_risk_max_position_pct_raw!r}"
        ) from exc
    if not (0.001 <= _v <= 0.25):
        raise RuntimeError(
            f"risk_max_position_pct={_v} out of allowed range [0.001, 0.25] "
            "(matches Field validator in src/config.py)."
        )
    risk_max_position_pct = str(_v)
# #568 / ADR-012: opt-in "bump to minimum viable order" policy, plumbed as
# CDK context so flipping it is a reviewable git commit on `cdk.json` +
# `cdk deploy TradingCompute`, not an out-of-band task-def env hack. Default
# "false" = the #639 reject behaviour (deploy is inert). Set "true" to let a
# sub-floor organic fire execute as the smallest order that clears the broker
# minimum (capped by risk_max_position_pct). Forwarded to the ECS container as
# RISK_ALLOW_MIN_NOTIONAL_BUMP; reaches src/config.py:risk_allow_min_notional_bump.
_bump_raw = _ctx("risk_allow_min_notional_bump")
if _bump_raw is None or _bump_raw == "":
    risk_allow_min_notional_bump = "false"
elif str(_bump_raw).lower() in ("true", "false"):
    risk_allow_min_notional_bump = str(_bump_raw).lower()
else:
    raise RuntimeError(
        f"risk_allow_min_notional_bump context must be 'true' or 'false', got {_bump_raw!r}"
    )
# INCIDENT 2026-06-12 (RAID D-12): ALPACA_PAPER used to be a hidden hardcoded
# "true" in ComputeStack while switch_to_live.sh flipped it to "false" OUT OF
# BAND (register-task-definition + update-service, invisible to CloudFormation).
# So any `cdk deploy TradingCompute` silently re-asserted paper — which is
# exactly what the #645 deploy did, reverting the live system to paper unnoticed.
# Plumbing it as context makes the paper/live mode declarative and reviewable in
# cdk.json. Default "true" = paper (the deliberate laboratory mode under the §7
# NO-GO verdict). NOTE: this alone does NOT fully retire the out-of-band switch
# (the live SECRET swap is still scripted); the complete declarative live-switch
# is a follow-up gated by a future GO decision.
_alpaca_paper_raw = _ctx("alpaca_paper")
if _alpaca_paper_raw is None or _alpaca_paper_raw == "":
    alpaca_paper = "true"
elif str(_alpaca_paper_raw).lower() in ("true", "false"):
    alpaca_paper = str(_alpaca_paper_raw).lower()
else:
    raise RuntimeError(f"alpaca_paper context must be 'true' or 'false', got {_alpaca_paper_raw!r}")
# PROD-MULTI-REPLICA (RAID D-14): ECS replica count as a reviewable CDK context.
# At desired_count=1 the in-process fallbacks (asyncio.Lock signal_submit_lock,
# TTLCache, memory:// limiter) are correctness-equivalent to Redis. Scaling to
# >1 REQUIRES re-enabling Redis (docs/runbook/redis-reenable.md) or the
# signal_submit_lock won't serialise across replicas (duplicate-order risk).
# ComputeStack therefore PINS min=max=desired at 1 when this is 1 (no scale-out),
# and only allows HA + scale-out to 4 (#236/#244) when set >=2. Default "1" =
# safe single-replica live-tiny (ADR-013).
_app_desired_count_raw = _ctx("app_desired_count")
if _app_desired_count_raw is None or _app_desired_count_raw == "":
    app_desired_count = 1
else:
    try:
        app_desired_count = int(_app_desired_count_raw)
    except (TypeError, ValueError) as exc:
        raise RuntimeError(
            f"app_desired_count context must be an int, got {_app_desired_count_raw!r}"
        ) from exc
    if not (1 <= app_desired_count <= 4):
        raise RuntimeError(f"app_desired_count={app_desired_count} out of allowed range [1, 4].")
# SEC-17: IP whitelisting — pass comma-separated CIDRs to restrict ALB access
# Example: cdk deploy --context allowed_cidrs="1.2.3.4/32,5.6.7.8/32"
_cidrs_raw = _ctx("allowed_cidrs")
allowed_cidrs: list[str] | None = (
    [c.strip() for c in _cidrs_raw.split(",") if c.strip()] if _cidrs_raw else None
)

# === #73 — Fail-fast guard against silent context drift ===
# These contexts gate production resources in DashboardStack/ComputeStack
# (DocsService, API HTTPS listener, host-based ALB routing). Historically
# they were passed as `--context` flags only, so any deploy that forgot
# them silently DROPPED resources from the synthesized template. The
# 2026-05-08 docs.miz0.com outage was caused by exactly this — a deploy
# without `docs_domain`/`docs_certificate_arn` removed DocsService, and the
# `api_domain` regression dropped API_BASE_URL back to a raw ALB DNS.
#
# Mitigation: persist the values in cdk.json (single source of truth) and
# refuse to synth in `prod` if any are missing. Override is still possible
# (cdk synth -c env_name=dev …) but never silently in production.
# See docs/worklog/2026-05-08-docs-outage-postmortem.md.
if env_name == "prod":
    _required_prod_context = {
        "certificate_arn": certificate_arn,
        "api_certificate_arn": api_certificate_arn,
        "api_domain": api_domain,
        "streamlit_domain": streamlit_domain,
        "grafana_domain": grafana_domain,
        "docs_domain": docs_domain,
        "docs_certificate_arn": docs_certificate_arn,
    }
    _missing = sorted(k for k, v in _required_prod_context.items() if not v)
    if _missing:
        raise RuntimeError(
            "Missing required CDK context for env_name=prod: "
            + ", ".join(_missing)
            + ". Persist them in infra/cdk.json (preferred) or pass via "
            "--context. See docs/worklog/2026-05-08-docs-outage-postmortem.md "
            "and issue #73 for background."
        )

# --- Stack 0: DNS (INFRA-DNS-1, #42) ---
# Owns the Route53 hosted zone `aws.miz0.com` and a wildcard ACM cert
# (`*.aws.miz0.com` for prod, `*.<env>.aws.miz0.com` otherwise). Cert
# validation runs via DNS against the zone and only succeeds once the
# 4 NS records have been pasted into GoDaddy (one-shot manual step,
# see docs/runbook/dns.md).
dns = DnsStack(app, "TradingDns", env_name=env_name, env=env)

# --- Stack 0b: DNS apex adoption (COST-DNS-1, #104) ---
# Imports the existing apex `miz0.com` Route53 hosted zone (created
# out-of-band in PR #100) and encodes its 14 user-managed record
# sets in CDK so future changes land via PR. Apex NS+SOA stay
# auto-managed by Route53. See infra/stacks/dns_apex_stack.py.
#
# Phase-2 (#104) instantiates this stack AFTER TradingDashboards so the
# `api/trader/grafana/docs` apex records can be alias ARecords against
# the dashboard ALB construct (rather than static CNAMEs to its
# DNS-name). The stack is constructed below, after `dashboards`.

# --- Cost analytics: CUR 2.0 + Athena foundation (OBS-P2-1, #120) ---
# Provides the datasource the cost dashboard (OBS-P2-2, #121) consumes.
# PROD-only (#529): CUR 2.0 / Data Exports is a billing-account construct
# (same rationale as TradingCostBudget) AND the stack imports the live
# Grafana ECS task role by its PROD-only CFN-generated name
# (GRAFANA_TASK_ROLE_NAME), which does not exist in a staging/LAB account.
if env_name == "prod":
    CostAnalyticsStack(app, "TradingCostAnalytics", env=env)
aws_api_domain = dns.aws_subdomain("api")
aws_streamlit_domain = dns.aws_subdomain("trader")
aws_grafana_domain = dns.aws_subdomain("grafana")
aws_docs_domain = dns.aws_subdomain("docs")

# --- Stack 1: Networking ---
network = NetworkStack(
    app, "TradingNetwork", allowed_cidrs=allowed_cidrs, env_name=env_name, env=env
)

# --- Stack 1b: Production bastion (#250) ---
# Replaces the ephemeral lab-account bastion that required static AK/SK.
# t4g.nano in the trading VPC, SSM-managed, instance role attaches the
# trading-bastion-access least-privilege policy directly (no AssumeRole hop,
# no AK/SK on disk).  ~$5/mo. See docs/runbook/prod-bastion.md.
BastionStack(app, "TradingBastion", vpc=network.vpc, env=env)

# --- Stack 2: Database ---
database = DatabaseStack(
    app,
    "TradingDatabase",
    vpc=network.vpc,
    security_group=network.rds_sg,
    env_name=env_name,
    env=env,
)

# --- Stack 3: Cache --- REMOVED (COST-4E, issue #164 PR-C) ---
# The TradingCache stack (ElastiCache cache.t4g.micro `trading-redis-tls`)
# was destroyed to save $11.70/mo. The application uses in-process
# fallbacks (cachetools.TTLCache, slowapi memory:// storage,
# asyncio.Lock) which are correctness-equivalent at desired_count=1.
#
# PROD-MULTI-REPLICA: to re-enable for multi-replica scale-out, restore
# this block AND restore the ``redis_endpoint`` / ``redis_auth_secret``
# args to ComputeStack below. Full procedure in
# ``docs/runbook/redis-reenable.md``.
#
# Original code kept here as a single-line reference:
# cache = CacheStack(app, "TradingCache", vpc=network.vpc,
#                    security_group=network.redis_sg, env=env)

# --- Stack 4: Compute ---
# COST-1 (#83) PR-B: ComputeStack no longer creates the trading-alb —
# traffic is consolidated onto the dashboard ALB via a host-based listener
# rule on api.miz0.com / api.aws.miz0.com. ComputeStack only owns the
# Fargate service and a standalone API target group.
compute = ComputeStack(
    app,
    "TradingCompute",
    vpc=network.vpc,
    ecs_sg=network.ecs_sg,
    db_instance=database.db_instance,
    db_secret=database.db_secret,
    app_db_secret=database.app_db_secret,
    env_name=env_name,
    # COST-4E (issue #164) PR-B: Redis disabled for single-replica
    # deployment. Save ~$11.70/mo. PROD-MULTI-REPLICA: when scaling out
    # to ``desired_count > 1``, pass ``cache.redis_endpoint`` and
    # ``cache.auth_secret`` here AND re-deploy the ``TradingCache`` stack
    # (was destroyed in PR-C of #164). See ``docs/runbook/redis-reenable.md``.
    redis_endpoint=None,
    redis_auth_secret=None,
    cors_allowed_origins=cors_allowed_origins,
    risk_max_position_pct=risk_max_position_pct,
    risk_allow_min_notional_bump=risk_allow_min_notional_bump,
    alpaca_paper=alpaca_paper,
    app_desired_count=app_desired_count,
    env=env,
)

# --- Stack 5: Monitoring ---
# COST-1 (#83) PR-B: ALB-level metrics moved to the dashboard ALB now that
# trading-alb is gone. To avoid a Monitoring↔Dashboards cycle, DashboardStack
# imports the alarm topic via its ARN (string, no CFN ref), and Monitoring
# is built AFTER Dashboards so it can consume ``dashboards.alb`` directly.
# The trading-alarms topic is owned here and the ARN is predictable from
# its fixed topic_name, which DashboardStack reconstructs.
_alarm_topic_arn = f"arn:aws:sns:{env.region}:{env.account}:trading-alarms"

# --- Stack 6: Dashboards (Streamlit + Grafana) ---
# SEC-19b (#301): grafana/admin-password lives as its own Secrets Manager
# secret in PROD (created out-of-band 2026-04-27). Passed by name so the
# import construct is scoped under DashboardStack, not the CDK App.
# Only wired in PROD; TradingDashboards is not deployed in LAB rehearsals.
_grafana_admin_secret_name = "grafana/admin-password" if env_name == "prod" else None

dashboards = DashboardStack(
    app,
    "TradingDashboards",
    vpc=network.vpc,
    alb_sg=network.dashboard_alb_sg,  # SEC-17a: separate SG for Grafana/Streamlit
    ecs_sg=network.ecs_sg,
    cluster=compute.cluster,
    api_secrets=compute.api_secrets,
    db_secret=database.db_secret,
    app_db_secret=database.app_db_secret,
    grafana_admin_secret_name=_grafana_admin_secret_name,
    certificate_arn=certificate_arn,
    api_domain=api_domain,
    # COST-1 (#83) PR-B: trading-app service is exposed via this standalone
    # TG (created in ComputeStack). DashboardStack adds the host-based
    # listener rule for api.miz0.com / api.aws.miz0.com on its ALB.
    api_target_group=compute.api_target_group,
    api_certificate_arn=api_certificate_arn,
    streamlit_domain=streamlit_domain,
    grafana_domain=grafana_domain,
    docs_domain=docs_domain,
    docs_certificate_arn=docs_certificate_arn,
    allowed_cidrs=allowed_cidrs,
    alarm_topic_arn=_alarm_topic_arn,  # MON-1: Grafana 4xx alarm
    # Phase B (#42): co-host trader/grafana/docs on aws.miz0.com via the
    # wildcard cert + Route53 ARecords. Legacy *.miz0.com hostnames stay
    # attached to the same listener until clients migrate.
    dns_zone=dns.zone,
    aws_certificate_arn=dns.certificate.certificate_arn,
    aws_streamlit_domain=aws_streamlit_domain,
    aws_grafana_domain=aws_grafana_domain,
    aws_docs_domain=aws_docs_domain,
    aws_api_domain=aws_api_domain,
    # #240: scalable target del trading-app FargateService — DashboardStack le
    # adjunta la política ALBRequestCountPerTarget porque el TG queda attached
    # al ALB en este stack (vía CfnListenerRule).
    api_scalable_task_count=compute.scalable_task_count,
    env_name=env_name,
    env=env,
)
# COST-1 (#83) PR-B: api.aws.miz0.com R53 ARecord moved from TradingCompute
# (deleted) to TradingDashboards (created). Force the deploy ordering so the
# delete completes before the create — keeps the DNS gap to one CFN poll.
dashboards.add_dependency(compute)

# --- Stack 0b (deferred instantiation): TradingDnsApex with ALB alias ---
# #104 Phase-2: convert the apex `api/trader/grafana/docs` CNAMEs into
# alias ARecords against the dashboard ALB. Construct IDs are unchanged
# from phase-1 so CFN treats this as a modify (atomic R53 swap) rather
# than delete+create.
dns_apex = DnsApexStack(
    app,
    "TradingDnsApex",
    dashboard_alb=dashboards.alb,
    env=env,
)
dns_apex.add_dependency(dashboards)

monitoring = MonitoringStack(
    app,
    "TradingMonitoring",
    ecs_service=compute.service,
    alb=dashboards.alb,
    api_target_group=compute.api_target_group,
    # #430 — UnHealthyHostCount alarms for grafana/streamlit/docs on the
    # same dashboard ALB. docs_target_group is set only when the docs
    # subdomain + cert are wired (i.e. always in prod); guard with hasattr
    # so sandbox/dev synths without docs context still work.
    dashboard_target_groups={
        "grafana": dashboards.grafana_target_group,
        "streamlit": dashboards.streamlit_target_group,
        **(
            {"docs": dashboards.docs_target_group}
            if hasattr(dashboards, "docs_target_group")
            else {}
        ),
    },
    app_log_group=compute.app_log_group,
    notification_email=notification_email,
    api_secrets=compute.api_secrets,
    # COST-4E (issue #164) PR-C: Redis cluster destroyed; Redis-related
    # CloudWatch alarms (RedisHighCpu/Memory/Evictions/NoConnections) are
    # not created. PROD-MULTI-REPLICA: pass ``cache.cluster_id`` again to
    # restore them when re-enabling Redis.
    redis_cluster_id=None,
    # #214: gate paging on the workload-window heartbeat alarm created
    # in TradingScheduler so nightly cost-auto-stop windows don't page.
    # #529: env-scoped to match the alarm SchedulerStack actually creates
    # (prod -> "trading-workload-off-hours", byte-identical).
    workload_off_hours_alarm_name=resource_name("trading-workload-off-hours", env_name),
    env_name=env_name,
    env=env,
)

# --- Stack 7: Build (CodeBuild) ---
build = BuildStack(app, "TradingBuild", env_name=env_name, env=env)

# --- Stack 7b: Deploy (CodeBuild webhooks replacing deploy.yml) ---
# OPS-XX (#TBD): three CodeBuild projects (one per service) wired to a
# native GitHub webhook. Replaces .github/workflows/deploy.yml in dual-
# run mode. See docs/runbook/codebuild-deploy.md (added in same PR).
TradingDeployStack(
    app,
    "TradingDeploy",
    env=env,
    env_name=env_name,
    buildspecs=build_buildspecs(env_name),
    description="CodeBuild deploy projects (replaces .github/workflows/deploy.yml).",
)


# --- Stack 8: Scheduler (COST-2, #84) ---
# Off-hours auto-stop of ECS services + RDS to claw back ~$10-15/mo.
# EventBridge Scheduler -> Lambda; kill-switch in SSM, per-service override
# tag, NYSE holidays bundled. See docs/runbook/cost-auto-stop.md.
# Also hosts the #214 workload-window heartbeat Lambda + alarm consumed
# by composite alarms in MonitoringStack.
scheduler_stack = SchedulerStack(
    app,
    "TradingScheduler",
    alarm_topic_arn=_alarm_topic_arn,
    env_name=env_name,
    env=env,
)
# Monitoring composite alarms reference the heartbeat alarm by name;
# CFN does not enforce the dep so make it explicit.
monitoring.add_dependency(scheduler_stack)

# --- Stack 9: Security baseline (OBS-P3-1, #129) ---
# Account-level GuardDuty detector + IAM Access Analyzer. Powers the
# trading-security Grafana dashboard panels that previously had no data.
SecurityStack(app, "TradingSecurity", env_name=env_name, env=env)

# --- Stack 10: Wake-up endpoint (#129/D) ---
# Lambda Function URL that scales ECS services back to 1 and starts RDS
# on demand. Companion to SchedulerStack so a human can wake the
# workload outside business hours without console access.
WakeStack(app, "TradingWake", env_name=env_name, env=env)

# --- Stack 11: Audit logging baseline (#129) ---
# CloudTrail multi-region + AWS Config recorder + VPC Flow Logs for
# trading-vpc, all delivered to a single S3 bucket with lifecycle.
LoggingStack(app, "TradingLogging", vpc=network.vpc, env_name=env_name, env=env)

# --- Stack 12: Secrets rotation (#129) ---
# Monthly auto-rotation of trading/wake-token via a small no-VPC Lambda.
# DB credentials rotation deferred (would need a Secrets Manager VPC
# endpoint, ~$14/mo); 3rd-party API keys are vendor-rotated manually.
RotationStack(app, "TradingRotation", env_name=env_name, env=env)

# --- Stack 13: ECR lifecycle (COST-1A, #140) ---
# Keep last-5 images per app repo. Repos are externally-owned
# (predate CDK adoption); this stack only attaches the policy.
EcrLifecycleStack(app, "TradingEcrLifecycle", env=env)

# --- Stack 14: CDK deploy runner (#413) ---
# Manual-only CodeBuild project that runs `cdk deploy $STACK` against this
# account, removing the dependency on an ephemeral-lab bastion / a
# devcloud-like host with pasted `[trading]` AWS credentials. See
# docs/runbook/cdk-deploys.md for the invocation flow (dry-run with
# APPLY=false → review diff → re-run with APPLY=true). Bootstrap: the
# very first `cdk deploy TradingCdkDeploy` must be done manually from a
# host with PROD creds; every subsequent deploy can flow through this
# project.
TradingCdkDeployStack(
    app,
    "TradingCdkDeploy",
    alarm_topic_arn=_alarm_topic_arn,
    env_name=env_name,
    env=env,
)

# --- Stack 14b: Daily preflight schedule (#421) ---
# CodeBuild project triggered by EventBridge at 14:00 UTC daily, runs
# scripts/gate_a_check.sh + scripts/preflight_deep.sh, pushes PASS/WARN/
# FAIL counts to CloudWatch (Trading/Preflight namespace), alarms on
# any FAIL > 0 or any failed build. See docs/runbook/preflight-daily.md.
TradingPreflightScheduleStack(
    app,
    "TradingPreflightSchedule",
    alarm_topic_arn=_alarm_topic_arn,
    env_name=env_name,
    env=env,
)

# --- Stack 14c: Monthly chaos replay schedule (#420) ---
# CodeBuild project triggered by EventBridge on the 1st of each month at
# 10:00 UTC, runs scripts/chaos_replay.sh (CAP-6 stop-task survivability),
# publishes Trading/Chaos/SuccessPct, alarms on SuccessPct < 99.5% or any
# failed build. See docs/runbook/chaos-monthly.md (TBD).
TradingChaosScheduleStack(
    app,
    "TradingChaosSchedule",
    alarm_topic_arn=_alarm_topic_arn,
    env_name=env_name,
    env=env,
)

# --- Stack 14d: Monthly cost budget guardrail (COST-TIER3) ---
# Formalizes the previously-manual `alerta-200-mensual` Billing-console
# budget as IaC: an AWS::Budgets::Budget ($150/mo) wired to the existing
# `trading-alarms` SNS topic (which fans out to Telegram + Discord). Fires
# at 50/80/100% ACTUAL + 100% FORECASTED. PROD-only — AWS Budgets is a
# billing-account construct; deploying it in ephemeral LAB accounts would
# create throwaway budgets. See cost_budget_stack.py for the $150 rationale.
if env_name == "prod":
    CostBudgetStack(
        app,
        "TradingCostBudget",
        alarm_topic_arn=_alarm_topic_arn,
        env=env,
    )

# --- Stack 14e: Secondary pg_dump -> S3 backup (R-10) ---
# Implements the documented-but-never-wired second backup layer: a scheduled
# Fargate task (pg_dump 17 + awscli) dumps trading-db to a versioned,
# lifecycle-tiered S3 bucket Mon-Fri inside the cost-auto-stop ON window,
# with failure + staleness alarms. Complements (does not replace) RDS
# automated snapshots: survives an account/region blast radius and gives a
# logical, any-Postgres-restorable dump. PROD-only (a backup bucket + daily
# task are pointless in ephemeral LAB accounts). See backup_stack.py.
if env_name == "prod":
    BackupStack(
        app,
        "TradingBackup",
        vpc=network.vpc,
        ecs_sg=network.ecs_sg,
        cluster=compute.cluster,
        db_instance=database.db_instance,
        db_secret=database.db_secret,
        alarm_topic_arn=_alarm_topic_arn,
        env_name=env_name,
        env=env,
    )

# --- Stack 14f: Scheduled audit hash-chain verification drill (R-11) ---
# Runs the verifier (src/scripts/verify_audit_chain.py) as a scheduled Fargate
# task with `--since 2026-05-27` (the LIVE-era anchor; PR #575), Mon-Fri inside
# the cost-auto-stop ON window. Two MetricFilters on its log group feed the
# EXISTING `trading-audit-chain-divergence` alarm (MonitoringStack) plus a new
# heartbeat + `trading-audit-verify-stale` alarm. Closes RAID R-11: the alarm's
# metric stream was never fed (no scheduled run). PROD-only. See
# audit_verify_stack.py.
if env_name == "prod":
    AuditVerifyStack(
        app,
        "TradingAuditVerify",
        vpc=network.vpc,
        ecs_sg=network.ecs_sg,
        cluster=compute.cluster,
        db_instance=database.db_instance,
        db_secret=database.db_secret,
        app_db_secret=database.app_db_secret,
        alarm_topic_arn=_alarm_topic_arn,
        env_name=env_name,
        env=env,
    )

# --- Stack 15: GitHub Actions OIDC (#18 + backlog #2) ---
# Re-adopting this stack into the CDK app (it was deployed manually on
# 2026-05-05 via #18 and never wired here, leaving it invisible to
# `cdk diff --all`). Provides:
#   - github-actions-trading-cdk-diff      (existing, used by infra-drift)
#   - github-actions-trading-codebuild-trigger (new, used by deploy-on-push)
# PROD-only (#529): the GitHub OIDC provider ARN is hardcoded to the PROD
# account (<ACCOUNT_ID>) and a non-prod account has its own OIDC story
# (StagingOidcStack, #535). Synthesizing this in staging/LAB would bind
# roles to a provider ARN that account does not own.
if env_name == "prod":
    GithubOidcStack(app, "TradingGithubOidc", env=env)

app.synth()
