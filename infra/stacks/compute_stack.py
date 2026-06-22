"""
ComputeStack — ECS Fargate + ECR for the trading system.

Architecture:
- ECR repository for Docker images
- ECS Fargate service (0.5 vCPU, 1GB RAM)
- Standalone API target group (registered with the dashboard ALB in
  DashboardStack via host-based listener rule — see COST-1, #83 PR-B)
- Secrets Manager integration for API keys
- Auto-scaling based on CPU utilization

Cost: ~$15 (Fargate) — the dedicated trading-alb was removed in COST-1
PR-B (#83) and traffic is consolidated onto the dashboard ALB.
"""

from aws_cdk import Duration, RemovalPolicy, Stack
from aws_cdk import aws_ec2 as ec2
from aws_cdk import aws_ecr as ecr
from aws_cdk import aws_ecs as ecs
from aws_cdk import aws_elasticloadbalancingv2 as elbv2
from aws_cdk import aws_iam as iam
from aws_cdk import aws_logs as logs
from aws_cdk import aws_rds as rds
from aws_cdk import aws_secretsmanager as sm
from constructs import Construct

from .naming import resource_name


class ComputeStack(Stack):
    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        vpc: ec2.Vpc,
        ecs_sg: ec2.SecurityGroup,
        db_instance: rds.DatabaseInstance,
        db_secret: sm.Secret,
        app_db_secret: sm.Secret,
        redis_endpoint: str | None = None,
        redis_auth_secret: sm.Secret | None = None,
        cors_allowed_origins: str = "",
        risk_max_position_pct: str = "0.05",
        risk_allow_min_notional_bump: str = "false",
        alpaca_paper: str = "true",
        app_desired_count: int = 1,
        env_name: str = "prod",
        **kwargs,
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # === ECR Repository ===
        # Import existing repo (preserved across destroy/rebuild cycles)
        self.ecr_repo = ecr.Repository.from_repository_name(self, "TradingRepo", "trading-system")

        # === Secrets for API Keys ===
        # Create a placeholder secret — fill in values after deployment
        self.api_secrets = sm.Secret(
            self,
            "ApiSecrets",
            secret_name=resource_name("trading/api-keys", env_name),
            description="API keys for Alpaca, Telegram, Discord",
            generate_secret_string=sm.SecretStringGenerator(
                secret_string_template=(
                    "{"
                    '"APP_SECRET_KEY": "",'
                    '"ALPACA_API_KEY": "",'
                    '"ALPACA_SECRET_KEY": "",'
                    '"TELEGRAM_BOT_TOKEN": "",'
                    '"TELEGRAM_CHAT_ID": "",'
                    '"DISCORD_WEBHOOK_URL": "",'
                    '"API_AUTH_KEY": ""'
                    "}"
                ),
                generate_string_key="placeholder",
            ),
        )

        # === ECS Cluster ===
        # SEC-IAM-2 (#32): ECS Exec session logs go to a dedicated log group
        # so the task role can be scoped to
        # logs:CreateLogStream/PutLogEvents against THIS log group only.
        # Without an exec log destination, CDK falls back to granting
        # logs:CreateLogStream/DescribeLogStreams/PutLogEvents on Resource:"*"
        # to the task role -- a compromised container could enumerate /
        # inject log events across every log group in the account.
        self.exec_log_group = logs.LogGroup(
            self,
            "ExecLogGroup",
            log_group_name=resource_name("/ecs/trading-app/exec", env_name),
            retention=logs.RetentionDays.ONE_MONTH,
            removal_policy=RemovalPolicy.DESTROY,
        )

        self.cluster = ecs.Cluster(
            self,
            "TradingCluster",
            cluster_name=resource_name("trading-cluster", env_name),
            vpc=vpc,
            container_insights_v2=ecs.ContainerInsights.ENABLED,  # ~$1-2/mo per service; needed for ECS/ContainerInsights metrics in trading-healthchecks + trading-infra-compute dashboards
            # COST-6 (#88): attach FARGATE + FARGATE_SPOT capacity providers
            # so the dashboard stack can run grafana/docs on Spot. trading-app
            # and trading-dashboard keep using regular FARGATE explicitly.
            enable_fargate_capacity_providers=True,
            execute_command_configuration=ecs.ExecuteCommandConfiguration(
                logging=ecs.ExecuteCommandLogging.OVERRIDE,
                log_configuration=ecs.ExecuteCommandLogConfiguration(
                    cloud_watch_log_group=self.exec_log_group,
                ),
            ),
        )

        # === Task Definition ===
        # #238: bumped from 256/512 (0.25 vCPU / 0.5 GB) → 1024/2048
        # (1 vCPU / 2 GB). Phase E (perf-load v2) showed CPU saturated at
        # 100% sostenido during the 80- and 160-VU stages even after
        # autoscale 1→2, with ALB p95 reaching 3.5 s and p99 5.4 s.
        # 4× CPU at the task level + the 2-task baseline from #236 should
        # keep CPU < 80 % at 160 VUs (≈134 RPS) and p95 < 1 s.
        # Cost delta: +~$30/mo (still <$50/mo total for compute).
        task_def = ecs.FargateTaskDefinition(
            self,
            "TradingTask",
            family=resource_name("trading-app", env_name),
            cpu=1024,  # 1 vCPU (#238)
            memory_limit_mib=2048,  # 2 GB (#238)
            # SEC-16: Ephemeral storage for /tmp (read-only root filesystem)
            ephemeral_storage_gib=21,
            # INFRA-ARCH-1 (#295): consolidamos a ARM64 (Graviton) en toda la
            # plataforma. CodeBuild deploy projects ya corren en
            # ARM_CONTAINER (BOOT-5 #272) y empujan imágenes arm64 nativas.
            # PR #297 había forzado X86_64 como unblock temporal por la
            # asimetría con CodeBuild legacy register-task-definition; tras
            # #296 (CodeBuild ya no registra TDs) CDK es source of truth y
            # podemos alinear arquitectura. Ahorro ~17% en Fargate.
            runtime_platform=ecs.RuntimePlatform(
                cpu_architecture=ecs.CpuArchitecture.ARM64,
                operating_system_family=ecs.OperatingSystemFamily.LINUX,
            ),
        )

        # Grant task role access to secrets
        db_secret.grant_read(task_def.task_role)
        # SEC-DB-1: app role secret — used for runtime queries (least-privilege).
        app_db_secret.grant_read(task_def.task_role)
        self.api_secrets.grant_read(task_def.task_role)

        # GATE-B-2 (#289): LIVE Alpaca credentials. The secret is created
        # out-of-band (not by CDK) so the LIVE keys never sit in template
        # state; we only grant read here. Both the paper and live secrets are
        # always granted read; which one the container consumes is selected
        # DECLARATIVELY below via the `alpaca_paper` context. Incident
        # 2026-06-12 / RAID D-12: this REPLACES switch_to_live.sh's out-of-band
        # secret swap, so a `cdk deploy` can no longer silently revert the mode.
        api_secrets_live = sm.Secret.from_secret_name_v2(
            self, "ApiSecretsLive", "trading/api-keys-live"
        )
        api_secrets_live.grant_read(task_def.task_role)

        # Declarative paper/live selection (incident 2026-06-12 / RAID D-12).
        # When alpaca_paper == "false": consume the LIVE Alpaca keys
        # (trading/api-keys-live) and inject LIVE_TRADING_ACK so the app's
        # src/config.py guard permits booting in live mode. Default "true" =
        # paper (self.api_secrets / trading/api-keys), no ack — current state.
        _is_live = alpaca_paper == "false"
        _alpaca_creds_secret = api_secrets_live if _is_live else self.api_secrets

        # Grant CloudWatch PutMetricData for custom trading metrics.
        # SEC-19: PutMetricData does not support resource-level ARNs (the
        # only valid Resource is "*"), but it DOES support the
        # `cloudwatch:namespace` condition key. Constrain the task role to
        # publishing only into the "TradingSystem" namespace so a compromised
        # container cannot pollute other namespaces (AWS/* reserved namespaces,
        # other apps' metrics, fake metrics meant to silence real alarms).
        task_def.task_role.add_to_policy(
            iam.PolicyStatement(
                actions=["cloudwatch:PutMetricData"],
                resources=["*"],
                conditions={
                    "StringEquals": {"cloudwatch:namespace": "TradingSystem"},
                },
            )
        )

        # Build DATABASE_URL from RDS endpoint + secret
        db_host = db_instance.db_instance_endpoint_address
        db_port = db_instance.db_instance_endpoint_port

        # === App log group (explicit so MonitoringStack can attach metric
        # filters against a stable name; auto-named groups are unstable across
        # CDK refactors). Two-week retention matches prior behaviour.
        self.app_log_group = logs.LogGroup(
            self,
            "AppLogGroup",
            log_group_name=resource_name("/ecs/trading-app", env_name),
            # COMP-304: minimum 90-day retention for compliance/audit-grade
            # log review (post-trade analysis, incident forensics).
            retention=logs.RetentionDays.THREE_MONTHS,
            removal_policy=RemovalPolicy.RETAIN,
        )

        # === Container ===
        # COST-4E (issue #164): Redis is OPTIONAL. When ``redis_endpoint``
        # is None we omit ``REDIS_URL`` + ``REDIS_AUTH_TOKEN`` entirely so
        # the app starts in its in-process fallback mode (TTLCache /
        # memory:// limiter / asyncio.Lock). PROD-MULTI-REPLICA: see
        # ``docs/runbook/redis-reenable.md`` for the re-enable procedure
        # before scaling ``desired_count > 1``.
        container_env: dict[str, str] = {
            "APP_ENV": "production",
            # REDIS-3 (#49 / PR #52): turn on the WebSocket realtime
            # subscription so MarketDataService writes price:* keys to
            # the cache and downstream consumers (event_bus, dashboard)
            # get live updates. Off by default in src/config.py so dev /
            # tests never open a stream by accident.
            "MARKET_DATA_REALTIME_ENABLED": "true",
            "DB_HOST": db_host,
            "DB_PORT": db_port,
            "DB_NAME": "trading_db",
            # INCIDENT 2026-06-12 / RAID D-12: paper vs live mode. Plumbed via
            # the `alpaca_paper` key in cdk.json envs.prod so the mode is
            # declarative + reviewable instead of a hidden hardcoded constant.
            # Default "true" = paper. NOTE: switch_to_live.sh still swaps the
            # live SECRET refs out-of-band (invisible to CloudFormation), so a
            # ComputeStack deploy re-asserts THIS value — keep it accurate, and
            # going live durably needs this flipped to "false" too.
            "ALPACA_PAPER": alpaca_paper,
            # LIVE-TINY (live-switch.md §3.1): position-sizing knob plumbed
            # via CDK context. Stage 2 → set to "0.05" (5% of nominal);
            # Stage 3/LIVE-full → back to nominal. Driven by the
            # `risk_max_position_pct` key in cdk.json envs.prod (or
            # `--context risk_max_position_pct=0.XX`). Reaches
            # src/config.py:risk_max_position_pct (Field default 0.05,
            # range [0.001, 0.25]) which RiskManager consults to cap
            # position_value = equity * pct.
            "RISK_MAX_POSITION_PCT": risk_max_position_pct,
            # #568 / ADR-012: opt-in "bump to minimum viable order" policy.
            # When "true", a signal whose final notional falls below the
            # broker floor (risk_min_order_notional, Alpaca $1) has its
            # quantity raised to the smallest lot that clears the floor IF
            # that still fits the concentration cap, instead of being
            # rejected (#639). Plumbed via the `risk_allow_min_notional_bump`
            # key in cdk.json envs.prod. Reaches
            # src/config.py:risk_allow_min_notional_bump (bool, default
            # False). Default "false" here preserves the #639 reject.
            "RISK_ALLOW_MIN_NOTIONAL_BUMP": risk_allow_min_notional_bump,
            "CORS_ALLOWED_ORIGINS": cors_allowed_origins,
            # RECON-OBS-3: structlog uses PrintLoggerFactory -> sys.stdout.
            # In Docker stdout is non-tty -> block-buffered (~8KB). At
            # production log volume (~1 line/min) this means structlog
            # events sit in buffer and disappear when the container is
            # killed for a deploy/healthcheck restart. uvicorn/botocore
            # logs go to stderr (unbuffered) so they appeared normally,
            # which masked the bug. PYTHONUNBUFFERED=1 forces stdout
            # to be unbuffered -> every log line reaches CloudWatch
            # immediately.
            "PYTHONUNBUFFERED": "1",
            # RECON-OBS-3 (b): config.app_log_level defaults to DEBUG,
            # which surfaces botocore DEBUG ('Making request for
            # OperationModel(name=PutMetricData)' for every metric)
            # and floods the log stream. INFO is the right baseline
            # for production; flip to DEBUG ad-hoc via task-def update.
            "APP_LOG_LEVEL": "INFO",
            # numba needs a writable cache dir; tmpfs is mounted at /tmp
            # because readonly_root_filesystem=True blocks writes to site-packages.
            "NUMBA_CACHE_DIR": "/tmp/numba_cache",
            # Disable JIT entirely: pandas-ta 0.4.71b0 hits 'no locator available'
            # when numba tries to cache helpers like fibonacci(); see BUG-2 worklog
            # 2026-04-24-bug2-numba-regression.md.
            "NUMBA_DISABLE_JIT": "1",
        }
        # LIVE-8 / incident 2026-06-12: in live mode the app refuses to boot
        # unless LIVE_TRADING_ACK is set (src/config.py guard). Inject it
        # declaratively so `cdk deploy -c alpaca_paper=false` is a COMPLETE,
        # durable live switch (no out-of-band step). Absent in paper mode.
        # NOTE: rollback_to_paper.sh flips ALPACA_PAPER=true at runtime in an
        # emergency — after using it, also set alpaca_paper="true" in cdk.json
        # so a later `cdk deploy` does not re-assert live.
        if _is_live:
            container_env["LIVE_TRADING_ACK"] = "YES_I_UNDERSTAND_THE_RISK"
        container_secrets: dict[str, ecs.Secret] = {
            # SEC-DB-1: runtime DB creds = least-privilege `trading_app`.
            # Migrations + role-bootstrap use ADMIN_DB_* below.
            "DB_USERNAME": ecs.Secret.from_secrets_manager(app_db_secret, "username"),
            "DB_PASSWORD": ecs.Secret.from_secrets_manager(app_db_secret, "password"),
            "ADMIN_DB_USERNAME": ecs.Secret.from_secrets_manager(db_secret, "username"),
            "ADMIN_DB_PASSWORD": ecs.Secret.from_secrets_manager(db_secret, "password"),
            "APP_SECRET_KEY": ecs.Secret.from_secrets_manager(self.api_secrets, "APP_SECRET_KEY"),
            "ALPACA_API_KEY": ecs.Secret.from_secrets_manager(
                _alpaca_creds_secret, "ALPACA_API_KEY"
            ),
            "ALPACA_SECRET_KEY": ecs.Secret.from_secrets_manager(
                _alpaca_creds_secret, "ALPACA_SECRET_KEY"
            ),
            "TELEGRAM_BOT_TOKEN": ecs.Secret.from_secrets_manager(
                self.api_secrets, "TELEGRAM_BOT_TOKEN"
            ),
            "TELEGRAM_CHAT_ID": ecs.Secret.from_secrets_manager(
                self.api_secrets, "TELEGRAM_CHAT_ID"
            ),
            "DISCORD_WEBHOOK_URL": ecs.Secret.from_secrets_manager(
                self.api_secrets, "DISCORD_WEBHOOK_URL"
            ),
            "API_AUTH_KEY": ecs.Secret.from_secrets_manager(self.api_secrets, "API_AUTH_KEY"),
        }

        if redis_endpoint is not None and redis_auth_secret is not None:
            # REDIS-2: TLS endpoint (rediss://); auth token comes
            # from Secrets Manager via the REDIS_AUTH_TOKEN secret
            # below and is composed into the URL inside the app.
            container_env["REDIS_URL"] = f"rediss://{redis_endpoint}:6379/0"
            container_secrets["REDIS_AUTH_TOKEN"] = ecs.Secret.from_secrets_manager(
                redis_auth_secret
            )

        container = task_def.add_container(
            "trading-app",
            image=ecs.ContainerImage.from_ecr_repository(self.ecr_repo, tag="latest"),
            # SEC-16: Read-only root filesystem prevents attackers from writing
            # backdoors or modifying config if the container is compromised.
            readonly_root_filesystem=True,
            logging=ecs.LogDrivers.aws_logs(
                stream_prefix="trading",
                log_group=self.app_log_group,
            ),
            environment=container_env,
            secrets=container_secrets,
            health_check=ecs.HealthCheck(
                command=["CMD-SHELL", "curl -f http://localhost:8000/health/live || exit 1"],
                interval=Duration.seconds(30),
                timeout=Duration.seconds(10),
                retries=3,
                start_period=Duration.seconds(120),
            ),
        )
        container.add_port_mappings(ecs.PortMapping(container_port=8000))

        # SEC-16: Mount tmpfs at /tmp for writable temp storage
        # (needed for Python __pycache__, temp files, etc.)
        container.add_mount_points(
            ecs.MountPoint(
                container_path="/tmp",
                source_volume="tmp-volume",
                read_only=False,
            )
        )
        task_def.add_volume(
            name="tmp-volume",
            host=ecs.Host(),
        )

        # DEUDA-2: ECS Exec needs writable paths inside the container for the
        # SSM ExecuteCommand managed agent. With readonly_root_filesystem=True
        # the agent can't start unless these paths are backed by writable
        # volumes. Mount empty Host volumes (Fargate ephemeral) on both.
        for _ssm_path, _ssm_vol in (
            ("/var/lib/amazon/ssm", "ssm-data"),
            ("/var/log/amazon/ssm", "ssm-logs"),
        ):
            container.add_mount_points(
                ecs.MountPoint(
                    container_path=_ssm_path,
                    source_volume=_ssm_vol,
                    read_only=False,
                )
            )
            task_def.add_volume(name=_ssm_vol, host=ecs.Host())

        # === ECS Fargate Service ===
        # COST-1 (#83) PR-B: the dedicated trading-alb was removed; the
        # service is exposed through the standalone API target group below,
        # which DashboardStack attaches to its ALB via a host-based listener
        # rule (api.miz0.com / api.aws.miz0.com).

        # COST-4B (#153): trading-app on FARGATE_SPOT — ~$3.50/mo savings.
        # Risk acceptance: paper trading; reclaim is a 2-min SIGTERM. App reconciles
        # state from RDS+Redis on startup; background-loop-crashes alarm catches
        # mid-cycle interruption. Re-evaluate before live trading with real funds.
        # See docs/worklog/2026-05-14-cost-fargate-spot-migration.md.
        #
        # #211 fix (2026-05-18): the previous form (FARGATE_SPOT weight=1 only,
        # no on-demand base) caused a 53h outage 2026-05-15 21:00 UTC →
        # 2026-05-18 02:30 UTC when a Spot interruption hit during a window
        # of Fargate Spot capacity scarcity (weekend). ECS attempted to
        # replace the task but no capacity was available, and the service
        # stayed at running=0 the entire weekend with no paging (no alarm
        # on RunningTaskCount existed). The audit-prune cron silently
        # missed 4 daily executions.
        #
        # Fix: pin one task on-demand (base=1) and use Spot only for the
        # incremental capacity above that. With desired_count=1 today this
        # is effectively all-on-demand (+$3.50/mo); when we eventually scale
        # to N replicas, the Nth-1 above the base will still be Spot. Cost
        # delta is trivial vs another weekend outage. Monitoring stack
        # additionally adds trading-app-no-running-tasks (RunningTaskCount
        # < 1 for 3 min → page) so any future outage is detected in ≤3 min.
        self.service = ecs.FargateService(
            self,
            "TradingService",
            service_name=resource_name("trading-app", env_name),
            cluster=self.cluster,
            task_definition=task_def,
            # #236: desired_count 1→2 + circuit-breaker. Phase H chaos
            # (perf-load v2) confirmed that a single-task topology produces
            # ~90s of user-visible outage (19.92% 5xx over 5 min) on any
            # task replacement. Two tasks + circuit-breaker eliminate that
            # window. RDS connection budget validated by #244 (max_connections
            # raised to 181: 2×30 app + 11 internal = 71 ≪ 178 usable).
            #
            # BOOT-1 / sandbox: on first deploy the api-keys secret is a
            # placeholder (empty values). Booting tasks with that secret
            # trips the deployment circuit breaker before the operator
            # has a chance to run `put-secret-value`, which then rolls
            # back the stack and leaves the cluster in an unusable state
            # (cap-provider associations get stuck mid-rollback). In
            # sandbox we deploy with desired_count=0 + no circuit breaker
            # so CFN finishes immediately; the operator then populates
            # the secret and does `ecs update-service --desired-count 1`.
            #
            # RAID D-14 / PROD-MULTI-REPLICA: prod replica count is driven by
            # the `app_desired_count` CDK context (default 1). At 1 the
            # in-process signal_submit_lock is correctness-equivalent to Redis;
            # >1 REQUIRES Redis (redis-reenable.md). The #236 two-task HA
            # rationale below applies ONLY once Redis is restored.
            desired_count=0 if env_name == "sandbox" else app_desired_count,
            min_healthy_percent=0 if env_name == "sandbox" else 100,
            max_healthy_percent=100 if env_name == "sandbox" else 200,
            circuit_breaker=None
            if env_name == "sandbox"
            else ecs.DeploymentCircuitBreaker(rollback=True),
            security_groups=[ecs_sg],
            assign_public_ip=True,  # Required for public subnets (no NAT)
            vpc_subnets=ec2.SubnetSelection(subnet_type=ec2.SubnetType.PUBLIC),
            enable_execute_command=True,  # Allows `ecs exec` for debugging
            capacity_provider_strategies=[
                ecs.CapacityProviderStrategy(capacity_provider="FARGATE", base=1, weight=0),
                ecs.CapacityProviderStrategy(capacity_provider="FARGATE_SPOT", weight=1),
            ],
        )

        # === API Target Group (COST-1 #83 PR-B) ===
        # Standalone TG owned by ComputeStack so the service registration
        # stays intra-stack (no Compute↔Dashboards CFN cycle). DashboardStack
        # consumes ``self.api_target_group`` to attach a host-based listener
        # rule on its ALB. The rule lives in DashboardStack, so the only
        # cross-stack reference is Dashboards→Compute (Fn::ImportValue on
        # the TG ARN) — same direction as the existing
        # api_secrets/cluster/db_secret refs, so no cycle.
        # HC-2: interval 30→10s (faster failure detection)
        # HC-3: deregistration_delay 300→30s (faster rolling deploys)
        #
        # BOOT-1 / sandbox: DashboardStack only attaches the TG when
        # ``certificate_arn`` is present (HTTPS listener). In sandbox there
        # is no cert → no listener rule → the TG would stay unassociated and
        # ECS Service creation would fail with
        # "target group ... does not have an associated load balancer".
        # Skip the TG entirely in sandbox: the service runs headless and is
        # reachable only via `ecs exec` / internal port, which is what we
        # want for the lab account.
        if env_name == "sandbox":
            self.api_target_group = None
        else:
            self.api_target_group = elbv2.ApplicationTargetGroup(
                self,
                "ApiTargetGroup",
                target_group_name=resource_name("trading-api-tg", env_name),
                vpc=vpc,
                port=8000,
                protocol=elbv2.ApplicationProtocol.HTTP,
                target_type=elbv2.TargetType.IP,
                targets=[self.service],
                deregistration_delay=Duration.seconds(30),
                health_check=elbv2.HealthCheck(
                    path="/health/live",
                    healthy_http_codes="200",
                    interval=Duration.seconds(10),
                    timeout=Duration.seconds(5),
                    healthy_threshold_count=2,
                    unhealthy_threshold_count=3,
                ),
            )

        # === Auto Scaling ===
        # #236: min_capacity 1→2 (eliminate single-task outage window).
        # max_capacity 2→4 leverages headroom unlocked by #244 (RDS
        # max_connections=181 supports up to 5 tasks comfortably; we cap
        # at 4 to keep margin and stay within Fargate cost budget).
        #
        # RAID D-14 / PROD-MULTI-REPLICA: the #236 HA bounds (min 2, max 4)
        # apply ONLY in multi-replica mode (app_desired_count >= 2), which
        # REQUIRES Redis (redis-reenable.md) so signal_submit_lock serialises
        # across tasks. At app_desired_count == 1 (live-tiny, no Redis) we PIN
        # min = max = 1: the in-process lock only serialises within one task,
        # so any scale-out (even a transient CPU-driven one) risks duplicate
        # orders. Sandbox keeps min 0 (cost-saver, operator scales up by hand).
        if env_name == "sandbox":
            scale_min, scale_max = 0, 2
        else:
            scale_min = app_desired_count
            scale_max = app_desired_count if app_desired_count == 1 else 4
        scaling = self.service.auto_scale_task_count(
            min_capacity=scale_min,
            max_capacity=scale_max,
        )
        # CPU-based salvaguarda (segunda política, lenta pero defensiva
        # contra spikes I/O-bound o cold caches).
        scaling.scale_on_cpu_utilization(
            "CpuScaling",
            target_utilization_percent=70,
            scale_in_cooldown=Duration.seconds(300),
            scale_out_cooldown=Duration.seconds(60),
        )
        # #240: la política ALBRequestCountPerTarget se define en
        # DashboardStack (donde están attached el ALB y la regla de listener);
        # se enlaza al mismo scalable target via `self.scalable_task_count`.
        self.scalable_task_count = scaling

        # === Outputs ===
        from aws_cdk import CfnOutput

        CfnOutput(self, "EcrRepoUri", value=self.ecr_repo.repository_uri)
        if self.api_target_group is not None:
            CfnOutput(
                self,
                "ApiTargetGroupArn",
                value=self.api_target_group.target_group_arn,
                description="API TG ARN — consumed by DashboardStack listener rule (COST-1 #83)",
            )
