"""
DashboardStack — Streamlit + Grafana services on ECS Fargate.

Architecture:
- Streamlit (port 8501): Trading dashboard connected to FastAPI API
- Grafana (port 3000): Infrastructure monitoring with CloudWatch
- Shared ALB with path-based routing:
    /              → Streamlit (default)
    /grafana/*     → Grafana

Cost: ~$15/month (shared Fargate tasks, minimal resources)
"""

from aws_cdk import Duration, SecretValue, Stack
from aws_cdk import aws_applicationautoscaling as appscaling
from aws_cdk import aws_certificatemanager as acm
from aws_cdk import aws_cloudwatch as cw
from aws_cdk import aws_cloudwatch_actions as cw_actions
from aws_cdk import aws_ec2 as ec2
from aws_cdk import aws_ecr as ecr
from aws_cdk import aws_ecs as ecs
from aws_cdk import aws_elasticloadbalancingv2 as elbv2
from aws_cdk import aws_iam as iam
from aws_cdk import aws_logs as logs
from aws_cdk import aws_route53 as route53
from aws_cdk import aws_route53_targets as route53_targets
from aws_cdk import aws_secretsmanager as sm
from aws_cdk import aws_sns as sns
from constructs import Construct

from .naming import resource_name


class DashboardStack(Stack):
    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        vpc: ec2.Vpc,
        alb_sg: ec2.SecurityGroup,  # NOTE: now the DashboardAlbSg from NetworkStack (SEC-17a)
        ecs_sg: ec2.SecurityGroup,
        cluster: ecs.Cluster,
        api_secrets: sm.ISecret,
        db_secret: sm.ISecret,
        app_db_secret: sm.ISecret,
        # SEC-19b (#301): name of a dedicated Secrets Manager secret that
        # holds the Grafana admin password as a plain string. When provided,
        # replaces the GRAFANA_PASSWORD field of api_secrets as source for
        # GF_SECURITY_ADMIN_PASSWORD. GRAFANA_USER continues to come from
        # api_secrets until SEC-19c moves it out as well.
        grafana_admin_secret_name: str | None = None,
        certificate_arn: str | None = None,
        api_domain: str | None = None,
        # COST-1 (#83) PR-B: trading-app FargateService is exposed via this
        # standalone TG (created in ComputeStack to keep service registration
        # intra-stack and avoid a Compute↔Dashboards CFN cycle). DashboardStack
        # adds a host-based listener rule that forwards api.miz0.com /
        # api.aws.miz0.com to it, replacing the retired trading-alb.
        api_target_group: elbv2.IApplicationTargetGroup | None = None,
        api_certificate_arn: str | None = None,
        streamlit_domain: str | None = None,
        grafana_domain: str | None = None,
        # DOC-SITE-1 (#43): docs.miz0.com static MkDocs site behind basic-auth.
        docs_domain: str | None = None,
        docs_certificate_arn: str | None = None,
        dns_zone: route53.IHostedZone | None = None,
        aws_certificate_arn: str | None = None,
        aws_streamlit_domain: str | None = None,
        aws_grafana_domain: str | None = None,
        aws_docs_domain: str | None = None,
        # COST-1 (#83): aws.miz0.com hostname for the API target group when
        # the trading-app FargateService is consolidated onto this ALB.
        aws_api_domain: str | None = None,
        allowed_cidrs: list[str] | None = None,
        # COST-1 (#83) PR-B: ARN string instead of an SNS Topic construct so
        # DashboardStack does NOT take a CFN ref on MonitoringStack. That
        # frees MonitoringStack to consume ``dashboards.alb`` for the ALB
        # 5xx alarm now that the trading-alb is gone (otherwise we'd hit a
        # Monitoring↔Dashboards CFN cycle). The topic is created in
        # MonitoringStack with a fixed name, so the ARN is predictable.
        alarm_topic_arn: str | None = None,
        # #240: scalable target del trading-app FargateService (creado por
        # auto_scale_task_count en ComputeStack). Aquí se le adjunta la
        # política ALBRequestCountPerTarget porque requiere que el TG esté
        # ya enlazado al ALB (cosa que ocurre en este stack vía CfnListenerRule).
        api_scalable_task_count: ecs.ScalableTaskCount | None = None,
        env_name: str = "prod",
        **kwargs,
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # SEC-SG-1: dashboard ALB ingress is now configured exclusively in
        # NetworkStack.dashboard_alb_sg (single source of truth). The previous
        # block here only ADDED restricted rules without removing the default
        # 0.0.0.0/0, which was a no-op security-wise. Pass --context
        # allowed_cidrs="x.x.x.x/32" — NetworkStack consumes it for both ALBs.
        _ = allowed_cidrs  # accepted for API compat; lockdown lives in NetworkStack

        # SEC-SG-2: when HTTPS+redirect is active, the Streamlit container
        # reaches the API via its public domain (cert covers it); the raw ALB
        # DNS would 301 to an https URL whose cert doesn't cover the bare
        # name. In COST-1 PR-B (#83) the API moved onto the dashboard ALB,
        # so we no longer have an api_alb construct to read a DNS name from
        # — api_domain is now the only supported wiring.
        api_base_url = f"https://{api_domain}" if (certificate_arn and api_domain) else ""

        # === ECR Repositories ===
        # Import existing repos (created before stack deployment)
        self.streamlit_repo = ecr.Repository.from_repository_name(
            self, "StreamlitRepo", "trading-dashboard"
        )
        self.grafana_repo = ecr.Repository.from_repository_name(
            self, "GrafanaRepo", "trading-grafana"
        )

        # === ALB for Dashboards ===
        self.alb = elbv2.ApplicationLoadBalancer(
            self,
            "DashboardAlb",
            load_balancer_name=resource_name("trading-dashboard-alb", env_name),
            vpc=vpc,
            internet_facing=True,
            security_group=alb_sg,
        )

        # === HTTPS/TLS ===
        if certificate_arn:
            certificate = acm.Certificate.from_certificate_arn(
                self, "DashboardCertificate", certificate_arn
            )
            listener = self.alb.add_listener(
                "HttpsListener",
                port=443,
                protocol=elbv2.ApplicationProtocol.HTTPS,
                certificates=[certificate],
            )
            self.alb.add_listener(
                "HttpListener",
                port=80,
                protocol=elbv2.ApplicationProtocol.HTTP,
                default_action=elbv2.ListenerAction.redirect(
                    protocol="HTTPS",
                    port="443",
                    permanent=True,
                ),
            )
        else:
            listener = self.alb.add_listener(
                "HttpListener",
                port=80,
                protocol=elbv2.ApplicationProtocol.HTTP,
            )

        # === Streamlit Service ===
        streamlit_task = ecs.FargateTaskDefinition(
            self,
            "StreamlitTask",
            family=resource_name("trading-dashboard", env_name),
            cpu=256,
            memory_limit_mib=512,
            # BOOT-5 (#268): Graviton (ARM64). Images must be linux/arm64.
            runtime_platform=ecs.RuntimePlatform(
                cpu_architecture=ecs.CpuArchitecture.ARM64,
                operating_system_family=ecs.OperatingSystemFamily.LINUX,
            ),
        )

        # Grant Streamlit task access to read the API_AUTH_KEY secret.
        api_secrets.grant_read(streamlit_task.task_role)

        streamlit_container = streamlit_task.add_container(
            "streamlit",
            image=ecs.ContainerImage.from_ecr_repository(self.streamlit_repo, tag="latest"),
            readonly_root_filesystem=True,  # SEC-16
            logging=ecs.LogDrivers.aws_logs(
                stream_prefix="streamlit",
                log_retention=logs.RetentionDays.THREE_MONTHS,  # COMP-304
            ),
            environment={
                "API_BASE_URL": api_base_url,
                "DASHBOARD_REFRESH_SECONDS": "30",
            },
            secrets={
                "API_AUTH_KEY": ecs.Secret.from_secrets_manager(api_secrets, "API_AUTH_KEY"),
            },
            health_check=ecs.HealthCheck(
                command=[
                    "CMD-SHELL",
                    "python -c \"import urllib.request; urllib.request.urlopen('http://localhost:8501/_stcore/health')\" || exit 1",  # noqa: E501
                ],
                interval=Duration.seconds(30),
                timeout=Duration.seconds(10),
                retries=3,
                start_period=Duration.seconds(30),
            ),
        )
        streamlit_container.add_port_mappings(ecs.PortMapping(container_port=8501))
        # SEC-16: tmpfs for writable temp storage
        streamlit_container.add_mount_points(
            ecs.MountPoint(container_path="/tmp", source_volume="streamlit-tmp", read_only=False)
        )
        streamlit_task.add_volume(name="streamlit-tmp", host=ecs.Host())

        # SEC-SG-1 (#7): nginx sidecar terminates ALB traffic on :8080,
        # enforces HTTP basic-auth, then proxies to the Streamlit container
        # on 127.0.0.1:8501 (with WebSocket-aware Upgrade headers). The
        # Streamlit container itself remains internal to the task and is
        # not directly reachable from the ALB. Mirrors the docs-site
        # (DOC-SITE-1) basic-auth pattern.
        from aws_cdk import (
            aws_ecr_assets as ecr_assets,  # noqa: F401  (kept for backward-compat imports; #179 removed direct usage)
        )

        dashboard_auth_secret = sm.Secret(
            self,
            "DashboardBasicAuthSecret",
            secret_name=resource_name("dashboard/basic-auth", env_name),
            description="Basic-auth credential for trading-dashboard (SEC-SG-1, #7)",
            secret_string_value=SecretValue.unsafe_plain_text(
                "mizo:CHANGEME-rotated-via-secretsmanager-update-secret-value"
            ),
        )

        # INFRA-DASH-1 (#179): use the ECR repo populated by the
        # ``trading-dashboard-proxy-build`` CodeBuild project (BuildStack)
        # instead of a CDK ``DockerImageAsset`` (which requires a local
        # Docker daemon at synth time). See docs/runbook/codebuild-deploy.md.
        dashboard_proxy_repo = ecr.Repository.from_repository_name(
            self, "DashboardProxyRepoRef", repository_name="trading-dashboard-proxy"
        )
        proxy_image = ecs.ContainerImage.from_ecr_repository(dashboard_proxy_repo, tag="latest")

        proxy_container = streamlit_task.add_container(
            "dashboard-proxy",
            image=proxy_image,
            essential=True,
            logging=ecs.LogDrivers.aws_logs(
                stream_prefix="dashboard-proxy",
                log_retention=logs.RetentionDays.ONE_MONTH,  # COST-7 (#89)
            ),
            environment={
                "DASHBOARD_AUTH_SECRET_ID": dashboard_auth_secret.secret_name,
                "AWS_REGION": self.region,
            },
            health_check=ecs.HealthCheck(
                command=[
                    "CMD-SHELL",
                    "curl -fsS http://127.0.0.1:8080/healthz || exit 1",
                ],
                interval=Duration.seconds(30),
                timeout=Duration.seconds(5),
                retries=3,
                start_period=Duration.seconds(20),
            ),
        )
        proxy_container.add_port_mappings(ecs.PortMapping(container_port=8080))
        # proxy container is not readonly_root_filesystem, so nginx can write its
        # pid + htpasswd to the layered FS without extra volume mounts.
        dashboard_auth_secret.grant_read(streamlit_task.task_role)

        # COST-4C (#154) + #217: trading-dashboard on FARGATE_SPOT with on-demand
        # base=1. Pure 100% Spot exposes us to capacity scarcity (cf. #211 analysis
        # — Spot interruption with no replacement capacity available leaves the
        # service at runningCount=0 indefinitely). With desired_count=1 and base=1
        # this is effectively on-demand; scaling beyond 1 would land extras on Spot.
        # Cost delta: +$3.50/mo per service vs pure Spot, only during ON hours.
        streamlit_service = ecs.FargateService(
            self,
            "StreamlitService",
            service_name=resource_name("trading-dashboard", env_name),
            cluster=cluster,
            task_definition=streamlit_task,
            desired_count=1,
            security_groups=[ecs_sg],
            assign_public_ip=True,
            vpc_subnets=ec2.SubnetSelection(subnet_type=ec2.SubnetType.PUBLIC),
            capacity_provider_strategies=[
                ecs.CapacityProviderStrategy(capacity_provider="FARGATE", base=1, weight=0),
                ecs.CapacityProviderStrategy(capacity_provider="FARGATE_SPOT", weight=1),
            ],
        )

        # === Grafana Service ===
        grafana_task = ecs.FargateTaskDefinition(
            self,
            "GrafanaTask",
            family=resource_name("trading-grafana", env_name),
            cpu=256,
            memory_limit_mib=512,
            # BOOT-5 (#268): Graviton (ARM64). Images must be linux/arm64.
            runtime_platform=ecs.RuntimePlatform(
                cpu_architecture=ecs.CpuArchitecture.ARM64,
                operating_system_family=ecs.OperatingSystemFamily.LINUX,
            ),
        )

        # SEC-IAM-1: scoped CloudWatch read for the Grafana datasource.
        # Replaces managed policy CloudWatchReadOnlyAccess (which granted
        # logs:Get*/Filter*, autoscaling:Describe*, sns:List*, and
        # cloudwatch:Get* for ALL namespaces — far beyond what Grafana
        # actually queries).
        #
        # Verified scope (grafana/dashboards/*.json + cloudwatch.yml):
        #   - Metrics from namespaces: TradingSystem, AWS/ECS,
        #     ECS/ContainerInsights, AWS/RDS, AWS/ElastiCache,
        #     AWS/ApplicationELB.
        #   - No CloudWatch Logs queries (zero `logs:` in dashboards).
        #   - No alarm panels (uses CW dashboard for that).
        #
        # NOTE: We previously scoped Get*/List* to a fixed namespace list via
        # the `cloudwatch:namespace` condition key. In practice this BREAKS
        # Grafana:
        #   - ListMetrics is called by the health check / variable interpolation
        #     WITHOUT a namespace parameter ⇒ condition fails ⇒ AccessDenied.
        #   - GetMetricData is called with multi-query batches and Metrics
        #     Insights expressions where the namespace is not in the request
        #     context the way IAM expects ⇒ condition fails ⇒ AccessDenied.
        # The Grafana task role is read-only (no PutMetricData), so leaving
        # CloudWatch read APIs unconditional is acceptable: a compromised
        # container could only enumerate / read existing metrics, not spoof
        # them. See docs/analysis/2026-05-05-grafana-datasource-fix.md.
        grafana_task.task_role.add_to_policy(
            iam.PolicyStatement(
                actions=[
                    "cloudwatch:GetMetricData",
                    "cloudwatch:GetMetricStatistics",
                    "cloudwatch:ListMetrics",
                ],
                resources=["*"],
            )
        )
        # Grafana's CloudWatch datasource health check also probes the Logs
        # API. Without this it logs an ERROR on every refresh even though no
        # dashboard panel uses CloudWatch Logs. DescribeLogGroups has no
        # resource-level perms; metadata only.
        grafana_task.task_role.add_to_policy(
            iam.PolicyStatement(
                actions=["logs:DescribeLogGroups"],
                resources=["*"],
            )
        )
        # ec2:DescribeRegions has no resource-level perms and no useful
        # condition; required by Grafana for the region selector.
        grafana_task.task_role.add_to_policy(
            iam.PolicyStatement(
                actions=["ec2:DescribeRegions"],
                resources=["*"],
            )
        )

        # SEC-19: allow Grafana task to read its admin credentials from
        # Secrets Manager (GRAFANA_USER, GRAFANA_PASSWORD in trading/api-keys).
        api_secrets.grant_read(grafana_task.task_role)

        # SEC-19b (#301): if a dedicated grafana/admin-password secret name
        # is provided, import it and grant the Grafana task read access.
        # Wired into the container env below as GF_SECURITY_ADMIN_PASSWORD.
        grafana_admin_secret: sm.ISecret | None = None
        if grafana_admin_secret_name is not None:
            grafana_admin_secret = sm.Secret.from_secret_name_v2(
                self, "GrafanaAdminPasswordImport", grafana_admin_secret_name
            )
            grafana_admin_secret.grant_read(grafana_task.task_role)

        # OBS-4: Grafana Postgres datasource also needs the DB credentials so it
        # can read OHLCV bars from TimescaleDB for candlestick panels.
        # SEC-DB-1: Grafana queries with least-privilege role.
        app_db_secret.grant_read(grafana_task.task_role)

        # SEC-16 exception for Grafana:
        # Grafana (uid 472) needs to write to /var/lib/grafana/plugins at startup.
        # ECS tmpfs host volumes mount as root:root, so the grafana user cannot
        # create its plugins dir, and the container exits with code 1.
        # Trade-off analysis: Grafana only has scoped read-only access to
        # CloudWatch metrics (6 namespaces, see SEC-IAM-1 above). It handles
        # no secrets, no orders, no trading credentials. Leaving the root
        # filesystem writable here has negligible impact on the blast radius
        # of a container compromise, while readonly_root_filesystem=True
        # blocks legitimate startup.
        # See docs/worklog/2026-04-18-grafana-readonly-exception.md.
        grafana_container = grafana_task.add_container(
            "grafana",
            image=ecs.ContainerImage.from_ecr_repository(self.grafana_repo, tag="latest"),
            readonly_root_filesystem=False,
            logging=ecs.LogDrivers.aws_logs(
                stream_prefix="grafana",
                # COST-4D (issue #155): Grafana logs are pure metric-viz
                # rendering events; no trade data flows through them. Drop
                # from 90d (COMP-304 default) to 30d. Streamlit dashboard
                # logs (line ~157) keep COMP-304 90d because they capture
                # user UI events that touch trade orchestration.
                log_retention=logs.RetentionDays.ONE_MONTH,
            ),
            environment={
                # When grafana_domain is set, Grafana serves at root of its host;
                # otherwise fall back to legacy /grafana/ subpath on the shared host.
                "GF_SERVER_ROOT_URL": (
                    f"https://{grafana_domain}/"
                    if (certificate_arn and grafana_domain)
                    else "http://localhost:3000/grafana/"
                ),
                "GF_SERVER_SERVE_FROM_SUB_PATH": (
                    "false" if (certificate_arn and grafana_domain) else "true"
                ),
                # SEC-05: Always disable anonymous access — dashboards expose
                # positions, P&L, equity, and strategy data.
                "GF_AUTH_ANONYMOUS_ENABLED": "false",
                "GF_AUTH_ANONYMOUS_ORG_ROLE": "Viewer",
            },
            # SEC-19: Grafana admin credentials sourced from Secrets Manager
            # (trading/api-keys -> GRAFANA_USER, GRAFANA_PASSWORD).
            # SEC-19b (#301): GF_SECURITY_ADMIN_PASSWORD now comes from the
            # dedicated grafana/admin-password secret when provided; this lets
            # us rotate it independently from Alpaca/Telegram/Discord keys.
            secrets={
                "GF_SECURITY_ADMIN_USER": ecs.Secret.from_secrets_manager(
                    api_secrets, "GRAFANA_USER"
                ),
                "GF_SECURITY_ADMIN_PASSWORD": (
                    ecs.Secret.from_secrets_manager(grafana_admin_secret)
                    if grafana_admin_secret is not None
                    else ecs.Secret.from_secrets_manager(api_secrets, "GRAFANA_PASSWORD")
                ),
                # OBS-4: Postgres datasource credentials, consumed by
                # provisioning/datasources/postgres.yml via $__env{...}.
                # SEC-DB-1: Grafana uses least-privilege `trading_app`.
                # `db_secret` only carries username/password; host/port/dbname
                # come from the master secret which was wired by RDS.
                "TS_DB_HOST": ecs.Secret.from_secrets_manager(db_secret, "host"),
                "TS_DB_PORT": ecs.Secret.from_secrets_manager(db_secret, "port"),
                "TS_DB_NAME": ecs.Secret.from_secrets_manager(db_secret, "dbname"),
                "TS_DB_USER": ecs.Secret.from_secrets_manager(app_db_secret, "username"),
                "TS_DB_PASSWORD": ecs.Secret.from_secrets_manager(app_db_secret, "password"),
            },
            health_check=ecs.HealthCheck(
                command=[
                    "CMD-SHELL",
                    (
                        "curl -f http://localhost:3000/api/health || exit 1"
                        if (certificate_arn and grafana_domain)
                        else "curl -f http://localhost:3000/grafana/api/health || exit 1"
                    ),
                ],
                interval=Duration.seconds(30),
                timeout=Duration.seconds(10),
                retries=3,
                start_period=Duration.seconds(30),
            ),
        )
        grafana_container.add_port_mappings(ecs.PortMapping(container_port=3000))

        grafana_service = ecs.FargateService(
            self,
            "GrafanaService",
            service_name=resource_name("trading-grafana", env_name),
            cluster=cluster,
            task_definition=grafana_task,
            desired_count=1,
            security_groups=[ecs_sg],
            assign_public_ip=True,
            vpc_subnets=ec2.SubnetSelection(subnet_type=ec2.SubnetType.PUBLIC),
            # COST-6 (#88) + #217: grafana on FARGATE_SPOT with on-demand base=1.
            # See StreamlitService rationale.
            capacity_provider_strategies=[
                ecs.CapacityProviderStrategy(capacity_provider="FARGATE", base=1, weight=0),
                ecs.CapacityProviderStrategy(capacity_provider="FARGATE_SPOT", weight=1),
            ],
        )

        # === ALB Routing ===
        # Host-based when grafana_domain is provided (SEC-SG-2 follow-up):
        #   Host: grafana_domain   -> Grafana TG (root path)
        #   default                -> Streamlit TG
        # Otherwise legacy path-based: /grafana/* -> Grafana, default -> Streamlit.
        if certificate_arn and grafana_domain:
            graf_hosts = [grafana_domain]
            if aws_grafana_domain and aws_certificate_arn:
                graf_hosts.append(aws_grafana_domain)
            grafana_conditions = [elbv2.ListenerCondition.host_headers(graf_hosts)]
            grafana_hc_path = "/api/health"
        else:
            grafana_conditions = [elbv2.ListenerCondition.path_patterns(["/grafana", "/grafana/*"])]
            grafana_hc_path = "/grafana/api/health"

        # Grafana target group
        self.grafana_target_group = listener.add_targets(
            "GrafanaTarget",
            port=3000,
            protocol=elbv2.ApplicationProtocol.HTTP,
            targets=[grafana_service],
            priority=10,
            conditions=grafana_conditions,
            health_check=elbv2.HealthCheck(
                path=grafana_hc_path,
                healthy_http_codes="200",
                interval=Duration.seconds(30),
                timeout=Duration.seconds(10),
            ),
        )

        # === MON-1: Grafana brute-force / abuse detection (SEC-17 mitigation) ===
        # Alarm on sustained 4xx rate from Grafana TG. Grafana issues 401 on
        # bad logins, so a high 4xx count is a strong brute-force signal.
        # Threshold: > 50 4xx responses in 5 min.
        if alarm_topic_arn is not None:
            alarm_topic = sns.Topic.from_topic_arn(self, "AlarmTopicImported", alarm_topic_arn)
            grafana_4xx_alarm = cw.Alarm(
                self,
                "Grafana4xxAlarm",
                alarm_name="trading-grafana-4xx-bruteforce",
                metric=cw.Metric(
                    namespace="AWS/ApplicationELB",
                    metric_name="HTTPCode_Target_4XX_Count",
                    dimensions_map={
                        "LoadBalancer": self.alb.load_balancer_full_name,
                        "TargetGroup": self.grafana_target_group.target_group_full_name,
                    },
                    period=Duration.minutes(5),
                    statistic="Sum",
                ),
                threshold=50,
                evaluation_periods=1,
                comparison_operator=cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
                alarm_description=(
                    "Grafana TG returned >50 4xx in 5 min — possible brute-force "
                    "attempt (Grafana returns 401 on bad logins). See SEC-17 worklog."
                ),
                treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
            )
            grafana_4xx_alarm.add_alarm_action(cw_actions.SnsAction(alarm_topic))

        # Streamlit as default (catch-all). SEC-SG-1: ALB targets the
        # nginx basic-auth proxy on :8080, not Streamlit's :8501 directly.
        _ = streamlit_domain
        self.streamlit_target_group = listener.add_targets(
            "StreamlitTarget",
            port=8080,
            protocol=elbv2.ApplicationProtocol.HTTP,
            targets=[
                streamlit_service.load_balancer_target(
                    container_name="dashboard-proxy",
                    container_port=8080,
                )
            ],
            health_check=elbv2.HealthCheck(
                path="/healthz",
                healthy_http_codes="200",
                interval=Duration.seconds(30),
                timeout=Duration.seconds(10),
            ),
        )

        # === Outputs ===
        from aws_cdk import CfnOutput

        protocol = "https" if certificate_arn else "http"
        CfnOutput(
            self,
            "DashboardUrl",
            value=f"{protocol}://{self.alb.load_balancer_dns_name}",
            description="Streamlit Trading Dashboard",
        )
        CfnOutput(
            self,
            "GrafanaUrl",
            value=f"{protocol}://{self.alb.load_balancer_dns_name}/grafana/",
            description="Grafana Infrastructure Monitoring",
        )
        CfnOutput(
            self,
            "StreamlitEcrUri",
            value=self.streamlit_repo.repository_uri,
        )
        CfnOutput(
            self,
            "GrafanaEcrUri",
            value=self.grafana_repo.repository_uri,
        )
        # ===================================================================
        # DOC-SITE-1 (#43): docs.miz0.com — MkDocs static site behind nginx
        # with basic-auth. Host-based listener rule on the existing dashboard
        # ALB. Image is built from docs-site/Dockerfile and pushed to a
        # CDK-managed asset ECR repo on every `cdk deploy`.
        # ===================================================================
        if certificate_arn and docs_domain and docs_certificate_arn:
            # Basic-auth credential (user:plaintext-password). The container
            # bcrypt-hashes the password into /etc/nginx/.htpasswd at startup.
            # NOTE: value is rendered into the CFN template; treat as a
            # low-sensitivity shared password for an internal docs site.
            # Rotate by updating the secret's value out-of-band; the running
            # task will pick it up on next restart.
            docs_auth_secret = sm.Secret(
                self,
                "DocsBasicAuthSecret",
                secret_name=resource_name("docs/basic-auth", env_name),
                description="Basic-auth credential for docs.miz0.com (DOC-SITE-1, #43)",
                secret_string_value=SecretValue.unsafe_plain_text("mizo:R55rZtmATJFCATZLU2ty0GMh"),
            )

            docs_image = ecs.ContainerImage.from_ecr_repository(
                ecr.Repository.from_repository_name(
                    self, "DocsRepoRef", repository_name="trading-docs"
                ),
                tag="latest",
            )

            docs_task = ecs.FargateTaskDefinition(
                self,
                "DocsTaskDef",
                family=resource_name("trading-docs", env_name),
                cpu=256,
                memory_limit_mib=512,
                # BOOT-5 (#268): Graviton (ARM64). Images must be linux/arm64.
                runtime_platform=ecs.RuntimePlatform(
                    cpu_architecture=ecs.CpuArchitecture.ARM64,
                    operating_system_family=ecs.OperatingSystemFamily.LINUX,
                ),
            )
            docs_auth_secret.grant_read(docs_task.task_role)

            docs_task.add_container(
                "docs",
                image=docs_image,
                logging=ecs.LogDrivers.aws_logs(
                    stream_prefix="docs",
                    log_retention=logs.RetentionDays.ONE_MONTH,
                ),
                environment={
                    "DOCS_AUTH_SECRET_ID": docs_auth_secret.secret_name,
                    "AWS_REGION": self.region,
                },
                health_check=ecs.HealthCheck(
                    command=[
                        "CMD-SHELL",
                        "curl -fsS http://127.0.0.1/healthz || exit 1",
                    ],
                    interval=Duration.seconds(30),
                    timeout=Duration.seconds(5),
                    retries=3,
                    start_period=Duration.seconds(20),
                ),
            ).add_port_mappings(ecs.PortMapping(container_port=80))

            docs_service = ecs.FargateService(
                self,
                "DocsService",
                service_name=resource_name("trading-docs", env_name),
                cluster=cluster,
                task_definition=docs_task,
                desired_count=1,
                security_groups=[ecs_sg],
                assign_public_ip=True,
                vpc_subnets=ec2.SubnetSelection(subnet_type=ec2.SubnetType.PUBLIC),
                # COST-6 (#88) + #217: docs on FARGATE_SPOT with on-demand base=1.
                # See StreamlitService rationale.
                capacity_provider_strategies=[
                    ecs.CapacityProviderStrategy(capacity_provider="FARGATE", base=1, weight=0),
                    ecs.CapacityProviderStrategy(capacity_provider="FARGATE_SPOT", weight=1),
                ],
            )

            self.docs_target_group = listener.add_targets(
                "DocsTarget",
                port=80,
                protocol=elbv2.ApplicationProtocol.HTTP,
                targets=[docs_service],
                priority=20,
                conditions=[
                    elbv2.ListenerCondition.host_headers(
                        [docs_domain]
                        + ([aws_docs_domain] if (aws_docs_domain and aws_certificate_arn) else [])
                    )
                ],
                health_check=elbv2.HealthCheck(
                    path="/healthz",
                    healthy_http_codes="200",
                    interval=Duration.seconds(30),
                    timeout=Duration.seconds(5),
                ),
            )

            # Attach the docs cert as an additional cert on the HTTPS listener
            # (SNI). Each cert covers exactly its own SANs; the ALB picks the
            # right one per Host header from the TLS handshake.
            elbv2.ApplicationListenerCertificate(
                self,
                "DocsListenerCertificate",
                listener=listener,
                certificates=[elbv2.ListenerCertificate.from_arn(docs_certificate_arn)],
            )

            CfnOutput(
                self,
                "DocsUrl",
                value=f"https://{docs_domain}/",
                description="MkDocs Material site (basic-auth)",
            )

        # === COST-1 (#83) PR-B: single-ALB consolidation — cutover ===
        # Attach the API cert as an additional SNI cert on the dashboard
        # ALB listener and add a host-based listener rule that forwards
        # api.miz0.com / api.aws.miz0.com to the standalone API target
        # group exposed by ComputeStack. The trading-app service is
        # registered against that TG inside ComputeStack (intra-stack — no
        # Compute↔Dashboards CFN cycle); we only consume the TG ARN here
        # via Fn::ImportValue (Dashboards→Compute, same direction as the
        # existing api_secrets / cluster / db_secret references).
        if api_certificate_arn and certificate_arn and api_certificate_arn != certificate_arn:
            elbv2.ApplicationListenerCertificate(
                self,
                "ApiListenerCertificate",
                listener=listener,
                certificates=[elbv2.ListenerCertificate.from_arn(api_certificate_arn)],
            )

        if certificate_arn and api_target_group is not None:
            api_hosts: list[str] = []
            if api_domain:
                api_hosts.append(api_domain)
            if aws_api_domain and aws_certificate_arn:
                api_hosts.append(aws_api_domain)
            if api_hosts:
                # Use the low-level CfnListenerRule (instead of
                # ApplicationListenerRule) so CDK does NOT propagate the
                # ``loadBalancerAttached`` marker dependency from the
                # FargateService back into this stack. The high-level
                # construct adds ``service.node.addDependency(rule)`` via
                # TargetGroup.loadBalancerAttached, which combined with the
                # Dashboards→Compute ref on the TG ARN produces a CFN cycle.
                # The CfnListenerRule only references the ALB listener (same
                # stack) and the TG ARN (cross-stack ImportValue), keeping
                # all deps in the Dashboards→Compute direction.
                elbv2.CfnListenerRule(
                    self,
                    "ApiTargetRule",
                    listener_arn=listener.listener_arn,
                    priority=5,
                    conditions=[
                        elbv2.CfnListenerRule.RuleConditionProperty(
                            field="host-header",
                            host_header_config=elbv2.CfnListenerRule.HostHeaderConfigProperty(
                                values=api_hosts
                            ),
                        )
                    ],
                    actions=[
                        elbv2.CfnListenerRule.ActionProperty(
                            type="forward",
                            target_group_arn=api_target_group.target_group_arn,
                        )
                    ],
                )

                # #240: ALBRequestCountPerTarget autoscale para trading-app.
                # Se construye aqu\u00ed (no en ComputeStack) porque requiere que
                # el TG est\u00e9 attached al ALB \u2014 la attachment ocurre en la
                # CfnListenerRule de arriba. Reacciona en ≤60 s (vs 3×60 s
                # de la política CPU), así que durante un burst sube tasks
                # antes de que CPU sature. Target 30 RPS/task según AC #240.
                #
                # Se usa CfnScalingPolicy + ResourceLabel construido manualmente
                # porque el constructo high-level (scale_on_request_count) chequea
                # `target_group.load_balancer_attached` que CDK no marca cuando
                # usamos CfnListenerRule low-level (necesario para evitar el
                # ciclo Dashboards↔Compute documentado arriba).
                if api_scalable_task_count is not None:
                    # Formato AWS: "app/<lb-name>/<lb-id>/targetgroup/<tg-name>/<tg-id>"
                    # load_balancer_full_name = "app/<name>/<id>"
                    # target_group_full_name  = "targetgroup/<name>/<id>"
                    resource_label = (
                        f"{self.alb.load_balancer_full_name}/"
                        f"{api_target_group.target_group_full_name}"
                    )
                    # Identificamos el scalable target por el triple
                    # (namespace, resource_id, dimension) en vez de por su
                    # ref CFN — el target vive en TradingCompute y este
                    # stack ya depende de él (dashboards.add_dependency(compute)
                    # en app.py), así que el orden de creación está garantizado.
                    appscaling.CfnScalingPolicy(
                        self,
                        "ApiRequestCountScalingPolicy",
                        policy_name="trading-app-RequestCountScaling",
                        policy_type="TargetTrackingScaling",
                        service_namespace="ecs",
                        resource_id="service/trading-cluster/trading-app",
                        scalable_dimension="ecs:service:DesiredCount",
                        target_tracking_scaling_policy_configuration=appscaling.CfnScalingPolicy.TargetTrackingScalingPolicyConfigurationProperty(
                            target_value=30.0,  # RPS per task (AC #240)
                            predefined_metric_specification=appscaling.CfnScalingPolicy.PredefinedMetricSpecificationProperty(
                                predefined_metric_type="ALBRequestCountPerTarget",
                                resource_label=resource_label,
                            ),
                            scale_in_cooldown=300,
                            scale_out_cooldown=60,
                        ),
                    )

        # === INFRA-DNS-1 Phase B (#42): co-host on aws.miz0.com ===
        # Single wildcard cert covers all aws.miz0.com subdomains. Attach as
        # an additional SNI cert on the listener (alongside any legacy certs)
        # and create R53 ARecords for trader / grafana / docs aliases.
        if dns_zone is not None and aws_certificate_arn and certificate_arn:
            elbv2.ApplicationListenerCertificate(
                self,
                "AwsMiz0ListenerCertificate",
                listener=listener,
                certificates=[elbv2.ListenerCertificate.from_arn(aws_certificate_arn)],
            )

            alias = route53.RecordTarget.from_alias(route53_targets.LoadBalancerTarget(self.alb))
            for label, host in (
                ("AwsMiz0StreamlitARecord", aws_streamlit_domain),
                ("AwsMiz0GrafanaARecord", aws_grafana_domain),
                ("AwsMiz0DocsARecord", aws_docs_domain),
                # COST-1 (#83) PR-B: api.aws.miz0.com moves from trading-alb
                # (ComputeStack, removed in this PR) to the dashboard ALB.
                # CDK generates a different logical ID than the previous
                # "AwsMiz0ApiARecord" in ComputeStack, so the ARecord is
                # deleted from TradingCompute and recreated here. Deploy
                # ordering (Compute first, then Dashboards) is enforced by
                # ``dashboards.add_dependency(compute)`` in app.py to keep
                # the DNS gap to a single CFN poll cycle.
                ("AwsMiz0ApiARecord", aws_api_domain),
            ):
                if not host:
                    continue
                route53.ARecord(
                    self,
                    label,
                    zone=dns_zone,
                    record_name=host,
                    target=alias,
                    comment=f"INFRA-DNS-1 (#42): {host} -> dashboard-alb",
                )
                CfnOutput(
                    self,
                    label + "Url",
                    value=f"https://{host}/",
                )
