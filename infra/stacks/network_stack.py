"""
NetworkStack — VPC and networking for the trading system.

Architecture:
- 1 VPC with 2 AZs (high availability)
- Public subnets only (no NAT Gateway = saves ~$32/month)
- Security groups for ALB, ECS, RDS, and Redis

Cost: $0 (VPC and subnets are free)
"""

from aws_cdk import Stack
from aws_cdk import aws_ec2 as ec2
from constructs import Construct

from .naming import resource_name


class NetworkStack(Stack):
    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        allowed_cidrs: list[str] | None = None,
        env_name: str = "prod",
        **kwargs,
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # === VPC ===
        # Public subnets only — ECS tasks get public IPs to pull images
        # and connect to external APIs (Alpaca, Telegram, etc.)
        # This avoids NAT Gateway cost ($32/month per AZ)
        self.vpc = ec2.Vpc(
            self,
            "TradingVpc",
            vpc_name=resource_name("trading-vpc", env_name),
            max_azs=2,
            nat_gateways=0,  # No NAT = $0
            subnet_configuration=[
                ec2.SubnetConfiguration(
                    name="Public",
                    subnet_type=ec2.SubnetType.PUBLIC,
                    cidr_mask=24,
                ),
            ],
        )

        # === Security Groups ===

        # ALB — accepts traffic from the internet on port 80/443
        # SEC-17: When allowed_cidrs is provided, restrict ALB access to those
        # IPs only. For a personal trading system, there's no reason to expose
        # the API to the entire internet.
        # SEC-SG-3: ALB does not initiate outbound to the internet.
        # Egress is restricted to the ECS SG on the app ports (8000 FastAPI).
        self.alb_sg = ec2.SecurityGroup(
            self,
            "AlbSg",
            vpc=self.vpc,
            security_group_name=resource_name("trading-alb-sg", env_name),
            description="ALB - accepts HTTP/HTTPS from internet",
            allow_all_outbound=False,
        )
        if allowed_cidrs:
            for cidr in allowed_cidrs:
                self.alb_sg.add_ingress_rule(
                    ec2.Peer.ipv4(cidr), ec2.Port.tcp(80), f"HTTP from {cidr}"
                )
                self.alb_sg.add_ingress_rule(
                    ec2.Peer.ipv4(cidr), ec2.Port.tcp(443), f"HTTPS from {cidr}"
                )
        else:
            self.alb_sg.add_ingress_rule(ec2.Peer.any_ipv4(), ec2.Port.tcp(80), "HTTP")
            self.alb_sg.add_ingress_rule(ec2.Peer.any_ipv4(), ec2.Port.tcp(443), "HTTPS")

        # Dashboard ALB SG — separate from FastAPI ALB so SEC-17 can lock it
        # down independently (Grafana should be private; FastAPI must stay
        # public for webhooks / health checks). See INFRA-SEC-17a worklog.
        self.dashboard_alb_sg = ec2.SecurityGroup(
            self,
            "DashboardAlbSg",
            vpc=self.vpc,
            security_group_name=resource_name("trading-dashboard-alb-sg", env_name),
            description=(
                # NOTE: keep this string identical to the originally
                # deployed value. CFN treats GroupDescription as
                # immutable, so editing it forces a SG REPLACE which
                # cascades to all dependent ingress rules + ALB.
                "Dashboard ALB (Grafana + Streamlit) - HTTP/HTTPS "
                "from internet (lockable via SEC-17)"
            ),
            # SEC-SG-3: dashboard ALB only forwards to ECS on 8501/3000.
            allow_all_outbound=False,
        )
        # SEC-SG-1: ingress is mutually exclusive — either restricted CIDRs
        # OR public, never both. Previously this stack ALWAYS opened 0.0.0.0/0
        # and dashboard_stack tried to add restricted rules on top, which is
        # a no-op security-wise (most permissive rule wins).
        if allowed_cidrs:
            for cidr in allowed_cidrs:
                self.dashboard_alb_sg.add_ingress_rule(
                    ec2.Peer.ipv4(cidr), ec2.Port.tcp(80), f"HTTP from {cidr}"
                )
                self.dashboard_alb_sg.add_ingress_rule(
                    ec2.Peer.ipv4(cidr), ec2.Port.tcp(443), f"HTTPS from {cidr}"
                )
        else:
            self.dashboard_alb_sg.add_ingress_rule(ec2.Peer.any_ipv4(), ec2.Port.tcp(80), "HTTP")
            self.dashboard_alb_sg.add_ingress_rule(ec2.Peer.any_ipv4(), ec2.Port.tcp(443), "HTTPS")

        # ECS — only accepts traffic from the ALB
        # SEC-SG-3: egress stays open (allow_all_outbound default True). The
        # VPC has no NAT (public subnets only, tasks have public IPs), so
        # tasks reach Alpaca / CCXT / Telegram / AWS APIs (CloudWatch, Secrets
        # Manager, ECR, S3) directly through their public endpoints. VPC
        # interface endpoints would tighten egress but cost ~$7/mo per AZ
        # per service (~$56/mo for the 4 AWS services we hit, on a 2-AZ
        # deployment) and provide no NAT savings here. See worklog
        # docs/worklog/2026-05-07-sec-sg-3-egress-scoping.md.
        self.ecs_sg = ec2.SecurityGroup(
            self,
            "EcsSg",
            vpc=self.vpc,
            security_group_name=resource_name("trading-ecs-sg", env_name),
            description="ECS tasks - accepts traffic from ALB only",
        )
        self.ecs_sg.add_ingress_rule(self.alb_sg, ec2.Port.tcp(8000), "From FastAPI ALB - API")
        self.ecs_sg.add_ingress_rule(
            self.dashboard_alb_sg, ec2.Port.tcp(8501), "From Dashboard ALB - Streamlit"
        )
        self.ecs_sg.add_ingress_rule(
            self.dashboard_alb_sg, ec2.Port.tcp(3000), "From Dashboard ALB - Grafana"
        )
        # COST-1 (#83): dashboard ALB also fronts the FastAPI service so we
        # can retire the dedicated trading-alb. Pair with the egress rule
        # below (SEC-SG-3 trap — see TRAP comment further down).
        self.ecs_sg.add_ingress_rule(
            self.dashboard_alb_sg, ec2.Port.tcp(8000), "From Dashboard ALB - FastAPI (COST-1)"
        )

        # SEC-SG-3: explicit egress for ALB SGs (allow_all_outbound=False above).
        # ALBs only forward to ECS targets on the app ports.
        #
        # ⚠️ TRAP (#75): adding a NEW service behind any ALB requires TWO rules:
        #   1) `self.ecs_sg.add_ingress_rule(<alb_sg>, ec2.Port.tcp(X), ...)`
        #   2) `<alb_sg>.add_egress_rule(self.ecs_sg, ec2.Port.tcp(X), ...)`
        # Forgetting (2) causes silent ALB Target.Timeout health-check failures
        # (the SYN never leaves the ALB, container logs look normal).
        # Always add the pair adjacent in source. See:
        #   docs/runbook/security-groups.md
        #   /memories/alb-sg-egress-trap.md
        self.alb_sg.add_egress_rule(self.ecs_sg, ec2.Port.tcp(8000), "To ECS - FastAPI")
        self.dashboard_alb_sg.add_egress_rule(self.ecs_sg, ec2.Port.tcp(8501), "To ECS - Streamlit")
        self.dashboard_alb_sg.add_egress_rule(self.ecs_sg, ec2.Port.tcp(3000), "To ECS - Grafana")
        # COST-1 (#83): paired with the ECS ingress rule above so the
        # dashboard ALB can health-check + forward to FastAPI on port 8000.
        self.dashboard_alb_sg.add_egress_rule(
            self.ecs_sg, ec2.Port.tcp(8000), "To ECS - FastAPI (COST-1)"
        )

        # RDS — only accepts connections from ECS tasks
        # SEC-SG-3: RDS never initiates outbound connections; deny all.
        self.rds_sg = ec2.SecurityGroup(
            self,
            "RdsSg",
            vpc=self.vpc,
            security_group_name=resource_name("trading-rds-sg", env_name),
            description="RDS PostgreSQL - accepts from ECS only",
            allow_all_outbound=False,
        )
        self.rds_sg.add_ingress_rule(self.ecs_sg, ec2.Port.tcp(5432), "From ECS")

        # Redis — only accepts connections from ECS tasks
        # SEC-SG-3: Redis never initiates outbound connections; deny all.
        self.redis_sg = ec2.SecurityGroup(
            self,
            "RedisSg",
            vpc=self.vpc,
            security_group_name=resource_name("trading-redis-sg", env_name),
            description="Redis - accepts from ECS only",
            allow_all_outbound=False,
        )
        self.redis_sg.add_ingress_rule(self.ecs_sg, ec2.Port.tcp(6379), "From ECS")
