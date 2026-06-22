"""
DatabaseStack — RDS PostgreSQL for the trading system.

Uses db.t4g.small (#244): bumped from db.t4g.micro so we have enough
`max_connections` headroom (≈ 79 → ≈ 158) to run with `desiredCount ≥ 2`
ECS tasks and still leave margin for autoscale spikes (3–4 tasks).
See worklog `docs/worklog/2026-05-19-perf-load-v2.md` §9 for the
connection math.

TimescaleDB extension will be enabled manually after deployment
via SQL: CREATE EXTENSION IF NOT EXISTS timescaledb;

Cost: ~$24/month (t4g.small on-demand, single-AZ).
"""

from aws_cdk import Duration, RemovalPolicy, Stack
from aws_cdk import aws_ec2 as ec2
from aws_cdk import aws_rds as rds
from aws_cdk import aws_secretsmanager as sm
from constructs import Construct

from .naming import resource_name


class DatabaseStack(Stack):
    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        vpc: ec2.Vpc,
        security_group: ec2.SecurityGroup,
        env_name: str = "prod",
        **kwargs,
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # === Database Credentials ===
        # Stored in Secrets Manager — never hardcoded
        self.db_secret = sm.Secret(
            self,
            "DbSecret",
            secret_name=resource_name("trading/db-credentials", env_name),
            generate_secret_string=sm.SecretStringGenerator(
                secret_string_template='{"username": "trading"}',
                generate_string_key="password",
                exclude_punctuation=True,  # Avoid URL-encoding issues
                password_length=32,
            ),
        )

        # SEC-DB-1: separate least-privilege secret for the runtime app role.
        # The migration in `f1a2b3c4d5e6_sec_db_1_create_trading_app_role.py`
        # creates the `trading_app` PG role with NOLOGIN and grants. The ECS
        # entrypoint then runs `ALTER ROLE trading_app PASSWORD '<this>'` on
        # every container start, syncing the role password to whatever this
        # secret currently holds. That makes secret rotation a no-op restart
        # of the service — no out-of-band psql session needed.
        self.app_db_secret = sm.Secret(
            self,
            "AppDbSecret",
            secret_name=resource_name("trading/db-credentials-app", env_name),
            generate_secret_string=sm.SecretStringGenerator(
                secret_string_template='{"username": "trading_app"}',
                generate_string_key="password",
                exclude_punctuation=True,
                password_length=32,
            ),
        )

        # === RDS PostgreSQL Instance ===
        self.db_instance = rds.DatabaseInstance(
            self,
            "TradingDb",
            instance_identifier=resource_name("trading-db", env_name),
            engine=rds.DatabaseInstanceEngine.postgres(
                version=rds.PostgresEngineVersion.VER_17,
            ),
            # #244: bumped from MICRO → SMALL. db.t4g.micro caps max_connections
            # at ~79 (≈76 usable), saturating with ≥3 tasks (3×30 pool + RDS
            # internals = ~99 > 76). db.t4g.small ~doubles RAM → max_connections
            # ≈ 158, giving safe room for autoscale 1–4 tasks.
            instance_type=ec2.InstanceType.of(ec2.InstanceClass.T4G, ec2.InstanceSize.SMALL),
            vpc=vpc,
            vpc_subnets=ec2.SubnetSelection(subnet_type=ec2.SubnetType.PUBLIC),
            security_groups=[security_group],
            publicly_accessible=False,  # ECS connects via VPC private IP
            database_name="trading_db",
            credentials=rds.Credentials.from_secret(self.db_secret),
            allocated_storage=20,  # GB, free tier allows up to 20
            max_allocated_storage=50,  # Auto-scale up to 50 GB
            storage_type=rds.StorageType.GP3,
            # GATE-B-1 (#288, reopens #198): Multi-AZ pre-LIVE. Bumps SLO-6
            # target to 99.9% and removes single-AZ as a documented risk for
            # Stage 2 (LIVE-tiny). AWS provisions standby ~10-20 min, no app
            # downtime.
            #
            # COST-TIER2 (2026-06-04): reverted to single-AZ while capital is
            # tiny ($100). Multi-AZ doubles the instance cost (~+$14/mo for a
            # standby that, given the system runs nights/weekends OFF via the
            # cost-auto-stop scheduler and trades sub-$1k size, is not yet
            # justified). Backups (7d retention) + SNAPSHOT-on-delete remain,
            # so the RTO/RPO floor is preserved; only automatic AZ failover is
            # dropped.
            # >>> RE-ENABLE (multi_az=True) WHEN: capital scales past a few $k,
            #     OR an org-wide SLO requires 99.9% DB availability, OR LIVE
            #     volume makes a single-AZ outage materially costly. Flipping
            #     this back is an online change (AWS adds the standby with no
            #     downtime). Tracked in RAID D-10 + docs/SLO.md SLO-6.
            multi_az=False,
            deletion_protection=True,
            removal_policy=RemovalPolicy.SNAPSHOT,  # Take snapshot on delete
            # OPS-2 (#292): 1d → 7d pre-LIVE. With LIVE money, a 1-day recovery
            # window is too narrow for human-error scenarios (bad migration,
            # accidental drop). 7d aligns with standard RDS practice; storage
            # cost is negligible at this DB size (~20 GB).
            backup_retention=Duration.days(7),
            preferred_backup_window="03:00-04:00",  # UTC — off-market hours
            preferred_maintenance_window="sun:04:00-sun:05:00",
            auto_minor_version_upgrade=True,
        )
