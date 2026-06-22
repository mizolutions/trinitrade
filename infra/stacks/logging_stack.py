"""TradingLoggingStack — audit logging baseline (#129 OBS-P3-1).

Foundational logging that the trading-security Grafana dashboard and any
future incident response need but which were missing from the account:

1. **S3 bucket** ``trading-audit-logs-{account}``
   * Versioning + SSE-S3 + BPA on
   * Lifecycle: STANDARD_IA at 30d, expire at 365d
   * Bucket policy grants CloudTrail, Config, and VPC Flow Logs the
     minimum needed to write under their respective prefixes

2. **CloudTrail** ``trading-audit``
   * Multi-region, management events only (read + write)
   * S3 prefix ``cloudtrail/``
   * Log file validation enabled (digest files for tamper detection)
   * **No data events** to keep cost bounded; revisit per #129 if
     forensic visibility on S3/Lambda becomes needed

3. **AWS Config** recorder + delivery channel
   * ``allSupported=true`` + ``includeGlobalResourceTypes=true``
   * Delivery to S3 prefix ``config/`` every 6h
   * IAM role uses managed policy ``AWS_ConfigRole``

4. **VPC Flow Logs** for the workload VPC (``trading-vpc``)
   * ALL traffic (accept + reject), aggregation interval 1 min
   * S3 prefix ``vpc-flow-logs/`` with hive-compatible partitioning
   * Default VPC is intentionally NOT covered (we don't use it)

Cost
----
* CloudTrail management events: free (one trail per account)
* Config: ~$0.003/configuration item; small footprint <$5/mo
* Flow Logs to S3: $0.50/GB; trading VPC is small (<1GB/mo)
* S3 storage: cents/mo with the IA + expiry lifecycle

Total expected: ~$5-10/mo.
"""

from __future__ import annotations

from aws_cdk import (
    CfnOutput,
    Duration,
    RemovalPolicy,
    Stack,
)
from aws_cdk import aws_cloudtrail as cloudtrail
from aws_cdk import aws_config as config
from aws_cdk import aws_ec2 as ec2
from aws_cdk import aws_iam as iam
from aws_cdk import aws_s3 as s3
from constructs import Construct

from .naming import resource_name

TRAIL_NAME = "trading-audit"
CONFIG_RECORDER_NAME = "trading-config-recorder"
CONFIG_DELIVERY_CHANNEL_NAME = "trading-config-delivery"


class LoggingStack(Stack):
    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        vpc: ec2.IVpc,
        env_name: str = "prod",
        **kwargs,
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)
        # `vpc` is the trading workload VPC owned by NetworkStack.
        # Previously this was a hardcoded ID + ec2.Vpc.from_lookup, which
        # made the stack non-portable across accounts (the prod VPC ID was
        # baked into the source). Threading the VPC explicitly keeps the
        # cross-stack dependency declarative and account-agnostic.

        # === S3 bucket for all audit logs ===
        bucket = s3.Bucket(
            self,
            "AuditLogBucket",
            bucket_name=f"trading-audit-logs-{self.account}",
            encryption=s3.BucketEncryption.S3_MANAGED,
            versioned=True,
            enforce_ssl=True,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            object_ownership=s3.ObjectOwnership.BUCKET_OWNER_ENFORCED,
            removal_policy=RemovalPolicy.RETAIN,
            lifecycle_rules=[
                s3.LifecycleRule(
                    id="audit-tiering",
                    enabled=True,
                    transitions=[
                        s3.Transition(
                            storage_class=s3.StorageClass.INFREQUENT_ACCESS,
                            transition_after=Duration.days(30),
                        )
                    ],
                    expiration=Duration.days(365),
                    noncurrent_version_expiration=Duration.days(90),
                )
            ],
        )

        # === CloudTrail ===
        # CDK's ``Trail`` construct wires the bucket policy automatically.
        trail = cloudtrail.Trail(
            self,
            "AuditTrail",
            trail_name=resource_name(TRAIL_NAME, env_name),
            bucket=bucket,
            s3_key_prefix="cloudtrail",
            is_multi_region_trail=True,
            include_global_service_events=True,
            enable_file_validation=True,
            management_events=cloudtrail.ReadWriteType.ALL,
        )

        # === AWS Config ===
        # IAM role for Config to discover + record + write to S3.
        config_role = iam.Role(
            self,
            "ConfigRole",
            assumed_by=iam.ServicePrincipal("config.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name("service-role/AWS_ConfigRole"),
            ],
        )
        # Config needs explicit S3 write under its prefix.
        bucket.add_to_resource_policy(
            iam.PolicyStatement(
                sid="AWSConfigBucketPermissionsCheck",
                effect=iam.Effect.ALLOW,
                principals=[iam.ServicePrincipal("config.amazonaws.com")],
                actions=["s3:GetBucketAcl", "s3:ListBucket"],
                resources=[bucket.bucket_arn],
            )
        )
        bucket.add_to_resource_policy(
            iam.PolicyStatement(
                sid="AWSConfigBucketDelivery",
                effect=iam.Effect.ALLOW,
                principals=[iam.ServicePrincipal("config.amazonaws.com")],
                actions=["s3:PutObject"],
                resources=[f"{bucket.bucket_arn}/config/AWSLogs/{self.account}/Config/*"],
                conditions={"StringEquals": {"s3:x-amz-acl": "bucket-owner-full-control"}},
            )
        )

        recorder = config.CfnConfigurationRecorder(
            self,
            "ConfigRecorder",
            name=resource_name(CONFIG_RECORDER_NAME, env_name),
            role_arn=config_role.role_arn,
            # COST-1B (#141): narrow recording scope. allSupported recorded
            # 273 ConfigItems in 30d at $0.003 each (~$1.76/mo projected).
            # Limit to the resource types where unauthorized config drift
            # actually matters for our threat model.
            #
            # COST-TIER1 (2026-06-04): dropped AWS::EC2::NetworkInterface. The
            # cost-auto-stop scheduler (scheduler_stack) recycles Fargate ENIs
            # twice every weekday (stop 22:00 ET / start 03:30 ET) plus weekend
            # teardown. Each task's ENI create→attach→associate→delete cycle
            # emits several ConfigItems, which ballooned May to 4092 items
            # ($12.28) vs the ~273 baseline. ENI drift detection is low-value
            # under constant churn (an attacker-attached ENI is invisible in
            # the noise), so the tracking is net-negative here. Re-add if the
            # auto-stop cadence ever stops (always-on tasks) and ENIs become
            # stable again.
            recording_group=config.CfnConfigurationRecorder.RecordingGroupProperty(
                all_supported=False,
                include_global_resource_types=False,
                resource_types=[
                    "AWS::EC2::Instance",
                    "AWS::EC2::SecurityGroup",
                    "AWS::EC2::VPC",
                    "AWS::RDS::DBInstance",
                    "AWS::RDS::DBSecurityGroup",
                    "AWS::IAM::Role",
                    "AWS::IAM::Policy",
                    "AWS::IAM::User",
                    "AWS::Lambda::Function",
                    "AWS::ECS::Service",
                    "AWS::ECS::TaskDefinition",
                    "AWS::S3::Bucket",
                    "AWS::SecretsManager::Secret",
                    "AWS::ElasticLoadBalancingV2::LoadBalancer",
                    "AWS::ElasticLoadBalancingV2::TargetGroup",
                ],
            ),
        )

        delivery = config.CfnDeliveryChannel(
            self,
            "ConfigDeliveryChannel",
            name=resource_name(CONFIG_DELIVERY_CHANNEL_NAME, env_name),
            s3_bucket_name=bucket.bucket_name,
            s3_key_prefix="config",
            config_snapshot_delivery_properties=(
                config.CfnDeliveryChannel.ConfigSnapshotDeliveryPropertiesProperty(
                    delivery_frequency="Six_Hours",
                )
            ),
        )
        # AWS Config has a chicken-and-egg between Recorder and
        # DeliveryChannel: each refers to the other's existence.
        # CFN normally handles this by creating both in parallel — do
        # NOT add an explicit dependency or one side will hang waiting
        # for the other.
        _ = (recorder, delivery)

        # === VPC Flow Logs (trading-vpc only) ===
        ec2.FlowLog(
            self,
            "TradingVpcFlowLogs",
            resource_type=ec2.FlowLogResourceType.from_vpc(vpc),
            destination=ec2.FlowLogDestination.to_s3(bucket, "vpc-flow-logs"),
            traffic_type=ec2.FlowLogTrafficType.ALL,
            max_aggregation_interval=ec2.FlowLogMaxAggregationInterval.ONE_MINUTE,
        )

        # === Outputs ===
        CfnOutput(self, "AuditBucketName", value=bucket.bucket_name)
        CfnOutput(self, "AuditTrailArn", value=trail.trail_arn)
        CfnOutput(self, "ConfigRecorderName", value=recorder.name or CONFIG_RECORDER_NAME)

        self.bucket = bucket
        self.trail = trail
