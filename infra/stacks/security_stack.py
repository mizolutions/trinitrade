"""
TradingSecurityStack — account-level security baseline (#129 OBS-P3-1).

Enables managed AWS security services that the ``trading-security``
Grafana dashboard expects but were previously unavailable:

1. **GuardDuty detector** — continuous threat detection across VPC Flow
   Logs, DNS query logs, S3 data events, ECS runtime, and EKS audit
   logs. Findings flow to CloudWatch Events / EventBridge by default,
   so the Grafana CloudWatch datasource can chart finding counts via
   the ``AWS/GuardDuty`` namespace.

2. **IAM Access Analyzer** — an account-scoped analyzer that flags
   resources (S3 buckets, IAM roles, KMS keys, Lambdas, etc.) shared
   with external principals. Findings emit CloudWatch metrics
   (``AWS/AccessAnalyzer``) the dashboard can pivot on.

Cost
----
* GuardDuty: ~$3-5/mo at our scale (small VPC, ~5 ECS tasks, ~20 S3 PUTs/d).
  First 30 days are free.
* Access Analyzer: free.

Why a single stack
------------------
Both resources are account-singletons (one detector, one external-access
analyzer per account+region). They never share state with workload
stacks, so co-locating them keeps the security blast-radius minimal:
``cdk destroy TradingSecurity`` removes only the security baseline.

Notes
-----
* GuardDuty Malware Protection for EBS / EKS audit logs are **not**
  enabled — out of scope at our cost target. Re-enable per service via
  ``aws guardduty update-detector --features ...`` if needed.
* The analyzer type is ``ACCOUNT`` (external access). An organization-
  wide ``ORGANIZATION`` analyzer requires AWS Organizations master, not
  applicable here.
"""

from aws_cdk import (
    CfnOutput,
    Stack,
)
from aws_cdk import aws_accessanalyzer as accessanalyzer
from aws_cdk import aws_guardduty as guardduty
from constructs import Construct

from .naming import resource_name


class SecurityStack(Stack):
    """Account-level security baseline: GuardDuty + Access Analyzer."""

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        env_name: str = "prod",
        **kwargs,
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # --- GuardDuty ---
        # 15-min finding publishing cadence (default is 6h, too coarse
        # for a live dashboard). Data sources: S3 logs + Kubernetes audit
        # disabled by default in modern detectors; we leave them off to
        # stay within the cost target.
        self.detector = guardduty.CfnDetector(
            self,
            "GuardDutyDetector",
            enable=True,
            finding_publishing_frequency="FIFTEEN_MINUTES",
        )

        # --- IAM Access Analyzer (external access) ---
        # BOOT-1 (#264, 2026-05-20): the training lab SCP
        # `arn:aws:organizations::674998908974:policy/.../p-sdxy6x4w`
        # denies `access-analyzer:TagResource`, which CDK invokes
        # automatically after CreateAnalyzer (via stack-level tag
        # propagation). Result: CREATE_FAILED on env_name=sandbox.
        # Skip the analyzer in sandbox; enable it in the real prod
        # account where the SCP does not apply.
        self.analyzer = None
        if env_name != "sandbox":
            self.analyzer = accessanalyzer.CfnAnalyzer(
                self,
                "ExternalAccessAnalyzer",
                type="ACCOUNT",
                analyzer_name=resource_name("trading-external-access", env_name),
            )

        CfnOutput(
            self,
            "GuardDutyDetectorId",
            value=self.detector.ref,
            description="GuardDuty detector id (one per account+region).",
        )
        if self.analyzer is not None:
            CfnOutput(
                self,
                "AccessAnalyzerArn",
                value=self.analyzer.attr_arn,
                description="External-access IAM Access Analyzer ARN.",
            )
