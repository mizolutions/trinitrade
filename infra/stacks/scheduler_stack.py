"""SchedulerStack — Off-hours auto-stop for the trading workload (COST-2, #84).

Twice a business day, EventBridge Scheduler invokes a Lambda that scales the
four ECS services (trading-app, trading-dashboard, trading-grafana,
trading-docs) and stops/starts the RDS instance ``trading-db``.

Cron is expressed in ``America/New_York`` so EventBridge Scheduler handles
DST transitions for us:

    stop  : cron(0 22 ? * MON-FRI *) America/New_York
    start : cron(30 3 ? * MON-FRI *) America/New_York

Two layers of safety bypass any mutation:

- **Global SSM kill-switch** ``/trading/auto-stop/enabled`` (defaults to
  ``"true"``). Flipping to anything else short-circuits the Lambda before
  it touches AWS.
- **Per-service ECS tag** ``desired_count_override=1`` skips that one
  service for the run (other services + RDS still toggle).

A CloudWatch alarm fires on Lambda errors and routes to the existing
``trading-alarms`` SNS topic.

Expected savings: ~$10–15/mo (Fargate + RDS + ENI public IPv4).
"""

from __future__ import annotations

from pathlib import Path

from aws_cdk import Duration, Stack
from aws_cdk import aws_cloudwatch as cw
from aws_cdk import aws_cloudwatch_actions as cw_actions
from aws_cdk import aws_events as events
from aws_cdk import aws_events_targets as events_targets
from aws_cdk import aws_iam as iam
from aws_cdk import aws_lambda as lambda_
from aws_cdk import aws_logs as logs
from aws_cdk import aws_scheduler as scheduler
from aws_cdk import aws_sns as sns
from aws_cdk import aws_ssm as ssm
from constructs import Construct

from .naming import resource_name

CLUSTER_NAME = "trading-cluster"
RDS_INSTANCE_ID = "trading-db"
SERVICES = [
    "trading-app",
    "trading-dashboard",
    "trading-grafana",
    "trading-docs",
]
KILL_SWITCH_PARAM_NAME = "/trading/auto-stop/enabled"
LAMBDA_NAME = "trading-auto-scheduler"
METRIC_NAMESPACE = "TradingScheduler"

# Absolute path to `infra/assets/` so `lambda_.Code.from_asset(...)`
# resolves regardless of CWD (`cdk synth` runs from `infra/`, unit
# tests run from repo root).
_ASSETS_DIR = Path(__file__).resolve().parent.parent / "assets"

# #214 — workload window heartbeat (separate lambda from the COST-2
# scheduler so a regression in one cannot silence the other).
HEARTBEAT_LAMBDA_NAME = "trading-workload-window-heartbeat"
HEARTBEAT_METRIC_NAMESPACE = "Trading/Schedule"
HEARTBEAT_METRIC_NAME = "WorkloadExpectedUp"
WORKLOAD_OFF_HOURS_ALARM_NAME = "trading-workload-off-hours"

# Cron in America/New_York; EventBridge Scheduler honors DST.
CRON_STOP = "cron(0 22 ? * MON-FRI *)"
CRON_START = "cron(30 3 ? * MON-FRI *)"


class SchedulerStack(Stack):
    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        alarm_topic_arn: str,
        env_name: str = "prod",
        **kwargs,
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # #529: env-scoped physical names. prod -> base (byte-identical);
        # staging/other -> ``{base}-{env}``. The Lambda operates on the ECS
        # cluster / services / RDS instance that ComputeStack (#596) and
        # DatabaseStack (#595) create under the same env, so these references
        # must carry the same suffix to target the right resources. Metric
        # namespaces are NOT suffixed: staging is a separate AWS account, so
        # CloudWatch metric streams are already isolated per-account.
        cluster_name = resource_name(CLUSTER_NAME, env_name)
        rds_instance_id = resource_name(RDS_INSTANCE_ID, env_name)
        services = [resource_name(s, env_name) for s in SERVICES]
        kill_switch_param = resource_name(KILL_SWITCH_PARAM_NAME, env_name)
        lambda_name = resource_name(LAMBDA_NAME, env_name)
        heartbeat_lambda_name = resource_name(HEARTBEAT_LAMBDA_NAME, env_name)
        # Exposed so app.py can pass the SAME name to MonitoringStack's
        # ``workload_off_hours_alarm_name`` gate (the #536 Monitoring slice
        # left this cross-stack input out of scope, pending this slice).
        self.workload_off_hours_alarm_name = resource_name(WORKLOAD_OFF_HOURS_ALARM_NAME, env_name)

        # === Global kill-switch ===
        # Default "true"; oncall can flip in console without redeploy.
        kill_switch = ssm.StringParameter(
            self,
            "AutoStopKillSwitch",
            parameter_name=kill_switch_param,
            string_value="true",
            description=(
                "COST-2 (#84) global kill-switch. Set to anything other than "
                "'true' to disable the auto-stop scheduler entirely. "
                "Per-service overrides use the ECS service tag "
                "desired_count_override=1."
            ),
            tier=ssm.ParameterTier.STANDARD,
        )

        # === Lambda ===
        log_group = logs.LogGroup(
            self,
            "SchedulerLogGroup",
            log_group_name=f"/aws/lambda/{lambda_name}",
            retention=logs.RetentionDays.ONE_MONTH,
        )

        fn = lambda_.Function(
            self,
            "SchedulerFn",
            function_name=lambda_name,
            runtime=lambda_.Runtime.PYTHON_3_12,
            handler="handler.handler",
            code=lambda_.Code.from_asset(str(_ASSETS_DIR / "scheduler")),
            # #478: on `action=start` we wait up to 10 min for RDS to reach
            # `available` before scaling ECS. Give ourselves a 15-min Lambda
            # ceiling (Fargate Lambda max) for headroom.
            timeout=Duration.minutes(15),
            memory_size=256,
            log_group=log_group,
            environment={
                "CLUSTER_NAME": cluster_name,
                "RDS_INSTANCE_ID": rds_instance_id,
                "KILL_SWITCH_PARAM": kill_switch_param,
                "SERVICE_NAMES": ",".join(services),
                "METRIC_NAMESPACE": METRIC_NAMESPACE,
                "ACCOUNT_ID": self.account,
            },
        )
        kill_switch.grant_read(fn)

        # ECS: scoped to the 4 service ARNs only.
        service_arns = [
            f"arn:aws:ecs:{self.region}:{self.account}:service/{cluster_name}/{svc}"
            for svc in services
        ]
        fn.add_to_role_policy(
            iam.PolicyStatement(
                actions=["ecs:UpdateService", "ecs:DescribeServices", "ecs:ListTagsForResource"],
                resources=service_arns,
            )
        )
        # RDS: scoped to the single instance.
        rds_arn = f"arn:aws:rds:{self.region}:{self.account}:db:{rds_instance_id}"
        fn.add_to_role_policy(
            iam.PolicyStatement(
                actions=[
                    "rds:StopDBInstance",
                    "rds:StartDBInstance",
                    "rds:DescribeDBInstances",
                ],
                resources=[rds_arn],
            )
        )
        # CloudWatch metrics: PutMetricData does not support resource ARNs;
        # restrict via the metric namespace condition.
        fn.add_to_role_policy(
            iam.PolicyStatement(
                actions=["cloudwatch:PutMetricData"],
                resources=["*"],
                conditions={"StringEquals": {"cloudwatch:namespace": METRIC_NAMESPACE}},
            )
        )

        # === EventBridge Scheduler ===
        # Dedicated IAM role for the scheduler to invoke the Lambda.
        scheduler_role = iam.Role(
            self,
            "SchedulerRole",
            assumed_by=iam.ServicePrincipal("scheduler.amazonaws.com"),
            inline_policies={
                "InvokeLambda": iam.PolicyDocument(
                    statements=[
                        iam.PolicyStatement(
                            actions=["lambda:InvokeFunction"],
                            resources=[fn.function_arn],
                        )
                    ]
                )
            },
        )

        # Shared group so both schedules are listable as one unit.
        group = scheduler.CfnScheduleGroup(
            self,
            "SchedulerGroup",
            name=resource_name("trading-scheduler", env_name),
        )

        def _make_schedule(
            *,
            cid: str,
            name: str,
            expr: str,
            action: str,
            description: str,
        ) -> scheduler.CfnSchedule:
            return scheduler.CfnSchedule(
                self,
                cid,
                name=name,
                group_name=group.name,
                description=description,
                schedule_expression=expr,
                schedule_expression_timezone="America/New_York",
                state="ENABLED",
                flexible_time_window=scheduler.CfnSchedule.FlexibleTimeWindowProperty(mode="OFF"),
                target=scheduler.CfnSchedule.TargetProperty(
                    arn=fn.function_arn,
                    role_arn=scheduler_role.role_arn,
                    input=f'{{"action":"{action}"}}',
                    retry_policy=scheduler.CfnSchedule.RetryPolicyProperty(
                        maximum_event_age_in_seconds=3600,
                        maximum_retry_attempts=2,
                    ),
                ),
            )

        _make_schedule(
            cid="StopSchedule",
            name=resource_name("trading-stop-evening", env_name),
            expr=CRON_STOP,
            action="stop",
            description="COST-2 (#84) evening stop at 22:00 ET (Mon-Fri)",
        )
        _make_schedule(
            cid="StartSchedule",
            name=resource_name("trading-start-morning", env_name),
            expr=CRON_START,
            action="start",
            description="COST-2 (#84) morning start at 03:30 ET (Mon-Fri)",
        )

        # === Alarm on Lambda errors ===
        alarm_topic = sns.Topic.from_topic_arn(self, "AlarmTopic", alarm_topic_arn)
        errors_alarm = cw.Alarm(
            self,
            "SchedulerErrorsAlarm",
            alarm_name=resource_name("trading-scheduler-errors", env_name),
            metric=fn.metric_errors(period=Duration.minutes(5), statistic="Sum"),
            threshold=1,
            evaluation_periods=1,
            datapoints_to_alarm=1,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
            treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
            alarm_description=(
                "trading-auto-scheduler Lambda raised an error. Check the "
                "function log group and consider flipping the SSM kill-switch "
                "/trading/auto-stop/enabled to 'false' if the workload is in "
                "a bad state."
            ),
        )
        errors_alarm.add_alarm_action(cw_actions.SnsAction(alarm_topic))

        # === #214 — workload window heartbeat ===
        # Separate Lambda + every-5-minute EventBridge schedule emits
        # Trading/Schedule/WorkloadExpectedUp = 1 (ON window) or 0
        # (OFF window: nights/weekends/holidays/kill-switch=true & off-hours).
        # The companion alarm trading-workload-off-hours is in ALARM when
        # the metric reads 0 and is consumed by composite alarms in
        # MonitoringStack to gate trading-no-running-tasks and
        # trading-audit-prune-not-running so they only page during ON hours.
        heartbeat_log_group = logs.LogGroup(
            self,
            "HeartbeatLogGroup",
            log_group_name=f"/aws/lambda/{heartbeat_lambda_name}",
            retention=logs.RetentionDays.ONE_MONTH,
        )
        heartbeat_fn = lambda_.Function(
            self,
            "HeartbeatFn",
            function_name=heartbeat_lambda_name,
            runtime=lambda_.Runtime.PYTHON_3_12,
            handler="handler.handler",
            code=lambda_.Code.from_asset(str(_ASSETS_DIR / "scheduler_heartbeat")),
            timeout=Duration.seconds(30),
            memory_size=128,
            log_group=heartbeat_log_group,
            environment={
                "KILL_SWITCH_PARAM": kill_switch_param,
                "METRIC_NAMESPACE": HEARTBEAT_METRIC_NAMESPACE,
                "METRIC_NAME": HEARTBEAT_METRIC_NAME,
            },
        )
        kill_switch.grant_read(heartbeat_fn)
        heartbeat_fn.add_to_role_policy(
            iam.PolicyStatement(
                actions=["cloudwatch:PutMetricData"],
                resources=["*"],
                conditions={"StringEquals": {"cloudwatch:namespace": HEARTBEAT_METRIC_NAMESPACE}},
            )
        )

        heartbeat_rule = events.Rule(
            self,
            "HeartbeatRule",
            rule_name=resource_name("trading-workload-window-heartbeat", env_name),
            description="#214 emit WorkloadExpectedUp every 5 minutes",
            schedule=events.Schedule.rate(Duration.minutes(5)),
        )
        heartbeat_rule.add_target(events_targets.LambdaFunction(heartbeat_fn))

        # Off-hours gating alarm: ALARM when the workload is expected DOWN
        # (heartbeat metric < 1). No SNS action — this alarm is used only
        # as a NOT-clause inside the composite alarms in MonitoringStack.
        # evaluation_periods=2 over 5-minute periods absorbs the natural
        # 1-2 datapoint delay around the 03:30 ET / 22:00 ET boundaries
        # without flipping the gate prematurely.
        workload_off_hours_alarm = cw.Alarm(
            self,
            "WorkloadOffHoursAlarm",
            alarm_name=self.workload_off_hours_alarm_name,
            metric=cw.Metric(
                namespace=HEARTBEAT_METRIC_NAMESPACE,
                metric_name=HEARTBEAT_METRIC_NAME,
                statistic="Maximum",
                period=Duration.minutes(5),
            ),
            threshold=1,
            evaluation_periods=2,
            datapoints_to_alarm=2,
            comparison_operator=cw.ComparisonOperator.LESS_THAN_THRESHOLD,
            treat_missing_data=cw.TreatMissingData.BREACHING,
            alarm_description=(
                "#214 gate: ALARM means the trading workload is expected"
                " to be DOWN (cost-auto-stop OFF window, weekend, NYSE"
                " holiday). Consumed by composite alarms only — not paged."
            ),
        )

        # === Stack outputs / handles for tests ===
        self.scheduler_function = fn
        self.kill_switch_parameter = kill_switch
        self.errors_alarm = errors_alarm
        self.schedule_group = group
        self.heartbeat_function = heartbeat_fn
        self.workload_off_hours_alarm = workload_off_hours_alarm
