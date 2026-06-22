"""
MonitoringStack — CloudWatch Dashboard + Alarms + SNS for the trading system.

Provides:
- Dashboard with ECS CPU/Memory, ALB requests/latency, RDS connections, Redis
- Alarms: high CPU, unhealthy targets, high error rate, RDS connections
- SNS topic for alarm notifications (email + can add Telegram/Slack later)

Cost: ~$3/month (dashboard) + $0.10/alarm = ~$4/month total
"""

from pathlib import Path

from aws_cdk import Duration, Stack
from aws_cdk import aws_cloudwatch as cw
from aws_cdk import aws_cloudwatch_actions as cw_actions
from aws_cdk import aws_ecs as ecs
from aws_cdk import aws_elasticloadbalancingv2 as elbv2
from aws_cdk import aws_lambda as lambda_
from aws_cdk import aws_logs as logs
from aws_cdk import aws_secretsmanager as secretsmanager
from aws_cdk import aws_sns as sns
from aws_cdk import aws_sns_subscriptions as subs
from constructs import Construct

from stacks.naming import resource_name


class MonitoringStack(Stack):
    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        ecs_service: ecs.FargateService,
        alb: elbv2.ApplicationLoadBalancer | None = None,
        api_target_group: elbv2.IApplicationTargetGroup | None = None,
        dashboard_target_groups: dict[str, elbv2.IApplicationTargetGroup] | None = None,
        app_log_group: logs.ILogGroup | None = None,
        notification_email: str = "",
        api_secrets: secretsmanager.ISecret | None = None,
        env_name: str = "prod",
        redis_cluster_id: str | None = None,
        workload_off_hours_alarm_name: str | None = None,
        **kwargs,
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # === SNS Topic for Alarms ===
        self.alarm_topic = sns.Topic(
            self,
            "AlarmTopic",
            topic_name="trading-alarms",
            display_name="Trading System Alarms",
        )

        if notification_email:
            self.alarm_topic.add_subscription(subs.EmailSubscription(notification_email))

        # === Telegram + Discord notifier (Lambda fan-out) ===
        # OBS-2 follow-up: SNS -> Lambda -> Telegram bot + Discord webhook.
        # Credentials live in trading/api-keys (TELEGRAM_BOT_TOKEN,
        # TELEGRAM_CHAT_ID, DISCORD_WEBHOOK_URL).
        if api_secrets is not None:
            asset_dir = Path(__file__).resolve().parent.parent / "assets" / "sns_notifier"
            self.notifier_fn = lambda_.Function(
                self,
                "AlarmNotifierFn",
                runtime=lambda_.Runtime.PYTHON_3_12,
                handler="handler.handler",
                code=lambda_.Code.from_asset(str(asset_dir)),
                timeout=Duration.seconds(30),
                memory_size=256,
                environment={
                    "API_KEYS_SECRET_ARN": api_secrets.secret_arn,
                    "ENV_NAME": env_name,
                },
                description="Forwards SNS alarm notifications to Telegram and Discord.",
                # COST-4D (issue #155): the notifier is a thin SNS->
                # Telegram/Discord forwarder; logs are operational, not
                # audit. 30d covers recent alarm firings.
                log_retention=logs.RetentionDays.ONE_MONTH,
            )
            api_secrets.grant_read(self.notifier_fn)
            self.alarm_topic.add_subscription(subs.LambdaSubscription(self.notifier_fn))

        # P19: Use ALB reference directly instead of boto3 call at synth-time.
        # load_balancer_full_name resolves at deploy-time via CloudFormation.
        alb_full_name = alb.load_balancer_full_name if alb else "app/trading-alb/*"

        # === CloudWatch Alarms ===

        # 1. ECS CPU > 80%
        cpu_alarm = cw.Alarm(
            self,
            "HighCpuAlarm",
            alarm_name=resource_name("trading-high-cpu", env_name),
            metric=ecs_service.metric_cpu_utilization(
                period=Duration.minutes(5),
                statistic="Average",
            ),
            threshold=80,
            evaluation_periods=2,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
            alarm_description="ECS CPU utilization > 80% for 10 minutes",
            treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
        )
        cpu_alarm.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

        # 2. ECS Memory > 80%
        memory_alarm = cw.Alarm(
            self,
            "HighMemoryAlarm",
            alarm_name=resource_name("trading-high-memory", env_name),
            metric=ecs_service.metric_memory_utilization(
                period=Duration.minutes(5),
                statistic="Average",
            ),
            threshold=80,
            evaluation_periods=2,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
            alarm_description="ECS Memory utilization > 80% for 10 minutes",
            treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
        )
        memory_alarm.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

        # 3. ALB 5xx error rate
        alb_5xx_alarm = cw.Alarm(
            self,
            "Alb5xxAlarm",
            alarm_name=resource_name("trading-alb-5xx", env_name),
            metric=cw.Metric(
                namespace="AWS/ApplicationELB",
                metric_name="HTTPCode_Target_5XX_Count",
                dimensions_map={
                    "LoadBalancer": alb_full_name,
                },
                period=Duration.minutes(5),
                statistic="Sum",
            ),
            threshold=10,
            evaluation_periods=2,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
            alarm_description="More than 10 5xx errors in 10 minutes",
            treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
        )
        alb_5xx_alarm.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

        # 3b. ALB TargetResponseTime p95/p99 on the trading-api TG (OBS-1, #201).
        # Baseline observed in PERF-LOAD campaign (worklog 2026-05-15):
        #   read p95 53 ms, read p99 240 ms (peak under 4x sustained load).
        # SLO proposal #200: read p95 < 300ms, read p99 < 800ms.
        # Alarm thresholds set with margin to avoid noise while still
        # catching real degradation:
        #   p95 > 1s for 2x5min  -> early warning
        #   p99 > 2s for 2x5min  -> hard breach
        # Requires both alb and api_target_group; otherwise skipped (e.g.
        # in test synth without compute stack).
        if alb is not None and api_target_group is not None:
            api_tg_dims = {
                "TargetGroup": api_target_group.target_group_full_name,
                "LoadBalancer": alb_full_name,
            }

            api_latency_p95_alarm = cw.Alarm(
                self,
                "ApiLatencyP95Alarm",
                alarm_name=resource_name("trading-api-latency-p95", env_name),
                metric=cw.Metric(
                    namespace="AWS/ApplicationELB",
                    metric_name="TargetResponseTime",
                    dimensions_map=api_tg_dims,
                    period=Duration.minutes(5),
                    statistic="p95",
                    unit=cw.Unit.SECONDS,
                ),
                threshold=1.0,  # 1 s
                evaluation_periods=2,
                datapoints_to_alarm=2,
                comparison_operator=cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
                alarm_description=(
                    "trading-api-tg p95 latency > 1s for 10 minutes."
                    " Baseline (2026-05-15) was 53ms; sustained > 1s"
                    " indicates DB contention, ECS CPU saturation, or"
                    " downstream broker slowdown. Check ECS CPU/memory,"
                    " RDS DBConnections/CPU and recent deploys."
                ),
                treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
            )
            api_latency_p95_alarm.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

            api_latency_p99_alarm = cw.Alarm(
                self,
                "ApiLatencyP99Alarm",
                alarm_name=resource_name("trading-api-latency-p99", env_name),
                metric=cw.Metric(
                    namespace="AWS/ApplicationELB",
                    metric_name="TargetResponseTime",
                    dimensions_map=api_tg_dims,
                    period=Duration.minutes(5),
                    statistic="p99",
                    unit=cw.Unit.SECONDS,
                ),
                threshold=2.0,  # 2 s
                evaluation_periods=2,
                datapoints_to_alarm=2,
                comparison_operator=cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
                alarm_description=(
                    "trading-api-tg p99 latency > 2s for 10 minutes."
                    " Hard breach of SLO proposal (#200) p99 < 800ms with"
                    " 2.5x margin. Indicates a tail of very slow requests:"
                    " lock contention, slow query, or partial outage."
                ),
                treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
            )
            api_latency_p99_alarm.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

        # 4. ECS service health — no CPU data means no tasks running
        no_tasks_alarm = cw.Alarm(
            self,
            "NoTasksAlarm",
            alarm_name=resource_name("trading-no-running-tasks", env_name),
            metric=ecs_service.metric_cpu_utilization(
                period=Duration.minutes(5),
                statistic="SampleCount",
            ),
            threshold=1,
            evaluation_periods=3,
            comparison_operator=cw.ComparisonOperator.LESS_THAN_THRESHOLD,
            alarm_description="No ECS CPU samples for 15 minutes — service may be DOWN",
            treat_missing_data=cw.TreatMissingData.BREACHING,
        )
        # #214: route paging through the composite (gated by off-hours
        # suppressor). The underlying alarm stays in CloudWatch for
        # visibility but does not page directly anymore.
        if workload_off_hours_alarm_name is None:
            no_tasks_alarm.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

        # 4b. Per-service direct RunningTaskCount alarms (#430)
        # The CPU-sample-count proxy above (NoTasksAlarm) needs 15 min to
        # trip and only covers trading-app. T-4 chaos drill (#425) showed
        # a real 4-service stop+recover in 88s went completely unnoticed.
        # These direct alarms read ECS/ContainerInsights.RunningTaskCount
        # (Container Insights is enabled in the cluster) with period=60s
        # and eval=2 -> alert in 2 minutes. All 4 ECS services are
        # subject to the cost-auto-stop scheduler (COST-2, #84), so they
        # are routed through the off-hours composite below (same pattern
        # as NoTasksAlarm). When the gate is not provided (test synth)
        # they wire directly to SNS.
        # When the directs have been green for >=1 week, the legacy
        # trading-no-running-tasks proxy + its composite can be removed.
        self._direct_no_tasks_alarms: dict[str, cw.Alarm] = {}
        for svc_name in (
            "trading-app",
            "trading-dashboard",
            "trading-grafana",
            "trading-docs",
        ):
            svc_alarm = cw.Alarm(
                self,
                f"NoTasksDirect{svc_name.replace('trading-', '').title()}Alarm",
                alarm_name=resource_name(
                    f"trading-{svc_name.removeprefix('trading-')}-no-tasks-direct",
                    env_name,
                ),
                metric=cw.Metric(
                    namespace="ECS/ContainerInsights",
                    metric_name="RunningTaskCount",
                    dimensions_map={
                        "ClusterName": "trading-cluster",
                        "ServiceName": svc_name,
                    },
                    period=Duration.minutes(1),
                    statistic="Maximum",
                ),
                threshold=1,
                evaluation_periods=2,
                datapoints_to_alarm=2,
                comparison_operator=cw.ComparisonOperator.LESS_THAN_THRESHOLD,
                alarm_description=(
                    f"ECS service {svc_name} has < 1 running task for 2 min."
                    " Direct RunningTaskCount alarm (#430). Faster than the"
                    " legacy CPU-sample-count proxy (15 min). Paging routed"
                    " through the off-hours composite to suppress nightly"
                    " cost-auto-stop windows."
                ),
                # BREACHING (#512): when a service has desiredCount>=1 but
                # ContainerInsights never publishes RunningTaskCount (e.g.
                # CannotPullContainerError keeps the task from ever starting)
                # the stream is empty and NOT_BREACHING would silently mask
                # a real outage. With BREACHING the alarm fires within
                # eval_periods*period. False-positive risk during the
                # cost-auto-stop OFF window is suppressed by the per-service
                # paging composite below, which AND-gates against the
                # workload-off-hours composite alarm.
                treat_missing_data=cw.TreatMissingData.BREACHING,
            )
            if workload_off_hours_alarm_name is None:
                svc_alarm.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))
            self._direct_no_tasks_alarms[svc_name] = svc_alarm

        # 4c. ALB UnHealthyHostCount per target group (#430)
        # Catches "task running but failing health checks" -- not visible
        # in RunningTaskCount above. Only covers the TGs exposed by their
        # creator stacks (api_target_group from compute, grafana from
        # dashboard). docs/dashboard TGs are not on self in their stacks
        # so they are out of scope for this PR (can be added by exposing
        # them in a follow-up). period=60s, eval=3 -> alert in 3 min.
        self._unhealthy_host_alarms: dict[str, cw.Alarm] = {}
        # #430 — UnHealthyHostCount alarms for every TG on the dashboard ALB
        # (api consolidated here via COST-1 PR-B; grafana, streamlit, docs
        # native). The metric requires both LoadBalancer + TargetGroup
        # dimensions so we resolve both at synth time from the shared `alb`.
        unhealthy_tg_specs: list[tuple[str, elbv2.IApplicationTargetGroup]] = []
        if api_target_group is not None:
            unhealthy_tg_specs.append(("api", api_target_group))
        if dashboard_target_groups:
            for label, tg in dashboard_target_groups.items():
                unhealthy_tg_specs.append((label, tg))
        for tg_label, tg in unhealthy_tg_specs:
            if alb is None:
                break
            tg_alarm = cw.Alarm(
                self,
                f"UnHealthyHost{tg_label.title()}Alarm",
                alarm_name=resource_name(f"trading-{tg_label}-tg-unhealthy", env_name),
                metric=cw.Metric(
                    namespace="AWS/ApplicationELB",
                    metric_name="UnHealthyHostCount",
                    dimensions_map={
                        "TargetGroup": tg.target_group_full_name,
                        "LoadBalancer": alb_full_name,
                    },
                    period=Duration.minutes(1),
                    statistic="Maximum",
                ),
                threshold=0,
                evaluation_periods=3,
                datapoints_to_alarm=3,
                comparison_operator=cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
                alarm_description=(
                    f"ALB target group trading-{tg_label}-tg reports an"
                    " unhealthy host for 3 min (#430). Indicates task is"
                    " running but failing ALB health checks (deep dep"
                    " broken, app crashed loop, deploy stuck). Gated by"
                    " the off-hours composite below to suppress nightly"
                    " cost-auto-stop windows when desiredCount=0."
                ),
                treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
            )
            if workload_off_hours_alarm_name is None:
                tg_alarm.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))
            self._unhealthy_host_alarms[tg_label] = tg_alarm

        # 5. Unhandled API errors — server-side bugs that escape route handlers
        # and surface as a sanitized 500. Logged via the global exception
        # handler in src/main.py:_sanitize_unhandled_errors with
        # event="unhandled_api_error". (OBS-2)
        if app_log_group is not None:
            unhandled_filter = logs.MetricFilter(
                self,
                "UnhandledApiErrorFilter",
                log_group=app_log_group,
                filter_name="TradingUnhandledApiError",
                filter_pattern=logs.FilterPattern.string_value(
                    "$.event", "=", "unhandled_api_error"
                ),
                metric_namespace="Trading/App",
                metric_name="UnhandledApiErrors",
                metric_value="1",
                default_value=0,
            )
            unhandled_alarm = cw.Alarm(
                self,
                "UnhandledApiErrorAlarm",
                alarm_name=resource_name("trading-unhandled-api-errors", env_name),
                metric=unhandled_filter.metric(
                    period=Duration.minutes(5),
                    statistic="Sum",
                ),
                threshold=1,
                evaluation_periods=1,
                comparison_operator=cw.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
                alarm_description=(
                    "API endpoint raised an uncaught exception (sanitized to 500)."
                    " Check CloudWatch logs for unhandled_api_error events."
                ),
                treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
            )
            unhandled_alarm.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

            # 6. Reconciliation failures (RECON-OBS-1) — silent crashes in
            # the order-recon loop or the startup exit-reconciler leave
            # positions/orders unreconciled. Pattern catches:
            #   - reconciliation_loop_crashed (loop coroutine died)
            #   - reconciliation_loop_error   (one tick raised)
            #   - reconcile_submit_failed     (broker rejected the protective stop)
            #   - exit_reconciler_failed      (startup recon raised)
            #   - exit_manager_reconcile_failed (entry-time backfill raised)
            # Single MetricFilter with OR pattern — one alarm covers them all.
            recon_filter = logs.MetricFilter(
                self,
                "ReconciliationFailureFilter",
                log_group=app_log_group,
                filter_name="TradingReconciliationFailure",
                filter_pattern=logs.FilterPattern.any(
                    logs.FilterPattern.string_value("$.event", "=", "reconciliation_loop_crashed"),
                    logs.FilterPattern.string_value("$.event", "=", "reconciliation_loop_error"),
                    logs.FilterPattern.string_value("$.event", "=", "reconcile_submit_failed"),
                    logs.FilterPattern.string_value("$.event", "=", "exit_reconciler_failed"),
                    logs.FilterPattern.string_value(
                        "$.event", "=", "exit_manager_reconcile_failed"
                    ),
                ),
                metric_namespace="Trading/App",
                metric_name="ReconciliationFailures",
                metric_value="1",
                default_value=0,
            )
            recon_alarm = cw.Alarm(
                self,
                "ReconciliationFailureAlarm",
                alarm_name=resource_name("trading-reconciliation-failures", env_name),
                metric=recon_filter.metric(
                    period=Duration.minutes(5),
                    statistic="Sum",
                ),
                threshold=1,
                evaluation_periods=1,
                comparison_operator=cw.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
                alarm_description=(
                    "Order/exit reconciliation emitted a failure event."
                    " Risk: positions naked-long, stuck orders. Check"
                    " /ecs/trading-app for reconciliation_loop_*,"
                    " reconcile_submit_failed, exit_reconciler_failed."
                ),
                treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
            )
            recon_alarm.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

            # 7. Background-loop crashes (RECON-OBS-3 follow-up) — multiple
            # asyncio tasks are launched at startup and their done_callback
            # logs `<name>_crashed` if they raise. A crash means the
            # container is alive (still serving /health/live) but a critical
            # background function is dead. None of these are detectable
            # from request-path metrics. Pattern catches:
            #   - exit_manager_crashed
            #   - seed_historical_data_crashed
            #   - portfolio_metrics_loop_crashed
            #   - health_monitor_crashed
            #   - reconciliation_loop_crashed (also caught by recon_filter
            #     above — duplicating into this alarm is intentional so
            #     ops gets a clearer "background loop died" semantic)
            #   - startup_failed (lifespan startup raised; usually fatal)
            bg_loop_filter = logs.MetricFilter(
                self,
                "BackgroundLoopCrashFilter",
                log_group=app_log_group,
                filter_name="TradingBackgroundLoopCrash",
                filter_pattern=logs.FilterPattern.any(
                    logs.FilterPattern.string_value("$.event", "=", "exit_manager_crashed"),
                    logs.FilterPattern.string_value("$.event", "=", "seed_historical_data_crashed"),
                    logs.FilterPattern.string_value(
                        "$.event", "=", "portfolio_metrics_loop_crashed"
                    ),
                    logs.FilterPattern.string_value("$.event", "=", "health_monitor_crashed"),
                    logs.FilterPattern.string_value("$.event", "=", "reconciliation_loop_crashed"),
                    logs.FilterPattern.string_value("$.event", "=", "startup_failed"),
                ),
                metric_namespace="Trading/App",
                metric_name="BackgroundLoopCrashes",
                metric_value="1",
                default_value=0,
            )
            bg_loop_alarm = cw.Alarm(
                self,
                "BackgroundLoopCrashAlarm",
                alarm_name=resource_name("trading-background-loop-crashes", env_name),
                metric=bg_loop_filter.metric(
                    period=Duration.minutes(5),
                    statistic="Sum",
                ),
                threshold=1,
                evaluation_periods=1,
                comparison_operator=cw.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
                alarm_description=(
                    "A background asyncio task crashed (exit_manager,"
                    " portfolio_metrics, health_monitor, seed_historical,"
                    " reconciliation, or startup). Container may still"
                    " answer /health/live but critical work is dead."
                    " Check /ecs/trading-app for *_crashed events."
                ),
                treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
            )
            bg_loop_alarm.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

        # === Broker latency alarm (OBS-1, 2026-04-27; tightened #353) ===
        # Tracks p95 of TradingSystem/BrokerCallDuration; alerts when broker
        # API calls (alpaca/crypto submit_order) consistently exceed 800 ms.
        # Uses NOT_BREACHING for missing data because the system today
        # generates 0 orders (TRADING-P1 baseline) — alarm starts emitting
        # once the first orders flow.
        #
        # #353 (pre-LIVE-full): threshold lowered 2000 → 800 ms per SLO-4
        # (Alpaca documents p99 ~1 s under normal load; 800 ms p95 surfaces
        # degradation before it affects fills). Paging now gated by the
        # off-hours composite — see #214 block below. The underlying alarm
        # remains for visibility / dashboards but does not page directly
        # when the workload-off-hours gate is available, to suppress noise
        # during cost-auto-stop windows (no orders flow then anyway).
        #
        # #206 follow-up (2026-05-18): this alarm reads the namespace-
        # aggregate stream (Dimensions=[]) but record_broker_call originally
        # only published with dims={Broker, Operation}, so the aggregate
        # stream was empty since deploy. Saved from false-positive only by
        # NOT_BREACHING — but a real broker outage would not have paged.
        # Fix: record_broker_call now dual-emits (dimensioned for dashboards
        # + aggregate for this alarm). Same pattern as SignalsEvaluated
        # (#206 main fix). No infra change required here.
        broker_latency_alarm = cw.Alarm(
            self,
            "BrokerLatencyP95Alarm",
            alarm_name=resource_name("trading-broker-latency-p95", env_name),
            metric=cw.Metric(
                namespace="TradingSystem",
                metric_name="BrokerCallDuration",
                statistic="p95",
                period=Duration.minutes(5),
            ),
            threshold=800,  # 800 ms — SLO-4 pre-LIVE-full (#353)
            evaluation_periods=5,
            datapoints_to_alarm=3,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
            alarm_description=(
                "Broker submit_order p95 > 800ms for 3 of 5 periods (15-25 min)."
                " Possible broker degradation, rate-limit, or network path issue."
                " Check Alpaca/Coinbase status pages and CloudWatch logs for"
                " broker_call_* error events. Paging routed through"
                " trading-broker-latency-p95-paging (gated by off-hours)."
            ),
            treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
        )
        # #353: direct SNS only as fallback when the off-hours gate is not
        # configured. When the gate exists, paging goes through the
        # composite trading-broker-latency-p95-paging (#214 block).
        if workload_off_hours_alarm_name is None:
            broker_latency_alarm.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

        # === Reconciliation daily success-rate alarm (#354, SLO) ===
        # The order-reconciliation loop in src/main.py emits
        # TradingSystem/ReconciliationRuns with dim Result=success|failure
        # on every tick (record_reconciliation_run). The existing
        # trading-reconciliation-failures alarm (log filter) pages on any
        # error in 5 min. This alarm tracks the DAILY count of failures
        # for SLO-9 follow-up: 0 failures expected in 24 h. NOT_BREACHING
        # because the workload may be scaled to 0 nightly (cost-auto-stop)
        # and the loop legitimately stops emitting then. Paging composite
        # gates on workload-off-hours like the others.
        reconciliation_failures_alarm = cw.Alarm(
            self,
            "ReconciliationFailures24hAlarm",
            alarm_name=resource_name("trading-reconciliation-failures-24h", env_name),
            metric=cw.Metric(
                namespace="TradingSystem",
                metric_name="ReconciliationRuns",
                statistic="Sum",
                period=Duration.hours(24),
                dimensions_map={"Result": "failure"},
            ),
            threshold=0,
            evaluation_periods=1,
            datapoints_to_alarm=1,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
            alarm_description=(
                "Reconciliation loop recorded >0 failures in last 24h. SLO-9"
                " target: 100%% success daily (zero tolerance for desync"
                " between broker and local state). Investigate"
                " reconciliation_loop_error events in /ecs/trading-app and"
                " correlate with broker incidents (Alpaca status page)."
            ),
            treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
        )
        # Direct SNS fallback when gate is not configured; otherwise paging
        # goes through the composite below.
        if workload_off_hours_alarm_name is None:
            reconciliation_failures_alarm.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

        # === Strategy run-to-signal latency p95 (#355, SLO-12) ===
        # Tracks p95 of TradingSystem/StrategyRunToSignalLatencyMs (wall-
        # clock from _process_symbol entry to signal emission). Alerts on
        # progressive degradation (slow HTTP cache, pandas/ta hot path,
        # broker pre-trade checks creeping up). NOT_BREACHING because
        # paper-shadow baseline emits no signals; alarm starts producing
        # only once strategies generate non-HOLD signals.
        run_to_signal_alarm = cw.Alarm(
            self,
            "StrategyRunToSignalLatencyP95Alarm",
            alarm_name=resource_name("trading-strategy-run-to-signal-latency-p95", env_name),
            metric=cw.Metric(
                namespace="TradingSystem",
                metric_name="StrategyRunToSignalLatencyMs",
                statistic="p95",
                period=Duration.minutes(5),
            ),
            threshold=5000,  # 5 s — SLO-12 #355
            evaluation_periods=5,
            datapoints_to_alarm=3,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
            alarm_description=(
                "Strategy run-to-signal p95 > 5s for 3 of 5 periods (15-25 min)."
                " Possible degradation in data fetch, pandas/ta, or broker"
                " pre-trade checks. Inspect strategy_run_completed duration_ms"
                " in /ecs/trading-app."
            ),
            treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
        )
        if workload_off_hours_alarm_name is None:
            run_to_signal_alarm.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

        # === OBS-2 — vegetative-system detector ===
        # The strategy runner emits SignalsEvaluated on every _process_symbol
        # invocation. ``record_signal_evaluated`` (src/monitoring/metrics.py)
        # publishes the metric TWICE: once dimensioned by
        # (Strategy, Symbol, Outcome) for dashboards / drill-down, and once
        # with no dimensions for this alarm — metric alarms cannot use
        # SEARCH expressions, so a single aggregate stream is required.
        #
        # #206 fix (2026-05-18): the previous form (cw.Metric sin dimensions
        # + period 30 min) sat in ALARM continuously from the minute it was
        # deployed (2026-04-27 17:31) because:
        #   (a) the code only published the dimensioned variant, so the
        #       aggregate stream this alarm reads had zero datapoints, and
        #   (b) the 30-min window was incompatible with the actual cadence
        #       — the only active schedule is ``30 21 * * 1-5`` (one tick
        #       per active strategy per weekday), so >95 %% of all 30-min
        #       windows are legitimately empty.
        # The fix combines (1) emitting the aggregate stream from code and
        # (2) widening the window to 26 h so a single missed weekday
        # signals the runner is genuinely down.
        signals_evaluated_alarm = cw.Alarm(
            self,
            "SignalsEvaluatedLowAlarm",
            alarm_name=resource_name("trading-signals-evaluated-low", env_name),
            metric=cw.Metric(
                namespace="TradingSystem",
                metric_name="SignalsEvaluated",
                statistic="Sum",
                period=Duration.hours(26),
            ),
            threshold=1,
            evaluation_periods=1,
            datapoints_to_alarm=1,
            comparison_operator=cw.ComparisonOperator.LESS_THAN_THRESHOLD,
            alarm_description=(
                "Strategy runner emitted < 1 SignalsEvaluated in 26 h."
                " Likely hung runner, scheduler down, or crash loop."
                " Check ECS service trading-app, /ecs/trading-app log group,"
                " and /api/v1/strategies/runner/status (next_run_time)."
            ),
            treat_missing_data=cw.TreatMissingData.BREACHING,
        )
        signals_evaluated_alarm.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

        # === REDIS-5 — ElastiCache observability alarms ===
        # Surfaces capacity / health issues on the trading-redis cluster.
        # Cluster is single-node cache.t4g.micro; any of these breaching is
        # a strong signal to upsize or investigate before user-visible
        # latency hits the trading path (price cache, rate limiter, locks).
        self.redis_alarms: list[cw.Alarm] = []
        if redis_cluster_id:
            redis_dims = {"CacheClusterId": redis_cluster_id}

            redis_cpu_alarm = cw.Alarm(
                self,
                "RedisHighCpuAlarm",
                alarm_name=resource_name("trading-redis-high-cpu", env_name),
                metric=cw.Metric(
                    namespace="AWS/ElastiCache",
                    metric_name="CPUUtilization",
                    dimensions_map=redis_dims,
                    period=Duration.minutes(5),
                    statistic="Average",
                ),
                threshold=75,
                evaluation_periods=2,
                comparison_operator=cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
                alarm_description=(
                    "Redis CPU > 75% for 10 min. cache.t4g.micro is small;"
                    " sustained pressure means upsize or evict hot keys."
                ),
                treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
            )
            redis_cpu_alarm.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))
            self.redis_alarms.append(redis_cpu_alarm)

            redis_mem_alarm = cw.Alarm(
                self,
                "RedisHighMemoryAlarm",
                alarm_name=resource_name("trading-redis-high-memory", env_name),
                metric=cw.Metric(
                    namespace="AWS/ElastiCache",
                    metric_name="DatabaseMemoryUsagePercentage",
                    dimensions_map=redis_dims,
                    period=Duration.minutes(5),
                    statistic="Average",
                ),
                threshold=80,
                evaluation_periods=2,
                comparison_operator=cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
                alarm_description=(
                    "Redis memory > 80% for 10 min. Risk of evictions on the"
                    " price cache + lock keys. Investigate key growth or"
                    " bump cache_node_type."
                ),
                treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
            )
            redis_mem_alarm.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))
            self.redis_alarms.append(redis_mem_alarm)

            redis_evict_alarm = cw.Alarm(
                self,
                "RedisEvictionsAlarm",
                alarm_name=resource_name("trading-redis-evictions", env_name),
                metric=cw.Metric(
                    namespace="AWS/ElastiCache",
                    metric_name="Evictions",
                    dimensions_map=redis_dims,
                    period=Duration.minutes(5),
                    statistic="Sum",
                ),
                threshold=1,
                evaluation_periods=1,
                comparison_operator=cw.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
                alarm_description=(
                    "Redis evicted >= 1 key in last 5 min. Distributed locks"
                    " may be silently dropped; price cache becomes cold."
                    " Investigate immediately."
                ),
                treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
            )
            redis_evict_alarm.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))
            self.redis_alarms.append(redis_evict_alarm)

            # CurrConnections == 0 means the app container is no longer
            # talking to Redis (websocket subscription dead, lock helper
            # disabled, rate limiter falling back to in-memory). 24/7 alarm
            # — even off-hours we expect health checks + slowapi keepalive
            # to maintain at least 1 connection.
            redis_conn_alarm = cw.Alarm(
                self,
                "RedisNoConnectionsAlarm",
                alarm_name=resource_name("trading-redis-no-connections", env_name),
                metric=cw.Metric(
                    namespace="AWS/ElastiCache",
                    metric_name="CurrConnections",
                    dimensions_map=redis_dims,
                    period=Duration.minutes(5),
                    statistic="Maximum",
                ),
                threshold=1,
                evaluation_periods=3,
                comparison_operator=cw.ComparisonOperator.LESS_THAN_THRESHOLD,
                alarm_description=(
                    "Redis CurrConnections < 1 for 15 min. The trading"
                    " container is not connected — realtime market data,"
                    " distributed locks, and rate limiting are degraded."
                ),
                treat_missing_data=cw.TreatMissingData.BREACHING,
            )
            redis_conn_alarm.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))
            self.redis_alarms.append(redis_conn_alarm)

        # === RECON-AUDIT-2 — audit retention heartbeat ===
        # The MaintenanceScheduler runs an audit retention pass once a day
        # (04:00 UTC) and unconditionally emits AuditPruneRun=1 (try/finally,
        # so even a failed prune emits the heartbeat). If SUM over 25h is
        # < 1 the scheduler is dead, the container has been stuck for a
        # full day, or the metrics flusher is broken — all of which mean
        # signals are no longer being pruned and the table will grow
        # unbounded. trade_log retention is enforced by TimescaleDB itself
        # (add_retention_policy in migration e5f6a7b8c9d0) and is not
        # observed by this alarm.
        audit_prune_alarm = cw.Alarm(
            self,
            "AuditPruneNotRunningAlarm",
            alarm_name=resource_name("trading-audit-prune-not-running", env_name),
            metric=cw.Metric(
                namespace="TradingSystem",
                metric_name="AuditPruneRun",
                statistic="Sum",
                period=Duration.hours(25),
            ),
            threshold=1,
            evaluation_periods=1,
            datapoints_to_alarm=1,
            comparison_operator=cw.ComparisonOperator.LESS_THAN_THRESHOLD,
            alarm_description=(
                "No AuditPruneRun heartbeat in the last 25h."
                " The audit retention job (signals prune at 04:00 UTC) has"
                " stopped. Check MaintenanceScheduler in trading-app logs"
                " and the metrics flusher."
            ),
            treat_missing_data=cw.TreatMissingData.BREACHING,
        )
        # #214: same gating pattern as trading-no-running-tasks.
        if workload_off_hours_alarm_name is None:
            audit_prune_alarm.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

        # === PRELIVE-P1-4 (#330) — direct audit-job failure alarm ===
        # AuditPruneFailure=1 is emitted by MaintenanceScheduler's
        # _audit_retention_supervised wrapper as soon as the underlying
        # job raises. Unlike trading-audit-prune-not-running (which has
        # a 25 h window and only catches a missing heartbeat), this
        # alarm pages within minutes of any single failed run. No
        # off-hours gating — failures should never happen, so the
        # signal is unambiguous regardless of the time of day.
        audit_job_failure_alarm = cw.Alarm(
            self,
            "AuditJobFailureAlarm",
            alarm_name=resource_name("trading-audit-job-failure", env_name),
            metric=cw.Metric(
                namespace="TradingSystem",
                metric_name="AuditPruneFailure",
                statistic="Sum",
                period=Duration.minutes(15),
            ),
            threshold=1,
            evaluation_periods=1,
            datapoints_to_alarm=1,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
            alarm_description=(
                "An audit/maintenance APScheduler job raised an exception"
                " (AuditPruneFailure>=1 in the last 15 min). Check the"
                " trading-app logs for the structured 'audit_prune_signals_failed'"
                " event and the failing job dimension."
            ),
            # Never alarm in absence: failures are rare. Missing data is good.
            treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
        )
        audit_job_failure_alarm.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

        # === PRELIVE-P1-3 (#329) — pre-deploy migration validation alarm ===
        # MigrationValidationFailed=1 is emitted by the trading-app
        # CodeBuild deploy project (see infra/stacks/deploy_stack.py)
        # when the advisory `alembic upgrade head` against an ephemeral
        # postgres:15 sidecar returns non-zero. The validation step
        # always exits 0 (advisory — never blocks hotfixes), so this
        # alarm is the only signal that a migration would have failed
        # at container startup in production. Same shape as the audit
        # failure alarm: short window, no off-hours gating, missing
        # data NOT_BREACHING (failures are rare).
        migration_validation_alarm = cw.Alarm(
            self,
            "MigrationValidationFailedAlarm",
            alarm_name=resource_name("trading-migration-validation-failed", env_name),
            metric=cw.Metric(
                namespace="TradingSystem",
                metric_name="MigrationValidationFailed",
                statistic="Sum",
                period=Duration.minutes(15),
            ),
            threshold=1,
            evaluation_periods=1,
            datapoints_to_alarm=1,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
            alarm_description=(
                "trading-app CodeBuild deploy detected an alembic"
                " migration failure against a postgres:15 sidecar"
                " (MigrationValidationFailed>=1 in the last 15 min)."
                " The deploy proceeded (advisory), but the next"
                " container startup will likely fail when applying"
                " migrations. Inspect the CodeBuild log group"
                " /aws/codebuild/trading-system-deploy and the failing"
                " revision in alembic/versions/ BEFORE the next deploy."
            ),
            treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
        )
        migration_validation_alarm.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

        # === #214 — composite alarms gated by workload off-hours ===
        # The cost-auto-stop scheduler (COST-2, #84) intentionally scales
        # the workload to desiredCount=0 nightly (22:00-03:30 ET MON-FRI)
        # and all weekend. During those windows trading-no-running-tasks
        # and trading-audit-prune-not-running both go into ALARM by
        # design, which produced nightly noise that conditioned operators
        # to ignore the channel. To restore signal-to-noise, paging is
        # now routed through composite alarms that suppress the underlying
        # alarms when the workload is expected DOWN.
        #
        # Workflow:
        #   trading-no-running-tasks      (visibility only, no SNS action)
        #   trading-audit-prune-not-running (visibility only, no SNS action)
        #   trading-workload-off-hours    (gate, ALARM during OFF window)
        #   trading-no-running-tasks-paging        = ALARM(no-tasks) AND NOT ALARM(off-hours)
        #   trading-audit-prune-not-running-paging = ALARM(prune)    AND NOT ALARM(off-hours)
        # Only the *-paging composites are wired to SNS trading-alarms.
        if workload_off_hours_alarm_name is not None:
            off_hours_gate = cw.Alarm.from_alarm_name(
                self,
                "WorkloadOffHoursGate",
                alarm_name=workload_off_hours_alarm_name,
            )

            no_tasks_paging = cw.CompositeAlarm(
                self,
                "NoTasksPagingComposite",
                composite_alarm_name=resource_name("trading-no-running-tasks-paging", env_name),
                alarm_rule=cw.AlarmRule.all_of(
                    cw.AlarmRule.from_alarm(no_tasks_alarm, cw.AlarmState.ALARM),
                    cw.AlarmRule.not_(cw.AlarmRule.from_alarm(off_hours_gate, cw.AlarmState.ALARM)),
                ),
                alarm_description=(
                    "#214 paging composite: trading-no-running-tasks is in"
                    " ALARM AND the workload is expected to be UP. Pages only"
                    " during the ON window; nightly cost-auto-stop windows"
                    " are suppressed by the off-hours gate."
                ),
                actions_enabled=True,
            )
            no_tasks_paging.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

            audit_prune_paging = cw.CompositeAlarm(
                self,
                "AuditPrunePagingComposite",
                composite_alarm_name=resource_name(
                    "trading-audit-prune-not-running-paging", env_name
                ),
                alarm_rule=cw.AlarmRule.all_of(
                    cw.AlarmRule.from_alarm(audit_prune_alarm, cw.AlarmState.ALARM),
                    cw.AlarmRule.not_(cw.AlarmRule.from_alarm(off_hours_gate, cw.AlarmState.ALARM)),
                ),
                alarm_description=(
                    "#214 paging composite: trading-audit-prune-not-running"
                    " is in ALARM AND the workload is expected to be UP."
                    " Suppresses the structural ALARM caused by cost-auto-stop"
                    " skipping the 14:00 UTC retention cron on weekends/holidays."
                ),
                actions_enabled=True,
            )
            audit_prune_paging.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

            # #353 — broker latency p95 paging composite (gated)
            # Pages only when broker p95 > 800ms AND the workload is
            # expected UP. Suppresses the nightly cost-auto-stop window
            # (when no orders flow, the aggregate stream is missing-data
            # = NOT_BREACHING anyway, but the composite future-proofs
            # against any background traffic that might breach during OFF).
            broker_latency_paging = cw.CompositeAlarm(
                self,
                "BrokerLatencyP95PagingComposite",
                composite_alarm_name=resource_name("trading-broker-latency-p95-paging", env_name),
                alarm_rule=cw.AlarmRule.all_of(
                    cw.AlarmRule.from_alarm(broker_latency_alarm, cw.AlarmState.ALARM),
                    cw.AlarmRule.not_(cw.AlarmRule.from_alarm(off_hours_gate, cw.AlarmState.ALARM)),
                ),
                alarm_description=(
                    "#353 paging composite: trading-broker-latency-p95 is in"
                    " ALARM AND the workload is expected to be UP. SLO-4:"
                    " broker submit_order p95 < 800ms. Pages only during the"
                    " ON window; nightly cost-auto-stop windows suppressed."
                ),
                actions_enabled=True,
            )
            broker_latency_paging.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

            # #354 — reconciliation failures paging composite (gated)
            # Pages only when failures>0 in 24h AND workload is expected UP.
            # During the OFF window the loop emits nothing so NOT_BREACHING
            # keeps the underlying alarm OK, but the composite future-proofs
            # against any background traffic that might breach during OFF.
            reconciliation_failures_paging = cw.CompositeAlarm(
                self,
                "ReconciliationFailures24hPagingComposite",
                composite_alarm_name=resource_name(
                    "trading-reconciliation-failures-24h-paging", env_name
                ),
                alarm_rule=cw.AlarmRule.all_of(
                    cw.AlarmRule.from_alarm(reconciliation_failures_alarm, cw.AlarmState.ALARM),
                    cw.AlarmRule.not_(cw.AlarmRule.from_alarm(off_hours_gate, cw.AlarmState.ALARM)),
                ),
                alarm_description=(
                    "#354 paging composite: trading-reconciliation-failures-24h"
                    " is in ALARM AND the workload is expected to be UP."
                    " SLO-9: reconciliation success rate 100%% daily."
                ),
                actions_enabled=True,
            )
            reconciliation_failures_paging.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

            # #355 — run-to-signal latency p95 paging composite (gated)
            run_to_signal_paging = cw.CompositeAlarm(
                self,
                "StrategyRunToSignalLatencyP95PagingComposite",
                composite_alarm_name=resource_name(
                    "trading-strategy-run-to-signal-latency-p95-paging", env_name
                ),
                alarm_rule=cw.AlarmRule.all_of(
                    cw.AlarmRule.from_alarm(run_to_signal_alarm, cw.AlarmState.ALARM),
                    cw.AlarmRule.not_(cw.AlarmRule.from_alarm(off_hours_gate, cw.AlarmState.ALARM)),
                ),
                alarm_description=(
                    "#355 paging composite: trading-strategy-run-to-signal-"
                    "latency-p95 is in ALARM AND the workload is expected"
                    " to be UP. SLO-12: run-to-signal p95 < 5s."
                ),
                actions_enabled=True,
            )
            run_to_signal_paging.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

            # #430 — per-service RunningTaskCount paging composites (gated)
            # One composite per service, gated by the off-hours alarm so
            # cost-auto-stop windows (desiredCount=0) don't page. All 4
            # services are stopped/started by the same scheduler so the
            # same gate applies to all.
            for svc_name, svc_alarm in self._direct_no_tasks_alarms.items():
                short = svc_name.removeprefix("trading-")
                cls_token = short.title()
                composite = cw.CompositeAlarm(
                    self,
                    f"NoTasksDirect{cls_token}PagingComposite",
                    composite_alarm_name=resource_name(
                        f"trading-{short}-no-tasks-direct-paging", env_name
                    ),
                    alarm_rule=cw.AlarmRule.all_of(
                        cw.AlarmRule.from_alarm(svc_alarm, cw.AlarmState.ALARM),
                        cw.AlarmRule.not_(
                            cw.AlarmRule.from_alarm(off_hours_gate, cw.AlarmState.ALARM)
                        ),
                    ),
                    alarm_description=(
                        f"#430 paging composite: trading-{short}-no-tasks-direct"
                        " is in ALARM AND the workload is expected to be UP."
                        " Pages within ~3 min of service stop during the ON"
                        " window; cost-auto-stop windows are suppressed."
                    ),
                    actions_enabled=True,
                )
                composite.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

            # #430 — ALB UnHealthyHostCount paging composites (gated)
            for tg_label, tg_alarm in self._unhealthy_host_alarms.items():
                composite = cw.CompositeAlarm(
                    self,
                    f"UnHealthyHost{tg_label.title()}PagingComposite",
                    composite_alarm_name=resource_name(
                        f"trading-{tg_label}-tg-unhealthy-paging", env_name
                    ),
                    alarm_rule=cw.AlarmRule.all_of(
                        cw.AlarmRule.from_alarm(tg_alarm, cw.AlarmState.ALARM),
                        cw.AlarmRule.not_(
                            cw.AlarmRule.from_alarm(off_hours_gate, cw.AlarmState.ALARM)
                        ),
                    ),
                    alarm_description=(
                        f"#430 paging composite: trading-{tg_label}-tg-unhealthy"
                        " is in ALARM AND the workload is expected to be UP."
                        " Indicates a running task is failing ALB health checks"
                        " during the ON window."
                    ),
                    actions_enabled=True,
                )
                composite.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

        # === RECON-AUDIT-3 (#41) — trade_log hash-chain divergence ===
        # The verifier in src/scripts/verify_audit_chain.py runs nightly
        # from scripts/verify_backup.sh against the freshly restored
        # backup. On divergence the script pushes a single datapoint
        # (value=1) to TradingSystem/Audit/AuditChainDivergence. Any
        # such datapoint in 25h is a P0: it means a backup contained a
        # tampered trade_log row that survived the SEC-12 immutable
        # trigger (superuser bypass, pg_dump injection, or a broken
        # writer that recorded the wrong hash). Treat missing data as
        # NOT BREACHING here — the verifier is the only publisher and
        # has its own dedicated freshness alarm via verify_backup.sh
        # cron failure pages SecOps directly.
        audit_chain_alarm = cw.Alarm(
            self,
            "AuditChainDivergenceAlarm",
            alarm_name=resource_name("trading-audit-chain-divergence", env_name),
            metric=cw.Metric(
                namespace="TradingSystem/Audit",
                metric_name="AuditChainDivergence",
                statistic="Sum",
                period=Duration.hours(25),
            ),
            threshold=1,
            evaluation_periods=1,
            datapoints_to_alarm=1,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
            alarm_description=(
                "trade_log SHA-256 hash chain diverged in last nightly"
                " backup verification (RECON-AUDIT-3). A row's stored"
                " event_hash does not match the recomputed value: someone"
                " or something modified trade_log bypassing SEC-12. Freeze"
                " writes, capture forensics, see runbook section"
                " 'Audit chain divergence'."
            ),
            treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
        )
        audit_chain_alarm.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

        # === OBS-4 — per-strategy empty-universe detector ===
        # The vegetative-runner alarm above only watches the aggregate
        # SignalsEvaluated metric. A single active strategy whose symbol
        # universe resolves to empty (e.g. Sprint 2 daily strategies whose
        # watchlist is gated off) executes silently with zero datapoints.
        # OBS-4 emits StrategySymbolsResolved per run dimensioned by Strategy;
        # we alarm when that drops to 0 for any active strategy. Closes R-14
        # (signal pipeline opacity) raised in Master Plan 2026-05-01.
        active_strategy_names = [
            "Bollinger Bands - Daily (Sprint 2)",
            "Bollinger Bands - Diversified (Sprint 2)",
            "SMA Crossover - Daily (Sprint 2)",
        ]
        for strat_name in active_strategy_names:
            slug = (
                strat_name.lower()
                .replace(" - ", "-")
                .replace(" ", "-")
                .replace("(", "")
                .replace(")", "")
            )
            symbols_alarm = cw.Alarm(
                self,
                f"StrategySymbolsResolvedZero-{slug}",
                alarm_name=resource_name(
                    f"trading-strategy-symbols-resolved-zero-{slug}", env_name
                ),
                metric=cw.Metric(
                    namespace="TradingSystem",
                    metric_name="StrategySymbolsResolved",
                    dimensions_map={"Strategy": strat_name},
                    statistic="Maximum",
                    period=Duration.minutes(30),
                ),
                threshold=1,
                evaluation_periods=1,
                datapoints_to_alarm=1,
                comparison_operator=cw.ComparisonOperator.LESS_THAN_THRESHOLD,
                alarm_description=(
                    f"Active strategy '{strat_name}' resolved 0 symbols in"
                    " 30 min. Inner loop is empty — no signals can ever fire."
                    " Check watchlist/universe gates in src/strategies/runner.py"
                    " and config/strategies/default.yml."
                ),
                # OBS-strategy-alarms-bizhrs: outside market hours daily strategies
                # don't run → no datapoints. With BREACHING the alarm flapped
                # OK↔ALARM at session boundaries every day. NOT_BREACHING means
                # silence is treated as healthy; the alarm only fires when a
                # datapoint is published AND it's < threshold — i.e. the
                # strategy actually ran but resolved 0 symbols.
                treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
            )
            symbols_alarm.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

        # === TRADING-P3 — funnel-collapse detector (signals>0 AND orders=0) ===
        # OBS-2 told us signals are evaluated; OBS-4 told us symbols resolved;
        # neither catches "the strategy fires signals but no orders ever leave".
        # That funnel collapse can be: risk_manager rejecting everything,
        # broker submit failing, or a code path bug. Per active strategy we
        # build a math alarm: SignalsApproved (RiskCheckOutcome dim Reason=approved)
        # > 0 over 1h while OrderSubmitOutcome (Result=submitted) == 0 over 1h.
        # Closes the second half of R-14.
        for strat_name in active_strategy_names:
            slug = (
                strat_name.lower()
                .replace(" - ", "-")
                .replace(" ", "-")
                .replace("(", "")
                .replace(")", "")
            )
            signals_metric = cw.Metric(
                namespace="TradingSystem",
                metric_name="RiskCheckOutcome",
                dimensions_map={"Strategy": strat_name, "Reason": "approved"},
                statistic="Sum",
                period=Duration.hours(1),
            )
            orders_metric = cw.Metric(
                namespace="TradingSystem",
                metric_name="OrderSubmitOutcome",
                dimensions_map={"Strategy": strat_name, "Result": "submitted"},
                statistic="Sum",
                period=Duration.hours(1),
            )
            funnel_alarm = cw.Alarm(
                self,
                f"FunnelCollapse-{slug}",
                alarm_name=resource_name(f"trading-funnel-collapse-{slug}", env_name),
                metric=cw.MathExpression(
                    expression="IF(signals > 0 AND orders < 1, 1, 0)",
                    using_metrics={"signals": signals_metric, "orders": orders_metric},
                    period=Duration.hours(1),
                    label="FunnelCollapse",
                ),
                threshold=1,
                evaluation_periods=1,
                datapoints_to_alarm=1,
                comparison_operator=cw.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
                alarm_description=(
                    f"Strategy '{strat_name}' approved >0 signals in 1h but"
                    " submitted 0 orders. Funnel collapse: check broker health,"
                    " order_manager errors, or recent risk_manager changes."
                ),
                treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
            )
            funnel_alarm.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

        # OBS-6: alarm on burst of broker_failed order submits.
        # Triggers when OrderSubmitOutcome[Result=broker_failed] >= 5 over a
        # rolling 15min window. Uses the metric's broker_failed dimension that
        # TRADING-P3 p1 introduced (cardinality validated session 5: 2 values
        # observed, submitted + broker_failed). 1 evaluation period of 15min
        # avoids paging on transient single failures while catching real
        # broker outages quickly.
        broker_failed_alarm = cw.Alarm(
            self,
            "BrokerFailedBurst",
            alarm_name=resource_name("trading-order-broker-failed-burst", env_name),
            metric=cw.Metric(
                namespace="TradingSystem",
                metric_name="OrderSubmitOutcome",
                dimensions_map={"Result": "broker_failed"},
                statistic="Sum",
                period=Duration.minutes(15),
            ),
            threshold=5,
            evaluation_periods=1,
            datapoints_to_alarm=1,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
            alarm_description=(
                "OrderSubmitOutcome[Result=broker_failed] >= 5 in 15min."
                " Likely broker outage or auth failure; check broker health,"
                " recent submit_order logs, and Alpaca status page."
            ),
            treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
        )
        broker_failed_alarm.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

        # OBS-7: alarm on slow strategy execution.
        # Triggers when MAX(StrategyRunDuration) across ANY strategy exceeds
        # 30s in two consecutive 15min windows. Catches degraded strategies
        # (slow data feeds, blocked indicators, pandas_ta regressions) before
        # they back-pressure the runner.
        #
        # Implementation notes:
        #   - Metric Math SEARCH() is not supported in MetricAlarms (rejected
        #     by CloudWatch with "SEARCH is not supported on Metric Alarms").
        #   - Metric Math `SELECT` (Metrics Insights) IS supported. We use
        #     MAX() because Insights does not expose a percentile aggregator.
        #     MAX over the full strategy fleet is strictly more sensitive
        #     than p99-per-strategy + max, which is the desired direction.
        #   - 2 consecutive 15min windows avoid paging on single-spike noise
        #     (e.g. cold cache on first run after a deploy).
        #   - Threshold 30s is conservative; healthy strategies run in <500ms
        #     (validated in worklogs).
        strategy_p99_alarm = cw.Alarm(
            self,
            "StrategyRunDurationP99",
            alarm_name=resource_name("trading-strategy-run-duration-p99", env_name),
            metric=cw.MathExpression(
                expression=('SELECT MAX("StrategyRunDuration") FROM "TradingSystem"'),
                label="StrategyRunDuration max across strategies",
                period=Duration.minutes(15),
            ),
            threshold=30_000,  # ms
            evaluation_periods=2,
            datapoints_to_alarm=2,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
            alarm_description=(
                "MAX(StrategyRunDuration) > 30s in 2 consecutive 15min "
                "windows. Investigate the slowest strategy (per-strategy "
                "metric in CloudWatch console), market data feed health, "
                "and pandas/pandas-ta indicator performance."
            ),
            treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
        )
        strategy_p99_alarm.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

        # OBS-9: alarm on collapse of approved risk-check outcomes.
        # Triggers when SUM(RiskCheckOutcome[Reason=approved]) drops below 5
        # over 30min in 2 consecutive windows. Catches:
        #   - validate_signal stuck rejecting (e.g. risk caps misconfigured),
        #   - signal generators silent (paired with broker_failed_alarm
        #     it disambiguates "no signals" vs "signals dropped at risk").
        # The metric is dimensioned by Strategy x Symbol x Reason, so we use
        # Metrics Insights to SUM across the whole fleet filtered on Reason.
        # `NOT_BREACHING` on missing data avoids alarms during off-market
        # hours when no signals are produced at all (the strategy/runner
        # alarms catch a fully broken pipeline).
        risk_approved_low_alarm = cw.Alarm(
            self,
            "RiskCheckApprovedLow",
            alarm_name=resource_name("trading-risk-check-approved-low", env_name),
            metric=cw.MathExpression(
                expression=(
                    'SELECT SUM("RiskCheckOutcome") FROM "TradingSystem" '
                    "WHERE \"Reason\" = 'approved'"
                ),
                label="RiskCheckOutcome approved (sum across fleet)",
                period=Duration.minutes(30),
            ),
            threshold=5,
            evaluation_periods=2,
            datapoints_to_alarm=2,
            comparison_operator=cw.ComparisonOperator.LESS_THAN_THRESHOLD,
            alarm_description=(
                "SUM(RiskCheckOutcome[Reason=approved]) < 5 in 2 consecutive "
                "30min windows during market hours. Investigate: (1) risk "
                "caps not too tight, (2) signal generators emitting, (3) "
                "validate_signal not silently rejecting via a regression."
            ),
            treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
        )
        risk_approved_low_alarm.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

        # OBS-10: alarm on burst of broker call errors (raw level).
        # Triggers when SUM(BrokerCallResult[Outcome=error]) > 10 across the
        # whole fleet over a rolling 10min window.
        #
        # Complementary to OBS-6 (`OrderSubmitOutcome[Result=broker_failed]`):
        #   - OBS-6 fires AFTER `submit_order` exhausts retries and reports
        #     a definitive submit failure (post-retry view).
        #   - OBS-10 fires on the RAW broker errors (timeouts, 5xx, transient
        #     rejects) including those that retries swallow. Catches degraded
        #     broker behavior earlier than OBS-6.
        #
        # The metric is dimensioned by Broker x Operation x Outcome, so we
        # use Metrics Insights to SUM across the fleet filtered on
        # Outcome='error' (`Status` is NOT a real dim — see OBS-1 emitter).
        # Using > 10 in 10min (single window) avoids paging on isolated
        # transient failures while catching real outages quickly.
        broker_error_burst_alarm = cw.Alarm(
            self,
            "BrokerCallErrorBurst",
            alarm_name=resource_name("trading-broker-call-error-burst", env_name),
            metric=cw.MathExpression(
                expression=(
                    'SELECT SUM("BrokerCallResult") FROM "TradingSystem" '
                    "WHERE \"Outcome\" = 'error'"
                ),
                label="BrokerCallResult error (sum across brokers/ops)",
                period=Duration.minutes(10),
            ),
            threshold=10,
            evaluation_periods=1,
            datapoints_to_alarm=1,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
            alarm_description=(
                "SUM(BrokerCallResult[Outcome=error]) > 10 in 10min across"
                " all brokers/operations. Indicates degraded broker behavior"
                " (timeouts, 5xx, auth failures) at the raw call level,"
                " before submit_order retries decide to give up. Cross-check"
                " with OBS-6 (broker_failed bursts) and Alpaca status page."
            ),
            treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
        )
        broker_error_burst_alarm.add_alarm_action(cw_actions.SnsAction(self.alarm_topic))

        # === CloudWatch Dashboard ===
        dashboard = cw.Dashboard(
            self,
            "TradingDashboard",
            dashboard_name=resource_name("trading-system", env_name),
            default_interval=Duration.hours(6),
        )

        # Row 1: ECS Compute
        dashboard.add_widgets(
            cw.GraphWidget(
                title="ECS CPU Utilization",
                left=[
                    ecs_service.metric_cpu_utilization(
                        period=Duration.minutes(1),
                        statistic="Average",
                    )
                ],
                width=8,
            ),
            cw.GraphWidget(
                title="ECS Memory Utilization",
                left=[
                    ecs_service.metric_memory_utilization(
                        period=Duration.minutes(1),
                        statistic="Average",
                    )
                ],
                width=8,
            ),
            cw.SingleValueWidget(
                title="Running Tasks",
                metrics=[
                    cw.Metric(
                        namespace="AWS/ECS",
                        metric_name="RunningTaskCount",
                        dimensions_map={
                            "ClusterName": "trading-cluster",
                            "ServiceName": "trading-app",
                        },
                        period=Duration.minutes(1),
                        statistic="Average",
                    )
                ],
                width=8,
            ),
        )

        # Row 2: ALB Traffic
        alb_dims = {"LoadBalancer": alb_full_name}
        dashboard.add_widgets(
            cw.GraphWidget(
                title="ALB Request Count",
                left=[
                    cw.Metric(
                        namespace="AWS/ApplicationELB",
                        metric_name="RequestCount",
                        dimensions_map=alb_dims,
                        period=Duration.minutes(1),
                        statistic="Sum",
                    )
                ],
                width=8,
            ),
            cw.GraphWidget(
                title="ALB Response Time",
                left=[
                    cw.Metric(
                        namespace="AWS/ApplicationELB",
                        metric_name="TargetResponseTime",
                        dimensions_map=alb_dims,
                        period=Duration.minutes(1),
                        statistic="Average",
                    )
                ],
                width=8,
            ),
            cw.GraphWidget(
                title="ALB HTTP Errors",
                left=[
                    cw.Metric(
                        namespace="AWS/ApplicationELB",
                        metric_name="HTTPCode_Target_5XX_Count",
                        dimensions_map=alb_dims,
                        period=Duration.minutes(5),
                        statistic="Sum",
                        color="#d62728",
                    ),
                    cw.Metric(
                        namespace="AWS/ApplicationELB",
                        metric_name="HTTPCode_Target_4XX_Count",
                        dimensions_map=alb_dims,
                        period=Duration.minutes(5),
                        statistic="Sum",
                        color="#ff7f0e",
                    ),
                ],
                width=8,
            ),
        )

        # Row 3: Database & Cache
        dashboard.add_widgets(
            cw.GraphWidget(
                title="RDS CPU",
                left=[
                    cw.Metric(
                        namespace="AWS/RDS",
                        metric_name="CPUUtilization",
                        dimensions_map={"DBInstanceIdentifier": "trading-db"},
                        period=Duration.minutes(5),
                        statistic="Average",
                    )
                ],
                width=8,
            ),
            cw.GraphWidget(
                title="RDS Connections",
                left=[
                    cw.Metric(
                        namespace="AWS/RDS",
                        metric_name="DatabaseConnections",
                        dimensions_map={"DBInstanceIdentifier": "trading-db"},
                        period=Duration.minutes(1),
                        statistic="Sum",
                    )
                ],
                width=8,
            ),
            cw.GraphWidget(
                title="RDS Free Storage (GB)",
                left=[
                    cw.Metric(
                        namespace="AWS/RDS",
                        metric_name="FreeStorageSpace",
                        dimensions_map={"DBInstanceIdentifier": "trading-db"},
                        period=Duration.minutes(5),
                        statistic="Average",
                    )
                ],
                width=8,
            ),
        )

        # Row 3.5: Redis (REDIS-5) — health + cache effectiveness.
        if redis_cluster_id:
            redis_dims = {"CacheClusterId": redis_cluster_id}
            dashboard.add_widgets(
                cw.GraphWidget(
                    title="Redis CPU / Memory %",
                    left=[
                        cw.Metric(
                            namespace="AWS/ElastiCache",
                            metric_name="CPUUtilization",
                            dimensions_map=redis_dims,
                            period=Duration.minutes(5),
                            statistic="Average",
                            label="CPU %",
                        ),
                        cw.Metric(
                            namespace="AWS/ElastiCache",
                            metric_name="DatabaseMemoryUsagePercentage",
                            dimensions_map=redis_dims,
                            period=Duration.minutes(5),
                            statistic="Average",
                            label="Memory %",
                            color="#ff7f0e",
                        ),
                    ],
                    width=8,
                ),
                cw.GraphWidget(
                    title="Redis Connections / Evictions",
                    left=[
                        cw.Metric(
                            namespace="AWS/ElastiCache",
                            metric_name="CurrConnections",
                            dimensions_map=redis_dims,
                            period=Duration.minutes(1),
                            statistic="Maximum",
                            label="connections",
                        ),
                    ],
                    right=[
                        cw.Metric(
                            namespace="AWS/ElastiCache",
                            metric_name="Evictions",
                            dimensions_map=redis_dims,
                            period=Duration.minutes(5),
                            statistic="Sum",
                            label="evictions",
                            color="#d62728",
                        ),
                    ],
                    width=8,
                ),
                cw.GraphWidget(
                    title="Cache Hit / Miss (price)",
                    left=[
                        cw.Metric(
                            namespace="TradingSystem",
                            metric_name="RedisCacheHit",
                            dimensions_map={"Key": "price"},
                            period=Duration.minutes(5),
                            statistic="Sum",
                            label="hits",
                            color="#2ca02c",
                        ),
                        cw.Metric(
                            namespace="TradingSystem",
                            metric_name="RedisCacheMiss",
                            dimensions_map={"Key": "price"},
                            period=Duration.minutes(5),
                            statistic="Sum",
                            label="misses",
                            color="#d62728",
                        ),
                    ],
                    width=8,
                ),
            )

        # Row 4: Trading Metrics (Custom)
        trading_ns = "TradingSystem"
        dashboard.add_widgets(
            cw.GraphWidget(
                title="Portfolio Equity",
                left=[
                    cw.Metric(
                        namespace=trading_ns,
                        metric_name="Equity",
                        period=Duration.minutes(5),
                        statistic="Average",
                        color="#2ca02c",
                    ),
                ],
                width=8,
            ),
            cw.GraphWidget(
                title="Open Positions",
                left=[
                    cw.Metric(
                        namespace=trading_ns,
                        metric_name="OpenPositions",
                        period=Duration.minutes(5),
                        statistic="Maximum",
                    ),
                ],
                width=8,
            ),
            cw.GraphWidget(
                title="Signals & Orders",
                left=[
                    cw.Metric(
                        namespace=trading_ns,
                        metric_name="SignalsGenerated",
                        period=Duration.hours(1),
                        statistic="Sum",
                        color="#1f77b4",
                        label="Signals",
                    ),
                    cw.Metric(
                        namespace=trading_ns,
                        metric_name="Orders",
                        period=Duration.hours(1),
                        statistic="Sum",
                        color="#ff7f0e",
                        label="Orders",
                    ),
                    cw.Metric(
                        namespace=trading_ns,
                        metric_name="SignalsRejected",
                        period=Duration.hours(1),
                        statistic="Sum",
                        color="#d62728",
                        label="Rejected",
                    ),
                ],
                width=8,
            ),
        )

        # Row 5: Strategy Performance
        dashboard.add_widgets(
            cw.GraphWidget(
                title="Strategy Run Duration (ms)",
                left=[
                    cw.Metric(
                        namespace=trading_ns,
                        metric_name="StrategyRunDuration",
                        period=Duration.minutes(5),
                        statistic="Average",
                    ),
                ],
                width=12,
            ),
            cw.GraphWidget(
                title="Total P&L",
                left=[
                    cw.Metric(
                        namespace=trading_ns,
                        metric_name="TotalPnL",
                        period=Duration.minutes(5),
                        statistic="Average",
                        color="#2ca02c",
                        label="Total P&L",
                    ),
                    cw.Metric(
                        namespace=trading_ns,
                        metric_name="RealizedPnL",
                        period=Duration.minutes(5),
                        statistic="Average",
                        color="#1f77b4",
                        label="Realized",
                    ),
                    cw.Metric(
                        namespace=trading_ns,
                        metric_name="UnrealizedPnL",
                        period=Duration.minutes(5),
                        statistic="Average",
                        color="#ff7f0e",
                        label="Unrealized",
                    ),
                ],
                width=12,
            ),
        )

        # Row 6: Broker Observability (OBS-3)
        # Built on metrics emitted by record_broker_call (OBS-1) and
        # record_signal_evaluated (OBS-2). Aggregates by Broker dim.
        broker_dur = "BrokerCallDuration"
        broker_res = "BrokerCallResult"
        dashboard.add_widgets(
            cw.GraphWidget(
                title="Broker Latency p50/p95/p99 (ms)",
                left=[
                    cw.Metric(
                        namespace=trading_ns,
                        metric_name=broker_dur,
                        period=Duration.minutes(5),
                        statistic="p50",
                        label="p50",
                    ),
                    cw.Metric(
                        namespace=trading_ns,
                        metric_name=broker_dur,
                        period=Duration.minutes(5),
                        statistic="p95",
                        label="p95",
                        color="#ff7f0e",
                    ),
                    cw.Metric(
                        namespace=trading_ns,
                        metric_name=broker_dur,
                        period=Duration.minutes(5),
                        statistic="p99",
                        label="p99",
                        color="#d62728",
                    ),
                ],
                width=12,
            ),
            cw.GraphWidget(
                title="Broker Calls (success vs error)",
                left=[
                    cw.Metric(
                        namespace=trading_ns,
                        metric_name=broker_res,
                        dimensions_map={"Outcome": "success"},
                        period=Duration.minutes(5),
                        statistic="Sum",
                        label="success",
                        color="#2ca02c",
                    ),
                    cw.Metric(
                        namespace=trading_ns,
                        metric_name=broker_res,
                        dimensions_map={"Outcome": "error"},
                        period=Duration.minutes(5),
                        statistic="Sum",
                        label="error",
                        color="#d62728",
                    ),
                ],
                width=12,
            ),
        )

        # Row 7: Signal Evaluation Heartbeat (OBS-2)
        # #206 fix (2026-05-18): same root cause as the alarm — the bare
        # cw.Metric resolves to a never-published aggregate stream because
        # ``record_signal_evaluated`` always tags Strategy/Symbol/Outcome.
        # SEARCH expression sums every dimensioned series.
        dashboard.add_widgets(
            cw.GraphWidget(
                title="Signals Evaluated (heartbeat)",
                left=[
                    cw.MathExpression(
                        expression=(
                            "SEARCH('{TradingSystem,Strategy,Symbol,Outcome} "
                            "MetricName=\"SignalsEvaluated\"', 'Sum', 300)"
                        ),
                        label="",
                        period=Duration.minutes(5),
                    ),
                ],
                stacked=True,
                width=24,
            ),
        )

        # Row 7.5: Risk + Order Funnel (TRADING-P3 p2)
        # Uses SEARCH expressions to group by the Reason / Result dimension
        # across every strategy + symbol pair. Auto-discovers new strategies
        # without dashboard changes.
        dashboard.add_widgets(
            cw.GraphWidget(
                title="Risk Check Outcome by Reason (TRADING-P3)",
                left=[
                    cw.MathExpression(
                        expression=(
                            "SEARCH('{TradingSystem,Reason,Strategy,Symbol} "
                            "MetricName=\"RiskCheckOutcome\"', 'Sum', 300)"
                        ),
                        label="",
                        period=Duration.minutes(5),
                    ),
                ],
                stacked=True,
                width=12,
            ),
            cw.GraphWidget(
                title="Order Submit Outcome by Result (TRADING-P3)",
                left=[
                    cw.MathExpression(
                        expression=(
                            "SEARCH('{TradingSystem,Result,Strategy,Symbol} "
                            "MetricName=\"OrderSubmitOutcome\"', 'Sum', 300)"
                        ),
                        label="",
                        period=Duration.minutes(5),
                    ),
                ],
                stacked=True,
                width=12,
            ),
        )

        # Row 8: Alarm Status
        dashboard.add_widgets(
            cw.AlarmStatusWidget(
                title="Alarm Status",
                alarms=[
                    cpu_alarm,
                    memory_alarm,
                    alb_5xx_alarm,
                    no_tasks_alarm,
                    broker_latency_alarm,
                    signals_evaluated_alarm,
                    *self.redis_alarms,
                ],
                width=24,
            ),
        )

        # === CloudWatch Insights Saved Queries (P14) ===
        # Pre-built queries for fast incident debugging.

        logs.QueryDefinition(
            self,
            "FailedOrdersQuery",
            query_definition_name="Trading — Failed orders",
            query_string=logs.QueryString(
                fields=["@timestamp", "@message"],
                filter_statements=["@message like /order_submission_failed|order_rejected/"],
                sort="@timestamp desc",
                limit=50,
            ),
        )

        logs.QueryDefinition(
            self,
            "ExitsTriggeredQuery",
            query_definition_name="Trading — Exits triggered",
            query_string=logs.QueryString(
                fields=["@timestamp", "@message"],
                filter_statements=["@message like /exit_triggered/"],
                sort="@timestamp desc",
                limit=50,
            ),
        )

        logs.QueryDefinition(
            self,
            "CircuitBreakerQuery",
            query_definition_name="Trading — Circuit breaker activations",
            query_string=logs.QueryString(
                fields=["@timestamp", "@message"],
                filter_statements=["@message like /circuit_breaker/"],
                sort="@timestamp desc",
                limit=50,
            ),
        )

        logs.QueryDefinition(
            self,
            "ErrorsByComponentQuery",
            query_definition_name="Trading — Errors last hour",
            query_string=logs.QueryString(
                fields=["@timestamp", "@message"],
                filter_statements=["@message like /ERROR/"],
                sort="@timestamp desc",
                limit=100,
            ),
        )

        logs.QueryDefinition(
            self,
            "StrategyRunDurationQuery",
            query_definition_name="Trading — Strategy run durations",
            query_string=logs.QueryString(
                fields=["@timestamp", "@message"],
                filter_statements=["@message like /strategy_run_completed/"],
                parse_statements=['"duration_ms":*, as duration'],
                sort="@timestamp desc",
                limit=100,
            ),
        )
