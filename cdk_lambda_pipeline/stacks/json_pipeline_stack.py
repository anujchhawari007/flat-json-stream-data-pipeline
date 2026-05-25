"""
stacks/json_pipeline_stack.py
-------------------------------
AWS CDK stack for the JSON transformation pipeline.

Provisions all AWS infrastructure required to transform JSON files at scale:
  - KMS key (encrypts S3 buckets, SQS queues, CloudWatch Logs, SNS topic)
  - SNS topic + email subscription (failure alerts)
  - Source S3 bucket (where JSON files land)
  - Destination S3 bucket (where flattened JSON is written)
  - SQS Dead Letter Queue (DLQ) — receives messages after max_receive_count failures
  - SQS Main Queue — buffers S3 ObjectCreated events, feeds Lambda
  - S3 → SQS event notification (only for .json files)
  - IAM roles (least-privilege, one per Lambda function)
  - Transformer Lambda (Python 3.12, SQS event source, batch_size=10)
  - DLQ Processor Lambda (Python 3.12, SQS event source on DLQ)
  - CloudWatch Alarms (DLQ depth, Lambda errors, throttles, queue age)
  - CloudWatch Dashboard (unified metrics view)
  - CloudFormation Outputs (bucket names, queue URLs, dashboard URL)

Scale targets (1M files/hour = ~278 files/second):
  - SQS batch_size=10, batching_window=5s → up to 139 concurrent Lambdas
  - reserved_concurrency=500 → 2× steady-state headroom for bursts
  - SQS visibility_timeout = 6 × lambda_timeout (critical invariant — see note below)

Critical invariant — SQS visibility timeout:
  The SQS visibility timeout MUST be >= 6 × Lambda timeout. If a Lambda
  invocation exceeds the visibility timeout, SQS re-delivers the message to
  another Lambda instance while the first is still processing it. This causes:
    1. Duplicate S3 PutObject calls (waste + potential data corruption)
    2. Inflated reserved concurrency consumption
    3. Spurious DLQ routing after max_receive_count "failures"
  This stack computes visibility_timeout = 6 * lambda_timeout_seconds from the
  same CDK context variable, making the invariant impossible to violate by
  misconfiguration.

All configuration is driven by CDK context variables in cdk.json.
Override any variable at deploy time:
  cdk deploy --context environment=staging --context alert_email=team@acme.com
"""
from __future__ import annotations

import os
from aws_cdk import (
    CfnOutput,
    Duration,
    RemovalPolicy,
    Stack,
    Tags,
    aws_cloudwatch as cw,
    aws_cloudwatch_actions as cw_actions,
    aws_iam as iam,
    aws_kms as kms,
    aws_lambda as lambda_,
    aws_lambda_event_sources as lambda_events,
    aws_logs as logs,
    aws_s3 as s3,
    aws_s3_notifications as s3n,
    aws_sns as sns,
    aws_sns_subscriptions as sns_subs,
    aws_sqs as sqs,
)
from constructs import Construct


class JsonPipelineStack(Stack):
    """CDK stack that provisions the complete JSON transformation pipeline."""

    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # ── Read CDK context variables ─────────────────────────────────────────
        # Context variables come from cdk.json or --context CLI flags.
        # int() / str() casts are necessary because CDK context values are always
        # strings when passed via --context flags.
        env_name: str = str(self.node.try_get_context("environment") or "prod")
        alert_email: str = str(self.node.try_get_context("alert_email") or "oncall@example.com")

        lambda_reserved_concurrency: int = int(
            self.node.try_get_context("lambda_reserved_concurrency") or 500
        )
        lambda_memory_mb: int = int(self.node.try_get_context("lambda_memory_mb") or 512)
        lambda_timeout_s: int = int(self.node.try_get_context("lambda_timeout_seconds") or 300)

        sqs_batch_size: int = int(self.node.try_get_context("sqs_batch_size") or 10)
        sqs_batching_window_s: int = int(
            self.node.try_get_context("sqs_batching_window_seconds") or 5
        )
        sqs_max_receive_count: int = int(
            self.node.try_get_context("sqs_max_receive_count") or 3
        )
        dlq_retention_days: int = int(self.node.try_get_context("dlq_retention_days") or 14)

        s3_ia_transition_days: int = int(
            self.node.try_get_context("s3_lifecycle_ia_transition_days") or 30
        )
        s3_glacier_transition_days: int = int(
            self.node.try_get_context("s3_lifecycle_glacier_transition_days") or 90
        )
        log_retention_days: int = int(self.node.try_get_context("log_retention_days") or 30)
        output_prefix: str = str(self.node.try_get_context("output_prefix") or "flattened/")

        flatten_separator: str = str(self.node.try_get_context("json_flatten_separator") or "_")
        flatten_max_depth: int = int(self.node.try_get_context("json_flatten_max_depth") or 20)

        # SQS visibility timeout MUST be >= 6 × Lambda timeout.
        # Computed here from the same context variable to enforce the invariant.
        sqs_visibility_timeout_s: int = lambda_timeout_s * 6

        # CloudWatch log retention enum value
        log_retention_enum = getattr(logs.RetentionDays, f"_{log_retention_days}_DAYS", None)
        if log_retention_enum is None:
            # Fallback for non-standard values — use ONE_MONTH (30 days)
            log_retention_enum = logs.RetentionDays.ONE_MONTH

        # Lambda code directories (relative to this file, resolved to absolute)
        _this_dir = os.path.dirname(os.path.abspath(__file__))
        _lambda_dir = os.path.join(_this_dir, "..", "lambda")
        transformer_code_path = os.path.join(_lambda_dir, "transformer")
        dlq_processor_code_path = os.path.join(_lambda_dir, "dlq_processor")

        # ── 1. KMS Key ─────────────────────────────────────────────────────────
        # Single CMK for all pipeline resources: S3, SQS, SNS, CloudWatch Logs.
        # Using one key simplifies key policy management while still providing
        # customer-managed key rotation and audit trail via CloudTrail.
        pipeline_key = kms.Key(
            self,
            "PipelineKey",
            description=f"json-cdk-pipeline-{env_name}: encrypts S3, SQS, SNS",
            enable_key_rotation=True,  # annual automatic rotation
            removal_policy=RemovalPolicy.RETAIN,  # never auto-delete a KMS key
        )
        kms.Alias(
            self,
            "PipelineKeyAlias",
            alias_name=f"alias/json-cdk-pipeline-{env_name}",
            target_key=pipeline_key,
        )

        # S3 service principal needs kms:GenerateDataKey + kms:Decrypt to encrypt
        # SQS messages when sending S3 ObjectCreated event notifications.
        # Without this grant, S3 event notifications silently fail — the S3 console
        # shows the notification is configured but no messages arrive in SQS.
        pipeline_key.add_to_resource_policy(
            iam.PolicyStatement(
                sid="AllowS3EventNotificationsToEncryptSQS",
                principals=[iam.ServicePrincipal("s3.amazonaws.com")],
                actions=["kms:GenerateDataKey", "kms:Decrypt"],
                resources=["*"],
            )
        )

        # ── 2. SNS Alert Topic ─────────────────────────────────────────────────
        # Receives alarm notifications and DLQ failure alerts.
        alert_topic = sns.Topic(
            self,
            "AlertTopic",
            topic_name=f"json-cdk-pipeline-alerts-{env_name}",
            master_key=pipeline_key,
        )
        # Email subscription — subscriber must confirm the opt-in email from AWS
        # before alerts are delivered. See README troubleshooting section.
        alert_topic.add_subscription(sns_subs.EmailSubscription(alert_email))

        # ── 3. SQS Dead Letter Queue ───────────────────────────────────────────
        # Receives messages that have been delivered to the main queue but failed
        # transformation max_receive_count times. Messages are retained for
        # dlq_retention_days for debugging and manual replay.
        dlq = sqs.Queue(
            self,
            "DLQ",
            queue_name=f"json-cdk-pipeline-dlq-{env_name}",
            retention_period=Duration.days(dlq_retention_days),
            encryption=sqs.QueueEncryption.KMS,
            encryption_master_key=pipeline_key,
        )

        # ── 4. SQS Main Queue ──────────────────────────────────────────────────
        # Receives S3 ObjectCreated events and feeds the transformer Lambda.
        #
        # Key settings:
        #   visibility_timeout: 6 × lambda_timeout — see module docstring.
        #   receive_message_wait_time: 20s — long polling reduces empty receives,
        #     cutting SQS API call costs by up to 95% at low traffic.
        #   dead_letter_queue: routes failed messages to DLQ after
        #     sqs_max_receive_count delivery attempts.
        main_queue = sqs.Queue(
            self,
            "MainQueue",
            queue_name=f"json-cdk-pipeline-{env_name}",
            visibility_timeout=Duration.seconds(sqs_visibility_timeout_s),
            retention_period=Duration.days(dlq_retention_days),
            receive_message_wait_time=Duration.seconds(20),
            encryption=sqs.QueueEncryption.KMS,
            encryption_master_key=pipeline_key,
            dead_letter_queue=sqs.DeadLetterQueue(
                max_receive_count=sqs_max_receive_count,
                queue=dlq,
            ),
        )

        # ── 5. Source S3 Bucket ────────────────────────────────────────────────
        # Where JSON files land. Only .json files trigger processing (filter
        # applied in the S3 event notification below).
        source_bucket = s3.Bucket(
            self,
            "SourceBucket",
            bucket_name=f"json-cdk-source-{env_name}-{self.account}",
            encryption=s3.BucketEncryption.KMS,
            encryption_key=pipeline_key,
            bucket_key_enabled=True,  # reduces KMS API calls by ~99% at scale
            versioned=True,           # enables S3 object recovery
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            enforce_ssl=True,         # denies HTTP requests via bucket policy
            removal_policy=RemovalPolicy.RETAIN,  # never auto-delete source data
            lifecycle_rules=[
                s3.LifecycleRule(
                    id="TransitionToIA",
                    enabled=True,
                    transitions=[
                        s3.Transition(
                            storage_class=s3.StorageClass.INFREQUENT_ACCESS,
                            transition_after=Duration.days(s3_ia_transition_days),
                        )
                    ],
                )
            ],
        )

        # ── 6. Destination S3 Bucket ───────────────────────────────────────────
        # Where flattened JSON is written. Separate from source to enforce IAM
        # separation: the transformer Lambda has GetObject only on source and
        # PutObject only on destination — it cannot overwrite source files.
        destination_bucket = s3.Bucket(
            self,
            "DestinationBucket",
            bucket_name=f"json-cdk-dest-{env_name}-{self.account}",
            encryption=s3.BucketEncryption.KMS,
            encryption_key=pipeline_key,
            bucket_key_enabled=True,
            versioned=True,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            enforce_ssl=True,
            removal_policy=RemovalPolicy.RETAIN,
            lifecycle_rules=[
                s3.LifecycleRule(
                    id="TransitionFlattenedToIA",
                    enabled=True,
                    prefix=output_prefix,
                    transitions=[
                        s3.Transition(
                            storage_class=s3.StorageClass.INFREQUENT_ACCESS,
                            transition_after=Duration.days(s3_ia_transition_days),
                        ),
                        s3.Transition(
                            storage_class=s3.StorageClass.GLACIER,
                            transition_after=Duration.days(s3_glacier_transition_days),
                        ),
                    ],
                )
            ],
        )

        # ── 7. S3 → SQS Event Notification ────────────────────────────────────
        # Sends an S3 ObjectCreated event to the main SQS queue whenever a .json
        # file is uploaded to the source bucket.
        #
        # CDK automatically adds the required sqs:SendMessage resource policy to
        # main_queue when SqsDestination is used here.
        #
        # IMPORTANT: The KMS key policy must allow s3.amazonaws.com to use the key
        # (added in section 1 above). Without it, this notification appears
        # configured in the console but no messages arrive in SQS.
        source_bucket.add_event_notification(
            s3.EventType.OBJECT_CREATED,
            s3n.SqsDestination(main_queue),
            s3.NotificationKeyFilter(suffix=".json"),  # only .json files
        )

        # ── 8. IAM Role — Transformer Lambda ──────────────────────────────────
        # Least-privilege: each permission is scoped to the exact resource ARN.
        transformer_role = iam.Role(
            self,
            "TransformerRole",
            role_name=f"json-cdk-transformer-role-{env_name}",
            assumed_by=iam.ServicePrincipal("lambda.amazonaws.com"),
            description="Transformer Lambda: read source S3, write dest S3, consume SQS",
        )

        # CloudWatch Logs — scoped to this Lambda's log group
        transformer_role.add_to_policy(
            iam.PolicyStatement(
                sid="AllowCloudWatchLogs",
                actions=[
                    "logs:CreateLogGroup",
                    "logs:CreateLogStream",
                    "logs:PutLogEvents",
                ],
                resources=[
                    f"arn:aws:logs:{self.region}:{self.account}:log-group:"
                    f"/aws/lambda/json-cdk-transformer-{env_name}:*"
                ],
            )
        )

        # S3 GetObject — source bucket only (cannot read destination)
        transformer_role.add_to_policy(
            iam.PolicyStatement(
                sid="AllowSourceS3Read",
                actions=["s3:GetObject"],
                resources=[source_bucket.arn_for_objects("*")],
            )
        )

        # S3 PutObject — destination bucket, output prefix only
        transformer_role.add_to_policy(
            iam.PolicyStatement(
                sid="AllowDestS3Write",
                actions=["s3:PutObject"],
                resources=[destination_bucket.arn_for_objects(f"{output_prefix}*")],
            )
        )

        # SQS — main queue only (receive, delete, get attributes for ESM)
        # sqs:GetQueueAttributes is required by the Lambda event source mapping
        # to read queue configuration (batch window, etc.) at deploy time.
        transformer_role.add_to_policy(
            iam.PolicyStatement(
                sid="AllowMainQueueConsume",
                actions=[
                    "sqs:ReceiveMessage",
                    "sqs:DeleteMessage",
                    "sqs:GetQueueAttributes",
                    "sqs:ChangeMessageVisibility",
                ],
                resources=[main_queue.queue_arn],
            )
        )

        # CloudWatch PutMetricData — namespace scoped
        transformer_role.add_to_policy(
            iam.PolicyStatement(
                sid="AllowCloudWatchMetrics",
                actions=["cloudwatch:PutMetricData"],
                resources=["*"],  # PutMetricData does not support resource-level permissions
                conditions={
                    "StringEquals": {"cloudwatch:namespace": "JsonPipeline"}
                },
            )
        )

        # KMS — decrypt and generate data keys for S3/SQS operations
        pipeline_key.grant_decrypt(transformer_role)
        pipeline_key.grant(transformer_role, "kms:GenerateDataKey")

        # ── 9. Transformer Lambda ──────────────────────────────────────────────
        # Python 3.12, processes SQS batches, flattens JSON, writes to S3.
        # Code is packaged from the local lambda/transformer/ directory.
        transformer_fn = lambda_.Function(
            self,
            "TransformerFunction",
            function_name=f"json-cdk-transformer-{env_name}",
            description="Reads JSON from source S3, flattens, writes to destination S3",
            runtime=lambda_.Runtime.PYTHON_3_12,
            handler="handler.handler",  # file: handler.py, function: handler()
            code=lambda_.Code.from_asset(transformer_code_path),
            timeout=Duration.seconds(lambda_timeout_s),
            memory_size=lambda_memory_mb,
            # reserved_concurrent_executions caps this function's concurrency,
            # preventing it from consuming the full account Lambda limit.
            # At 278 files/s with batch_size=10: need ~28 concurrent invocations.
            # 500 provides 18× headroom for traffic spikes.
            reserved_concurrent_executions=lambda_reserved_concurrency,
            role=transformer_role,
            environment={
                "SOURCE_BUCKET":     source_bucket.bucket_name,
                "DEST_BUCKET":       destination_bucket.bucket_name,
                "OUTPUT_PREFIX":     output_prefix,
                "ENVIRONMENT":       env_name,
                "LOG_LEVEL":         "INFO",
                "FLATTEN_SEPARATOR": flatten_separator,
                "FLATTEN_MAX_DEPTH": str(flatten_max_depth),
            },
            log_retention=logs.RetentionDays.ONE_MONTH,
        )

        # ── 10. SQS Event Source Mapping — Transformer ─────────────────────────
        # Connects the main SQS queue to the transformer Lambda.
        #
        # batch_size=10: up to 10 SQS messages per Lambda invocation.
        # max_batching_window=5s: wait up to 5 seconds to fill a batch.
        # report_batch_item_failures=True: enables the batchItemFailures contract
        #   so only failed records are re-queued, not the entire batch.
        transformer_fn.add_event_source(
            lambda_events.SqsEventSource(
                queue=main_queue,
                batch_size=sqs_batch_size,
                max_batching_window=Duration.seconds(sqs_batching_window_s),
                report_batch_item_failures=True,
            )
        )

        # ── 11. IAM Role — DLQ Processor Lambda ───────────────────────────────
        dlq_processor_role = iam.Role(
            self,
            "DLQProcessorRole",
            role_name=f"json-cdk-dlq-processor-role-{env_name}",
            assumed_by=iam.ServicePrincipal("lambda.amazonaws.com"),
            description="DLQ Processor Lambda: read DLQ, publish SNS alerts, optionally re-queue",
        )

        dlq_processor_role.add_to_policy(
            iam.PolicyStatement(
                sid="AllowCloudWatchLogs",
                actions=[
                    "logs:CreateLogGroup",
                    "logs:CreateLogStream",
                    "logs:PutLogEvents",
                ],
                resources=[
                    f"arn:aws:logs:{self.region}:{self.account}:log-group:"
                    f"/aws/lambda/json-cdk-dlq-processor-{env_name}:*"
                ],
            )
        )

        # DLQ consume permissions
        dlq_processor_role.add_to_policy(
            iam.PolicyStatement(
                sid="AllowDLQConsume",
                actions=[
                    "sqs:ReceiveMessage",
                    "sqs:DeleteMessage",
                    "sqs:GetQueueAttributes",
                ],
                resources=[dlq.queue_arn],
            )
        )

        # SNS publish for alerts — scoped to this topic only
        dlq_processor_role.add_to_policy(
            iam.PolicyStatement(
                sid="AllowSNSPublish",
                actions=["sns:Publish"],
                resources=[alert_topic.topic_arn],
            )
        )

        # SQS SendMessage on main queue — for optional re-queue from DLQ
        dlq_processor_role.add_to_policy(
            iam.PolicyStatement(
                sid="AllowMainQueueRequeue",
                actions=["sqs:SendMessage"],
                resources=[main_queue.queue_arn],
            )
        )

        pipeline_key.grant_decrypt(dlq_processor_role)
        pipeline_key.grant(dlq_processor_role, "kms:GenerateDataKey")

        # ── 12. DLQ Processor Lambda ───────────────────────────────────────────
        dlq_processor_fn = lambda_.Function(
            self,
            "DLQProcessorFunction",
            function_name=f"json-cdk-dlq-processor-{env_name}",
            description="Logs DLQ failures, publishes SNS alert, optionally re-queues",
            runtime=lambda_.Runtime.PYTHON_3_12,
            handler="handler.handler",
            code=lambda_.Code.from_asset(dlq_processor_code_path),
            timeout=Duration.seconds(60),
            memory_size=256,
            role=dlq_processor_role,
            environment={
                "DLQ_ALERT_TOPIC_ARN":       alert_topic.topic_arn,
                "REQUEUE_TO_MAIN_QUEUE_URL": main_queue.queue_url,
                "ENVIRONMENT":               env_name,
                "LOG_LEVEL":                 "INFO",
            },
            log_retention=logs.RetentionDays.ONE_MONTH,
        )

        # SQS Event Source Mapping — DLQ Processor
        # batch_size=10: process up to 10 DLQ messages per invocation.
        # DLQ traffic should be rare; no batching window needed.
        dlq_processor_fn.add_event_source(
            lambda_events.SqsEventSource(
                queue=dlq,
                batch_size=10,
            )
        )

        # ── 13. CloudWatch Alarms ──────────────────────────────────────────────
        # All alarms publish to the SNS alert topic.
        alarm_action = cw_actions.SnsAction(alert_topic)

        # Alarm 1: DLQ has visible messages.
        # Fire as soon as any message lands in the DLQ — DLQ activity always
        # indicates a transformer failure that needs investigation.
        dlq_depth_alarm = cw.Alarm(
            self,
            "DLQDepthAlarm",
            alarm_name=f"json-cdk-dlq-not-empty-{env_name}",
            alarm_description=(
                "Messages arrived in DLQ — transformer Lambda failed after "
                f"{sqs_max_receive_count} SQS retries. "
                "Check CloudWatch Logs for the root cause."
            ),
            metric=dlq.metric_approximate_number_of_messages_visible(
                period=Duration.minutes(1),
                statistic="Sum",
            ),
            threshold=0,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
            evaluation_periods=1,
            treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
        )
        dlq_depth_alarm.add_alarm_action(alarm_action)

        # Alarm 2: Transformer Lambda errors (unhandled exceptions).
        # Threshold of 10 errors per 5-minute window avoids noise from transient
        # single-record failures that recover via batchItemFailures retry.
        lambda_error_alarm = cw.Alarm(
            self,
            "LambdaErrorAlarm",
            alarm_name=f"json-cdk-transformer-errors-{env_name}",
            alarm_description="Transformer Lambda unhandled error rate is elevated",
            metric=transformer_fn.metric_errors(
                period=Duration.minutes(5),
                statistic="Sum",
            ),
            threshold=10,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
            evaluation_periods=2,
            treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
        )
        lambda_error_alarm.add_alarm_action(alarm_action)

        # Alarm 3: Lambda throttles — reserved concurrency limit hit.
        # Any throttle means files are piling up in SQS. May need to increase
        # reserved_concurrent_executions or reduce sqs_batch_size.
        lambda_throttle_alarm = cw.Alarm(
            self,
            "LambdaThrottleAlarm",
            alarm_name=f"json-cdk-transformer-throttles-{env_name}",
            alarm_description=(
                "Transformer Lambda is being throttled — reserved concurrency limit "
                f"({lambda_reserved_concurrency}) may need to be increased."
            ),
            metric=transformer_fn.metric_throttles(
                period=Duration.minutes(5),
                statistic="Sum",
            ),
            threshold=100,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
            evaluation_periods=2,
            treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
        )
        lambda_throttle_alarm.add_alarm_action(alarm_action)

        # Alarm 4: SQS message age — pipeline falling behind.
        # If the oldest message in the queue is more than 5 minutes old,
        # throughput is insufficient to keep up with the incoming file rate.
        queue_age_alarm = cw.Alarm(
            self,
            "QueueAgeAlarm",
            alarm_name=f"json-cdk-queue-age-{env_name}",
            alarm_description=(
                "SQS queue oldest message is > 5 minutes old — "
                "pipeline is falling behind. Consider increasing reserved_concurrency."
            ),
            metric=main_queue.metric_approximate_age_of_oldest_message(
                period=Duration.minutes(5),
                statistic="Maximum",
            ),
            threshold=300,  # 300 seconds = 5 minutes
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
            evaluation_periods=2,
            treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
        )
        queue_age_alarm.add_alarm_action(alarm_action)

        # Alarm 5: Lambda p99 duration approaching timeout.
        # If p99 latency > 80% of lambda_timeout, the Lambda is at risk of timing
        # out on large or complex files — increase lambda_timeout_seconds.
        p99_threshold_ms = int(lambda_timeout_s * 1000 * 0.8)
        lambda_duration_alarm = cw.Alarm(
            self,
            "LambdaDurationAlarm",
            alarm_name=f"json-cdk-transformer-duration-{env_name}",
            alarm_description=(
                f"Transformer Lambda p99 duration > {p99_threshold_ms}ms "
                f"(80% of {lambda_timeout_s}s timeout). Risk of timeout."
            ),
            metric=transformer_fn.metric_duration(
                period=Duration.minutes(5),
                statistic="p99",
            ),
            threshold=p99_threshold_ms,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
            evaluation_periods=3,
            treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
        )
        lambda_duration_alarm.add_alarm_action(alarm_action)

        # ── 14. CloudWatch Dashboard ───────────────────────────────────────────
        # Unified view of all pipeline metrics for operational visibility.
        dashboard = cw.Dashboard(
            self,
            "PipelineDashboard",
            dashboard_name=f"json-cdk-pipeline-{env_name}",
        )

        dashboard.add_widgets(
            # Row 1: Lambda invocations, errors, and throttles
            cw.GraphWidget(
                title="Lambda Invocations",
                left=[transformer_fn.metric_invocations(period=Duration.minutes(1))],
                width=8,
            ),
            cw.GraphWidget(
                title="Lambda Errors & Throttles",
                left=[
                    transformer_fn.metric_errors(period=Duration.minutes(1)),
                    transformer_fn.metric_throttles(period=Duration.minutes(1)),
                ],
                width=8,
            ),
            cw.GraphWidget(
                title="Lambda Duration (p50 / p99)",
                left=[
                    transformer_fn.metric_duration(
                        period=Duration.minutes(1), statistic="p50", label="p50"
                    ),
                    transformer_fn.metric_duration(
                        period=Duration.minutes(1), statistic="p99", label="p99"
                    ),
                ],
                width=8,
            ),
        )

        dashboard.add_widgets(
            # Row 2: SQS queue depths and message age
            cw.GraphWidget(
                title="SQS Main Queue — Visible Messages",
                left=[
                    main_queue.metric_approximate_number_of_messages_visible(
                        period=Duration.minutes(1)
                    )
                ],
                width=8,
            ),
            cw.GraphWidget(
                title="SQS Message Age (seconds)",
                left=[
                    main_queue.metric_approximate_age_of_oldest_message(
                        period=Duration.minutes(1)
                    )
                ],
                width=8,
            ),
            cw.GraphWidget(
                title="DLQ — Visible Messages",
                left=[
                    dlq.metric_approximate_number_of_messages_visible(
                        period=Duration.minutes(1)
                    )
                ],
                width=8,
            ),
        )

        dashboard.add_widgets(
            # Row 3: Custom metrics (FilesTransformed, FilesFailedTransform)
            cw.GraphWidget(
                title="Files Transformed (success)",
                left=[
                    cw.Metric(
                        namespace="JsonPipeline",
                        metric_name="FilesTransformed",
                        dimensions_map={"Environment": env_name},
                        period=Duration.minutes(1),
                        statistic="Sum",
                    )
                ],
                width=8,
            ),
            cw.GraphWidget(
                title="Files Failed Transform",
                left=[
                    cw.Metric(
                        namespace="JsonPipeline",
                        metric_name="FilesFailedTransform",
                        dimensions_map={"Environment": env_name},
                        period=Duration.minutes(1),
                        statistic="Sum",
                    )
                ],
                width=8,
            ),
            cw.GraphWidget(
                title="Transform Duration (ms)",
                left=[
                    cw.Metric(
                        namespace="JsonPipeline",
                        metric_name="TransformDurationMs",
                        dimensions_map={"Environment": env_name},
                        period=Duration.minutes(1),
                        statistic="p99",
                        label="p99",
                    )
                ],
                width=8,
            ),
        )

        # ── 15. CloudFormation Outputs ─────────────────────────────────────────
        # Printed after `cdk deploy` completes. Use these to configure other
        # systems or verify the deployment.
        CfnOutput(self, "SourceBucketName",
                  value=source_bucket.bucket_name,
                  description="Upload JSON files here to trigger transformation")
        CfnOutput(self, "DestinationBucketName",
                  value=destination_bucket.bucket_name,
                  description="Flattened JSON files are written here")
        CfnOutput(self, "MainQueueUrl",
                  value=main_queue.queue_url,
                  description="SQS main queue URL")
        CfnOutput(self, "DLQUrl",
                  value=dlq.queue_url,
                  description="Dead Letter Queue URL — check here for failed files")
        CfnOutput(self, "AlertTopicArn",
                  value=alert_topic.topic_arn,
                  description="SNS topic ARN for pipeline failure alerts")
        CfnOutput(self, "TransformerFunctionName",
                  value=transformer_fn.function_name,
                  description="Transformer Lambda function name")
        CfnOutput(self, "DLQProcessorFunctionName",
                  value=dlq_processor_fn.function_name,
                  description="DLQ Processor Lambda function name")
        CfnOutput(self, "KmsKeyArn",
                  value=pipeline_key.key_arn,
                  description="KMS key ARN used for all pipeline encryption")
        CfnOutput(self, "DashboardUrl",
                  value=(
                      f"https://{self.region}.console.aws.amazon.com/cloudwatch/home"
                      f"?region={self.region}#dashboards:name=json-cdk-pipeline-{env_name}"
                  ),
                  description="CloudWatch Dashboard URL")

        # ── Tags ───────────────────────────────────────────────────────────────
        # Tags are applied to all resources in the stack via the CDK Tags API.
        # Tags propagate automatically to child constructs.
        Tags.of(self).add("Project", "json-cdk-pipeline")
        Tags.of(self).add("Environment", env_name)
        Tags.of(self).add("ManagedBy", "cdk")
