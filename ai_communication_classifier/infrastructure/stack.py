"""
AWS CDK stack for the AI Communication Classifier pipeline.

Resources created:
  S3        - raw communications bucket
  DynamoDB  - classification results table (with seller_id GSI)
  SQS       - classifier queue + dead-letter queue
  Lambda    - ingest / classifier / query functions + shared layer
  API GW    - REST API (POST /communications, GET /communications/{id})
  IAM       - least-privilege roles
  CloudWatch- log groups with 30-day retention
"""
from __future__ import annotations

from aws_cdk import (
    Duration,
    RemovalPolicy,
    Stack,
)
from aws_cdk import aws_apigateway as apigw
from aws_cdk import aws_dynamodb as dynamodb
from aws_cdk import aws_iam as iam
from aws_cdk import aws_lambda as lambda_
from aws_cdk import aws_lambda_event_sources as lambda_event_sources
from aws_cdk import aws_logs as logs
from aws_cdk import aws_s3 as s3
from aws_cdk import aws_sqs as sqs
from constructs import Construct


class CommunicationClassifierStack(Stack):
    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # ------------------------------------------------------------------
        # S3 — raw communications
        # ------------------------------------------------------------------
        bucket = s3.Bucket(
            self,
            "CommunicationsBucket",
            encryption=s3.BucketEncryption.S3_MANAGED,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            versioned=True,
            lifecycle_rules=[
                s3.LifecycleRule(
                    id="archive-after-90d",
                    transitions=[
                        s3.Transition(
                            storage_class=s3.StorageClass.INFREQUENT_ACCESS,
                            transition_after=Duration.days(90),
                        )
                    ],
                )
            ],
            removal_policy=RemovalPolicy.RETAIN,
        )

        # ------------------------------------------------------------------
        # DynamoDB — classification results
        # ------------------------------------------------------------------
        table = dynamodb.Table(
            self,
            "ClassificationsTable",
            partition_key=dynamodb.Attribute(
                name="communication_id", type=dynamodb.AttributeType.STRING
            ),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            point_in_time_recovery=True,
            removal_policy=RemovalPolicy.RETAIN,
        )
        # GSI for querying by seller_id
        table.add_global_secondary_index(
            index_name="seller_id-index",
            partition_key=dynamodb.Attribute(
                name="seller_id", type=dynamodb.AttributeType.STRING
            ),
            sort_key=dynamodb.Attribute(
                name="created_at", type=dynamodb.AttributeType.STRING
            ),
            projection_type=dynamodb.ProjectionType.ALL,
        )

        # ------------------------------------------------------------------
        # SQS — classifier queue + DLQ
        # ------------------------------------------------------------------
        dlq = sqs.Queue(
            self,
            "ClassifierDLQ",
            retention_period=Duration.days(14),
            encryption=sqs.QueueEncryption.SQS_MANAGED,
        )
        classifier_queue = sqs.Queue(
            self,
            "ClassifierQueue",
            visibility_timeout=Duration.seconds(300),   # must exceed Lambda timeout
            retention_period=Duration.days(4),
            encryption=sqs.QueueEncryption.SQS_MANAGED,
            dead_letter_queue=sqs.DeadLetterQueue(
                max_receive_count=3,
                queue=dlq,
            ),
        )

        # ------------------------------------------------------------------
        # Lambda layer — shared Python code
        # ------------------------------------------------------------------
        shared_layer = lambda_.LayerVersion(
            self,
            "SharedLayer",
            code=lambda_.Code.from_asset("../src/shared"),
            compatible_runtimes=[lambda_.Runtime.PYTHON_3_12],
            description="Shared utilities: models, Bedrock client, DynamoDB client, S3 client",
            layer_version_name="comm-classifier-shared",
        )

        common_env = {
            "CLASSIFICATIONS_TABLE": table.table_name,
            "COMMUNICATIONS_BUCKET": bucket.bucket_name,
            "CLASSIFIER_QUEUE_URL": classifier_queue.queue_url,
            "POWERTOOLS_SERVICE_NAME": "comm-classifier",
            "LOG_LEVEL": "INFO",
        }

        common_lambda_kwargs = dict(
            runtime=lambda_.Runtime.PYTHON_3_12,
            layers=[shared_layer],
            environment=common_env,
            memory_size=512,
            tracing=lambda_.Tracing.ACTIVE,
        )

        # ------------------------------------------------------------------
        # Lambda — ingest
        # ------------------------------------------------------------------
        ingest_fn = lambda_.Function(
            self,
            "IngestFunction",
            code=lambda_.Code.from_asset("../src/lambdas/ingest"),
            handler="handler.handler",
            timeout=Duration.seconds(30),
            log_retention=logs.RetentionDays.ONE_MONTH,
            **common_lambda_kwargs,
        )
        bucket.grant_put(ingest_fn)
        table.grant_write_data(ingest_fn)
        classifier_queue.grant_send_messages(ingest_fn)

        # ------------------------------------------------------------------
        # Lambda — classifier (SQS-triggered)
        # ------------------------------------------------------------------
        classifier_fn = lambda_.Function(
            self,
            "ClassifierFunction",
            code=lambda_.Code.from_asset("../src/lambdas/classifier"),
            handler="handler.handler",
            timeout=Duration.seconds(270),   # Bedrock can be slow under load
            memory_size=1024,
            log_retention=logs.RetentionDays.ONE_MONTH,
            **{k: v for k, v in common_lambda_kwargs.items() if k not in ("memory_size",)},
        )
        bucket.grant_read(classifier_fn)
        table.grant_write_data(classifier_fn)

        # Bedrock invoke permission (least-privilege: specific model only)
        classifier_fn.add_to_role_policy(
            iam.PolicyStatement(
                actions=["bedrock:InvokeModel"],
                resources=[
                    f"arn:aws:bedrock:{self.region}::foundation-model/"
                    "anthropic.claude-3-5-sonnet-20241022-v2:0"
                ],
            )
        )

        classifier_fn.add_event_source(
            lambda_event_sources.SqsEventSource(
                classifier_queue,
                batch_size=5,
                max_batching_window=Duration.seconds(30),
                report_batch_item_failures=True,
            )
        )

        # ------------------------------------------------------------------
        # Lambda — query
        # ------------------------------------------------------------------
        query_fn = lambda_.Function(
            self,
            "QueryFunction",
            code=lambda_.Code.from_asset("../src/lambdas/query"),
            handler="handler.handler",
            timeout=Duration.seconds(15),
            log_retention=logs.RetentionDays.ONE_MONTH,
            **common_lambda_kwargs,
        )
        table.grant_read_data(query_fn)

        # ------------------------------------------------------------------
        # API Gateway
        # ------------------------------------------------------------------
        api = apigw.RestApi(
            self,
            "ClassifierApi",
            rest_api_name="seller-communication-classifier",
            description="End-to-end AI classifier for seller communications",
            deploy_options=apigw.StageOptions(
                stage_name="v1",
                throttling_rate_limit=100,
                throttling_burst_limit=200,
                logging_level=apigw.MethodLoggingLevel.INFO,
                data_trace_enabled=False,
                metrics_enabled=True,
            ),
            default_cors_preflight_options=apigw.CorsOptions(
                allow_origins=apigw.Cors.ALL_ORIGINS,
                allow_methods=["GET", "POST", "OPTIONS"],
                allow_headers=["Content-Type", "Authorization"],
            ),
        )

        communications = api.root.add_resource("communications")

        # POST /communications  → ingest
        communications.add_method(
            "POST",
            apigw.LambdaIntegration(ingest_fn, proxy=True),
            request_validator=apigw.RequestValidator(
                self,
                "IngestBodyValidator",
                rest_api=api,
                validate_request_body=True,
            ),
        )

        # GET /communications?seller_id=X  → query by seller
        communications.add_method(
            "GET",
            apigw.LambdaIntegration(query_fn, proxy=True),
        )

        # GET /communications/{id}  → single record
        comm_by_id = communications.add_resource("{id}")
        comm_by_id.add_method(
            "GET",
            apigw.LambdaIntegration(query_fn, proxy=True),
        )
