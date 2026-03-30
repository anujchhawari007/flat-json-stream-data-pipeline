# ──────────────────────────────────────────────────────────────────────────────
# terraform/main.tf
# Full infrastructure for the Streaming JSON Flattening Pipeline
# ──────────────────────────────────────────────────────────────────────────────

terraform {
  required_version = ">= 1.7.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.40"
    }
    archive = {
      source  = "hashicorp/archive"
      version = "~> 2.4"
    }
  }
  backend "s3" {
    # Configure with -backend-config or environment variables
    key    = "json-pipeline/terraform.tfstate"
    region = "us-east-1"
  }
}

provider "aws" {
  region = var.aws_region
  default_tags {
    tags = {
      Project     = "json-flattening-pipeline"
      Environment = var.environment
      ManagedBy   = "terraform"
    }
  }
}

# ──────────────────────────────────────────────────────────────────────────────
# Variables
# ──────────────────────────────────────────────────────────────────────────────

variable "aws_region"        { default = "us-east-1" }
variable "environment"       { default = "prod" }
variable "input_bucket_name"  { description = "Source S3 bucket (must already exist)" }
variable "output_bucket_name" { description = "Destination S3 bucket name" }
variable "batch_size"         { default = 50; type = number }
variable "batch_window_secs"  { default = 300; type = number }  # 5 minutes
variable "alert_email"        { description = "Email address for pipeline failure alerts" }
variable "spark_script_key"   { default = "scripts/flatten_json.py" }

# ──────────────────────────────────────────────────────────────────────────────
# Data sources
# ──────────────────────────────────────────────────────────────────────────────

data "aws_caller_identity" "current" {}
data "aws_region" "current" {}

# ──────────────────────────────────────────────────────────────────────────────
# KMS key for S3 encryption
# ──────────────────────────────────────────────────────────────────────────────

resource "aws_kms_key" "pipeline" {
  description             = "KMS key for JSON pipeline S3 buckets"
  deletion_window_in_days = 14
  enable_key_rotation     = true
}

resource "aws_kms_alias" "pipeline" {
  name          = "alias/json-pipeline-${var.environment}"
  target_key_id = aws_kms_key.pipeline.key_id
}

# ──────────────────────────────────────────────────────────────────────────────
# S3 — Output + Manifest bucket
# ──────────────────────────────────────────────────────────────────────────────

resource "aws_s3_bucket" "output" {
  bucket = var.output_bucket_name
}

resource "aws_s3_bucket_versioning" "output" {
  bucket = aws_s3_bucket.output.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "output" {
  bucket = aws_s3_bucket.output.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.pipeline.arn
    }
  }
}

resource "aws_s3_bucket_public_access_block" "output" {
  bucket                  = aws_s3_bucket.output.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Upload PySpark script
resource "aws_s3_object" "spark_script" {
  bucket = aws_s3_bucket.output.id
  key    = var.spark_script_key
  source = "${path.module}/../pyspark_job/flatten_json.py"
  etag   = filemd5("${path.module}/../pyspark_job/flatten_json.py")
}

# ──────────────────────────────────────────────────────────────────────────────
# SNS — Alerting
# ──────────────────────────────────────────────────────────────────────────────

resource "aws_sns_topic" "alerts" {
  name              = "json-pipeline-alerts-${var.environment}"
  kms_master_key_id = aws_kms_key.pipeline.id
}

resource "aws_sns_topic_subscription" "email" {
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

# ──────────────────────────────────────────────────────────────────────────────
# SQS — Main queue + Dead-letter queue
# ──────────────────────────────────────────────────────────────────────────────

resource "aws_sqs_queue" "dlq" {
  name                      = "json-pipeline-dlq-${var.environment}"
  message_retention_seconds = 1_209_600  # 14 days
  kms_master_key_id         = aws_kms_key.pipeline.id
}

resource "aws_sqs_queue" "main" {
  name                       = "json-pipeline-${var.environment}"
  visibility_timeout_seconds = 900  # 15 min — allows Lambda re-attempt
  message_retention_seconds  = 1_209_600
  kms_master_key_id          = aws_kms_key.pipeline.id
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.dlq.arn
    maxReceiveCount     = 3
  })
}

# Allow S3 to publish to SQS
resource "aws_sqs_queue_policy" "main" {
  queue_url = aws_sqs_queue.main.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "s3.amazonaws.com" }
      Action    = "sqs:SendMessage"
      Resource  = aws_sqs_queue.main.arn
      Condition = {
        ArnLike = { "aws:SourceArn" = "arn:aws:s3:::${var.input_bucket_name}" }
      }
    }]
  })
}

# S3 → SQS event notification (configure on existing input bucket)
resource "aws_s3_bucket_notification" "input" {
  bucket = var.input_bucket_name
  queue {
    queue_arn     = aws_sqs_queue.main.arn
    events        = ["s3:ObjectCreated:*"]
    filter_suffix = ".json"
  }
  depends_on = [aws_sqs_queue_policy.main]
}

# ──────────────────────────────────────────────────────────────────────────────
# DynamoDB — Idempotency table
# DA-09 Fix: Provisioned billing + Application Auto Scaling pre-warmed at
# 15,000 WCU to handle the 11,574 writes/sec throughput without cold-start
# throttling. PAY_PER_REQUEST's default burst limit of 4,000 WCU/sec would have
# throttled on the first peak, cascading failures across concurrent EMR jobs.
# ──────────────────────────────────────────────────────────────────────────────

resource "aws_dynamodb_table" "idempotency" {
  name         = "json-pipeline-idempotency-${var.environment}"
  billing_mode = "PROVISIONED"
  hash_key     = "file_hash"

  # Pre-warmed at 15,000 to absorb cold-start spikes immediately;
  # auto-scaling handles sustained growth up to 80,000.
  read_capacity  = 15000
  write_capacity = 15000

  attribute {
    name = "file_hash"
    type = "S"
  }

  ttl {
    attribute_name = "ttl"
    enabled        = true
  }

  point_in_time_recovery { enabled = true }

  server_side_encryption {
    enabled     = true
    kms_key_arn = aws_kms_key.pipeline.arn
  }
}

# Application Auto Scaling for DynamoDB write capacity
resource "aws_appautoscaling_target" "dynamo_write" {
  max_capacity       = 80000
  min_capacity       = 15000
  resource_id        = "table/${aws_dynamodb_table.idempotency.name}"
  scalable_dimension = "dynamodb:table:WriteCapacityUnits"
  service_namespace  = "dynamodb"
}

resource "aws_appautoscaling_policy" "dynamo_write" {
  name               = "json-pipeline-dynamo-write-scaling-${var.environment}"
  policy_type        = "TargetTrackingScaling"
  resource_id        = aws_appautoscaling_target.dynamo_write.resource_id
  scalable_dimension = aws_appautoscaling_target.dynamo_write.scalable_dimension
  service_namespace  = aws_appautoscaling_target.dynamo_write.service_namespace

  target_tracking_scaling_policy_configuration {
    predefined_metric_specification {
      predefined_metric_type = "DynamoDBWriteCapacityUtilization"
    }
    target_value       = 70.0  # scale out when at 70% utilisation
    scale_in_cooldown  = 300
    scale_out_cooldown = 60
  }
}

# Application Auto Scaling for DynamoDB read capacity
resource "aws_appautoscaling_target" "dynamo_read" {
  max_capacity       = 80000
  min_capacity       = 15000
  resource_id        = "table/${aws_dynamodb_table.idempotency.name}"
  scalable_dimension = "dynamodb:table:ReadCapacityUnits"
  service_namespace  = "dynamodb"
}

resource "aws_appautoscaling_policy" "dynamo_read" {
  name               = "json-pipeline-dynamo-read-scaling-${var.environment}"
  policy_type        = "TargetTrackingScaling"
  resource_id        = aws_appautoscaling_target.dynamo_read.resource_id
  scalable_dimension = aws_appautoscaling_target.dynamo_read.scalable_dimension
  service_namespace  = aws_appautoscaling_target.dynamo_read.service_namespace

  target_tracking_scaling_policy_configuration {
    predefined_metric_specification {
      predefined_metric_type = "DynamoDBReadCapacityUtilization"
    }
    target_value       = 70.0
    scale_in_cooldown  = 300
    scale_out_cooldown = 60
  }
}

# ──────────────────────────────────────────────────────────────────────────────
# EMR Serverless — Application
# ──────────────────────────────────────────────────────────────────────────────

resource "aws_emrserverless_application" "pipeline" {
  name          = "json-flatten-${var.environment}"
  release_label = "emr-7.0.0"
  type          = "SPARK"

  auto_start_configuration { enabled = true }
  auto_stop_configuration  {
    enabled              = true
    idle_timeout_minutes = 15
  }

  maximum_capacity {
    cpu    = "4000 vCPU"
    memory = "16000 GB"
  }

  # Pre-warm capacity to reduce cold starts at high throughput
  initial_capacity {
    initial_capacity_type = "Driver"
    initial_capacity_config {
      worker_count = 5
      worker_configuration {
        cpu    = "2 vCPU"
        memory = "4 GB"
      }
    }
  }
  initial_capacity {
    initial_capacity_type = "Executor"
    initial_capacity_config {
      worker_count = 20
      worker_configuration {
        cpu    = "4 vCPU"
        memory = "8 GB"
      }
    }
  }
}

# ──────────────────────────────────────────────────────────────────────────────
# IAM — EMR Serverless job role
# ──────────────────────────────────────────────────────────────────────────────

resource "aws_iam_role" "emr_job" {
  name = "json-pipeline-emr-job-${var.environment}"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "emr-serverless.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "emr_job" {
  role = aws_iam_role.emr_job.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "ReadInputBucket"
        Effect = "Allow"
        Action = ["s3:GetObject", "s3:HeadObject", "s3:ListBucket"]
        Resource = [
          "arn:aws:s3:::${var.input_bucket_name}",
          "arn:aws:s3:::${var.input_bucket_name}/*"
        ]
      },
      {
        Sid    = "WriteOutputBucket"
        Effect = "Allow"
        Action = ["s3:PutObject", "s3:GetObject", "s3:ListBucket", "s3:DeleteObject"]
        Resource = [
          aws_s3_bucket.output.arn,
          "${aws_s3_bucket.output.arn}/*"
        ]
      },
      {
        # CR-01 Integration: BatchGetItem added — required by _batch_get_with_retry().
        # The original policy only had GetItem/PutItem; batch_get_item is a separate
        # IAM action. Without this, the EMR job raises AccessDeniedException on the
        # first DynamoDB read, crashing the entire batch silently.
        Sid      = "DynamoIdempotency"
        Effect   = "Allow"
        Action   = ["dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:BatchGetItem"]
        Resource = aws_dynamodb_table.idempotency.arn
      },
      {
        Sid      = "CloudWatchMetrics"
        Effect   = "Allow"
        Action   = ["cloudwatch:PutMetricData"]
        Resource = "*"
      },
      {
        Sid      = "CloudWatchLogs"
        Effect   = "Allow"
        Action   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "arn:aws:logs:*:*:log-group:/aws/emr-serverless/*"
      },
      {
        Sid      = "KMSDecrypt"
        Effect   = "Allow"
        Action   = ["kms:Decrypt", "kms:GenerateDataKey"]
        Resource = aws_kms_key.pipeline.arn
      }
    ]
  })
}

# ──────────────────────────────────────────────────────────────────────────────
# IAM — Step Functions role
# ──────────────────────────────────────────────────────────────────────────────

resource "aws_iam_role" "sfn" {
  name = "json-pipeline-sfn-${var.environment}"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "states.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "sfn" {
  role = aws_iam_role.sfn.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "emr-serverless:StartJobRun",
          "emr-serverless:GetJobRun",
          "emr-serverless:CancelJobRun",
          "emr-serverless:ListJobRuns"
        ]
        Resource = aws_emrserverless_application.pipeline.arn
      },
      {
        Effect   = "Allow"
        Action   = ["iam:PassRole"]
        Resource = aws_iam_role.emr_job.arn
      },
      {
        Effect   = "Allow"
        Action   = ["sns:Publish"]
        Resource = aws_sns_topic.alerts.arn
      },
      {
        # Scoped to the specific SFN log group instead of "*" — principle of least privilege.
        Effect   = "Allow"
        Action   = ["logs:CreateLogDelivery", "logs:PutLogEvents", "logs:GetLogDelivery",
                    "logs:UpdateLogDelivery", "logs:DeleteLogDelivery", "logs:ListLogDeliveries",
                    "logs:PutResourcePolicy", "logs:DescribeResourcePolicies", "logs:DescribeLogGroups"]
        Resource = [
          aws_cloudwatch_log_group.sfn.arn,
          "${aws_cloudwatch_log_group.sfn.arn}:*"
        ]
      }
    ]
  })
}

# ──────────────────────────────────────────────────────────────────────────────
# Step Functions — Express State Machine
# ──────────────────────────────────────────────────────────────────────────────

resource "aws_cloudwatch_log_group" "sfn" {
  name              = "/aws/states/json-pipeline-${var.environment}"
  retention_in_days = 30
}

resource "aws_sfn_state_machine" "pipeline" {
  name       = "json-flatten-pipeline-${var.environment}"
  role_arn   = aws_iam_role.sfn.arn
  type       = "EXPRESS"  # High-frequency, short-duration executions
  definition = templatefile("${path.module}/../step_functions/state_machine.json", {
    AlertSnsTopicArn = aws_sns_topic.alerts.arn
  })

  logging_configuration {
    log_destination        = "${aws_cloudwatch_log_group.sfn.arn}:*"
    include_execution_data = true
    level                  = "ALL"
  }
}

# ──────────────────────────────────────────────────────────────────────────────
# IAM — Lambda role
# ──────────────────────────────────────────────────────────────────────────────

resource "aws_iam_role" "lambda" {
  name = "json-pipeline-lambda-${var.environment}"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "lambda_basic" {
  role       = aws_iam_role.lambda.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

resource "aws_iam_role_policy" "lambda" {
  role = aws_iam_role.lambda.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:GetQueueAttributes", "sqs:ChangeMessageVisibility"]
        Resource = aws_sqs_queue.main.arn
      },
      {
        Effect   = "Allow"
        Action   = ["s3:PutObject"]
        Resource = "${aws_s3_bucket.output.arn}/batch-manifests/*"
      },
      {
        Effect   = "Allow"
        Action   = ["states:StartExecution"]
        Resource = aws_sfn_state_machine.pipeline.arn
      },
      {
        Effect   = "Allow"
        Action   = ["kms:Decrypt", "kms:GenerateDataKey"]
        Resource = aws_kms_key.pipeline.arn
      }
    ]
  })
}

# ──────────────────────────────────────────────────────────────────────────────
# Lambda function
# ──────────────────────────────────────────────────────────────────────────────

data "archive_file" "lambda" {
  type        = "zip"
  source_file = "${path.module}/../lambda/batch_aggregator.py"
  output_path = "${path.module}/.terraform/lambda.zip"
}

resource "aws_lambda_function" "aggregator" {
  function_name    = "json-pipeline-aggregator-${var.environment}"
  role             = aws_iam_role.lambda.arn
  handler          = "batch_aggregator.handler"
  runtime          = "python3.12"
  filename         = data.archive_file.lambda.output_path
  source_code_hash = data.archive_file.lambda.output_base64sha256
  timeout          = 300   # 5 minutes
  memory_size      = 512
  reserved_concurrent_executions = 1000

  environment {
    variables = {
      MANIFEST_BUCKET       = aws_s3_bucket.output.bucket
      MANIFEST_PREFIX       = "batch-manifests/"
      SFN_STATE_MACHINE_ARN = aws_sfn_state_machine.pipeline.arn
      INPUT_BUCKET          = var.input_bucket_name
      OUTPUT_BUCKET         = aws_s3_bucket.output.bucket
      OUTPUT_PREFIX         = "flattened/"
      DLQ_PREFIX            = "dlq/"
      DYNAMO_TABLE          = aws_dynamodb_table.idempotency.name
      EMR_APP_ID            = aws_emrserverless_application.pipeline.id
      EMR_JOB_ROLE_ARN      = aws_iam_role.emr_job.arn
      SPARK_SCRIPT_S3_URI   = "s3://${aws_s3_bucket.output.bucket}/${var.spark_script_key}"
      OUTPUT_FORMAT         = "parquet"
      # CR-04 Integration: PARTITION_COL drives --partition-col in spark_args.
      # Override per environment if Athena partition projection uses a different column.
      PARTITION_COL         = "event_date"
    }
  }
}

# SQS → Lambda trigger with batch size=50, batch window=5min
resource "aws_lambda_event_source_mapping" "sqs" {
  event_source_arn                   = aws_sqs_queue.main.arn
  function_name                      = aws_lambda_function.aggregator.arn
  batch_size                         = var.batch_size
  maximum_batching_window_in_seconds = var.batch_window_secs
  function_response_types            = ["ReportBatchItemFailures"]
}

# ──────────────────────────────────────────────────────────────────────────────
# CloudWatch Alarms
# ──────────────────────────────────────────────────────────────────────────────

resource "aws_cloudwatch_metric_alarm" "dlq_alarm" {
  alarm_name          = "json-pipeline-dlq-not-empty-${var.environment}"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "DLQCount"
  namespace           = "JsonPipeline"
  period              = 300
  statistic           = "Sum"
  threshold           = 0
  alarm_description   = "Files landing in dead-letter queue — requires investigation"
  alarm_actions       = [aws_sns_topic.alerts.arn]
}

resource "aws_cloudwatch_metric_alarm" "sqs_age" {
  alarm_name          = "json-pipeline-sqs-backlog-${var.environment}"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  metric_name         = "ApproximateAgeOfOldestMessage"
  namespace           = "AWS/SQS"
  dimensions          = { QueueName = aws_sqs_queue.main.name }
  period              = 300
  statistic           = "Maximum"
  threshold           = 600   # 10 minutes
  alarm_description   = "SQS queue is building up — pipeline may be falling behind"
  alarm_actions       = [aws_sns_topic.alerts.arn]
}

resource "aws_cloudwatch_metric_alarm" "sfn_failures" {
  alarm_name          = "json-pipeline-sfn-failures-${var.environment}"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "ExecutionsFailed"
  namespace           = "AWS/States"
  dimensions          = { StateMachineArn = aws_sfn_state_machine.pipeline.arn }
  period              = 300
  statistic           = "Sum"
  threshold           = 0
  alarm_description   = "Step Functions executions are failing"
  alarm_actions       = [aws_sns_topic.alerts.arn]
}

# ──────────────────────────────────────────────────────────────────────────────
# Outputs
# ──────────────────────────────────────────────────────────────────────────────

output "sqs_queue_url"           { value = aws_sqs_queue.main.url }
output "output_bucket"           { value = aws_s3_bucket.output.bucket }
output "emr_app_id"              { value = aws_emrserverless_application.pipeline.id }
output "state_machine_arn"       { value = aws_sfn_state_machine.pipeline.arn }
output "idempotency_table_name"  { value = aws_dynamodb_table.idempotency.name }
output "lambda_function_name"    { value = aws_lambda_function.aggregator.function_name }
