# ──────────────────────────────────────────────────────────────────────────────
# modules/execution — order routing path:
#   API Gateway → Lambda order-router → SQS FIFO → ECS broker-connector.
# Audit-trail Lambda + the SQS queue that fans audit events to it.
# ──────────────────────────────────────────────────────────────────────────────

variable "name_prefix" {
  type = string
}

variable "vpc_id" {
  type = string
}

variable "private_subnets" {
  type = list(string)
}

variable "audit_table_name" {
  type = string
}

variable "audit_table_arn" {
  type = string
}

variable "feature_cache_arn" {
  type = string
}

variable "kms_data_key_arn" {
  type = string
}

# ── SQS FIFO order queue with content-based dedup ──

resource "aws_sqs_queue" "orders_dlq" {
  name                        = "${var.name_prefix}-orders-outbound-dlq.fifo"
  fifo_queue                  = true
  content_based_deduplication = true
  kms_master_key_id           = var.kms_data_key_arn
  message_retention_seconds   = 1209600 # 14 days
}

resource "aws_sqs_queue" "orders" {
  name                        = "${var.name_prefix}-orders-outbound.fifo"
  fifo_queue                  = true
  content_based_deduplication = true
  deduplication_scope         = "messageGroup"
  fifo_throughput_limit       = "perMessageGroupId"
  kms_master_key_id           = var.kms_data_key_arn
  visibility_timeout_seconds  = 60
  message_retention_seconds   = 345600 # 4 days

  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.orders_dlq.arn
    maxReceiveCount     = 5
  })
}

# ── SQS standard queue for audit events ──

resource "aws_sqs_queue" "audit_events_dlq" {
  name                      = "${var.name_prefix}-audit-events-dlq"
  message_retention_seconds = 1209600
  kms_master_key_id         = var.kms_data_key_arn
}

resource "aws_sqs_queue" "audit_events" {
  name                       = "${var.name_prefix}-audit-events"
  visibility_timeout_seconds = 60
  kms_master_key_id          = var.kms_data_key_arn

  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.audit_events_dlq.arn
    maxReceiveCount     = 5
  })
}

# ── Order router Lambda role ──

resource "aws_iam_role" "order_router" {
  name = "${var.name_prefix}-order-router"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "order_router_basic" {
  role       = aws_iam_role.order_router.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

resource "aws_iam_role_policy" "order_router" {
  name = "order-router"
  role = aws_iam_role.order_router.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["sqs:SendMessage", "sqs:GetQueueAttributes"]
        Resource = aws_sqs_queue.orders.arn
      },
      {
        Effect   = "Allow"
        Action   = ["sqs:SendMessage"]
        Resource = aws_sqs_queue.audit_events.arn
      },
      {
        Effect   = "Allow"
        Action   = ["dynamodb:GetItem"]
        Resource = var.feature_cache_arn
      },
      {
        Effect   = "Allow"
        Action   = ["kms:Decrypt", "kms:GenerateDataKey"]
        Resource = var.kms_data_key_arn
      }
    ]
  })
}

# ── Audit-trail Lambda role (ONLY writer to audit table — BRD §6.3) ──

resource "aws_iam_role" "audit_logger" {
  name = "${var.name_prefix}-audit-logger"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "audit_logger_basic" {
  role       = aws_iam_role.audit_logger.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

resource "aws_iam_role_policy" "audit_logger" {
  name = "audit-logger"
  role = aws_iam_role.audit_logger.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["dynamodb:PutItem", "dynamodb:GetItem"]
        Resource = var.audit_table_arn
      },
      {
        Effect   = "Allow"
        Action   = ["sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:GetQueueAttributes"]
        Resource = aws_sqs_queue.audit_events.arn
      },
      {
        Effect   = "Allow"
        Action   = ["kms:Decrypt", "kms:GenerateDataKey"]
        Resource = var.kms_data_key_arn
      }
    ]
  })
}

# Lambda function bodies live in ../../lambda/ and are deployed by a
# separate pipeline (or `aws lambda update-function-code`). The function
# resources themselves are intentionally not declared here because they
# require a packaged zip + handler that lives outside Terraform's
# happy path. The IAM role ARNs above are the integration point.

# ── HTTP API for internal callers ──

resource "aws_apigatewayv2_api" "orders" {
  name          = "${var.name_prefix}-orders-api"
  protocol_type = "HTTP"
}

# ── Outputs ──

output "orders_queue_url" { value = aws_sqs_queue.orders.url }
output "orders_queue_arn" { value = aws_sqs_queue.orders.arn }
output "audit_events_queue_url" { value = aws_sqs_queue.audit_events.url }
output "audit_events_queue_arn" { value = aws_sqs_queue.audit_events.arn }
output "order_router_role_arn" { value = aws_iam_role.order_router.arn }
output "audit_logger_role_arn" { value = aws_iam_role.audit_logger.arn }
output "orders_api_endpoint" { value = aws_apigatewayv2_api.orders.api_endpoint }
