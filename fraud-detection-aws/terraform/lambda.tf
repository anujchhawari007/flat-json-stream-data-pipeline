# ── Lambda packaging ──────────────────────────────────────────────────────────
data "archive_file" "fraud_detection_pkg" {
  type        = "zip"
  source_dir  = "${path.module}/../fraud_detection"
  output_path = "${path.module}/.build/fraud_detection.zip"
}

# ── Shared Lambda environment (per-function IAM roles below) ─────────────────
locals {
  common_lambda_env = {
    FRAUD_TRANSACTIONS_TABLE    = aws_dynamodb_table.fraud_transactions.name
    FRAUD_BLACKLIST_TABLE       = aws_dynamodb_table.fraud_blacklist.name
    EVENTBRIDGE_BUS_NAME        = aws_cloudwatch_event_bus.fraud.name
    KINESIS_STREAM_NAME         = aws_kinesis_stream.fraud.name
    HIGH_RISK_COUNTRY_CODES     = var.high_risk_country_codes
    MAX_TXN_PER_HOUR            = tostring(var.max_txn_per_hour)
    MAX_SINGLE_AMOUNT           = tostring(var.max_single_amount)
    NEW_DEVICE_AMOUNT_THRESHOLD = tostring(var.new_device_amount_threshold)
  }
}

# ─── 1. Ingestion Handler ─────────────────────────────────────────────────────
resource "aws_iam_role" "ingestion_handler" {
  name = "${local.name_prefix}-ingestion-handler"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
  tags = local.common_tags
}

resource "aws_iam_role_policy" "ingestion_handler" {
  name = "policy"
  role = aws_iam_role.ingestion_handler.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["dynamodb:PutItem", "dynamodb:GetItem"]
        Resource = aws_dynamodb_table.fraud_transactions.arn
      },
      {
        Effect   = "Allow"
        Action   = ["kinesis:PutRecord"]
        Resource = aws_kinesis_stream.fraud.arn
      },
      {
        Effect   = "Allow"
        Action   = ["events:PutEvents"]
        Resource = aws_cloudwatch_event_bus.fraud.arn
      },
      {
        Effect   = "Allow"
        Action   = ["kms:Decrypt", "kms:GenerateDataKey"]
        Resource = aws_kms_key.fraud.arn
      },
      {
        Effect   = "Allow"
        Action   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "arn:aws:logs:*:*:*"
      },
    ]
  })
}

resource "aws_lambda_function" "ingestion_handler" {
  function_name    = "${local.name_prefix}-ingestion-handler"
  role             = aws_iam_role.ingestion_handler.arn
  runtime          = var.lambda_runtime
  handler          = "fraud_detection.handlers.ingestion_handler.handler"
  filename         = data.archive_file.fraud_detection_pkg.output_path
  source_code_hash = data.archive_file.fraud_detection_pkg.output_base64sha256
  timeout          = var.lambda_timeout_seconds
  memory_size      = var.lambda_memory_mb

  environment {
    variables = local.common_lambda_env
  }

  tags = local.common_tags
}

resource "aws_lambda_permission" "apigw_ingestion" {
  statement_id  = "AllowAPIGateway"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.ingestion_handler.function_name
  principal     = "apigateway.amazonaws.com"
  source_arn    = "${aws_api_gateway_rest_api.fraud.execution_arn}/*/*"
}

# ─── 2. Fraud Engine ──────────────────────────────────────────────────────────
resource "aws_iam_role" "fraud_engine" {
  name = "${local.name_prefix}-fraud-engine"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
  tags = local.common_tags
}

resource "aws_iam_role_policy" "fraud_engine" {
  name = "policy"
  role = aws_iam_role.fraud_engine.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["dynamodb:Query"]
        Resource = "${aws_dynamodb_table.fraud_transactions.arn}/index/*"
      },
      {
        Effect   = "Allow"
        Action   = ["events:PutEvents"]
        Resource = aws_cloudwatch_event_bus.fraud.arn
      },
      {
        Effect   = "Allow"
        Action   = ["sagemaker:InvokeEndpoint"]
        Resource = "arn:aws:sagemaker:${var.aws_region}:*:endpoint/${var.sagemaker_endpoint_name}"
      },
      {
        Effect   = "Allow"
        Action   = ["kinesis:GetRecords", "kinesis:GetShardIterator", "kinesis:DescribeStream", "kinesis:ListShards"]
        Resource = aws_kinesis_stream.fraud.arn
      },
      {
        Effect   = "Allow"
        Action   = ["kms:Decrypt"]
        Resource = aws_kms_key.fraud.arn
      },
      {
        Effect   = "Allow"
        Action   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "arn:aws:logs:*:*:*"
      },
    ]
  })
}

resource "aws_lambda_function" "fraud_engine" {
  function_name    = "${local.name_prefix}-fraud-engine"
  role             = aws_iam_role.fraud_engine.arn
  runtime          = var.lambda_runtime
  handler          = "fraud_detection.handlers.fraud_engine.handler"
  filename         = data.archive_file.fraud_detection_pkg.output_path
  source_code_hash = data.archive_file.fraud_detection_pkg.output_base64sha256
  timeout          = var.lambda_timeout_seconds
  memory_size      = var.lambda_memory_mb

  environment {
    variables = merge(local.common_lambda_env, {
      SAGEMAKER_ENDPOINT_NAME = var.sagemaker_endpoint_name
    })
  }

  tags = local.common_tags
}

resource "aws_lambda_event_source_mapping" "fraud_engine_kinesis" {
  event_source_arn                   = aws_kinesis_stream.fraud.arn
  function_name                      = aws_lambda_function.fraud_engine.arn
  starting_position                  = "LATEST"
  batch_size                         = 10
  bisect_batch_on_function_error     = true
  function_response_types            = ["ReportBatchItemFailures"]
}

# ─── 3. Risk Alerting ─────────────────────────────────────────────────────────
resource "aws_iam_role" "risk_alerting" {
  name = "${local.name_prefix}-risk-alerting"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
  tags = local.common_tags
}

resource "aws_iam_role_policy" "risk_alerting" {
  name = "policy"
  role = aws_iam_role.risk_alerting.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["sns:Publish"]
        Resource = [aws_sns_topic.fraud_alerts.arn, aws_sns_topic.fraud_critical.arn]
      },
      {
        Effect   = "Allow"
        Action   = ["kms:Decrypt", "kms:GenerateDataKey"]
        Resource = aws_kms_key.fraud.arn
      },
      {
        Effect   = "Allow"
        Action   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "arn:aws:logs:*:*:*"
      },
    ]
  })
}

resource "aws_lambda_function" "risk_alerting" {
  function_name    = "${local.name_prefix}-risk-alerting"
  role             = aws_iam_role.risk_alerting.arn
  runtime          = var.lambda_runtime
  handler          = "fraud_detection.handlers.risk_alerting.handler"
  filename         = data.archive_file.fraud_detection_pkg.output_path
  source_code_hash = data.archive_file.fraud_detection_pkg.output_base64sha256
  timeout          = var.lambda_timeout_seconds
  memory_size      = var.lambda_memory_mb

  environment {
    variables = merge(local.common_lambda_env, {
      ALERT_SNS_TOPIC_ARN    = aws_sns_topic.fraud_alerts.arn
      CRITICAL_SNS_TOPIC_ARN = aws_sns_topic.fraud_critical.arn
    })
  }

  tags = local.common_tags
}

resource "aws_lambda_permission" "eventbridge_risk_alerting" {
  statement_id  = "AllowEventBridge"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.risk_alerting.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.high_risk_alert.arn
}

# ─── 4. Audit Service ─────────────────────────────────────────────────────────
resource "aws_iam_role" "audit_service" {
  name = "${local.name_prefix}-audit-service"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
  tags = local.common_tags
}

resource "aws_iam_role_policy" "audit_service" {
  name = "policy"
  role = aws_iam_role.audit_service.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:PutObject", "s3:PutObjectRetention", "s3:PutObjectLegalHold"]
        Resource = "${aws_s3_bucket.audit.arn}/audit/*"
      },
      {
        Effect   = "Allow"
        Action   = ["kms:Decrypt", "kms:GenerateDataKey"]
        Resource = aws_kms_key.fraud.arn
      },
      {
        Effect   = "Allow"
        Action   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "arn:aws:logs:*:*:*"
      },
    ]
  })
}

resource "aws_lambda_function" "audit_service" {
  function_name    = "${local.name_prefix}-audit-service"
  role             = aws_iam_role.audit_service.arn
  runtime          = var.lambda_runtime
  handler          = "fraud_detection.handlers.audit_service.handler"
  filename         = data.archive_file.fraud_detection_pkg.output_path
  source_code_hash = data.archive_file.fraud_detection_pkg.output_base64sha256
  timeout          = var.lambda_timeout_seconds
  memory_size      = var.lambda_memory_mb

  environment {
    variables = merge(local.common_lambda_env, {
      AUDIT_BUCKET = aws_s3_bucket.audit.id
    })
  }

  tags = local.common_tags
}

resource "aws_lambda_permission" "eventbridge_audit" {
  statement_id  = "AllowEventBridge"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.audit_service.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.all_events_to_audit.arn
}

# ─── 5. Decision Engine ───────────────────────────────────────────────────────
resource "aws_iam_role" "decision_engine" {
  name = "${local.name_prefix}-decision-engine"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
  tags = local.common_tags
}

resource "aws_iam_role_policy" "decision_engine" {
  name = "policy"
  role = aws_iam_role.decision_engine.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["dynamodb:GetItem", "dynamodb:UpdateItem"]
        Resource = aws_dynamodb_table.fraud_transactions.arn
      },
      {
        Effect   = "Allow"
        Action   = ["dynamodb:GetItem"]
        Resource = aws_dynamodb_table.fraud_blacklist.arn
      },
      {
        Effect   = "Allow"
        Action   = ["events:PutEvents"]
        Resource = aws_cloudwatch_event_bus.fraud.arn
      },
      {
        Effect   = "Allow"
        Action   = ["sqs:SendMessage"]
        Resource = aws_sqs_queue.response.arn
      },
      {
        Effect   = "Allow"
        Action   = ["kms:Decrypt", "kms:GenerateDataKey"]
        Resource = aws_kms_key.fraud.arn
      },
      {
        Effect   = "Allow"
        Action   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "arn:aws:logs:*:*:*"
      },
    ]
  })
}

resource "aws_lambda_function" "decision_engine" {
  function_name    = "${local.name_prefix}-decision-engine"
  role             = aws_iam_role.decision_engine.arn
  runtime          = var.lambda_runtime
  handler          = "fraud_detection.handlers.decision_engine.handler"
  filename         = data.archive_file.fraud_detection_pkg.output_path
  source_code_hash = data.archive_file.fraud_detection_pkg.output_base64sha256
  timeout          = var.lambda_timeout_seconds
  memory_size      = var.lambda_memory_mb

  environment {
    variables = merge(local.common_lambda_env, {
      RESPONSE_QUEUE_URL = aws_sqs_queue.response.url
    })
  }

  tags = local.common_tags
}

resource "aws_lambda_permission" "eventbridge_decision" {
  statement_id  = "AllowEventBridge"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.decision_engine.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.fraud_analyzed.arn
}
