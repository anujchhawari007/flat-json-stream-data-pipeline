# ── CloudWatch Log Groups ─────────────────────────────────────────────────────
resource "aws_cloudwatch_log_group" "ingestion_handler" {
  name              = "/aws/lambda/${aws_lambda_function.ingestion_handler.function_name}"
  retention_in_days = 30
  kms_key_id        = aws_kms_key.fraud.arn
  tags              = local.common_tags
}

resource "aws_cloudwatch_log_group" "fraud_engine" {
  name              = "/aws/lambda/${aws_lambda_function.fraud_engine.function_name}"
  retention_in_days = 30
  kms_key_id        = aws_kms_key.fraud.arn
  tags              = local.common_tags
}

resource "aws_cloudwatch_log_group" "decision_engine" {
  name              = "/aws/lambda/${aws_lambda_function.decision_engine.function_name}"
  retention_in_days = 30
  kms_key_id        = aws_kms_key.fraud.arn
  tags              = local.common_tags
}

resource "aws_cloudwatch_log_group" "audit_service" {
  name              = "/aws/lambda/${aws_lambda_function.audit_service.function_name}"
  retention_in_days = 90  # longer retention for compliance
  kms_key_id        = aws_kms_key.fraud.arn
  tags              = local.common_tags
}

resource "aws_cloudwatch_log_group" "risk_alerting" {
  name              = "/aws/lambda/${aws_lambda_function.risk_alerting.function_name}"
  retention_in_days = 30
  kms_key_id        = aws_kms_key.fraud.arn
  tags              = local.common_tags
}

# ── CloudWatch Alarms ─────────────────────────────────────────────────────────
resource "aws_cloudwatch_metric_alarm" "fraud_engine_errors" {
  alarm_name          = "${local.name_prefix}-fraud-engine-errors"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  metric_name         = "Errors"
  namespace           = "AWS/Lambda"
  period              = 60
  statistic           = "Sum"
  threshold           = 0
  alarm_description   = "Fraud engine Lambda is throwing errors"
  alarm_actions       = [aws_sns_topic.fraud_alerts.arn]
  treat_missing_data  = "notBreaching"

  dimensions = {
    FunctionName = aws_lambda_function.fraud_engine.function_name
  }

  tags = local.common_tags
}

resource "aws_cloudwatch_metric_alarm" "audit_service_errors" {
  alarm_name          = "${local.name_prefix}-audit-service-errors"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "Errors"
  namespace           = "AWS/Lambda"
  period              = 60
  statistic           = "Sum"
  threshold           = 0
  alarm_description   = "Audit service Lambda errors — compliance risk"
  alarm_actions       = [aws_sns_topic.fraud_critical.arn]
  treat_missing_data  = "notBreaching"

  dimensions = {
    FunctionName = aws_lambda_function.audit_service.function_name
  }

  tags = local.common_tags
}

resource "aws_cloudwatch_metric_alarm" "kinesis_iterator_age" {
  alarm_name          = "${local.name_prefix}-kinesis-iterator-age"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 3
  metric_name         = "GetRecords.IteratorAgeMilliseconds"
  namespace           = "AWS/Kinesis"
  period              = 60
  extended_statistic  = "p99"
  threshold           = 30000
  alarm_description   = "Kinesis consumer is falling behind — fraud scoring delay risk"
  alarm_actions       = [aws_sns_topic.fraud_alerts.arn]
  treat_missing_data  = "notBreaching"

  dimensions = {
    StreamName = aws_kinesis_stream.fraud.name
  }

  tags = local.common_tags
}

resource "aws_cloudwatch_metric_alarm" "decision_engine_errors" {
  alarm_name          = "${local.name_prefix}-decision-engine-errors"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  metric_name         = "Errors"
  namespace           = "AWS/Lambda"
  period              = 60
  statistic           = "Sum"
  threshold           = 0
  alarm_description   = "Decision engine Lambda errors — transactions may not be decided"
  alarm_actions       = [aws_sns_topic.fraud_alerts.arn]
  treat_missing_data  = "notBreaching"

  dimensions = {
    FunctionName = aws_lambda_function.decision_engine.function_name
  }

  tags = local.common_tags
}

resource "aws_cloudwatch_metric_alarm" "response_queue_dlq_depth" {
  alarm_name          = "${local.name_prefix}-response-dlq-depth"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "ApproximateNumberOfMessagesVisible"
  namespace           = "AWS/SQS"
  period              = 60
  statistic           = "Sum"
  threshold           = 0
  alarm_description   = "Response DLQ has messages — downstream callbacks are failing"
  alarm_actions       = [aws_sns_topic.fraud_alerts.arn]
  treat_missing_data  = "notBreaching"

  dimensions = {
    QueueName = aws_sqs_queue.response_dlq.name
  }

  tags = local.common_tags
}
