# ── SNS Topics for Alerts ─────────────────────────────────────────────────────
resource "aws_sns_topic" "fraud_alerts" {
  name              = "${local.name_prefix}-alerts"
  kms_master_key_id = aws_kms_key.fraud.id
  tags              = local.common_tags
}

resource "aws_sns_topic" "fraud_critical" {
  name              = "${local.name_prefix}-critical-alerts"
  kms_master_key_id = aws_kms_key.fraud.id
  tags              = local.common_tags
}

resource "aws_sns_topic_subscription" "fraud_alerts_email" {
  topic_arn = aws_sns_topic.fraud_alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

resource "aws_sns_topic_subscription" "fraud_critical_email" {
  topic_arn = aws_sns_topic.fraud_critical.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

# ── SQS Response Queue (async decision callback) ───────────────────────────────
resource "aws_sqs_queue" "response_dlq" {
  name                      = "${local.name_prefix}-response-dlq"
  kms_master_key_id         = aws_kms_key.fraud.id
  message_retention_seconds = 1209600  # 14 days
  tags                      = local.common_tags
}

resource "aws_sqs_queue" "response" {
  name                       = "${local.name_prefix}-response"
  kms_master_key_id          = aws_kms_key.fraud.id
  visibility_timeout_seconds = 60
  message_retention_seconds  = 86400  # 1 day

  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.response_dlq.arn
    maxReceiveCount     = 3
  })

  tags = local.common_tags
}
