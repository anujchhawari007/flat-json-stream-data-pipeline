# ── Kinesis Data Stream ───────────────────────────────────────────────────────
resource "aws_kinesis_stream" "fraud" {
  name             = "${local.name_prefix}-stream"
  shard_count      = var.kinesis_shard_count
  retention_period = 24

  encryption_type = "KMS"
  kms_key_id      = aws_kms_key.fraud.id

  tags = local.common_tags
}

# ── EventBridge Custom Bus ────────────────────────────────────────────────────
resource "aws_cloudwatch_event_bus" "fraud" {
  name = "${local.name_prefix}-bus"
  tags = local.common_tags
}

# Rule 1: All events → audit_service (wildcard, no filter)
resource "aws_cloudwatch_event_rule" "all_events_to_audit" {
  name           = "${local.name_prefix}-all-events"
  event_bus_name = aws_cloudwatch_event_bus.fraud.name
  description    = "Route all fraud-detection events to the audit service"

  event_pattern = jsonencode({
    source = ["fraud-detection"]
  })

  tags = local.common_tags
}

resource "aws_cloudwatch_event_target" "audit_service" {
  rule           = aws_cloudwatch_event_rule.all_events_to_audit.name
  event_bus_name = aws_cloudwatch_event_bus.fraud.name
  target_id      = "audit-service"
  arn            = aws_lambda_function.audit_service.arn
}

# Rule 2: FRAUD_ANALYZED → decision_engine + risk_alerting (same rule, two targets)
resource "aws_cloudwatch_event_rule" "fraud_analyzed" {
  name           = "${local.name_prefix}-fraud-analyzed"
  event_bus_name = aws_cloudwatch_event_bus.fraud.name
  description    = "Route FRAUD_ANALYZED events to decision engine and risk alerting"

  event_pattern = jsonencode({
    source      = ["fraud-detection"]
    "detail-type" = ["FRAUD_ANALYZED"]
  })

  tags = local.common_tags
}

resource "aws_cloudwatch_event_target" "decision_engine" {
  rule           = aws_cloudwatch_event_rule.fraud_analyzed.name
  event_bus_name = aws_cloudwatch_event_bus.fraud.name
  target_id      = "decision-engine"
  arn            = aws_lambda_function.decision_engine.arn
}

# Rule 3: FRAUD_ANALYZED with HIGH/CRITICAL risk → risk_alerting only
resource "aws_cloudwatch_event_rule" "high_risk_alert" {
  name           = "${local.name_prefix}-high-risk-alert"
  event_bus_name = aws_cloudwatch_event_bus.fraud.name
  description    = "Route HIGH/CRITICAL FRAUD_ANALYZED events to risk alerting"

  event_pattern = jsonencode({
    source        = ["fraud-detection"]
    "detail-type" = ["FRAUD_ANALYZED"]
    detail = {
      risk_level = ["HIGH", "CRITICAL"]
    }
  })

  tags = local.common_tags
}

resource "aws_cloudwatch_event_target" "risk_alerting" {
  rule           = aws_cloudwatch_event_rule.high_risk_alert.name
  event_bus_name = aws_cloudwatch_event_bus.fraud.name
  target_id      = "risk-alerting"
  arn            = aws_lambda_function.risk_alerting.arn
}
