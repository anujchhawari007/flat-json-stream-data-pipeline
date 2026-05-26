# ──────────────────────────────────────────────────────────────────────────────
# modules/observability — CloudWatch log groups, alarms, SNS topic,
# Managed Grafana + Managed Prometheus workspaces.
# ──────────────────────────────────────────────────────────────────────────────

variable "name_prefix" {
  type = string
}

variable "kms_logs_key_arn" {
  type = string
}

variable "alert_email" {
  type = string
}

# ── SNS topic for alarms ──

resource "aws_sns_topic" "alerts" {
  name              = "${var.name_prefix}-alerts"
  kms_master_key_id = var.kms_logs_key_arn
}

resource "aws_sns_topic_subscription" "alerts_email" {
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

# ── Shared log groups (KMS-encrypted) ──

locals {
  log_groups = [
    "ingestion/sec-edgar",
    "ingestion/earnings",
    "ingestion/news",
    "ingestion/market-data",
    "nlp/preprocessor",
    "engines/intraday",
    "engines/midterm",
    "engines/longterm",
    "execution/order-router",
    "execution/broker-connector",
    "audit/audit-trail-logger",
  ]
}

resource "aws_cloudwatch_log_group" "groups" {
  for_each          = toset(local.log_groups)
  name              = "/${var.name_prefix}/${each.key}"
  retention_in_days = 30
  kms_key_id        = var.kms_logs_key_arn
}

# ── Latency alarms aligned with BRD §6.1 ──

resource "aws_cloudwatch_metric_alarm" "news_e2e_latency" {
  alarm_name          = "${var.name_prefix}-news-e2e-latency-p95"
  alarm_description   = "BRD §6.1: news → embedding p95 over 300 ms for 5 minutes."
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 5
  metric_name         = "NewsE2ELatencyP95"
  namespace           = "NashAlpha/NLP"
  period              = 60
  statistic           = "Maximum"
  threshold           = 300
  alarm_actions       = [aws_sns_topic.alerts.arn]
  treat_missing_data  = "notBreaching"
}

resource "aws_cloudwatch_metric_alarm" "decision_latency" {
  alarm_name          = "${var.name_prefix}-decision-latency-p95"
  alarm_description   = "BRD §6.1: game-theoretic decision > 1.5 s p95 for 5 minutes."
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 5
  metric_name         = "DecisionLatencyP95"
  namespace           = "NashAlpha/Engine"
  period              = 60
  statistic           = "Maximum"
  threshold           = 1500
  alarm_actions       = [aws_sns_topic.alerts.arn]
  treat_missing_data  = "notBreaching"
}

# ── Managed Prometheus + Managed Grafana ──

resource "aws_prometheus_workspace" "main" {
  alias = "${var.name_prefix}-prom"
}

resource "aws_grafana_workspace" "main" {
  name                     = "${var.name_prefix}-grafana"
  account_access_type      = "CURRENT_ACCOUNT"
  authentication_providers = ["AWS_SSO"]
  permission_type          = "SERVICE_MANAGED"
  data_sources             = ["PROMETHEUS", "CLOUDWATCH"]
}

output "alerts_topic_arn" {
  value = aws_sns_topic.alerts.arn
}

output "prometheus_workspace_arn" {
  value = aws_prometheus_workspace.main.arn
}

output "grafana_workspace_endpoint" {
  value = aws_grafana_workspace.main.endpoint
}
