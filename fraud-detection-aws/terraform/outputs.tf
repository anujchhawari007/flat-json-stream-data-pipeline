output "api_gateway_endpoint" {
  description = "API Gateway endpoint URL for POST /transactions"
  value       = "${aws_api_gateway_stage.fraud.invoke_url}/transactions"
}

output "kinesis_stream_name" {
  description = "Kinesis fraud detection stream name"
  value       = aws_kinesis_stream.fraud.name
}

output "eventbridge_bus_name" {
  description = "EventBridge custom bus name"
  value       = aws_cloudwatch_event_bus.fraud.name
}

output "fraud_transactions_table" {
  description = "DynamoDB fraud transactions table name"
  value       = aws_dynamodb_table.fraud_transactions.name
}

output "audit_bucket" {
  description = "S3 audit bucket name"
  value       = aws_s3_bucket.audit.id
}

output "alert_sns_topic_arn" {
  description = "SNS topic ARN for HIGH risk alerts"
  value       = aws_sns_topic.fraud_alerts.arn
}

output "critical_sns_topic_arn" {
  description = "SNS topic ARN for CRITICAL risk alerts"
  value       = aws_sns_topic.fraud_critical.arn
}

output "response_queue_url" {
  description = "SQS URL for async decision callback polling"
  value       = aws_sqs_queue.response.url
}

output "kms_key_id" {
  description = "KMS key ID for all fraud-detection encryption"
  value       = aws_kms_key.fraud.key_id
}
