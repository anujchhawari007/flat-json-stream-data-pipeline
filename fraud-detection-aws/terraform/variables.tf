variable "aws_region" {
  description = "AWS region to deploy into"
  type        = string
  default     = "us-east-1"
}

variable "environment" {
  description = "Deployment environment (dev, staging, prod)"
  type        = string
  default     = "dev"
}

variable "alert_email" {
  description = "Email address for fraud alert SNS notifications"
  type        = string
}

variable "dynamo_billing_mode" {
  description = "DynamoDB billing mode: PAY_PER_REQUEST or PROVISIONED"
  type        = string
  default     = "PAY_PER_REQUEST"
}

variable "dynamo_read_capacity" {
  description = "DynamoDB read capacity (only used when billing_mode=PROVISIONED)"
  type        = number
  default     = 5
}

variable "dynamo_write_capacity" {
  description = "DynamoDB write capacity (only used when billing_mode=PROVISIONED)"
  type        = number
  default     = 5
}

variable "kinesis_shard_count" {
  description = "Number of Kinesis shards for the fraud detection stream"
  type        = number
  default     = 2
}

variable "sagemaker_endpoint_name" {
  description = "Name of the SageMaker real-time inference endpoint for fraud scoring"
  type        = string
  default     = "fraud-detection-endpoint"
}

variable "lambda_runtime" {
  description = "Python runtime for all Lambda functions"
  type        = string
  default     = "python3.12"
}

variable "lambda_timeout_seconds" {
  description = "Lambda function timeout in seconds"
  type        = number
  default     = 30
}

variable "lambda_memory_mb" {
  description = "Lambda function memory in MB"
  type        = number
  default     = 256
}

variable "high_risk_country_codes" {
  description = "Comma-separated ISO-3166-1 alpha-2 country codes considered high risk"
  type        = string
  default     = "KP,IR,SY,CU"
}

variable "max_txn_per_hour" {
  description = "Velocity rule: maximum transactions per user per hour before flagging"
  type        = number
  default     = 10
}

variable "max_single_amount" {
  description = "Rule: single transaction amount threshold (USD) before flagging"
  type        = number
  default     = 10000
}

variable "new_device_amount_threshold" {
  description = "Rule: high amount threshold on new devices"
  type        = number
  default     = 500
}

variable "audit_glacier_transition_days" {
  description = "Days after write before audit records transition to GLACIER storage"
  type        = number
  default     = 90
}
