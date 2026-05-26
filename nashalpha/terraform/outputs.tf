output "vpc_id" {
  value       = module.network.vpc_id
  description = "VPC ID for the NashAlpha environment."
}

output "raw_bucket_name" {
  value       = module.data_storage.raw_bucket_name
  description = "S3 bucket for raw ingested documents (Object Lock compliance)."
}

output "audit_bucket_name" {
  value       = module.data_storage.audit_bucket_name
  description = "S3 bucket for the immutable audit trail (Object Lock compliance)."
}

output "audit_table_name" {
  value       = module.data_storage.audit_table_name
  description = "DynamoDB table that holds per-decision lineage rows (BRD §6.3)."
}

output "msk_bootstrap_brokers" {
  value       = module.streaming.bootstrap_brokers_sasl_iam
  description = "MSK bootstrap brokers (IAM SASL) for producers/consumers."
  sensitive   = true
}

output "sagemaker_domain_id" {
  value       = module.ml_platform.domain_id
  description = "SageMaker Studio domain ID."
}

output "eks_cluster_name" {
  value       = module.compute.cluster_name
  description = "EKS cluster name."
}

output "alerts_sns_topic_arn" {
  value       = module.observability.alerts_topic_arn
  description = "SNS topic that fans out CloudWatch alarm notifications."
}
