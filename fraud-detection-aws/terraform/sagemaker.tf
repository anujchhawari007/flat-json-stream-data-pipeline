# ── SageMaker Endpoint (placeholder — model training/registration is out of scope)
# Deploy your trained fraud model to SageMaker separately, then set
# var.sagemaker_endpoint_name to point to the deployed endpoint.
# The fraud_engine Lambda will invoke it via sagemaker:InvokeEndpoint.
#
# To create a real endpoint, uncomment and complete the resources below after
# registering your model in SageMaker Model Registry.

# variable "sagemaker_model_data_url" {
#   description = "S3 URI of the trained model artefact (model.tar.gz)"
#   type        = string
#   default     = ""
# }
#
# resource "aws_iam_role" "sagemaker_execution" { ... }
#
# resource "aws_sagemaker_model" "fraud" {
#   name               = "${local.name_prefix}-model"
#   execution_role_arn = aws_iam_role.sagemaker_execution.arn
#
#   primary_container {
#     image          = "683313688378.dkr.ecr.us-east-1.amazonaws.com/sagemaker-scikit-learn:1.2-1"
#     model_data_url = var.sagemaker_model_data_url
#   }
# }
#
# resource "aws_sagemaker_endpoint_configuration" "fraud" {
#   name = "${local.name_prefix}-endpoint-config"
#
#   production_variants {
#     variant_name           = "primary"
#     model_name             = aws_sagemaker_model.fraud.name
#     instance_type          = "ml.m5.large"
#     initial_instance_count = 1
#   }
# }
#
# resource "aws_sagemaker_endpoint" "fraud" {
#   name                 = var.sagemaker_endpoint_name
#   endpoint_config_name = aws_sagemaker_endpoint_configuration.fraud.name
# }

output "sagemaker_endpoint_name" {
  description = "SageMaker endpoint name to configure in fraud_engine Lambda"
  value       = var.sagemaker_endpoint_name
}
