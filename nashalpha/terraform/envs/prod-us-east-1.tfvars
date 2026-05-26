# Variables for the prod environment in us-east-1.
# Run: terraform apply -var-file=envs/prod-us-east-1.tfvars

aws_region  = "us-east-1"
environment = "prod"
alert_email = "ops@example.com"

# Prod profile — meets BRD §6.1 / §6.2 (multi-AZ).
msk_broker_count                        = 3
eks_gpu_desired                         = 2
sagemaker_hsmoe_provisioned_concurrency = 2
