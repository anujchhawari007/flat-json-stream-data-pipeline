# Variables for the dev environment in us-east-1.
# Run: terraform apply -var-file=envs/dev-us-east-1.tfvars

aws_region  = "us-east-1"
environment = "dev"
alert_email = "ops-dev@example.com"

# Dev profile — cost-optimised.
msk_broker_count                        = 2
eks_gpu_desired                         = 0
sagemaker_hsmoe_provisioned_concurrency = 0
