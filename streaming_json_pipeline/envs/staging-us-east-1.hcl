# ──────────────────────────────────────────────────────────────────────────────
# envs/staging-us-east-1.hcl
#
# DA-03 Fix: Partial Terraform backend configuration for staging (us-east-1).
# Uses a separate state file from prod to prevent cross-environment state
# corruption. DynamoDB billing defaults to PAY_PER_REQUEST in staging
# (see staging-us-east-1.tfvars) to avoid $170K+/year provisioned capacity cost.
#
# Usage:
#   terraform init -backend-config=../envs/staging-us-east-1.hcl
#   terraform apply -var-file=../envs/staging-us-east-1.tfvars
# ──────────────────────────────────────────────────────────────────────────────

bucket         = "my-tfstate-staging-us-east-1"        # replace with your state bucket
region         = "us-east-1"
key            = "json-pipeline/staging/us-east-1/terraform.tfstate"
dynamodb_table = "terraform-state-lock-staging"         # optional: state locking table
encrypt        = true
