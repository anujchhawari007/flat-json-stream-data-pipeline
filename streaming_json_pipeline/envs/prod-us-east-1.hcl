# ──────────────────────────────────────────────────────────────────────────────
# envs/prod-us-east-1.hcl
#
# DA-03 Fix: Partial Terraform backend configuration for production (us-east-1).
# The S3 backend stanza in main.tf intentionally omits bucket, region, and key
# so that different environments cannot accidentally share the same state file.
#
# Usage:
#   terraform init -backend-config=../envs/prod-us-east-1.hcl
#   terraform apply -var-file=../envs/prod-us-east-1.tfvars
# ──────────────────────────────────────────────────────────────────────────────

bucket         = "my-tfstate-prod-us-east-1"          # replace with your state bucket
region         = "us-east-1"
key            = "json-pipeline/prod/us-east-1/terraform.tfstate"
dynamodb_table = "terraform-state-lock-prod"           # optional: state locking table
encrypt        = true
