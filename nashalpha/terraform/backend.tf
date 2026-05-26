# Partial S3 backend. bucket / region / dynamodb_table come from the
# environment-specific file under envs/. This mirrors the pattern used by
# streaming_json_pipeline/terraform/main.tf so state cannot be shared
# across environments by accident.
#
# Run: terraform init -backend-config=envs/<env>-<region>.hcl

terraform {
  backend "s3" {
    key = "nashalpha/terraform.tfstate"
  }
}
