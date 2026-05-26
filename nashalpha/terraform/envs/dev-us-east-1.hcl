# Partial backend config for the dev environment in us-east-1.
# Run: terraform init -backend-config=envs/dev-us-east-1.hcl
#
# The bucket and DynamoDB lock table below must be created out-of-band
# (or via a bootstrap stack) before the first `terraform init`.

bucket         = "nashalpha-tfstate-dev-us-east-1"
key            = "nashalpha/terraform.tfstate"
region         = "us-east-1"
dynamodb_table = "nashalpha-tflock-dev-us-east-1"
encrypt        = true
