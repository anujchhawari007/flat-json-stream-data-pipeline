# Partial backend config for the prod environment in us-east-1.
# Run: terraform init -backend-config=envs/prod-us-east-1.hcl

bucket         = "nashalpha-tfstate-prod-us-east-1"
key            = "nashalpha/terraform.tfstate"
region         = "us-east-1"
dynamodb_table = "nashalpha-tflock-prod-us-east-1"
encrypt        = true
