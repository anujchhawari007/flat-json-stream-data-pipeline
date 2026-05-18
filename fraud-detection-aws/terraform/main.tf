terraform {
  required_version = ">= 1.5.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
    archive = {
      source  = "hashicorp/archive"
      version = "~> 2.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

locals {
  name_prefix = "fraud-detection-${var.environment}"
  common_tags = {
    Project     = "fraud-detection"
    Environment = var.environment
    ManagedBy   = "terraform"
  }
}

# ── KMS key (security-isolated from any other pipeline) ──────────────────────
resource "aws_kms_key" "fraud" {
  description             = "${local.name_prefix} encryption key"
  enable_key_rotation     = true
  deletion_window_in_days = 14
  tags                    = local.common_tags
}

resource "aws_kms_alias" "fraud" {
  name          = "alias/${local.name_prefix}"
  target_key_id = aws_kms_key.fraud.key_id
}
