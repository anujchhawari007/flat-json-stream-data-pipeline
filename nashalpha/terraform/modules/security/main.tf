# ──────────────────────────────────────────────────────────────────────────────
# modules/security — Four KMS CMKs with rotation, Secrets Manager scaffolds.
# ──────────────────────────────────────────────────────────────────────────────

variable "name_prefix" {
  type = string
}

data "aws_caller_identity" "current" {}

locals {
  key_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "EnableRootAccountAdmin"
        Effect    = "Allow"
        Principal = { AWS = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:root" }
        Action    = "kms:*"
        Resource  = "*"
      }
    ]
  })
}

resource "aws_kms_key" "data" {
  description             = "${var.name_prefix} data CMK (S3, DynamoDB, EBS, Kinesis)"
  enable_key_rotation     = true
  deletion_window_in_days = 30
  policy                  = local.key_policy
}

resource "aws_kms_alias" "data" {
  name          = "alias/${var.name_prefix}-data"
  target_key_id = aws_kms_key.data.key_id
}

resource "aws_kms_key" "logs" {
  description             = "${var.name_prefix} logs CMK (CloudWatch Logs, VPC Flow Logs, CloudTrail)"
  enable_key_rotation     = true
  deletion_window_in_days = 30

  # CloudWatch Logs needs permission to use the key for log group encryption.
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "EnableRootAccountAdmin"
        Effect    = "Allow"
        Principal = { AWS = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:root" }
        Action    = "kms:*"
        Resource  = "*"
      },
      {
        Sid       = "AllowCloudWatchLogs"
        Effect    = "Allow"
        Principal = { Service = "logs.amazonaws.com" }
        Action = [
          "kms:Encrypt*", "kms:Decrypt*", "kms:ReEncrypt*",
          "kms:GenerateDataKey*", "kms:Describe*"
        ]
        Resource = "*"
        Condition = {
          ArnLike = {
            "kms:EncryptionContext:aws:logs:arn" = "arn:aws:logs:*:${data.aws_caller_identity.current.account_id}:*"
          }
        }
      },
      {
        Sid       = "AllowCloudTrailKeyUsage"
        Effect    = "Allow"
        Principal = { Service = "cloudtrail.amazonaws.com" }
        Action    = ["kms:DescribeKey", "kms:GenerateDataKey*", "kms:Encrypt", "kms:Decrypt"]
        Resource  = "*"
      }
    ]
  })
}

resource "aws_kms_alias" "logs" {
  name          = "alias/${var.name_prefix}-logs"
  target_key_id = aws_kms_key.logs.key_id
}

resource "aws_kms_key" "msk" {
  description             = "${var.name_prefix} MSK at-rest CMK"
  enable_key_rotation     = true
  deletion_window_in_days = 30
  policy                  = local.key_policy
}

resource "aws_kms_alias" "msk" {
  name          = "alias/${var.name_prefix}-msk"
  target_key_id = aws_kms_key.msk.key_id
}

resource "aws_kms_key" "secrets" {
  description             = "${var.name_prefix} Secrets Manager CMK"
  enable_key_rotation     = true
  deletion_window_in_days = 30
  policy                  = local.key_policy
}

resource "aws_kms_alias" "secrets" {
  name          = "alias/${var.name_prefix}-secrets"
  target_key_id = aws_kms_key.secrets.key_id
}

# ── Secrets Manager scaffolds (real values supplied out-of-band) ──

resource "aws_secretsmanager_secret" "broker_api_key" {
  name        = "${var.name_prefix}/broker/api-key"
  description = "Broker REST API key — populated out of band."
  kms_key_id  = aws_kms_key.secrets.arn
}

resource "aws_secretsmanager_secret" "broker_fix_cert" {
  name        = "${var.name_prefix}/broker/fix-cert"
  description = "Broker FIX client certificate (PEM + private key)."
  kms_key_id  = aws_kms_key.secrets.arn
}

resource "aws_secretsmanager_secret" "proxies_brightdata" {
  name        = "${var.name_prefix}/proxies/brightdata"
  description = "BrightData residential proxy credentials."
  kms_key_id  = aws_kms_key.secrets.arn
}

resource "aws_secretsmanager_secret" "proxies_scrapeops" {
  name        = "${var.name_prefix}/proxies/scrapeops"
  description = "ScrapeOps fallback proxy credentials."
  kms_key_id  = aws_kms_key.secrets.arn
}

resource "aws_secretsmanager_secret" "timescale_superuser" {
  name        = "${var.name_prefix}/postgres/timescale-superuser"
  description = "TimescaleDB superuser password."
  kms_key_id  = aws_kms_key.secrets.arn
}

# ── GuardDuty + Security Hub baseline ──

resource "aws_guardduty_detector" "main" {
  enable = true
  datasources {
    s3_logs {
      enable = true
    }
    kubernetes {
      audit_logs {
        enable = true
      }
    }
  }
}

resource "aws_securityhub_account" "main" {}

# ── Outputs ──

output "kms_data_key_arn" { value = aws_kms_key.data.arn }
output "kms_logs_key_arn" { value = aws_kms_key.logs.arn }
output "kms_msk_key_arn" { value = aws_kms_key.msk.arn }
output "kms_secrets_key_arn" { value = aws_kms_key.secrets.arn }
