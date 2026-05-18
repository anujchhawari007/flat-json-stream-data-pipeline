# ── S3 Audit Bucket (Object Lock COMPLIANCE, immutable audit trail) ───────────
resource "aws_s3_bucket" "audit" {
  bucket        = "${local.name_prefix}-audit-${data.aws_caller_identity.current.account_id}"
  force_destroy = false  # prevent accidental deletion of audit records
  tags          = local.common_tags
}

data "aws_caller_identity" "current" {}

resource "aws_s3_bucket_versioning" "audit" {
  bucket = aws_s3_bucket.audit.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_object_lock_configuration" "audit" {
  bucket = aws_s3_bucket.audit.id

  rule {
    default_retention {
      mode = "COMPLIANCE"
      days = 90
    }
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "audit" {
  bucket = aws_s3_bucket.audit.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.fraud.arn
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_public_access_block" "audit" {
  bucket                  = aws_s3_bucket.audit.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "audit" {
  bucket = aws_s3_bucket.audit.id

  rule {
    id     = "audit-tiering"
    status = "Enabled"

    filter {
      prefix = "audit/"
    }

    transition {
      days          = 30
      storage_class = "STANDARD_IA"
    }

    transition {
      days          = var.audit_glacier_transition_days
      storage_class = "GLACIER"
    }
  }
}
