# ──────────────────────────────────────────────────────────────────────────────
# modules/data-storage — S3 buckets (raw, curated, models, audit) with
# Object Lock; DynamoDB tables (audit-trail, feature-cache, rate-limits,
# news-seen); OpenSearch Serverless vector collection.
# ──────────────────────────────────────────────────────────────────────────────

variable "name_prefix" {
  type = string
}

variable "kms_data_key_arn" {
  type = string
}

variable "audit_retention_years" {
  type = number
}

variable "vpc_id" {
  type = string
}

variable "data_subnet_ids" {
  type = list(string)
}

data "aws_caller_identity" "current" {}

# ── S3 buckets ──

# Helper local for repeated configs.
locals {
  buckets = {
    raw           = { object_lock = true, lock_mode = "COMPLIANCE", retention_years = var.audit_retention_years }
    curated       = { object_lock = false, lock_mode = null, retention_years = 0 }
    models        = { object_lock = true, lock_mode = "GOVERNANCE", retention_years = 3 }
    audit         = { object_lock = true, lock_mode = "COMPLIANCE", retention_years = var.audit_retention_years }
    feature_store = { object_lock = false, lock_mode = null, retention_years = 0 }
  }
}

resource "aws_s3_bucket" "buckets" {
  for_each            = local.buckets
  bucket              = "${var.name_prefix}-${replace(each.key, "_", "-")}-${data.aws_caller_identity.current.account_id}"
  object_lock_enabled = each.value.object_lock
  force_destroy       = false
}

resource "aws_s3_bucket_versioning" "buckets" {
  for_each = aws_s3_bucket.buckets
  bucket   = each.value.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "buckets" {
  for_each = aws_s3_bucket.buckets
  bucket   = each.value.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = var.kms_data_key_arn
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_public_access_block" "buckets" {
  for_each                = aws_s3_bucket.buckets
  bucket                  = each.value.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_object_lock_configuration" "buckets" {
  for_each = { for k, v in local.buckets : k => v if v.object_lock }
  bucket   = aws_s3_bucket.buckets[each.key].id
  rule {
    default_retention {
      mode  = each.value.lock_mode
      years = each.value.retention_years
    }
  }
}

# ── DynamoDB tables ──

resource "aws_dynamodb_table" "audit_trail" {
  name         = "${var.name_prefix}-audit-trail"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "decision_id"

  attribute {
    name = "decision_id"
    type = "S"
  }

  attribute {
    name = "ts"
    type = "S"
  }

  global_secondary_index {
    name            = "ts-index"
    hash_key        = "ts"
    projection_type = "ALL"
  }

  point_in_time_recovery {
    enabled = true
  }

  deletion_protection_enabled = true

  server_side_encryption {
    enabled     = true
    kms_key_arn = var.kms_data_key_arn
  }
}

resource "aws_dynamodb_table" "feature_cache" {
  name         = "${var.name_prefix}-feature-cache"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "ticker"
  range_key    = "engine_horizon"

  attribute {
    name = "ticker"
    type = "S"
  }

  attribute {
    name = "engine_horizon"
    type = "S"
  }

  ttl {
    attribute_name = "expires_at"
    enabled        = true
  }

  point_in_time_recovery {
    enabled = true
  }

  server_side_encryption {
    enabled     = true
    kms_key_arn = var.kms_data_key_arn
  }
}

resource "aws_dynamodb_table" "rate_limits" {
  name         = "${var.name_prefix}-rate-limits"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "host"
  range_key    = "window_start"

  attribute {
    name = "host"
    type = "S"
  }

  attribute {
    name = "window_start"
    type = "N"
  }

  ttl {
    attribute_name = "expires_at"
    enabled        = true
  }

  server_side_encryption {
    enabled     = true
    kms_key_arn = var.kms_data_key_arn
  }
}

resource "aws_dynamodb_table" "news_seen" {
  name         = "${var.name_prefix}-news-seen"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "minhash_band"
  range_key    = "minhash_signature"

  attribute {
    name = "minhash_band"
    type = "S"
  }

  attribute {
    name = "minhash_signature"
    type = "S"
  }

  ttl {
    attribute_name = "expires_at"
    enabled        = true
  }

  server_side_encryption {
    enabled     = true
    kms_key_arn = var.kms_data_key_arn
  }
}

resource "aws_dynamodb_table" "portfolio_weights" {
  name         = "${var.name_prefix}-portfolio-weights"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "rebalance_ts"
  range_key    = "ticker"

  attribute {
    name = "rebalance_ts"
    type = "S"
  }

  attribute {
    name = "ticker"
    type = "S"
  }

  server_side_encryption {
    enabled     = true
    kms_key_arn = var.kms_data_key_arn
  }
}

# ── OpenSearch Serverless (vector engine) ──

resource "aws_opensearchserverless_security_policy" "encryption" {
  name = "${var.name_prefix}-vec-enc"
  type = "encryption"
  policy = jsonencode({
    Rules = [
      {
        Resource     = ["collection/${var.name_prefix}-embeddings"]
        ResourceType = "collection"
      }
    ]
    AWSOwnedKey = true
  })
}

resource "aws_opensearchserverless_security_policy" "network" {
  name = "${var.name_prefix}-vec-net"
  type = "network"
  policy = jsonencode([
    {
      Rules = [
        {
          Resource     = ["collection/${var.name_prefix}-embeddings"]
          ResourceType = "collection"
        }
      ]
      AllowFromPublic = false
      SourceVPCEs     = [aws_opensearchserverless_vpc_endpoint.vec.id]
    }
  ])
}

resource "aws_opensearchserverless_vpc_endpoint" "vec" {
  name       = "${var.name_prefix}-vec-vpce"
  vpc_id     = var.vpc_id
  subnet_ids = var.data_subnet_ids
}

resource "aws_opensearchserverless_collection" "embeddings" {
  name = "${var.name_prefix}-embeddings"
  type = "VECTORSEARCH"

  depends_on = [
    aws_opensearchserverless_security_policy.encryption,
    aws_opensearchserverless_security_policy.network,
  ]
}

# ── Outputs ──

output "raw_bucket_name" { value = aws_s3_bucket.buckets["raw"].id }
output "raw_bucket_arn" { value = aws_s3_bucket.buckets["raw"].arn }
output "curated_bucket_name" { value = aws_s3_bucket.buckets["curated"].id }
output "curated_bucket_arn" { value = aws_s3_bucket.buckets["curated"].arn }
output "models_bucket_name" { value = aws_s3_bucket.buckets["models"].id }
output "models_bucket_arn" { value = aws_s3_bucket.buckets["models"].arn }
output "audit_bucket_name" { value = aws_s3_bucket.buckets["audit"].id }
output "audit_bucket_arn" { value = aws_s3_bucket.buckets["audit"].arn }
output "feature_store_bucket_name" { value = aws_s3_bucket.buckets["feature_store"].id }

output "audit_table_name" { value = aws_dynamodb_table.audit_trail.name }
output "audit_table_arn" { value = aws_dynamodb_table.audit_trail.arn }
output "feature_cache_table_name" { value = aws_dynamodb_table.feature_cache.name }
output "feature_cache_table_arn" { value = aws_dynamodb_table.feature_cache.arn }
output "rate_limits_table_name" { value = aws_dynamodb_table.rate_limits.name }
output "news_seen_table_name" { value = aws_dynamodb_table.news_seen.name }
output "portfolio_weights_table_name" { value = aws_dynamodb_table.portfolio_weights.name }
output "embeddings_collection_arn" { value = aws_opensearchserverless_collection.embeddings.arn }
output "embeddings_collection_endpoint" { value = aws_opensearchserverless_collection.embeddings.collection_endpoint }
