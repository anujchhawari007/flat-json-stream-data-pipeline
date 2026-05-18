# ── fraud_transactions: primary transaction store ─────────────────────────────
resource "aws_dynamodb_table" "fraud_transactions" {
  name         = "${local.name_prefix}-transactions"
  billing_mode = var.dynamo_billing_mode
  hash_key     = "transaction_id"

  dynamic "provisioned_throughput" {
    for_each = var.dynamo_billing_mode == "PROVISIONED" ? [1] : []
    content {
      read_capacity  = var.dynamo_read_capacity
      write_capacity = var.dynamo_write_capacity
    }
  }

  attribute {
    name = "transaction_id"
    type = "S"
  }

  attribute {
    name = "user_id"
    type = "S"
  }

  attribute {
    name = "timestamp"
    type = "S"
  }

  attribute {
    name = "status"
    type = "S"
  }

  # GSI1: velocity queries — user's transactions in a time window
  global_secondary_index {
    name            = "user_id_timestamp_index"
    hash_key        = "user_id"
    range_key       = "timestamp"
    projection_type = "INCLUDE"
    non_key_attributes = ["amount", "status", "risk_level", "merchant_id"]

    dynamic "provisioned_throughput" {
      for_each = var.dynamo_billing_mode == "PROVISIONED" ? [1] : []
      content {
        read_capacity  = var.dynamo_read_capacity
        write_capacity = var.dynamo_write_capacity
      }
    }
  }

  # GSI2: operational queries (stale PENDING, recovery)
  global_secondary_index {
    name            = "status_timestamp_index"
    hash_key        = "status"
    range_key       = "timestamp"
    projection_type = "INCLUDE"
    non_key_attributes = ["transaction_id", "user_id", "amount"]

    dynamic "provisioned_throughput" {
      for_each = var.dynamo_billing_mode == "PROVISIONED" ? [1] : []
      content {
        read_capacity  = var.dynamo_read_capacity
        write_capacity = var.dynamo_write_capacity
      }
    }
  }

  ttl {
    attribute_name = "ttl"
    enabled        = true
  }

  point_in_time_recovery {
    enabled = true
  }

  server_side_encryption {
    enabled     = true
    kms_key_arn = aws_kms_key.fraud.arn
  }

  tags = local.common_tags
}

# ── fraud_blacklist: merchant / IP / user entity blacklist ────────────────────
resource "aws_dynamodb_table" "fraud_blacklist" {
  name         = "${local.name_prefix}-blacklist"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "entity_id"
  range_key    = "entity_type"

  attribute {
    name = "entity_id"
    type = "S"
  }

  attribute {
    name = "entity_type"
    type = "S"
  }

  server_side_encryption {
    enabled     = true
    kms_key_arn = aws_kms_key.fraud.arn
  }

  tags = local.common_tags
}
