# ──────────────────────────────────────────────────────────────────────────────
# modules/streaming — Amazon MSK provisioned cluster with IAM SASL auth.
# COST: 3 × kafka.m7g.large brokers ≈ $700/month; tune broker_count for dev.
# ──────────────────────────────────────────────────────────────────────────────

variable "name_prefix" {
  type = string
}

variable "vpc_id" {
  type = string
}

variable "data_subnet_ids" {
  type = list(string)
}

variable "broker_count" {
  type = number
}

variable "instance_type" {
  type = string
}

variable "kms_msk_key_arn" {
  type = string
}

resource "aws_security_group" "msk" {
  name        = "${var.name_prefix}-msk"
  description = "MSK broker access from the VPC."
  vpc_id      = var.vpc_id

  ingress {
    from_port   = 9098
    to_port     = 9098
    protocol    = "tcp"
    self        = true
    description = "IAM SASL within SG"
  }

  ingress {
    from_port   = 9098
    to_port     = 9098
    protocol    = "tcp"
    cidr_blocks = ["10.40.0.0/16"]
    description = "IAM SASL from VPC"
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_cloudwatch_log_group" "msk_broker" {
  name              = "/${var.name_prefix}/msk/broker"
  retention_in_days = 30
}

resource "aws_msk_cluster" "main" {
  cluster_name           = "${var.name_prefix}-msk"
  kafka_version          = "3.7.x"
  number_of_broker_nodes = var.broker_count

  broker_node_group_info {
    instance_type   = var.instance_type
    client_subnets  = slice(var.data_subnet_ids, 0, var.broker_count)
    security_groups = [aws_security_group.msk.id]

    storage_info {
      ebs_storage_info {
        volume_size = 100
      }
    }
  }

  client_authentication {
    sasl {
      iam = true
    }
  }

  encryption_info {
    encryption_at_rest_kms_key_arn = var.kms_msk_key_arn
    encryption_in_transit {
      client_broker = "TLS"
      in_cluster    = true
    }
  }

  logging_info {
    broker_logs {
      cloudwatch_logs {
        enabled   = true
        log_group = aws_cloudwatch_log_group.msk_broker.name
      }
    }
  }
}

# ── Outputs ──

output "cluster_arn" { value = aws_msk_cluster.main.arn }
output "bootstrap_brokers_sasl_iam" { value = aws_msk_cluster.main.bootstrap_brokers_sasl_iam }
output "security_group_id" { value = aws_security_group.msk.id }
