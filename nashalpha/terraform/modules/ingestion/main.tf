# ──────────────────────────────────────────────────────────────────────────────
# modules/ingestion — ECS cluster, EventBridge schedules, Kinesis stream,
# IAM roles for the scraper fleet. Task definitions are scaffolded only.
# ──────────────────────────────────────────────────────────────────────────────

variable "name_prefix" {
  type = string
}

variable "vpc_id" {
  type = string
}

variable "private_subnets" {
  type = list(string)
}

variable "raw_bucket_arn" {
  type = string
}

variable "kms_data_key_arn" {
  type = string
}

# ── ECS cluster (Fargate-only) ──

resource "aws_ecs_cluster" "main" {
  name = "${var.name_prefix}-ingestion"

  setting {
    name  = "containerInsights"
    value = "enabled"
  }
}

resource "aws_ecs_cluster_capacity_providers" "main" {
  cluster_name       = aws_ecs_cluster.main.name
  capacity_providers = ["FARGATE", "FARGATE_SPOT"]

  default_capacity_provider_strategy {
    capacity_provider = "FARGATE_SPOT"
    weight            = 4
  }

  default_capacity_provider_strategy {
    capacity_provider = "FARGATE"
    weight            = 1
  }
}

# ── Kinesis Data Stream for the news hot path (250 ms budget — BRD §6.1) ──

resource "aws_kinesis_stream" "news_hot" {
  name             = "${var.name_prefix}-news-hot"
  retention_period = 24

  stream_mode_details {
    stream_mode = "ON_DEMAND"
  }

  encryption_type = "KMS"
  kms_key_id      = var.kms_data_key_arn
}

# ── IAM roles ──

resource "aws_iam_role" "task_execution" {
  name = "${var.name_prefix}-ecs-task-execution"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "task_execution_managed" {
  role       = aws_iam_role.task_execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

resource "aws_iam_role" "scraper_task" {
  name = "${var.name_prefix}-scraper-task"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "scraper_task" {
  name = "scraper-task-permissions"
  role = aws_iam_role.scraper_task.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:PutObject", "s3:PutObjectAcl"]
        Resource = "${var.raw_bucket_arn}/*"
      },
      {
        Effect   = "Allow"
        Action   = ["kinesis:PutRecord", "kinesis:PutRecords"]
        Resource = aws_kinesis_stream.news_hot.arn
      },
      {
        Effect   = "Allow"
        Action   = ["secretsmanager:GetSecretValue"]
        Resource = "*"
        Condition = {
          StringLike = {
            "secretsmanager:SecretId" = "${var.name_prefix}/proxies/*"
          }
        }
      },
      {
        Effect   = "Allow"
        Action   = ["kms:Decrypt", "kms:GenerateDataKey"]
        Resource = var.kms_data_key_arn
      },
      {
        Effect   = "Allow"
        Action   = ["dynamodb:UpdateItem", "dynamodb:GetItem"]
        Resource = "*"
        Condition = {
          StringLike = {
            "aws:ResourceTag/Project" = "nashalpha"
          }
        }
      }
    ]
  })
}

# ── Security group for scraper tasks ──

resource "aws_security_group" "scrapers" {
  name        = "${var.name_prefix}-scrapers"
  description = "Egress-only SG for scraper Fargate tasks."
  vpc_id      = var.vpc_id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

# ── EventBridge schedule — SEC daily ingest (BRD §3.1) ──

resource "aws_scheduler_schedule_group" "ingestion" {
  name = "${var.name_prefix}-ingestion"
}

# Schedules invoke a Step Function (provisioned out-of-band as JSON state
# machines under ../../step-functions/). The state machine ARN is supplied
# via SSM Parameter at apply-time; the schedule references it by name.
# This module only provisions the schedule group + IAM scaffolding.

resource "aws_iam_role" "scheduler" {
  name = "${var.name_prefix}-scheduler"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "scheduler.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "scheduler" {
  name = "scheduler-invoke"
  role = aws_iam_role.scheduler.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["states:StartExecution"]
      Resource = "arn:aws:states:*:*:stateMachine:${var.name_prefix}-*"
    }]
  })
}

# ── Outputs ──

output "cluster_arn" { value = aws_ecs_cluster.main.arn }
output "cluster_name" { value = aws_ecs_cluster.main.name }
output "news_hot_stream_arn" { value = aws_kinesis_stream.news_hot.arn }
output "news_hot_stream_name" { value = aws_kinesis_stream.news_hot.name }
output "scraper_task_role_arn" { value = aws_iam_role.scraper_task.arn }
output "task_execution_role_arn" { value = aws_iam_role.task_execution.arn }
output "scrapers_security_group_id" { value = aws_security_group.scrapers.id }
output "scheduler_role_arn" { value = aws_iam_role.scheduler.arn }
