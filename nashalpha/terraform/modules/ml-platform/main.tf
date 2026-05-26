# ──────────────────────────────────────────────────────────────────────────────
# modules/ml-platform — SageMaker Studio domain, execution role,
# model package group. Endpoints are created out-of-band by the training
# pipeline since they require a model artefact.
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

variable "curated_bucket_arn" {
  type = string
}

variable "models_bucket_arn" {
  type = string
}

variable "kms_data_key_arn" {
  type = string
}

variable "hsmoe_provisioned_concurrency" {
  type        = number
  description = "Provisioned concurrency units for the HSMoE endpoint (declared via SSM, applied by deploy pipeline). # COST: each PC unit ≈ $0.40/hr on g5.2xlarge."
}

# ── SageMaker execution role ──

resource "aws_iam_role" "sagemaker_exec" {
  name = "${var.name_prefix}-sagemaker-exec"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "sagemaker.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "sagemaker_exec" {
  name = "sagemaker-data-access"
  role = aws_iam_role.sagemaker_exec.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = ["s3:GetObject", "s3:PutObject", "s3:ListBucket"]
        Resource = [
          var.curated_bucket_arn,
          "${var.curated_bucket_arn}/*",
          var.models_bucket_arn,
          "${var.models_bucket_arn}/*"
        ]
      },
      {
        Effect   = "Allow"
        Action   = ["kms:Decrypt", "kms:GenerateDataKey", "kms:DescribeKey"]
        Resource = var.kms_data_key_arn
      },
      {
        Effect = "Allow"
        Action = [
          "logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents",
          "ecr:GetAuthorizationToken", "ecr:BatchCheckLayerAvailability",
          "ecr:GetDownloadUrlForLayer", "ecr:BatchGetImage"
        ]
        Resource = "*"
      }
    ]
  })
}

resource "aws_iam_role_policy_attachment" "sagemaker_full" {
  role       = aws_iam_role.sagemaker_exec.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSageMakerFullAccess"
}

# ── Studio domain ──

resource "aws_security_group" "sagemaker_studio" {
  name        = "${var.name_prefix}-sagemaker-studio"
  description = "Egress SG for SageMaker Studio apps."
  vpc_id      = var.vpc_id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_sagemaker_domain" "main" {
  domain_name = "${var.name_prefix}-studio"
  auth_mode   = "IAM"
  vpc_id      = var.vpc_id
  subnet_ids  = var.private_subnets
  kms_key_id  = var.kms_data_key_arn

  default_user_settings {
    execution_role  = aws_iam_role.sagemaker_exec.arn
    security_groups = [aws_security_group.sagemaker_studio.id]
  }

  app_network_access_type = "VpcOnly"
}

# ── Model package group for the HSMoE model ──

resource "aws_sagemaker_model_package_group" "hsmoe" {
  model_package_group_name        = "${var.name_prefix}-hsmoe"
  model_package_group_description = "Heuristic Sparse MoE financial sentiment model — BRD §4.3."
}

resource "aws_sagemaker_model_package_group" "intraday_drl" {
  model_package_group_name        = "${var.name_prefix}-intraday-drl"
  model_package_group_description = "Intraday PPO actor-critic — BRD §5.1."
}

resource "aws_sagemaker_model_package_group" "midterm_cnn_bilstm" {
  model_package_group_name        = "${var.name_prefix}-midterm-cnn-bilstm"
  model_package_group_description = "Mid-term CNN-BiLSTM — BRD §5.2."
}

resource "aws_sagemaker_model_package_group" "longterm_e2e" {
  model_package_group_name        = "${var.name_prefix}-longterm-e2e"
  model_package_group_description = "Long-term E2E portfolio optimizer — BRD §5.3."
}

# Surface the HSMoE PC knob as an SSM parameter for the deploy pipeline.

resource "aws_ssm_parameter" "hsmoe_pc_units" {
  name        = "/${var.name_prefix}/sagemaker/hsmoe/provisioned_concurrency"
  description = "Provisioned concurrency units for the HSMoE endpoint."
  type        = "String"
  value       = tostring(var.hsmoe_provisioned_concurrency)
}

# ── Outputs ──

output "domain_id" { value = aws_sagemaker_domain.main.id }
output "sagemaker_exec_role_arn" { value = aws_iam_role.sagemaker_exec.arn }
output "hsmoe_package_group_arn" { value = aws_sagemaker_model_package_group.hsmoe.arn }
