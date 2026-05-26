variable "aws_region" {
  description = "AWS region to deploy NashAlpha MVP."
  type        = string
  default     = "us-east-1"
  validation {
    condition     = can(regex("^[a-z]{2}-[a-z]+-[0-9]$", var.aws_region))
    error_message = "aws_region must be a valid AWS region identifier, e.g. us-east-1."
  }
}

variable "environment" {
  description = "Deployment environment (dev | staging | prod)."
  type        = string
  default     = "dev"
  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment must be one of: dev, staging, prod."
  }
}

variable "project" {
  description = "Default project tag value."
  type        = string
  default     = "nashalpha"
}

variable "vpc_cidr" {
  description = "VPC CIDR block."
  type        = string
  default     = "10.40.0.0/16"
}

variable "availability_zones" {
  description = "AZs to span. Three required for multi-AZ HA."
  type        = list(string)
  default     = ["us-east-1a", "us-east-1b", "us-east-1c"]
  validation {
    condition     = length(var.availability_zones) >= 2
    error_message = "At least two AZs are required for HA."
  }
}

variable "alert_email" {
  description = "Email address that receives CloudWatch alarms."
  type        = string
  default     = "ops@example.com"
}

variable "audit_retention_years" {
  description = "Years of S3 Object Lock retention for the audit bucket. BRD §6.3 immutability."
  type        = number
  default     = 7
  validation {
    condition     = var.audit_retention_years >= 1 && var.audit_retention_years <= 100
    error_message = "audit_retention_years must be between 1 and 100."
  }
}

# ── Scaling knobs (cost-sensitive — see DA-style comments in modules) ──

variable "msk_broker_count" {
  description = "Number of MSK brokers. 3 = multi-AZ HA. 2 acceptable for dev."
  type        = number
  default     = 3
  validation {
    condition     = var.msk_broker_count >= 2 && var.msk_broker_count <= 9
    error_message = "msk_broker_count must be between 2 and 9."
  }
}

variable "msk_instance_type" {
  description = "MSK broker instance type."
  type        = string
  default     = "kafka.m7g.large"
}

variable "eks_gpu_desired" {
  description = "Desired GPU node count. # COST: g5.xlarge is ~$1/hr per node. Keep at 0 until DRL is in use."
  type        = number
  default     = 0
  validation {
    condition     = var.eks_gpu_desired >= 0 && var.eks_gpu_desired <= 20
    error_message = "eks_gpu_desired must be between 0 and 20."
  }
}

variable "sagemaker_hsmoe_provisioned_concurrency" {
  description = "Provisioned concurrency units on the HSMoE endpoint. 0 = on-demand (cold starts allowed)."
  type        = number
  default     = 0
  validation {
    condition     = var.sagemaker_hsmoe_provisioned_concurrency >= 0
    error_message = "Must be non-negative."
  }
}
