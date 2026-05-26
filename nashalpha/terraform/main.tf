# ──────────────────────────────────────────────────────────────────────────────
# nashalpha/terraform/main.tf
# Root composition for the NashAlpha MVP — see ../architecture/ for design.
# ──────────────────────────────────────────────────────────────────────────────

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project     = var.project
      Environment = var.environment
      ManagedBy   = "terraform"
      Component   = "nashalpha"
    }
  }
}

data "aws_caller_identity" "current" {}
data "aws_region" "current" {}

locals {
  name_prefix = "${var.project}-${var.environment}"
  account_id  = data.aws_caller_identity.current.account_id
  region      = data.aws_region.current.name
}

# ──────────────────────────────────────────────────────────────────────────────
# Foundation modules (deployable — cheap)
# ──────────────────────────────────────────────────────────────────────────────

module "security" {
  source      = "./modules/security"
  name_prefix = local.name_prefix
}

module "network" {
  source               = "./modules/network"
  name_prefix          = local.name_prefix
  vpc_cidr             = var.vpc_cidr
  availability_zones   = var.availability_zones
  flow_log_kms_key_arn = module.security.kms_logs_key_arn
}

module "data_storage" {
  source                = "./modules/data-storage"
  name_prefix           = local.name_prefix
  kms_data_key_arn      = module.security.kms_data_key_arn
  audit_retention_years = var.audit_retention_years
  vpc_id                = module.network.vpc_id
  data_subnet_ids       = module.network.data_subnet_ids
}

module "audit" {
  source                 = "./modules/audit"
  name_prefix            = local.name_prefix
  kms_logs_key_arn       = module.security.kms_logs_key_arn
  cloudtrail_bucket_name = module.data_storage.audit_bucket_name
}

module "observability" {
  source           = "./modules/observability"
  name_prefix      = local.name_prefix
  kms_logs_key_arn = module.security.kms_logs_key_arn
  alert_email      = var.alert_email
}

# ──────────────────────────────────────────────────────────────────────────────
# Scaffolded modules (deployable but COST-sensitive — review before prod)
# ──────────────────────────────────────────────────────────────────────────────

module "ingestion" {
  source           = "./modules/ingestion"
  name_prefix      = local.name_prefix
  vpc_id           = module.network.vpc_id
  private_subnets  = module.network.private_subnet_ids
  raw_bucket_arn   = module.data_storage.raw_bucket_arn
  kms_data_key_arn = module.security.kms_data_key_arn
}

module "streaming" {
  source          = "./modules/streaming"
  name_prefix     = local.name_prefix
  vpc_id          = module.network.vpc_id
  data_subnet_ids = module.network.data_subnet_ids
  broker_count    = var.msk_broker_count
  instance_type   = var.msk_instance_type
  kms_msk_key_arn = module.security.kms_msk_key_arn
}

module "ml_platform" {
  source                        = "./modules/ml-platform"
  name_prefix                   = local.name_prefix
  vpc_id                        = module.network.vpc_id
  private_subnets               = module.network.private_subnet_ids
  curated_bucket_arn            = module.data_storage.curated_bucket_arn
  models_bucket_arn             = module.data_storage.models_bucket_arn
  kms_data_key_arn              = module.security.kms_data_key_arn
  hsmoe_provisioned_concurrency = var.sagemaker_hsmoe_provisioned_concurrency
}

module "compute" {
  source           = "./modules/compute"
  name_prefix      = local.name_prefix
  vpc_id           = module.network.vpc_id
  private_subnets  = module.network.private_subnet_ids
  gpu_desired_size = var.eks_gpu_desired
}

module "execution" {
  source            = "./modules/execution"
  name_prefix       = local.name_prefix
  vpc_id            = module.network.vpc_id
  private_subnets   = module.network.private_subnet_ids
  audit_table_name  = module.data_storage.audit_table_name
  audit_table_arn   = module.data_storage.audit_table_arn
  feature_cache_arn = module.data_storage.feature_cache_table_arn
  kms_data_key_arn  = module.security.kms_data_key_arn
}
