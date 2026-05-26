# NashAlpha — Game-Theoretic Algorithmic Stock Selection Platform

NashAlpha is a multi-horizon (intraday / mid-term / long-term) algorithmic
investment platform driven by game theory, Mixture-of-Experts financial NLP,
and Deep Reinforcement Learning, deployed on AWS.

This directory contains the **MVP AWS solution architecture** plus deployable
Terraform IaC scaffolding and reference application code stubs. It is
**independent** of the `streaming_json_pipeline/` project that lives alongside
it in this repository.

## Navigation

| You want to… | Read |
| --- | --- |
| Understand the system end-to-end | [`architecture/solution-architecture.md`](architecture/solution-architecture.md) |
| See the BRD → AWS mapping table | [`architecture/service-mapping.md`](architecture/service-mapping.md) |
| Trace a single request through the stack | [`architecture/data-flow.md`](architecture/data-flow.md) |
| Review security / audit / KMS posture | [`architecture/security-governance.md`](architecture/security-governance.md) |
| Check latency budgets and SLOs | [`architecture/nfr-and-slos.md`](architecture/nfr-and-slos.md) |
| Estimate monthly AWS cost | [`architecture/cost-estimate.md`](architecture/cost-estimate.md) |
| Open / edit the architecture diagram | [`architecture/diagrams/`](architecture/diagrams/) |
| Deploy the infrastructure | [`terraform/`](terraform/) |
| Browse reference service code | [`services/`](services/) |

## Status

| Phase | Item | Status |
| --- | --- | --- |
| A | Architecture documents | ✅ Complete |
| A | draw.io diagram | ✅ Complete |
| B | Terraform — network, security, data-storage, audit, observability | ✅ Deployable |
| B | Terraform — streaming (MSK), compute (EKS), ml-platform (SageMaker), execution | 🟡 Scaffold (validates; harden before prod) |
| C | Reference application code stubs | ✅ Compile + pass unit tests |
| C | Production model implementations (PPO, CNN-BiLSTM, E2E optimizer) | ⛔ Out of scope for MVP |
| D | Multi-region active/passive | ⛔ Phase 2 (BRD §6.2) |

## Quick Start

```bash
# 1. Validate Terraform
cd nashalpha/terraform
terraform fmt -check -recursive
terraform init -backend=false
terraform validate

# 2. Run service unit tests
cd ../..
pip install -r nashalpha/services/requirements.txt
pytest nashalpha/tests/unit -q

# 3. Open the architecture diagram
# Open nashalpha/architecture/diagrams/nashalpha-architecture.drawio in
# https://app.diagrams.net or VS Code drawio extension.
```

## Deploy

Per-environment partial backends live in `terraform/envs/`.

```bash
cd nashalpha/terraform
terraform init -backend-config=envs/dev-us-east-1.hcl
terraform plan  -var-file=envs/dev-us-east-1.tfvars
terraform apply -var-file=envs/dev-us-east-1.tfvars
```

> ⚠️ The `streaming`, `compute`, `ml-platform`, and `execution` modules are
> scaffolded. They declare real AWS resources and `terraform validate`
> passes, but cost-sensitive knobs (MSK broker count, GPU node desired
> capacity, SageMaker endpoint provisioned concurrency) default to **zero
> or minimum** and must be tuned before production deployment. Every such
> knob is annotated with a `# COST` comment.

## Repository Conventions (inherited from `streaming_json_pipeline/`)

- Terraform `>= 1.7.0`, AWS provider `~> 5.40`.
- S3 partial backend: bucket/region/dynamodb_table supplied via
  `terraform/envs/<env>-<region>.hcl`.
- Every variable has a `validation { ... }` block where the value range is
  meaningful.
- KMS-encrypt everything that supports it.
- IAM follows least-privilege; service roles are scoped per module.
