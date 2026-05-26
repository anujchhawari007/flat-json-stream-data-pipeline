# MVP Monthly Cost Estimate (us-east-1)

All figures are **rough order-of-magnitude** at MVP scale. Real costs
depend heavily on model serving traffic, MSK throughput, and Fargate
hour consumption.

## Compute

| Service | Config | $/month |
| --- | --- | --- |
| ECS Fargate (scrapers) | avg 6 tasks × 0.5 vCPU × 1 GB × 24/7 | ~ $130 |
| ECS Fargate Spot (news) | avg 4 tasks × 1 vCPU × 2 GB × 24/7 @ 70% Spot discount | ~ $150 |
| EKS control plane | 1 cluster | $73 |
| EKS CPU node group | 2 × `m7i.large` × 24/7 | ~ $150 |
| EKS GPU node group | desired=0 (off by default) | $0 |
| Lambda (order router + preprocessor + audit) | ~10M invocations | ~ $20 |
| SageMaker HSMoE endpoint | 1 × `ml.g5.2xlarge` × 24/7 + 2 PC units | ~ $1,400 |
| SageMaker training jobs | ~ 30h/month on `ml.g5.2xlarge` | ~ $50 |
| **Compute subtotal** | | **~ $1,970** |

## Streaming & Messaging

| Service | Config | $/month |
| --- | --- | --- |
| Amazon MSK | 3 × `kafka.m7g.large` + 300 GB storage | ~ $700 |
| Kinesis Data Streams | on-demand, ~100 GB/month | ~ $40 |
| SQS FIFO | 5M messages | ~ $3 |
| EventBridge Scheduler | 1k schedules | < $5 |
| **Messaging subtotal** | | **~ $750** |

## Storage

| Service | Config | $/month |
| --- | --- | --- |
| S3 raw (Object Lock) | 2 TB | ~ $46 |
| S3 curated | 500 GB | ~ $12 |
| S3 audit (Object Lock) | 100 GB | ~ $2 |
| S3 models | 200 GB | ~ $5 |
| DynamoDB on-demand (audit, feature-cache, rate-limits) | ~ 100M req/month | ~ $130 |
| OpenSearch Serverless (vector) | 2 OCU primary + 2 OCU index | ~ $700 |
| TimescaleDB on EC2 | `r7i.2xlarge` × 2 (primary + standby) + 2 TB EBS gp3 | ~ $1,150 |
| EBS snapshots | 2 TB | ~ $50 |
| **Storage subtotal** | | **~ $2,095** |

## Networking & Security

| Service | Config | $/month |
| --- | --- | --- |
| NAT Gateway (1 in MVP, 3 in prod profile) | 1 NAT + 200 GB egress | ~ $50 |
| VPC Endpoints (Interface × 11) | | ~ $80 |
| ALB | 1 | $25 |
| KMS CMKs (4 keys, rotation) | | ~ $5 |
| Secrets Manager (5 secrets) | | ~ $3 |
| GuardDuty | account level | ~ $50 |
| Macie | 2 TB scanned monthly | ~ $200 |
| AWS Config | resource state | ~ $25 |
| CloudTrail | mgmt events free, data events on | ~ $30 |
| **Security subtotal** | | **~ $470** |

## Observability

| Service | Config | $/month |
| --- | --- | --- |
| CloudWatch Logs | 200 GB ingestion + 1 TB storage | ~ $130 |
| CloudWatch Metrics + alarms | ~100 alarms | ~ $30 |
| Managed Grafana | 5 active users | $45 |
| Managed Prometheus | 100 GB ingestion | ~ $50 |
| X-Ray | 10M traces | ~ $50 |
| **Observability subtotal** | | **~ $305** |

## Bedrock (optional, fallback only)

| Service | Config | $/month |
| --- | --- | --- |
| Bedrock Titan Embeddings v2 | feature-flagged fallback, ~ 5M tokens | ~ $5 |

## Grand Total

| Group | $/month |
| --- | --- |
| Compute | ~ $1,970 |
| Messaging | ~ $750 |
| Storage | ~ $2,095 |
| Security | ~ $470 |
| Observability | ~ $305 |
| Bedrock fallback | ~ $5 |
| **Total** | **~ $5,600 / month MVP** |

## Notes

- The **dev profile** (single-AZ NAT, no SageMaker provisioned
  concurrency, no Patroni standby, MSK at 2 brokers) reduces this to
  roughly **$2,000–2,500 / month**.
- The **prod profile** as documented in BRD §6.2 (multi-region
  active/passive) approximately **doubles** this number, plus
  inter-region data transfer.
- Cost will scale up materially once the GPU node group is enabled for
  the in-cluster DRL workloads and once SageMaker endpoint provisioned
  concurrency rises to handle production trading volume.
- The single largest line item is the SageMaker HSMoE endpoint — moving
  to multi-model endpoints or to SageMaker Inference Components in
  Phase 2 should reduce that by ~ 40% at MVP traffic.
