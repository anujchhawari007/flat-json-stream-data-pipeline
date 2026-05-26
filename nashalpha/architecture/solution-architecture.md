# NashAlpha — AWS Solution Architecture

**Version:** 1.0 MVP  ·  **Region:** `us-east-1` (multi-AZ)  ·  **Tenancy:** single AWS account

## 1. Architectural Goals

| Goal | Source | How it is met |
| --- | --- | --- |
| Sub-250 ms news-wire → embedding | BRD §6.1 | Kinesis Data Streams → Lambda preprocessor → SageMaker GPU endpoint with provisioned concurrency, kept warm. |
| Sub-second game-theoretic inference | BRD §6.1 | Probit + Markov solvers as long-lived EKS pods; warm Python processes; in-memory state. |
| 5,000 concurrent scraped docs | BRD §6.1 | ECS Fargate Spot fleet on autoscaling target tracking; per-target rate-limit token bucket inside each task. |
| Recovery Time Objective < 60 s | BRD §6.2 | MVP delivers multi-AZ HA; multi-region deferred to Phase 2 with documented gap. |
| Immutable audit lineage | BRD §6.3 | DynamoDB (PITR + deletion-protect) for decision records; S3 Object Lock (compliance mode) for raw source documents and model artefacts. |
| Compliance with target site robots.txt | BRD §6.3 | Token-bucket throttle wired into scraper base class; per-site limits in config. |

## 2. Layered Architecture (matches BRD §2 diagram)

The BRD diagram has six logical layers. Each layer maps to a Terraform module
and a set of AWS services.

```
                ┌────────────────────────────────────────────────────────┐
                │              1. INGESTION LAYER                        │
                │  EventBridge ─► Step Functions ─► ECS Fargate          │
                │  (sec, earnings, news, market-data scrapers)           │
                └──────────────┬─────────────────────────────┬───────────┘
                               │                             │
                               ▼                             ▼
                ┌────────────────────────────┐  ┌────────────────────────────┐
                │  2. STREAMING LAYER        │  │  RAW LANDING ZONE          │
                │  Amazon MSK (Kafka, 3 AZ)  │  │  S3 (raw, Object Lock)     │
                │  Kinesis Data Streams      │  │                            │
                │  (250 ms hot path)         │  │                            │
                └──────────────┬─────────────┘  └──────────────┬─────────────┘
                               │                                │
                               ▼                                ▼
                ┌────────────────────────────────────────────────────────┐
                │              3. NLP / SENTIMENT LAYER                  │
                │  SageMaker GPU endpoint (HSMoE router + 4 experts)     │
                │  Bedrock (foundation embedding fallback)               │
                └──────────────┬─────────────────────────────┬───────────┘
                               │                             │
                               ▼                             ▼
                ┌────────────────────────────┐  ┌────────────────────────────┐
                │  TimescaleDB on EC2        │  │  OpenSearch Serverless     │
                │  (ticks, OHLCV, fundamentals) │  (vector engine, embeddings) │
                └──────────────┬─────────────┘  └──────────────┬─────────────┘
                               │                                │
                               └───────────────┬────────────────┘
                                               ▼
                ┌────────────────────────────────────────────────────────┐
                │            4. GAME-THEORETIC ENGINE LAYER              │
                │  EKS pods: Probit DE estimator + Markov state engine   │
                │  SageMaker Processing Jobs (batch DE convergence)      │
                └──────────────┬─────────────────────────────┬───────────┘
                               │                             │
                               ▼                             ▼
                ┌────────────────────────────────────────────────────────┐
                │            5. MULTI-HORIZON ENGINE LAYER               │
                │  Intraday DRL (SageMaker g5 endpoint, PPO)             │
                │  Mid-term CNN-BiLSTM (SageMaker training + batch xfm)  │
                │  Long-term E2E optimizer (SageMaker + monthly SFN)     │
                └──────────────┬─────────────────────────────┬───────────┘
                               │                             │
                               ▼                             ▼
                ┌────────────────────────────────────────────────────────┐
                │            6. EXECUTION & AUDIT LAYER                  │
                │  API Gateway → Lambda router → SQS FIFO → ECS broker  │
                │  DynamoDB audit-trail + S3 Object Lock + CloudTrail   │
                └────────────────────────────────────────────────────────┘
```

See [`diagrams/nashalpha-architecture.drawio`](diagrams/nashalpha-architecture.drawio)
for the editable AWS-iconography version.

## 3. Layer-by-Layer Design

### 3.1 Ingestion Layer (BRD §3)

| Subsystem | Trigger | Compute | Output |
| --- | --- | --- | --- |
| SEC Edgar | EventBridge Scheduler (daily 21:00 UTC; 15 min during earnings months) | ECS Fargate task (Python `lxml`) | `s3://nashalpha-raw/sec/{form}/{cik}/{accession}/` |
| Earnings transcripts | EventBridge rule on RSS poll | ECS Fargate; Amazon Transcribe for audio | `s3://nashalpha-raw/earnings/{ticker}/{ts}/` |
| News / RSS / social | Long-running ECS Fargate Spot service | Playwright Chromium; LSH dedup Lambda | Kinesis Data Stream `news-hot` |
| Market data | Long-running ECS Fargate service on `c7gn` | WebSocket clients to public price endpoints | MSK topic `ticks.l1` / `ticks.l2` |

**Anti-bot strategy** (BRD §3.3): outbound traffic transits a single NAT
Gateway (cost-optimised; upgrade to one-per-AZ in prod). Third-party rotating
proxy credentials (BrightData/ScrapeOps) live in Secrets Manager and are
mounted into Fargate tasks at runtime via ECS task role. Each scraper base
class enforces an in-process token-bucket rate limiter keyed by domain.

**Rate-limit compliance** (BRD §6.3): SEC scraper is hard-capped at 10 req/s
per source IP regardless of fleet size, implemented via DynamoDB conditional
update on a shared counter (the same idempotency pattern used by
`streaming_json_pipeline/lambda/batch_aggregator.py`).

### 3.2 Streaming Layer

- **Amazon MSK Provisioned** — three brokers, `kafka.m7g.large`, multi-AZ.
  IAM SASL authentication. Encryption in transit (TLS) and at rest (KMS
  CMK). Topics: `ticks.l1`, `ticks.l2`, `news.hot`, `earnings.events`,
  `sec.filings`, `signals.intraday`, `orders.outbound`.
- **Kinesis Data Streams** for the 250 ms news hot path. One stream
  (`news-hot`, on-demand mode), consumed by a Lambda preprocessor that
  invokes the SageMaker endpoint and writes the embedding to OpenSearch.
  Kinesis is used instead of MSK on this path because Lambda's native
  Kinesis trigger gives lower fan-out latency than MSK + Kafka-connect.

### 3.3 NLP / Sentiment Layer (BRD §4.3)

- **SageMaker real-time endpoint** hosts the HSMoE router and the four
  expert models (domain, numerical, event, latent). MVP uses a single
  `ml.g5.2xlarge` instance with provisioned concurrency = 2 to meet the
  250 ms p95.
- **Amazon Bedrock** (`amazon.titan-embed-text-v2`) is wired as a fallback
  embedding provider behind a feature flag — useful while the HSMoE model
  is still being trained.
- Embeddings are persisted to **OpenSearch Serverless** (vector engine,
  collection `nashalpha-embeddings`). Numeric/text features go to
  **TimescaleDB**.

### 3.4 Storage Layer (BRD §6.2)

| Store | Service | Purpose | DR posture |
| --- | --- | --- | --- |
| Tick / OHLCV / fundamentals | TimescaleDB on EC2 (Patroni, multi-AZ standby) on `r7i.2xlarge` + EBS gp3 | Time-series numeric queries | EBS snapshot every 6h to S3 |
| Vector embeddings | OpenSearch Serverless vector collection | k-NN over text & event embeddings | Built-in multi-AZ |
| Raw documents | S3 (`nashalpha-raw`) with versioning + Object Lock compliance mode | Immutable filings + transcripts | Cross-AZ by default; replication to a secondary bucket in Phase 2 |
| Curated features | S3 (`nashalpha-curated`) Parquet | Training-ready datasets | Same |
| Audit trail | DynamoDB (`nashalpha-audit`, PITR on, deletion-protect on) | Per-trade decision lineage | PITR retains 35 days; S3 export weekly to `nashalpha-audit` bucket |
| Feature cache | DynamoDB (`nashalpha-feature-cache`, on-demand) | Latest signal per (ticker, horizon) | PITR on |

**TimescaleDB tradeoff**: Amazon RDS for Postgres does not expose the
`timescaledb` extension, and Amazon Timestream lacks the SQL ergonomics
the engineering team needs. The MVP runs TimescaleDB on EC2 with Patroni
for HA — a managed alternative (e.g. Timescale Cloud on AWS Marketplace)
is documented in `service-mapping.md` as the recommended Phase 2 swap.

### 3.5 Game-Theoretic Engine Layer (BRD §4.1, §4.2)

- **EKS 1.30 cluster**, two managed node groups:
  - `cpu` (`m7i.large`, desired 2) — Probit DE estimator pods, Markov state
    engine pods, the HSMoE router (CPU side).
  - `gpu` (`g5.xlarge`, desired 0 for MVP) — reserved for in-cluster DRL
    inference and ad-hoc PyTorch workloads.
- Pods use IRSA for AWS access. The Probit estimator publishes Nash
  equilibrium parameters to DynamoDB `nashalpha-feature-cache`; the Markov
  engine writes regime probabilities to the same table under a different
  partition.
- **SageMaker Processing Jobs** run the heavy Differential Evolution
  convergence sweeps overnight. Step Functions orchestrates the sweep and
  hands results to the engines.

### 3.6 Multi-Horizon Engine Layer (BRD §5)

| Engine | Training | Serving | Schedule |
| --- | --- | --- | --- |
| Intraday DRL (PPO) | SageMaker RL training on `ml.g5.2xlarge` | SageMaker real-time endpoint, provisioned concurrency = 2 | Market-hours only; EventBridge cron flat-closes positions at 20:45 UTC (15:45 EST) via the `intraday-flat-close` Step Function |
| Mid-term CNN-BiLSTM | SageMaker training nightly | SageMaker Batch Transform every morning at 12:00 UTC | Daily |
| Long-term E2E optimizer | SageMaker training weekly | SageMaker Batch Transform | Monthly rebalance via `monthly-rebalance` Step Function |

### 3.7 Execution & Audit Layer (BRD §6.3)

- API Gateway (HTTP API) exposes `/orders` for internal callers only
  (IAM auth, no public route).
- Lambda `order-router` validates, applies risk checks, and enqueues to
  SQS FIFO `orders.outbound` with `MessageGroupId = ticker` for per-ticker
  ordering guarantees and content-based dedup.
- ECS Fargate `broker-connector` service drains the FIFO queue, talks FIX
  or REST to the broker, and writes the response to the audit trail.
- **Audit trail** (BRD §6.3 traceability):
  - `audit-trail-logger` Lambda writes one row per decision to DynamoDB
    `nashalpha-audit` with: `decision_id`, `ts`, `ticker`, `engine`,
    `model_version`, `model_weights_s3_uri`, `signal_inputs`,
    `source_document_uris[]`, `order_payload`.
  - The raw source documents referenced in `source_document_uris[]` live
    in the `nashalpha-raw` Object-Lock bucket, so the lineage chain is
    cryptographically immutable.
  - CloudTrail org-trail captures all API calls; AWS Config records
    resource state.

## 4. Network Topology

| Tier | CIDR | Where |
| --- | --- | --- |
| VPC | `10.40.0.0/16` | us-east-1 |
| Public subnets | `10.40.0.0/22`, `10.40.4.0/22`, `10.40.8.0/22` | 3 AZs (NAT + ALB) |
| Private subnets (compute) | `10.40.16.0/20`, `10.40.32.0/20`, `10.40.48.0/20` | 3 AZs (EKS, ECS, Lambda) |
| Data subnets (databases) | `10.40.64.0/22`, `10.40.68.0/22`, `10.40.72.0/22` | 3 AZs (MSK, TimescaleDB, OpenSearch) |
| Egress | Single NAT Gateway in AZ-a (MVP cost-optimised; one-per-AZ in prod) | — |

VPC Endpoints (Gateway): `s3`, `dynamodb`. VPC Endpoints (Interface):
`ecr.api`, `ecr.dkr`, `logs`, `sts`, `secretsmanager`, `kms`, `kinesis`,
`sqs`, `sagemaker.runtime`, `bedrock-runtime`. This keeps the hot path off
the public internet and reduces NAT cost.

VPC Flow Logs → S3 (KMS-encrypted), 30-day retention.

## 5. Security Posture

See [`security-governance.md`](security-governance.md) for the full
treatment. Highlights:

- Four KMS CMKs with rotation: `data`, `logs`, `msk`, `secrets`.
- Secrets Manager holds: broker API key, broker FIX cert, BrightData proxy
  credentials, BrightData session token. All have rotation hooks even
  though MVP rotation is manual.
- GuardDuty + Macie + Config enabled at account level.
- IAM Identity Center is assumed already present at the AWS org level;
  Terraform exposes role ARNs as outputs.
- BRD §6.3 lineage is enforced by application code in
  `services/shared/audit_log.py` — Terraform supplies the underlying
  table + bucket but does not enforce schema.

## 6. NFRs and SLOs

See [`nfr-and-slos.md`](nfr-and-slos.md) for per-hop latency budgets and
the alarm thresholds derived from BRD §6.1.

## 7. Cost

See [`cost-estimate.md`](cost-estimate.md) for the MVP monthly cost
projection (~ $11–14K/month at idle, scales with model serving traffic
and MSK throughput).

## 8. Out-of-Scope for MVP

Per the plan and BRD review:

- **Multi-region active/passive** (BRD §6.2) — documented gap. MVP gets
  multi-AZ only. Phase 2 will add a passive `us-west-2` deployment using
  S3 CRR, MSK MirrorMaker, OpenSearch cross-cluster replication, and a
  Route 53 health-checked failover record.
- **Real broker FIX integration** — the `broker-connector` ECS service is
  a stub that logs the order payload instead of submitting it.
- **Production-grade model weights** — Terraform reserves the SageMaker
  domain, model package group, and endpoint configs, but the trained
  artefacts are not part of this drop.
- **Backtesting framework** (BRD §7) — a placeholder is added under
  `architecture/` for Phase 2; the success metrics in BRD §7.2 will gate
  the production capital allocation in that phase.
