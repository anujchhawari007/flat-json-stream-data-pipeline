# BRD → AWS Service Mapping

Full per-section mapping. Each row records the BRD requirement, the chosen
AWS service, why it was chosen, what alternatives were rejected, and what
must be tuned before production.

## §3.1 SEC Edgar Ingestion Engine

| Aspect | Choice |
| --- | --- |
| Scheduler | **Amazon EventBridge Scheduler** — cron + one-time rules; daily 21:00 UTC + a 15-min poll group enabled only Jan/Apr/Jul/Oct via Step Functions conditional. |
| Compute | **ECS Fargate** task launched by Step Functions. Stateless, autoscales 0 → 10 tasks. |
| Storage | **S3** `nashalpha-raw/sec/{form}/{cik}/{accession}/` with **Object Lock compliance mode** (BRD §6.3 immutability). |
| Rate limit | In-process token-bucket capped at 10 req/s per IP; shared counter in DynamoDB `nashalpha-rate-limits` so multiple tasks coordinate. |
| Rejected | AWS Batch (overkill for this workload), Lambda (15-min timeout limits parsing large 10-Ks). |

## §3.2 Earnings Report & Transcript Engine

| Aspect | Choice |
| --- | --- |
| Trigger | EventBridge rule on the polling Lambda's emit. |
| Compute | ECS Fargate worker for HTML/audio fetch. |
| ASR | **Amazon Transcribe** with custom vocabulary for company tickers + finance terms. |
| Segmentation | Lambda using regex + speaker-diarization output from Transcribe to split Management Presentation vs Analyst Q&A. |
| Storage | S3 raw audio (Object Lock) + curated JSON transcripts. |
| Rejected | Self-hosted Whisper on EKS (operational cost without quality benefit at MVP scale). |

## §3.3 Financial News & Macro Ingestion Engine

| Aspect | Choice |
| --- | --- |
| Compute | **ECS Fargate Spot** long-running service (`desired=2`, max=20) running Playwright Chromium. |
| Stream | **Amazon Kinesis Data Streams** (on-demand) `news-hot` — sub-second fan-out to Lambda. The BRD-named "Kafka" is also wired via MSK for non-latency-critical durable retention; the hot path uses Kinesis. |
| Dedup | LSH (MinHash) dedup Lambda subscribed to `news-hot`, with state in DynamoDB `nashalpha-news-seen` (TTL 24 h). |
| Proxies | BrightData / ScrapeOps creds in Secrets Manager; rotation via SM rotation Lambda (manual for MVP). |
| Anti-bot | NAT Gateway egress IP + rotating residential proxies via env-injected `HTTPS_PROXY`. |
| Rejected | API Gateway WebSockets as the ingress (we are a *client* of remote WebSockets, not a server). |

## §3.4 Historical & Real-Time Price Data Engine

| Aspect | Choice |
| --- | --- |
| Compute (live) | ECS Fargate on `c7gn` (network-optimised) running WebSocket clients. One task per exchange. |
| Stream | **Amazon MSK** topics `ticks.l1` and `ticks.l2`. |
| Backfill | Lambda + S3 (Glue catalog over the resulting Parquet). |
| Replay | MSK retention 7 days; longer history from S3. |
| Rejected | Kinesis (lower per-partition throughput cap than MSK for L2 order-book firehoses). |

## §4 — Async Kafka Queue (BRD §2 diagram)

| Aspect | Choice |
| --- | --- |
| Service | **Amazon MSK Provisioned**, 3 brokers `kafka.m7g.large`, multi-AZ. |
| Auth | IAM SASL — no static credentials. |
| Encryption | TLS in transit, KMS CMK at rest. |
| Rejected | MSK Serverless (less control over broker tuning + per-partition throughput); self-managed Kafka on EC2 (operational burden). |

## §4.3 HSMoE Financial NLP

| Aspect | Choice |
| --- | --- |
| Hosting | **Amazon SageMaker real-time endpoint** `nashalpha-hsmoe-v1`, instance `ml.g5.2xlarge`, provisioned concurrency = 2. |
| Training | SageMaker training jobs from `s3://nashalpha-curated/training/hsmoe/`. |
| Fallback embedding | **Amazon Bedrock** `amazon.titan-embed-text-v2` behind a feature flag. |
| Storage | OpenSearch Serverless vector collection `nashalpha-embeddings`. |
| Rejected | Lambda + ONNX (cold-start kills the 250 ms budget); Bedrock as primary (insufficient domain control over routing). |

## §4.1 / §4.2 Game-Theoretic Engine

| Aspect | Choice |
| --- | --- |
| Hosting | **Amazon EKS** managed node group (`cpu`, `m7i.large` × 2), pods for Probit DE estimator + Markov state engine. |
| Batch optimisation | SageMaker Processing Jobs for overnight Differential Evolution convergence sweeps. |
| Orchestration | Step Functions `nightly-batch` workflow. |
| State | DynamoDB `nashalpha-feature-cache` (per-ticker, per-engine partition keys). |
| Rejected | Fargate-only (EKS gives us HPA + GPU node group reuse for future DRL workloads). |

## §5.1 Intraday DRL Engine

| Aspect | Choice |
| --- | --- |
| Training | SageMaker RL training, `ml.g5.2xlarge`. |
| Serving | SageMaker real-time endpoint, provisioned concurrency 2. |
| Flat-close | EventBridge cron `cron(45 20 ? * MON-FRI *)` → Step Function `intraday-flat-close`. |
| Order path | SageMaker invoke → SQS FIFO `orders.outbound` → ECS broker-connector. |

## §5.2 Mid-Term CNN-BiLSTM Engine

| Aspect | Choice |
| --- | --- |
| Training | SageMaker training nightly. |
| Serving | SageMaker Batch Transform every morning. |
| Output | Signals to DynamoDB `nashalpha-feature-cache` + S3. |

## §5.3 Long-Term E2E Optimizer

| Aspect | Choice |
| --- | --- |
| Training | SageMaker training weekly. |
| Rebalance | Step Function `monthly-rebalance` runs on the first business day of each month. |
| Output | Target portfolio weights to DynamoDB + S3. |

## §6.1 Performance & Scaling

| Boundary | Service responsible |
| --- | --- |
| < 250 ms news → embedding | Kinesis → Lambda → SageMaker provisioned endpoint |
| Sub-second game-theoretic inference | EKS pod-local Python process, no cross-service hop |
| 5,000 concurrent docs | ECS Fargate Spot, target tracking on `ActiveTaskCount` |

## §6.2 Resiliency & Failover

| Requirement | MVP solution | Phase 2 upgrade |
| --- | --- | --- |
| Multi-AZ for stateful stores | MSK, OpenSearch Serverless, TimescaleDB Patroni standby in second AZ | — |
| RTO < 60 s | Best-effort within AZ; cross-AZ failover < 5 min | Cross-region active/passive in us-west-2 |

## §6.3 Security & Governance

| Requirement | Service |
| --- | --- |
| KMS encryption | 4 CMKs with rotation (`data`, `logs`, `msk`, `secrets`) |
| Secret storage | AWS Secrets Manager |
| Audit trail (decision lineage) | DynamoDB `nashalpha-audit` (PITR + deletion-protect) + S3 `nashalpha-audit` with Object Lock |
| API audit | AWS CloudTrail organisation trail |
| Compliance posture | AWS Config + GuardDuty + Macie |

## §7 Backtesting

Out of scope for this MVP infrastructure drop. The
`architecture/backtesting.md` placeholder records the requirement; the
SageMaker domain provisioned here supports the future backtesting
notebooks.
