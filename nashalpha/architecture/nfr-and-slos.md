# Non-Functional Requirements & SLOs

Derived from BRD §6.1. Each row maps to a CloudWatch alarm in the
`observability` module.

## Latency Budgets

| Hop | Budget (p95) | Alarm threshold | Service |
| --- | --- | --- | --- |
| Wire HTTP capture → Kinesis `PutRecord` | 50 ms | 100 ms for 5 min | News collector ECS task (custom metric) |
| Kinesis → Lambda preprocessor invocation | 50 ms | 200 ms for 5 min | Lambda `IteratorAge` |
| Lambda preprocessor → SageMaker endpoint round-trip | 150 ms | 250 ms for 5 min | SageMaker `ModelLatency` |
| Embedding → OpenSearch index | 30 ms | 100 ms for 5 min | OpenSearch ingest |
| **End-to-end news → embedding** | **≤ 250 ms** | **300 ms for 5 min** | Synthetic canary |
| Tick → game-theoretic decision | < 1 s | 1.5 s for 5 min | EKS pod custom metric |
| SageMaker DRL invoke | 100 ms | 200 ms for 5 min | `ModelLatency` |
| Decision → SQS FIFO enqueue | 20 ms | 100 ms for 5 min | Lambda `Duration` |
| Order enqueue → broker submit | 200 ms | 500 ms for 5 min | ECS broker custom metric |

## Throughput Targets

| Component | Target | Auto-scaling signal |
| --- | --- | --- |
| News scraper fleet | 5,000 concurrent docs | ECS `ActiveTaskCount` target tracking, max 20 tasks |
| Tick ingestion | 100k msgs/s on `ticks.l1` peak | MSK partition count (24 partitions) sized for headroom |
| HSMoE endpoint | 200 RPS peak | SageMaker autoscaling on `InvocationsPerInstance` |
| Order router Lambda | 1,000 orders/min burst | Reserved concurrency 200 |

## Availability

| Component | MVP target | Source of HA |
| --- | --- | --- |
| Ingestion (scrapers) | 99.5% | Fargate Spot multi-AZ; checkpoint to MSK |
| MSK cluster | 99.9% | 3-AZ broker placement, in-sync replicas = 2 |
| OpenSearch Serverless | 99.9% (AWS SLA) | Managed multi-AZ |
| TimescaleDB | 99.5% | Patroni primary + standby across 2 AZs |
| SageMaker endpoints | 99.5% | Provisioned capacity ≥ 2 |
| EKS | 99.95% (control plane AWS SLA) | Managed control plane + multi-AZ node groups |
| Lambda (order router) | 99.9% | Multi-AZ by default |

## Recovery Objectives

| Component | RTO | RPO | Mechanism |
| --- | --- | --- | --- |
| S3 (raw / curated / audit) | < 5 min | 0 | Cross-AZ + Object Lock |
| DynamoDB (audit, feature-cache) | < 5 min | < 5 s | PITR |
| MSK | < 15 min | < 5 s | Replication factor 3 |
| TimescaleDB | < 15 min | < 6 h | EBS snapshot every 6 h + WAL archive to S3 |
| OpenSearch Serverless | < 15 min | < 1 min | Managed multi-AZ |
| EKS workloads | < 5 min | n/a (stateless) | Multi-AZ pod placement + HPA |

The BRD §6.2 target of RTO < 60 s requires multi-region active/passive,
which is **deferred to Phase 2**. The MVP achieves multi-AZ resilience
within `us-east-1`.

## Cost vs. Latency Trade-Offs

The values above assume the **prod** profile. For `dev` the
following are relaxed to control cost:

| Knob | dev | prod |
| --- | --- | --- |
| SageMaker HSMoE provisioned concurrency | 0 (cold start tolerated) | 2 |
| MSK broker count | 2 (single-AZ allowed in dev) | 3 |
| EKS GPU node group desired | 0 | 2 |
| NAT Gateways | 1 | 3 (one per AZ) |
| TimescaleDB Patroni standby | off | on |
