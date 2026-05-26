# Data Flow Narratives

Sequence-style walk-throughs for the four canonical paths through
NashAlpha. Each is annotated with the AWS service hop and the latency
budget from BRD §6.1.

## 1. News alert → embedding (BRD §6.1: ≤ 250 ms p95)

```
Remote wire    Playwright task               Kinesis        Preprocessor      SageMaker            OpenSearch
   (WSS)       (ECS Fargate Spot)         Data Streams        (Lambda)        HSMoE endpoint        Serverless
     │                  │                       │                 │                  │                  │
     │── article ──────►│                       │                 │                  │                  │
     │                  │── PutRecord ─────────►│                 │                  │                  │
     │                  │   (~20 ms)            │── trigger ─────►│                  │                  │
     │                  │                       │   (≤ 50 ms)     │── invoke ───────►│                  │
     │                  │                       │                 │   (≤ 150 ms)     │── embedding ────►│
     │                  │                       │                 │                  │   (≤ 30 ms)      │
     │                  │                       │                 │                                     │
                                                                                  TOTAL p95 ≤ 250 ms ──►
```

Notes:
- Lambda preprocessor uses `provisioned concurrency = 5` to avoid cold
  starts.
- The SageMaker endpoint uses `g5.2xlarge` + provisioned concurrency to
  keep the model resident.
- Raw article is also written async to `s3://nashalpha-raw/news/{date}/`
  (Object Lock) — not on the critical path.

## 2. Intraday signal → order (BRD §5.1)

```
MSK (ticks.l1)   EKS Probit pod         SageMaker DRL          Lambda           SQS FIFO         ECS broker          Audit
                 (sub-second)           (PPO endpoint)        (order-router)   (orders.outbound)  (broker-connector) (DynamoDB)
      │                  │                     │                   │                  │                  │                │
      │── tick ─────────►│                     │                   │                  │                  │                │
      │                  │── nash strategy ──► invoke              │                  │                  │                │
      │                  │                     ├─ signal ─────────►│                  │                  │                │
      │                  │                     │                   │── risk-check ────┤                  │                │
      │                  │                     │                   │── enqueue ──────►│                  │                │
      │                  │                     │                   │                  │── poll ─────────►│                │
      │                  │                     │                   │                  │                  │── FIX/REST ──► broker
      │                  │                     │                   │                  │                  │── ack ────────►│
      │                  │                     │                   │                  │                  │                │
      │                  │                     │                   │── audit (lineage rows + S3 doc refs) ────────────────►│
```

Audit row schema (every decision):

```json
{
  "decision_id": "ulid",
  "ts": "2026-05-25T14:30:00.123Z",
  "ticker": "NVDA",
  "engine": "intraday-drl",
  "model_version": "drl-2026-05-19",
  "model_weights_s3_uri": "s3://nashalpha-models/drl/drl-2026-05-19/",
  "signal_inputs": {"probit_p": 0.71, "regime": "bull", "ob_imbalance": 0.34},
  "source_document_uris": ["s3://nashalpha-raw/news/2026-05-25/abc.html"],
  "order_payload": {"side": "buy", "qty": 100, "type": "MKT"}
}
```

The S3 URIs in `source_document_uris` resolve to Object-Lock objects, so
the lineage is cryptographically immutable for the compliance retention
window.

## 3. Nightly SEC batch → feature store

```
EventBridge Scheduler   Step Functions       ECS Fargate task        S3 raw            Lambda parser          DynamoDB
   (21:00 UTC daily)     (ingestion)         (sec-edgar-scraper)   (Object Lock)      (extract Item 1A/7)   (feature-cache)
        │                     │                     │                   │                    │                     │
        │── trigger ─────────►│                     │                   │                    │                     │
        │                     │── RunTask ─────────►│                   │                    │                     │
        │                     │                     │── PutObject ─────►│                    │                     │
        │                     │                     │                   │── S3 event ───────►│                     │
        │                     │                     │                   │                    │── parse XBRL ───────►│
        │                     │                     │                   │                    │── upsert features ──►│
        │                     │◄──── done ──────────┤                                                                │
```

The Step Function fans out per (CIK, form-type) so up to ~8000 filings
can be processed in parallel across the Fargate fleet (subject to the
SEC's 10 req/s per IP limit, enforced by the shared rate-limit counter
in DynamoDB).

## 4. Monthly long-term portfolio rebalance (BRD §5.3)

```
EventBridge cron          Step Functions          SageMaker Batch        DynamoDB              SageMaker training   S3 curated
(1st business day, 14 UTC) (monthly-rebalance)    Transform (E2E)        (feature-cache)       (weekly previous)    (training set)
         │                       │                       │                      │                      │                  │
         │── trigger ───────────►│                       │                      │                      │                  │
         │                       │── fetch features ────►│◄────────── read ─────┤                                          │
         │                       │── invoke job ────────►│                                                                  │
         │                       │                       │── load model artefact ──── from training output ────────────────►│
         │                       │                       │── compute weights                                                │
         │                       │                       │── write portfolio_weights ─────►│ DynamoDB nashalpha-portfolio   │
         │                       │── enqueue orders ──────────────────────────────────────► SQS FIFO orders.outbound        │
         │                       │── audit lineage ─────────────────────────────────────►│ DynamoDB nashalpha-audit         │
         │◄── success ───────────┤                                                                                          │
```

The audit lineage row points back to:
- the training run that produced the model weights,
- the snapshot of `nashalpha-feature-cache` consumed (S3 export keyed by
  timestamp),
- the originating 10-K / 10-Q filings whose extracted features fed the
  inputs.

Together those references give a complete, reproducible chain from a
trade back to the underlying corporate disclosure.
