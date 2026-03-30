# Streaming JSON Flattening Pipeline

> **S3 → PySpark (EMR Serverless) → S3 | Batch-of-50 trigger | 1 billion files/day**

---

## Architecture Overview

```
Input S3 Bucket          SQS Queue           Lambda              Step Functions     EMR Serverless        Output S3 Bucket
(*.json drops)  ──────▶  (per-file msgs) ──▶ (batch=50)    ──▶  (orchestrate)  ──▶ (PySpark job)   ──▶  (flat Parquet)
                                                                                          │
                                                                                          └──▶ DLQ prefix (bad files)
                                                                              DynamoDB (idempotency)
                                                                              CloudWatch (metrics/alarms)
```

### How the batch-of-50 trigger works

1. A JSON file lands in **Input S3** → S3 fires an event to **SQS**.
2. **Lambda** is configured with `batch_size=50` and `maximum_batching_window=300s` on the SQS trigger.
   - Lambda fires when **50 messages accumulate**, or after **5 minutes** (whichever comes first — no batch starves).
3. Lambda writes a manifest JSON (`{"keys": [...50 keys...]}`) to S3, then starts a **Step Functions Express Workflow**.
4. Step Functions invokes **EMR Serverless** with the manifest URI as input.
5. The **PySpark job** reads each file, recursively flattens all nested structs/arrays, and writes **Parquet** to the output bucket.
6. Malformed files are copied to a **dead-letter prefix** — the batch continues.
7. DynamoDB tracks processed file hashes — re-triggered batches skip already-done files.

---

## Scalability Model

| Metric | Value |
|---|---|
| Target throughput | 1,000,000,000 files/day |
| Files per second | ~11,574 |
| Batches per day | 20,000,000 |
| Concurrent Step Functions executions | ~231 (Express WF: no limit) |
| EMR Serverless max concurrency | Configurable up to thousands |
| SQS throughput | Unlimited (Standard Queue) |
| Lambda reserved concurrency | 1,000 (adjustable) |

---

## Repository Structure

```
streaming_json_pipeline/
├── pyspark_job/
│   ├── flatten_json.py          # Main PySpark job (spark-submit entrypoint)
│   └── tests/
│       └── test_flatten_json.py # Pytest unit tests (10 test cases)
├── lambda/
│   └── batch_aggregator.py      # Lambda batch trigger function
├── step_functions/
│   └── state_machine.json       # Step Functions Express Workflow definition
├── terraform/
│   └── main.tf                  # All AWS infrastructure (IaC)
└── README.md                    # This file
```

---

## Quick Start

### Prerequisites

- AWS CLI configured (`aws configure`)
- Terraform ≥ 1.7
- Python 3.11+, PySpark 3.5 (for local testing)

### 1. Deploy Infrastructure

```bash
cd terraform/

terraform init \
  -backend-config="bucket=your-tf-state-bucket" \
  -backend-config="region=us-east-1"

terraform plan \
  -var="input_bucket_name=your-raw-json-bucket" \
  -var="output_bucket_name=your-flat-parquet-bucket" \
  -var="alert_email=oncall@yourcompany.com"

terraform apply
```

### 2. Upload PySpark Script

Terraform handles this automatically via `aws_s3_object.spark_script`. On first `apply`, it uploads `pyspark_job/flatten_json.py` to S3.

### 3. Run Unit Tests Locally

```bash
pip install pyspark pytest boto3
pytest pyspark_job/tests/test_flatten_json.py -v
```

### 4. Drop JSON Files

Drop `.json` files into the configured **input S3 bucket prefix**. SQS + Lambda will auto-trigger Spark jobs in batches of 50.

---

## Configuration Reference

All config is externalised via Terraform variables or Lambda environment variables — **nothing is hardcoded**.

| Variable | Default | Description |
|---|---|---|
| `batch_size` | `50` | Number of files per Spark job |
| `batch_window_secs` | `300` | Max seconds to wait for 50 files before flushing |
| `output_format` | `parquet` | Output format: `parquet`, `orc`, `json` |
| `output_prefix` | `flattened/` | S3 prefix for transformed output |
| `dlq_prefix` | `dlq/` | S3 prefix for dead-letter files |

---

## JSON Flattening Logic

The `fully_flatten()` function in `flatten_json.py` performs **recursive schema introspection**:

1. **Struct expansion** — `{a: {b: 1}}` → column `a_b`
2. **Array explosion** — `{tags: ["x","y"]}` → 2 rows, one per tag (using `explode_outer` to preserve null rows)
3. **Repeat** until schema is fully flat (max 20 iterations, safety cap)
4. **Column sanitisation** — all names normalised to `[a-zA-Z0-9_]`

### Example

**Input JSON:**
```json
{
  "user": {
    "id": 123,
    "profile": {"age": 30, "city": "NYC"},
    "tags": ["premium", "active"]
  }
}
```

**Output columns:**
```
user_id | user_profile_age | user_profile_city | user_tags
--------+------------------+-------------------+----------
123     | 30               | NYC               | premium
123     | 30               | NYC               | active
```

---

## Observability

| Signal | Location | Alert |
|---|---|---|
| Spark job logs | CloudWatch Logs `/aws/emr-serverless/json-pipeline` | — |
| Step Functions traces | CloudWatch Logs `/aws/states/json-pipeline-prod` | ExecutionsFailed > 0 |
| DLQ file count | CloudWatch metric `JsonPipeline/DLQCount` | DLQCount > 0 |
| SQS backlog | `ApproximateAgeOfOldestMessage` | > 10 minutes |
| Files processed | CloudWatch metric `JsonPipeline/FilesProcessed` | — |

---

## Security

- **Encryption at rest:** S3 SSE-KMS, DynamoDB SSE-KMS, SQS SSE-KMS (single KMS key)
- **Encryption in transit:** TLS enforced on all AWS SDK calls
- **IAM:** Least-privilege — EMR role can only read input, write output prefix; Lambda can only enqueue/dequeue + start SFN
- **No secrets in code:** All credentials via IAM Instance Profile / execution role
- **Audit:** CloudTrail enabled for S3/DynamoDB data events

---

## Cost Estimate

| Service | Scenario | Est. Monthly Cost |
|---|---|---|
| SQS | 30B msgs/month | ~$12 |
| Lambda | 600M invocations/month (20M×30 retries max) | ~$120 |
| Step Functions (Express) | 600M state transitions | ~$600 |
| EMR Serverless | 20M jobs × avg 2 vCPU-min | ~$1,500–3,000 |
| DynamoDB (on-demand) | 1B writes/day | ~$1,250 |
| S3 | Storage + requests | ~$200–500 |
| CloudWatch | Logs + metrics | ~$50 |
| **Total** | **1B files/day** | **~$3,700–5,500/month** |

> **Cost levers:** Increase batch size (e.g., 500 files) to reduce Step Functions and Lambda costs by 10×.

---

## Disaster Recovery

| Scenario | Impact | Recovery |
|---|---|---|
| Lambda crashes mid-batch | SQS message becomes visible again after 15 min | Auto-retried; idempotency prevents re-processing |
| EMR job fails | Step Functions retries 2× then sends SNS alert | Manual re-trigger or automatic via SQS re-visibility |
| SQS DLQ overflow | Messages > 3 retries go to SQS DLQ | Investigate root cause, then replay from SQS DLQ |
| Output S3 unavailable | EMR job fails → SFN retries | Cross-region replication ensures data is not lost |

---

*Ready to hand off to Scrum Master for sprint planning.*
