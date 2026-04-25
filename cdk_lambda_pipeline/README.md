# JSON Transform Pipeline — AWS CDK (Python)

Production-grade serverless pipeline that transforms nested JSON files at scale using AWS Lambda, S3, and SQS — built entirely with AWS CDK and Python.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        JSON Transform Pipeline                               │
│                                                                             │
│   ┌──────────────┐   s3:ObjectCreated   ┌──────────────────────────────┐   │
│   │  Source S3   │ ──────────────────▶  │   SQS Main Queue             │   │
│   │  Bucket      │   (.json only)       │   • batch_size=10            │   │
│   │  (KMS enc.)  │                      │   • window=5s                │   │
│   └──────────────┘                      │   • visibility=6×timeout     │   │
│                                         │   • long polling=20s         │   │
│                                         └──────────────┬───────────────┘   │
│                                                        │ SQS trigger        │
│                                                        ▼                    │
│                                         ┌──────────────────────────────┐   │
│                                         │  Transformer Lambda          │   │
│                                         │  • Python 3.12              │   │
│                                         │  • 512MB / 300s timeout     │   │
│                                         │  • reserved concurrency=500 │   │
│                                         │  • batchItemFailures=true   │   │
│                                         └──────────────┬───────────────┘   │
│                                                        │                    │
│                       ┌──────────────┐                │                    │
│                       │  Destination │ ◀──────────────┘ PutObject          │
│                       │  S3 Bucket   │   (flattened JSON)                  │
│                       │  (KMS enc.)  │                                      │
│                       └──────────────┘                                      │
│                                                                             │
│   After 3 failed retries:                                                   │
│   SQS Main Queue ──────────────────▶ SQS DLQ ──▶ DLQ Processor Lambda     │
│                                                         │                   │
│                                                         ▼                   │
│                                                   SNS Topic ──▶ Email      │
│                                                                             │
│   CloudWatch Alarms ──▶ SNS Topic ──▶ Email                                │
│    • DLQ depth > 0                                                          │
│    • Lambda error count > 10 per 5m                                         │
│    • Lambda throttles > 100 per 5m                                          │
│    • Queue age > 300s                                                       │
│    • Lambda p99 duration > 80% of timeout                                  │
│                                                                             │
│   All resources encrypted with a single KMS CMK (key rotation enabled).    │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Throughput Design

| Parameter | Value | Rationale |
|-----------|-------|-----------|
| Target throughput | 1M files/hour | 278 files/second |
| SQS batch size | 10 | Low blast radius per failure |
| SQS batching window | 5 seconds | 278 × 5s = 1,390 msgs → 139 concurrent Lambdas at peak |
| Lambda reserved concurrency | 500 | 3.6× steady-state headroom for bursts |
| Lambda timeout | 300s (5 min) | Handles files up to ~50MB |
| SQS visibility timeout | 1800s (30 min) | **Must be 6× Lambda timeout** — see critical note below |
| DLQ max receive count | 3 | 3 retries before routing to DLQ |

> **Critical:** SQS visibility timeout must be ≥ 6× Lambda timeout. This prevents
> SQS from re-delivering a message to a second Lambda instance while the first is
> still processing it — which causes duplicate writes and inflated concurrency costs.
> This stack computes `visibility_timeout = lambda_timeout × 6` from the same
> context variable, making it impossible to misconfigure.

---

## Repository Structure

```
cdk_lambda_pipeline/
├── app.py                              # CDK app entry point
├── cdk.json                            # CDK config + context variables (all defaults here)
├── requirements.txt                    # CDK app Python dependencies
├── requirements-lambda.txt             # Lambda runtime dependencies (boto3)
├── stacks/
│   ├── __init__.py
│   └── json_pipeline_stack.py          # All AWS resources in one CDK stack (~400 lines)
├── lambda/
│   ├── transformer/
│   │   ├── handler.py                  # SQS-triggered Lambda handler
│   │   └── json_flattener.py           # Pure-Python JSON flattening logic
│   └── dlq_processor/
│       └── handler.py                  # DLQ alert + optional re-queue Lambda
└── README.md                           # This file
```

---

## Prerequisites

### Local tools

| Tool | Version | Install |
|------|---------|---------|
| Python | 3.12+ | [python.org](https://python.org) |
| Node.js | 18+ | [nodejs.org](https://nodejs.org) |
| AWS CLI | v2 | `brew install awscli` or [docs.aws.amazon.com](https://docs.aws.amazon.com/cli/latest/userguide/install-cliv2.html) |
| AWS CDK CLI | 2.x | `npm install -g aws-cdk` |

### AWS IAM permissions

The IAM identity running `cdk deploy` needs:

```
cloudformation:* (for stack operations)
s3:*             (for CDK bootstrap bucket + resource creation)
sqs:*            (queue creation)
lambda:*         (function creation)
iam:*            (role and policy creation)
kms:*            (key creation)
sns:*            (topic creation)
cloudwatch:*     (alarm and dashboard creation)
logs:*           (log group creation)
```

For production, scope these to the specific resource ARNs in your account.

### CDK Bootstrap (first time only)

CDK requires a bootstrap stack in each account/region before deploying:

```bash
# Replace with your AWS Account ID and target region
cdk bootstrap aws://123456789012/us-east-1
```

This creates an S3 bucket and IAM roles used by CDK to deploy assets (Lambda code, etc.).

---

## Step-by-Step Setup

### Step 1 — Clone and enter the directory

```bash
git clone https://github.com/your-org/flat-json-stream-data-pipeline.git
cd flat-json-stream-data-pipeline/cdk_lambda_pipeline
```

### Step 2 — Create a Python virtual environment

```bash
python3 -m venv .venv
source .venv/bin/activate          # Linux/macOS
# .venv\Scripts\activate.bat       # Windows CMD
# .venv\Scripts\Activate.ps1       # Windows PowerShell
```

### Step 3 — Install CDK dependencies

```bash
pip install -r requirements.txt
```

### Step 4 — Configure deployment parameters

Edit `cdk.json` to set your values. The most important fields:

```json
{
  "context": {
    "environment": "prod",          ← deployment environment name
    "aws_region": "us-east-1",      ← target AWS region
    "alert_email": "oncall@example.com",  ← SNS alert email (CHANGE THIS)
    "lambda_reserved_concurrency": 500,   ← max concurrent Lambdas
    "lambda_timeout_seconds": 300,        ← Lambda timeout (seconds)
    "sqs_batch_size": 10,                 ← SQS messages per Lambda invocation
    "sqs_max_receive_count": 3            ← retries before DLQ routing
  }
}
```

> All parameters can also be overridden at deploy time with `--context key=value`.

### Step 5 — Configure AWS credentials

```bash
# Option A: AWS CLI profile
export AWS_PROFILE=my-profile

# Option B: Environment variables
export AWS_ACCESS_KEY_ID=AKIA...
export AWS_SECRET_ACCESS_KEY=...
export AWS_DEFAULT_REGION=us-east-1

# Verify
aws sts get-caller-identity
```

### Step 6 — Preview the CloudFormation template

```bash
cdk synth
```

This generates the CloudFormation template without deploying. Review it to verify all resources match expectations.

### Step 7 — Preview changes (diff against deployed stack)

```bash
cdk diff
```

On first deploy, this shows all resources that will be created.

### Step 8 — Deploy

```bash
cdk deploy
```

CDK will:
1. Upload Lambda code to the CDK bootstrap S3 bucket.
2. Create/update the `JsonCdkPipelineStack` CloudFormation stack.
3. Print all resource names in the **Outputs** section when complete.

Expected output after successful deploy:

```
✅  JsonCdkPipelineStack

✨  Deployment time: 87.3s

Outputs:
JsonCdkPipelineStack.SourceBucketName        = json-cdk-source-prod-123456789012
JsonCdkPipelineStack.DestinationBucketName   = json-cdk-dest-prod-123456789012
JsonCdkPipelineStack.MainQueueUrl            = https://sqs.us-east-1.amazonaws.com/...
JsonCdkPipelineStack.DLQUrl                  = https://sqs.us-east-1.amazonaws.com/...
JsonCdkPipelineStack.TransformerFunctionName = json-cdk-transformer-prod
JsonCdkPipelineStack.DashboardUrl            = https://us-east-1.console.aws.amazon.com/...
```

> **Important:** After deploy, check your `alert_email` inbox for an SNS subscription
> confirmation email. **Click the "Confirm subscription" link** — without this step,
> you will NOT receive failure alerts.

---

## Configuration Reference

All parameters live in `cdk.json` under `"context"`. Override any at deploy time:

```bash
cdk deploy --context environment=staging --context lambda_memory_mb=1024
```

| Parameter | Default | Description |
|-----------|---------|-------------|
| `environment` | `prod` | Environment name (appended to all resource names) |
| `aws_region` | `us-east-1` | Target AWS region |
| `alert_email` | `oncall@example.com` | SNS alert email address |
| `lambda_reserved_concurrency` | `500` | Max concurrent transformer Lambda invocations |
| `lambda_memory_mb` | `512` | Lambda memory in MB (affects CPU allocation too) |
| `lambda_timeout_seconds` | `300` | Lambda timeout in seconds (SQS visibility = 6×) |
| `sqs_batch_size` | `10` | SQS messages per Lambda invocation (max 10) |
| `sqs_batching_window_seconds` | `5` | Max wait to fill a batch |
| `sqs_max_receive_count` | `3` | Retries before routing message to DLQ |
| `dlq_retention_days` | `14` | Days to retain DLQ messages |
| `s3_lifecycle_ia_transition_days` | `30` | Days before S3 moves objects to Infrequent Access |
| `s3_lifecycle_glacier_transition_days` | `90` | Days before S3 moves output to Glacier |
| `log_retention_days` | `30` | CloudWatch Logs retention |
| `output_prefix` | `flattened/` | S3 prefix for transformed files in destination bucket |
| `json_flatten_separator` | `_` | Separator character for nested key paths |
| `json_flatten_max_depth` | `20` | Maximum JSON nesting depth to process |

---

## Testing

### Test 1 — Upload a valid JSON file

```bash
# Set your bucket name from cdk deploy output
SOURCE_BUCKET="json-cdk-source-prod-123456789012"
DEST_BUCKET="json-cdk-dest-prod-123456789012"

# Create a test file with nested JSON
cat > /tmp/test.json << 'EOF'
{
  "user": {
    "id": 42,
    "name": "Alice",
    "address": {
      "city": "Seattle",
      "country": "US"
    }
  },
  "scores": [95, 87, 92],
  "metadata": {
    "source": "web",
    "tags": ["premium", "active"]
  }
}
EOF

# Upload to source bucket
aws s3 cp /tmp/test.json s3://$SOURCE_BUCKET/test/test.json

# Wait ~10 seconds for Lambda to process
sleep 10

# Check the output
aws s3 ls s3://$DEST_BUCKET/flattened/test/
aws s3 cp s3://$DEST_BUCKET/flattened/test/test.json - | python3 -m json.tool
```

Expected flattened output:

```json
{
  "user_id": 42,
  "user_name": "Alice",
  "user_address_city": "Seattle",
  "user_address_country": "US",
  "scores_0": 95,
  "scores_1": 87,
  "scores_2": 92,
  "metadata_source": "web",
  "metadata_tags_0": "premium",
  "metadata_tags_1": "active",
  "_pipeline_source_bucket": "json-cdk-source-prod-123456789012",
  "_pipeline_source_key": "test/test.json",
  "_pipeline_invocation_id": "...",
  "_pipeline_ingested_at": "2026-04-25T10:30:00Z"
}
```

### Test 2 — Trigger the DLQ (invalid JSON)

```bash
# Upload a file that is NOT valid JSON
echo "this is not json" | aws s3 cp - s3://$SOURCE_BUCKET/test/invalid.txt

# Note: only .json files trigger the notification, so rename:
echo "this is not json" | aws s3 cp - s3://$SOURCE_BUCKET/test/invalid.json

# After 3 SQS retries (~30-90 seconds), check DLQ depth:
DLQ_URL=$(aws cloudformation describe-stacks \
  --stack-name JsonCdkPipelineStack \
  --query 'Stacks[0].Outputs[?OutputKey==`DLQUrl`].OutputValue' \
  --output text)

aws sqs get-queue-attributes \
  --queue-url "$DLQ_URL" \
  --attribute-names ApproximateNumberOfMessages
```

You should also receive an SNS email alert after the DLQ processor runs.

### Test 3 — Load test (bulk upload)

```bash
# Generate 100 test files and upload in parallel
for i in $(seq 1 100); do
  echo "{\"id\": $i, \"nested\": {\"value\": $((i * 10)), \"label\": \"item-$i\"}}" \
    > /tmp/file-$i.json
done

# Upload all files in parallel (10 at a time)
ls /tmp/file-*.json | xargs -P 10 -I{} aws s3 cp {} s3://$SOURCE_BUCKET/load-test/

# Monitor CloudWatch Dashboard
echo "Dashboard: $(aws cloudformation describe-stacks \
  --stack-name JsonCdkPipelineStack \
  --query 'Stacks[0].Outputs[?OutputKey==`DashboardUrl`].OutputValue' \
  --output text)"
```

---

## Monitoring

### CloudWatch Dashboard

Open the Dashboard URL from the CDK output to see:
- **Lambda Invocations** — total and per-minute rate
- **Lambda Errors & Throttles** — error rate and throttle count
- **Lambda Duration (p50/p99)** — latency percentiles
- **SQS Queue Depth** — backlog size
- **SQS Message Age** — how far behind the pipeline is
- **DLQ Messages** — failed files waiting for review
- **Custom Metrics** — `FilesTransformed`, `FilesFailedTransform`, `TransformDurationMs`

### CloudWatch Logs

Transformer Lambda logs are in JSON format for Logs Insights queries:

```
/aws/lambda/json-cdk-transformer-prod
```

Useful Logs Insights queries:

```sql
-- Find all failed files in the last hour
fields @timestamp, msg, s3_bucket, s3_key, error_type, error
| filter level = "ERROR"
| sort @timestamp desc
| limit 50
```

```sql
-- Throughput per minute
stats count(*) as invocations by bin(1m)
| filter msg = "Lambda invocation complete"
```

```sql
-- Slow files (duration > 10 seconds)
fields @timestamp, source_key, duration_ms
| filter msg = "Lambda invocation complete" and duration_ms > 10000
| sort duration_ms desc
```

### CloudWatch Alarms

| Alarm Name | Condition | Action |
|------------|-----------|--------|
| `json-cdk-dlq-not-empty-prod` | DLQ visible messages > 0 | SNS email |
| `json-cdk-transformer-errors-prod` | Lambda errors > 10 per 5 min | SNS email |
| `json-cdk-transformer-throttles-prod` | Lambda throttles > 100 per 5 min | SNS email |
| `json-cdk-queue-age-prod` | Queue age > 300s | SNS email |
| `json-cdk-transformer-duration-prod` | p99 duration > 80% of timeout | SNS email |

### Investigating DLQ Messages

When the DLQ alarm fires:

```bash
# 1. View DLQ messages without deleting them
DLQ_URL="<from cdk output>"
aws sqs receive-message \
  --queue-url "$DLQ_URL" \
  --attribute-names All \
  --max-number-of-messages 10 \
  --visibility-timeout 30

# 2. Find the original S3 key from the message body
# The body contains the original S3 ObjectCreated event JSON

# 3. Check transformer logs for that file
aws logs filter-log-events \
  --log-group-name /aws/lambda/json-cdk-transformer-prod \
  --filter-pattern '"s3_key":"<your-key>"' \
  --start-time $(date -d '1 hour ago' +%s000)

# 4. After fixing the root cause, re-queue via the DLQ processor's
#    REQUEUE_TO_MAIN_QUEUE_URL environment variable (set in CDK stack by default)
#    or manually send the message back to the main queue
```

---

## Scaling Guide

### Increase throughput beyond 1M files/hour

The pipeline scales automatically with SQS and Lambda. For higher throughput:

```json
// cdk.json adjustments for 5M files/hour (~1,390 files/sec)
{
  "lambda_reserved_concurrency": 2000,
  "lambda_memory_mb": 1024,
  "sqs_batch_size": 10,
  "sqs_batching_window_seconds": 2
}
```

Then redeploy: `cdk deploy`

### Tune for large files (> 50MB)

```json
{
  "lambda_memory_mb": 3008,
  "lambda_timeout_seconds": 600
}
```

Note: SQS visibility timeout automatically adjusts to `lambda_timeout_seconds × 6`.

### Reduce costs at low traffic

```json
{
  "lambda_reserved_concurrency": 50,
  "lambda_memory_mb": 256,
  "sqs_batching_window_seconds": 30
}
```

---

## Cost Estimate

At **1 million files/hour** (~24B files/day), approximate monthly costs in us-east-1:

| Service | Usage | Monthly Cost |
|---------|-------|-------------|
| Lambda | 2.4B invocations × 512MB × avg 2s | ~$280 |
| SQS | 240M API requests (send + receive + delete) | ~$95 |
| S3 Source | 24B PUT requests | ~$120 |
| S3 Destination | 24B PUT + 24B GET requests | ~$240 |
| KMS | ~5B API calls | ~$150 |
| CloudWatch | Logs ingestion + metrics | ~$50 |
| **Total** | | **~$935/month** |

> Compare: the Terraform/PySpark pipeline in `streaming_json_pipeline/` costs
> ~$3,700–5,500/month for 1B files/day but produces Parquet output with
> higher compression and Athena query compatibility.

---

## Troubleshooting

### "No messages arriving in SQS after S3 upload"

**Cause:** Most commonly a KMS key policy issue. When the source S3 bucket and main
SQS queue both use a customer-managed KMS key, S3 must be able to call
`kms:GenerateDataKey` to encrypt the SQS message.

**Fix:** The CDK stack adds this grant automatically in `json_pipeline_stack.py`:
```python
pipeline_key.add_to_resource_policy(
    iam.PolicyStatement(
        principals=[iam.ServicePrincipal("s3.amazonaws.com")],
        actions=["kms:GenerateDataKey", "kms:Decrypt"],
        ...
    )
)
```
If you see this issue, verify the KMS key policy in the AWS Console includes this statement.

### "SNS email alerts not arriving"

**Cause:** SNS subscription not confirmed. After `cdk deploy`, AWS sends a confirmation
email to `alert_email`. You must click "Confirm subscription" before alerts are delivered.

**Fix:** Check your email (including spam folder) for an email from `no-reply@sns.amazonaws.com`.

### "Lambda throttling"

**Cause:** `reserved_concurrent_executions` cap reached. Visible as `Throttles` metric spike.

**Fix:** Increase `lambda_reserved_concurrency` in `cdk.json` and redeploy:
```bash
cdk deploy --context lambda_reserved_concurrency=1000
```

### "Lambda timeout on large files"

**Cause:** File is too large to download + flatten + upload within `lambda_timeout_seconds`.

**Fix:** Increase timeout and memory:
```bash
cdk deploy --context lambda_timeout_seconds=600 --context lambda_memory_mb=3008
```

### "cdk synth fails with ModuleNotFoundError"

**Cause:** CDK dependencies not installed in the active virtual environment.

**Fix:**
```bash
source .venv/bin/activate
pip install -r requirements.txt
cdk synth
```

### "cdk bootstrap required"

**Cause:** The CDK bootstrap stack does not exist in this account/region.

**Fix:**
```bash
cdk bootstrap aws://$(aws sts get-caller-identity --query Account --output text)/us-east-1
```

---

## Cleanup

```bash
# Destroy the stack (Lambda, SQS, alarms, dashboard are deleted)
# S3 buckets are RETAINED (RemovalPolicy.RETAIN) — delete manually if needed
cdk destroy

# To also delete S3 buckets (CAUTION: permanent data loss):
SOURCE_BUCKET="json-cdk-source-prod-$(aws sts get-caller-identity --query Account --output text)"
DEST_BUCKET="json-cdk-dest-prod-$(aws sts get-caller-identity --query Account --output text)"
aws s3 rm s3://$SOURCE_BUCKET --recursive
aws s3 rb s3://$SOURCE_BUCKET
aws s3 rm s3://$DEST_BUCKET --recursive
aws s3 rb s3://$DEST_BUCKET

# Delete the KMS key (schedule for 7-day deletion minimum)
KMS_KEY_ARN="<from cdk output>"
aws kms schedule-key-deletion --key-id "$KMS_KEY_ARN" --pending-window-in-days 7
```

---

## Code Walkthrough

### `json_flattener.py` — The transformation engine

The core algorithm uses an **iterative stack** (not recursion) to avoid Python's
default recursion limit (1000) on deeply nested JSON:

```python
stack = [(obj, "", 0)]       # (current_node, prefix_so_far, current_depth)
result = {}

while stack:
    node, prefix, depth = stack.pop()
    for key, value in node.items():
        full_key = f"{prefix}_{key}" if prefix else key
        if isinstance(value, dict):
            stack.append((value, full_key, depth + 1))   # recurse into dict
        elif isinstance(value, list):
            stack.append((_list_to_indexed_dict(value), full_key, depth + 1))
        else:
            result[full_key] = value                      # store leaf
```

Arrays are expanded **by index** (`tag_0`, `tag_1`, ...) rather than by row
multiplication (as in the Spark `explode_outer` version). This preserves the
one-input → one-output file guarantee needed for a per-file Lambda transform.

### `handler.py` (transformer) — The `batchItemFailures` contract

SQS + Lambda supports **partial batch failure**: the Lambda can signal which
specific messages failed, and only those are re-delivered. Without this, a
single bad file would cause all 10 files in the batch to be retried:

```python
batch_item_failures = []
for record in event["Records"]:
    try:
        process_record(record)           # may raise on bad file
    except Exception:
        batch_item_failures.append(      # only this record is retried
            {"itemIdentifier": record["messageId"]}
        )

return {"batchItemFailures": batch_item_failures}
```

Enabled in the CDK stack with `report_batch_item_failures=True` on `SqsEventSource`.

### `json_pipeline_stack.py` — Key CDK patterns

**Computed SQS visibility timeout** (enforces the 6× invariant):
```python
sqs_visibility_timeout_s = lambda_timeout_s * 6  # same variable, impossible to misconfigure
main_queue = sqs.Queue(..., visibility_timeout=Duration.seconds(sqs_visibility_timeout_s))
```

**KMS + S3 + SQS grant** (the silent failure prevention):
```python
pipeline_key.add_to_resource_policy(
    iam.PolicyStatement(
        principals=[iam.ServicePrincipal("s3.amazonaws.com")],
        actions=["kms:GenerateDataKey", "kms:Decrypt"],
        resources=["*"],
    )
)
```

**S3 → SQS notification** (CDK auto-adds the SQS resource policy):
```python
source_bucket.add_event_notification(
    s3.EventType.OBJECT_CREATED,
    s3n.SqsDestination(main_queue),
    s3.NotificationKeyFilter(suffix=".json"),  # only .json files
)
```

---

## Comparison with Terraform/PySpark Pipeline

The repo also contains `streaming_json_pipeline/` — a Terraform + EMR Serverless
pipeline for the same transformation:

| Dimension | This CDK Pipeline | Terraform/PySpark Pipeline |
|-----------|-------------------|---------------------------|
| IaC | AWS CDK (Python) | Terraform (HCL) |
| Transform engine | Pure Python Lambda | PySpark on EMR Serverless |
| Trigger latency | 1–10 seconds | 2–5 minutes (EMR cold start) |
| Scale target | 1M files/hour | 1B files/day |
| Output format | JSON (flat dict) | Parquet (Snappy compressed) |
| Idempotency | S3 PutObject overwrite | DynamoDB two-phase commit |
| Cost at 1M files/hour | ~$935/month | ~$3,700–5,500/month |
| Best for | Low-latency, moderate scale | High-throughput, analytics workloads |
