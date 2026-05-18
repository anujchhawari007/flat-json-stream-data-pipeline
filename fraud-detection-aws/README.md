# fraud-detection-aws

Real-time fraud detection system — serverless, event-driven, on AWS.

## Architecture

```
User/Client
    │
    ▼
API Gateway  POST /transactions
    │
    ▼
Lambda: ingestion_handler
    ├── DynamoDB  (store transaction, status=PENDING)
    ├── Kinesis   (fraud_detection_stream)
    └── EventBridge (TRANSACTION_SUBMITTED)
         │
         │  ┌───────────── parallel processing ─────────────────┐
         ├──▶ Kinesis ──▶ Lambda: fraud_engine                   │
         │   │               (feature eng + SageMaker → FRAUD_ANALYZED)
         │   └──▶ EventBridge ──▶ Lambda: decision_engine        │
         │                           (ML + rules → APPROVE/BLOCK/CHALLENGE)
         │                    ──▶ Lambda: risk_alerting           │
         │                           (HIGH/CRITICAL → SNS)        │
         │                    ──▶ Lambda: audit_service           │
         │                           (ALL events → S3 immutable)  │
         └──────────────────────────────────────────────────────-┘
                                     │
                                     ▼
                              DynamoDB (final status)
                              SQS response queue
                              → 202 response to caller (async)
```

## Technologies

| Layer       | Technology                                    |
|-------------|-----------------------------------------------|
| Ingestion   | Amazon API Gateway + AWS Lambda               |
| Event bus   | Amazon Kinesis + Amazon EventBridge           |
| Storage     | Amazon DynamoDB (transactions + blacklist)    |
| ML scoring  | Amazon SageMaker real-time endpoint           |
| Audit       | Amazon S3 (Object Lock COMPLIANCE + Glacier) |
| Alerts      | Amazon SNS (email + SMS)                     |
| Response    | Amazon SQS                                   |
| Infra       | Terraform                                     |
| Language    | Python 3.12                                   |

## Project Structure

```
fraud_detection/
├── common/         constants, structured logging, AWS retry helper
├── models/         Transaction, TransactionContext, RiskAssessment, FraudDecision
├── ml/             feature_engineering (pure), model_scorer (SageMaker)
├── rules/          6 business rules + evaluate_rules()
└── handlers/       5 Lambda entry points (ingestion, fraud_engine,
                    risk_alerting, audit_service, decision_engine)
tests/              pytest suite (≥85% coverage)
terraform/          IaC split by concern (dynamodb, lambda, api_gateway, etc.)
```

## Risk Scoring

Final score = `0.7 × ml_score + 0.3 × (rule_violations / total_rules)`

| Score range | Decision  |
|-------------|-----------|
| ≥ 0.85      | BLOCK     |
| 0.60–0.85   | CHALLENGE |
| < 0.60      | APPROVE   |

When SageMaker is unavailable (`ml_score = -1.0`), the engine falls back to
`min(rule_score × 1.5, 1.0)` so decisions are always made.

## Business Rules

| Rule                    | Trigger                                              |
|-------------------------|------------------------------------------------------|
| `_velocity_limit_1h`    | > 10 transactions in 1 hour (configurable)           |
| `_amount_threshold`     | Single transaction > $10,000 (configurable)          |
| `_foreign_transaction`  | IP country ≠ card home country                       |
| `_blacklisted_merchant` | Merchant ID in DynamoDB blacklist (fail-open)        |
| `_unusual_amount`       | Amount > 5 std deviations from user mean             |
| `_new_device_high_amount` | New device + amount > $500 (configurable)          |

## Quick Start (local)

```bash
pip install -r requirements.txt
pytest -q --cov=fraud_detection --cov-report=term-missing
```

## Terraform Deploy

```bash
cd terraform
terraform init
terraform plan -var="alert_email=you@example.com" -var="environment=prod"
terraform apply
```

### Required variables

| Variable     | Description                                    |
|--------------|------------------------------------------------|
| `alert_email`| Email for SNS fraud alert subscriptions        |

### Optional variables (see variables.tf for all defaults)

- `environment` (default: `dev`)
- `aws_region` (default: `us-east-1`)
- `dynamo_billing_mode` — `PAY_PER_REQUEST` for dev, `PROVISIONED` for prod
- `kinesis_shard_count` (default: `2`)
- `sagemaker_endpoint_name` — name of your deployed SageMaker endpoint

## SageMaker Model

The fraud engine expects a SageMaker real-time endpoint that accepts:
```json
{"instances": [[feature1, feature2, ...]]}
```
and returns:
```json
{"predictions": [[0.73]]}
```
Deploy your trained model separately and set `var.sagemaker_endpoint_name`.
See `terraform/sagemaker.tf` for a commented endpoint resource template.

## Audit & Compliance

All events are written to the S3 audit bucket with:
- **S3 Object Lock COMPLIANCE** mode (90-day retention — cannot be deleted)
- **SHA-256 hash** in S3 object metadata for tamper detection
- Lifecycle: STANDARD_IA at 30 days → GLACIER at 90 days

## Key Design Properties

- **Idempotent ingestion**: duplicate `transaction_id` → 202 same response, no double-write
- **Anti double-decision**: conditional DynamoDB update prevents race between parallel engines
- **Fail-open rules**: blacklist DynamoDB timeout → rule not flagged (never blocks transactions)
- **SageMaker fallback**: endpoint down → weighted rule heuristic, always decides
- **Async ingestion**: Kinesis/EventBridge publish never blocks the 202 response
- **Partial-batch retry**: Kinesis `batchItemFailures` + `bisect_batch_on_function_error`
- **Structured logs**: every log line carries `transaction_id` for CloudWatch Logs Insights
