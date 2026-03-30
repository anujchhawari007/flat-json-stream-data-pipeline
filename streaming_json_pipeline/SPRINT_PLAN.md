# Sprint Plan — Streaming JSON Flattening Pipeline
**Scrum Master Agent** | Generated: 2026-03-31

---

## Phase 0: SA Handoff Checklist ✅ PASSED

| Item | Status |
|---|---|
| BRD with signed-off NFRs (FR-01–FR-07) | ✅ Present |
| HLD + Architecture Diagram | ✅ Present |
| LLD (flattening logic, idempotency, IAM, STRIDE) | ✅ Present |
| Confirmed tech stack (PySpark 3.5 / EMR Serverless / SQS / SFN / DynamoDB) | ✅ Present |
| ADRs (ADR-01 through ADR-04) | ✅ Present |
| Devil's Advocate review completed + all 14 findings resolved | ✅ Present |

---

## Phase 1: Capacity Plan

| Parameter | Value |
|---|---|
| Team size | 1 Full-Stack Data Engineer |
| Raw velocity | 20 SP/week × 4 weeks = **80 SP/sprint** |
| Tech debt reserve (20% — non-negotiable) | **16 SP/sprint** |
| **Net feature capacity** | **64 SP/sprint** |
| Total estimated work | **145 SP** |
| Sprints required | **3 sprints (12 weeks)** |

> ⚠️ **Single-engineer risk flag:** A team of 1 has zero redundancy. Any illness, environment issue, or unexpected spike will slip the timeline with no capacity buffer across people. Mitigation is documented in the Risk Register (R-05).

---

## Phase 2: Milestone Plan

| Milestone | Sprint | Calendar Dates | Objective | SP Budget |
|---|---|---|---|---|
| **M1 — Foundation Deployed** | Sprint 1 | 2026-03-31 → 2026-04-27 | All AWS infra provisioned via Terraform; core PySpark flattening logic implemented and unit-tested locally | 64 SP |
| **M2 — Pipeline Integrated** | Sprint 2 | 2026-04-28 → 2026-05-25 | Full end-to-end pipeline operational: S3 drop → SQS → Lambda → Step Functions → EMR → output S3; 50-file batches flowing | 64 SP |
| **M3 — Production Ready** | Sprint 3 | 2026-05-26 → 2026-06-22 | Load-validated (1B files/day model), security-hardened, observability dashboard live, runbook complete | 64 SP |

### Key Deliverables per Milestone

**M1 deliverables:** `main.tf` applied to dev environment, `flatten_json.py` passing all unit tests, EMR Serverless application provisioned, DynamoDB table with auto-scaling live, KMS-encrypted S3 buckets created.

**M2 deliverables:** Lambda deployed and triggering on SQS; Step Functions state machine executing EMR jobs; end-to-end smoke test with 50 real nested JSON files; DLQ routing verified; idempotency verified on re-run.

**M3 deliverables:** CloudWatch dashboard live; p95 batch ≤ 10 min verified under load simulation; IAM least-privilege audit signed off; GitHub Actions CI/CD pipeline green; operational runbook published.

---

## Phase 3: Epics & Stories

---

### [EPIC-01] AWS Infrastructure Provisioning
- **FR Coverage:** FR-01, FR-06, FR-07
- **Description:** Provision all AWS resources via Terraform: S3 buckets, SQS, DynamoDB (with auto-scaling), EMR Serverless, IAM roles (least-privilege), KMS, SNS. All infrastructure must be reproducible, environment-parameterised, and encrypted at rest.
- **Business Capability:** Enables the entire pipeline to be deployed to any AWS account in under 30 minutes from a single `terraform apply`.
- **Success Metrics (KPIs):**
  - `terraform apply` completes with zero errors on a clean account
  - All resources tagged with `Project`, `Environment`, `ManagedBy`
  - S3 bucket ACLs block all public access
  - DynamoDB sustains 15,000 WCU without throttle errors

**RACI:**

| Role | Responsible | Accountable | Consulted | Informed |
|---|---|---|---|---|
| Data Engineer | ✅ | ✅ | | |
| Cloud FinOps | | | ✅ | ✅ |
| Security/Compliance | | | ✅ | ✅ |

---

#### [STORY-01.1] Provision Encrypted S3 Buckets and KMS Key
- **Sprint:** 1 | **FR:** FR-07
- **User Story:** As a Data Engineer, I want S3 buckets and a KMS key provisioned via Terraform so that all pipeline data is encrypted at rest and access is auditable.
- **Dependencies:** None (first ticket)
- **Acceptance Criteria:**
  - *Given* a clean AWS account, *When* `terraform apply` is run, *Then* the output S3 bucket exists, SSE-KMS is enforced, and public access is blocked on all 4 bucket settings.
  - *Sad path — Given* the KMS key is deleted, *When* EMR tries to write to S3, *Then* the write fails with `KMS.InvalidStateException` and the error is logged.
  - *NFR — Given* peak 1B file throughput, *When* S3 GET/PUT requests are made, *Then* S3 request latency p99 remains < 100ms.
- **DoD:**
  - [ ] Code reviewed by 1 peer
  - [ ] `terraform plan` shows no unexpected changes on second run (idempotent)
  - [ ] S3 bucket policy validated with `aws s3api get-bucket-policy`
  - [ ] KMS key rotation enabled confirmed in console
  - [ ] Logging and tagging confirmed
- **Estimate:** 3 SP

---

#### [STORY-01.2] Provision SQS Main Queue and Dead-Letter Queue
- **Sprint:** 1 | **FR:** FR-01, FR-06
- **User Story:** As a Data Engineer, I want an SQS standard queue with a configured DLQ so that S3 event messages are durably retained for 14 days and failed messages after 3 retries are quarantined automatically.
- **Dependencies:** STORY-01.1 (KMS key)
- **Acceptance Criteria:**
  - *Given* Terraform is applied, *When* I publish a test message to the SQS queue, *Then* the message is visible and encrypted with the pipeline KMS key.
  - *Sad path — Given* a message fails processing 3 times (visibility timeout expires), *When* SQS applies the redrive policy, *Then* the message appears in the DLQ within 15 minutes.
  - *NFR —* SQS queue must sustain 12,000 msg/sec without throttle (standard queue, no limit).
- **DoD:**
  - [ ] Redrive policy confirmed: `maxReceiveCount = 3`, DLQ ARN correct
  - [ ] `visibility_timeout_seconds = 900` set (matches Lambda timeout)
  - [ ] Message retention = 14 days on both queues
  - [ ] SSE-KMS confirmed on both queues
- **Estimate:** 3 SP

---

#### [STORY-01.3] Provision DynamoDB Idempotency Table with Application Auto Scaling
- **Sprint:** 1 | **FR:** FR-05
- **User Story:** As a Data Engineer, I want a DynamoDB table with provisioned throughput and auto-scaling so that idempotency checks sustain 11,574 writes/sec without throttling even on cold-start.
- **Dependencies:** STORY-01.1 (KMS key)
- **Acceptance Criteria:**
  - *Given* Terraform is applied, *When* 15,000 `put_item` calls are sent in 1 second, *Then* zero `ProvisionedThroughputExceededException` errors are returned.
  - *Sad path — Given* an item with `status = COMPLETED` exists, *When* `bulk_precheck_and_claim` runs for the same file hash, *Then* the file is returned in the "skip" list and NOT in `keys_to_process`.
  - *NFR —* Auto-scaling policy must scale out when WCU utilisation exceeds 70%; scale-out cooldown ≤ 60 seconds.
- **DoD:**
  - [ ] PITR enabled confirmed
  - [ ] TTL attribute set to `ttl` field
  - [ ] `aws_appautoscaling_policy` resources in Terraform plan
  - [ ] Encryption confirmed with pipeline KMS key
- **Estimate:** 5 SP

---

#### [STORY-01.4] Provision EMR Serverless Application with Pre-Warm Capacity
- **Sprint:** 1 | **FR:** FR-01, FR-06
- **User Story:** As a Data Engineer, I want EMR Serverless provisioned with pre-warmed workers so that cold-start latency is minimised when 231 concurrent batches/sec are submitted.
- **Dependencies:** STORY-01.1
- **Acceptance Criteria:**
  - *Given* Terraform is applied, *When* a job is submitted within 30 seconds of the first submission, *Then* it starts executing within 60 seconds (pre-warm workers available).
  - *Sad path — Given* the EMR application is stopped, *When* a job is submitted, *Then* auto-start is triggered and the job queues rather than failing.
  - *NFR —* Maximum capacity set to 4,000 vCPU / 16,000 GB memory to enforce cost ceiling.
- **DoD:**
  - [ ] `auto_start_configuration.enabled = true` confirmed
  - [ ] `auto_stop_configuration.idle_timeout_minutes = 15` confirmed
  - [ ] `maximum_capacity` enforced in Terraform
  - [ ] Initial capacity (5 drivers, 20 executors) confirmed in console after apply
- **Estimate:** 5 SP

---

#### [STORY-01.5] Provision Least-Privilege IAM Roles (EMR, Lambda, Step Functions)
- **Sprint:** 1 | **FR:** FR-07 | **Security:** STRIDE — Elevation of Privilege
- **User Story:** As a Security engineer, I want all IAM roles scoped to the minimum required permissions so that a compromised role cannot access data outside its stated purpose.
- **Dependencies:** STORY-01.1 through STORY-01.4
- **Acceptance Criteria:**
  - *Given* the EMR job role, *When* it attempts `s3:PutObject` on any bucket OTHER than the output bucket, *Then* the call is denied with `AccessDenied`.
  - *Sad path — Given* the Lambda role, *When* it attempts `dynamodb:GetItem`, *Then* the call is denied (Lambda only has `states:StartExecution` and `s3:PutObject` on the manifest prefix).
  - *NFR —* IAM Access Analyzer must produce zero findings against all three roles.
- **DoD:**
  - [ ] `aws iam simulate-principal-policy` run for all three roles — no unexpected allows
  - [ ] IAM Access Analyzer finding count = 0
  - [ ] `iam:PassRole` scoped to specific EMR role ARN only
- **Estimate:** 5 SP

---

#### [STORY-01.6] Provision SNS Alerting Topic and Email Subscription
- **Sprint:** 1 | **FR:** FR-04 | **NFR:** Availability
- **User Story:** As an on-call engineer, I want SNS email alerts for pipeline failures so that I am notified within 5 minutes of a batch failure.
- **Dependencies:** STORY-01.1 (KMS)
- **Acceptance Criteria:**
  - *Given* a Step Functions execution enters `BatchFailed` state, *When* the SNS publish action fires, *Then* an email is received within 5 minutes containing the batch ID and error detail.
  - *Sad path — Given* the SNS topic has no confirmed subscription, *When* an alert fires, *Then* CloudWatch alarm still changes state (alarm delivery is decoupled from notification delivery).
- **DoD:**
  - [ ] SNS topic encrypted with pipeline KMS key
  - [ ] Subscription confirmed via email (manual step documented in runbook)
  - [ ] Test alarm fire verified in dev environment
- **Estimate:** 2 SP

---

#### [TASK-01.7] Configure Terraform Remote Backend and S3 Event Notification
- **Sprint:** 1 | **FR:** FR-07
- **Task Description:** Configure S3 remote backend for Terraform state with state-locking via DynamoDB. Configure `aws_s3_bucket_notification` on the input bucket to publish `s3:ObjectCreated:*` events (filter: `.json`) to the SQS main queue.
- **Acceptance Criteria:** `terraform init` succeeds with remote backend; state file appears in S3; concurrent `terraform apply` runs produce a state lock error (DynamoDB lock active).
- **Estimate:** 3 SP

---

#### [TASK-01.8] Provision CloudWatch Alarms (DLQ, SQS Age, SFN Failures)
- **Sprint:** 1 | **FR:** FR-04
- **Task Description:** Provision three CloudWatch alarms via Terraform: `DLQCount > 0`, `ApproximateAgeOfOldestMessage > 600s`, `ExecutionsFailed > 0` for Step Functions.
- **Acceptance Criteria:** Each alarm transitions to `ALARM` state when its threshold is breached in a dev test; SNS alert email received within 5 minutes.
- **Estimate:** 3 SP

**EPIC-01 Sprint 1 Total: 29 SP**
*(Remaining 3 SP from Story-01.5 detailed testing carries into tech debt budget)*

---

### [EPIC-02] PySpark JSON Flattening Job
- **FR Coverage:** FR-02, FR-04, FR-05
- **Description:** Implement the production PySpark job (`flatten_json.py`) including recursive schema flattening, two-phase DynamoDB idempotency, unified batch processing, DLQ routing, structured logging, and CloudWatch metric emission.
- **Business Capability:** Transforms arbitrarily nested JSON into flat, queryable Parquet, making raw data immediately consumable by BI, ML, and analytics teams.
- **Success Metrics (KPIs):**
  - 50-file batch completes in p95 ≤ 10 minutes
  - Zero duplicate output records after re-trigger of a completed batch (idempotency)
  - Zero unhandled exceptions escape to EMR driver logs
  - Column count of output matches expected flat schema for all test fixtures

**RACI:**

| Role | Responsible | Accountable | Consulted | Informed |
|---|---|---|---|---|
| Data Engineer | ✅ | ✅ | | |
| Analytics / BI | | | ✅ | ✅ |
| ML Platform | | | ✅ | ✅ |

---

#### [STORY-02.1] Implement Recursive Struct Flattening
- **Sprint:** 1 | **FR:** FR-02
- **User Story:** As a BI analyst, I want nested JSON struct fields expanded to dot-notation flat columns so that I can query any nested field directly in Athena or Redshift without custom parsing.
- **Dependencies:** None
- **Acceptance Criteria:**
  - *Given* a JSON `{"user": {"profile": {"age": 30}}}`, *When* `fully_flatten()` is called, *Then* the output DataFrame has a column `user_profile_age` with value `30` and no nested struct columns remain.
  - *Sad path — Given* two schema paths that both produce the same flattened name (e.g. `user_id` top-level and `user.id`), *When* `_dedup_columns()` runs, *Then* the second occurrence is renamed `user_id_1` and both values are preserved.
  - *NFR —* For a schema 5 levels deep, `fully_flatten()` must complete within 20 iterations without degrading to O(N²) across the schema width.
- **DoD:**
  - [ ] `test_one_level_struct`, `test_two_level_nested_struct`, `test_column_name_collision_deduped`, `test_deeply_nested_five_levels` all pass
  - [ ] `_sanitise_col()` tested for dots, spaces, and special chars
  - [ ] No `AnalysisException: Ambiguous reference` reachable on any schema path
- **Estimate:** 5 SP

---

#### [STORY-02.2] Implement Array Explosion with Null Preservation
- **Sprint:** 1 | **FR:** FR-02
- **User Story:** As a Data Engineer, I want array fields exploded into individual rows using `explode_outer()` so that records with null or empty arrays are not silently dropped.
- **Dependencies:** STORY-02.1
- **Acceptance Criteria:**
  - *Given* `{"id": 1, "tags": ["a", "b"]}`, *When* flattened, *Then* 2 output rows exist (one per tag).
  - *Sad path — Given* `{"id": 2, "tags": null}`, *When* flattened, *Then* 1 output row exists with `tags = null` and id = 2 is NOT dropped.
  - *NFR —* `_explode_arrays` must handle arrays within structs within arrays without exceeding the 20-iteration cap.
- **DoD:**
  - [ ] `test_array_explode` and `test_null_array_preserved` pass
  - [ ] `test_mixed_nested` passes (struct inside array)
- **Estimate:** 3 SP

---

#### [STORY-02.3] Implement Column Name Deduplication
- **Sprint:** 1 | **FR:** FR-02
- **User Story:** As a Data Engineer, I want duplicate flattened column names resolved automatically so that the Parquet write never fails with `AnalysisException: Ambiguous reference`.
- **Dependencies:** STORY-02.1
- **Acceptance Criteria:**
  - *Given* two columns both named `event_id` after flattening, *When* `_dedup_columns()` runs, *Then* columns are renamed `event_id` and `event_id_1` deterministically.
  - *Sad path — Given* three collisions on the same name, *When* dedup runs, *Then* they become `name`, `name_1`, `name_2`.
- **DoD:**
  - [ ] `test_column_name_collision_deduped` passes
  - [ ] No duplicate column names in any output DataFrame from `fully_flatten()`
- **Estimate:** 2 SP

---

#### [STORY-02.4] Implement `fully_flatten()` Orchestration with Iteration Cap
- **Sprint:** 1 | **FR:** FR-02
- **User Story:** As a Data Engineer, I want a single `fully_flatten()` entry point that loops struct-expansion and array-explosion until the schema is stable, with a 20-iteration safety cap to prevent infinite loops.
- **Dependencies:** STORY-02.1, STORY-02.2, STORY-02.3
- **Acceptance Criteria:**
  - *Given* a perfectly flat DataFrame, *When* `fully_flatten()` is called, *Then* schema is stable after exactly 1 iteration and output is identical to input (idempotent).
  - *Sad path — Given* a pathological schema that never stabilises (simulated via mock), *When* 20 iterations elapse, *Then* a `WARNING` log is emitted and the function returns the partially-flattened result without raising.
  - *NFR —* `fully_flatten()` on a 5-level nested schema with 50 columns must complete in < 5 seconds on a 2-vCPU Spark driver.
- **DoD:**
  - [ ] `test_flat_input_unchanged` and `test_idempotent` pass
  - [ ] Warning log confirmed in CloudWatch for >20 iteration scenario
- **Estimate:** 3 SP

---

#### [STORY-02.5] Implement Two-Phase DynamoDB Idempotency (Sprint 2)
- **Sprint:** 2 | **FR:** FR-05
- **User Story:** As a Data Engineer, I want file processing tracked via a two-phase DynamoDB commit (PROCESSING → COMPLETED) so that files permanently lost if Spark crashes mid-write is impossible — crashed files are always re-processed on retry.
- **Dependencies:** STORY-01.3 (DynamoDB table provisioned)
  > ⚠️ DA-18 Fix: Dependency on STORY-02.6 removed — circular dependency. `bulk_precheck_and_claim` and `bulk_mark_completed` are called from `main()`, not from `process_batch()`. The two stories can be parallelised within Sprint 2 with no sequencing constraint.
- **Acceptance Criteria:**
  - *Given* a file marked PROCESSING and the Spark job crashes, *When* the batch retries, *Then* the file is included in `keys_to_process` (PROCESSING status re-claimed, not skipped).
  - *Given* a file marked COMPLETED, *When* the same file appears in a new batch manifest, *Then* `bulk_precheck_and_claim` returns it in the skip list and it is NOT reprocessed.
  - *Sad path — Given* DynamoDB throttles during `batch_get_item`, *Then* `ClientError` propagates and the Spark job fails cleanly (Step Functions retries).
  - *NFR —* `bulk_precheck_and_claim` for 50 files must complete in ≤ 1 second (1 `batch_get_item` call for ≤100 items).
- **DoD:**
  - [ ] Unit tests for PROCESSING re-claim and COMPLETED skip scenarios
  - [ ] Integration test: run batch, kill Spark mid-write (simulated), re-run → files processed exactly once in total
  - [ ] DynamoDB item confirmed as COMPLETED after successful run; item absent from re-run's `keys_to_process`
- **Estimate:** 8 SP

---

#### [STORY-02.6] Implement Unified Parallel Spark Batch Processing (Sprint 2)
- **Sprint:** 2 | **FR:** FR-02, FR-06
- **User Story:** As a Data Engineer, I want all 50 files in a batch read in a single `spark.read.json([list])` call so that Spark parallelises reads across all available executors rather than sequentially processing one file at a time.
- **Dependencies:** STORY-02.4, STORY-01.4 (EMR Serverless)
- **Acceptance Criteria:**
  - *Given* a batch of 50 files, *When* `process_batch()` runs, *Then* exactly ONE Spark job plan is created (not 50), and `input_file_name()` correctly attributes each output row to its source file.
  - *Sad path — Given* 2 of 50 files are malformed JSON, *When* the batch runs, *Then* the malformed records appear in `badRecordsPath` (S3 DLQ prefix) and the remaining 48 files process successfully.
  - *NFR —* A 50-file batch of 1MB JSON files must complete the Spark write in p95 ≤ 10 minutes on the provisioned EMR Serverless configuration.
- **DoD:**
  - [ ] Spark Web UI confirms single job execution per batch (not 50)
  - [ ] `_pipeline_source_key` column correctly populated in output Parquet
  - [ ] `badRecordsPath` output confirmed in S3 for malformed-file scenario
  - [ ] p95 batch time measured and documented
- **Estimate:** 5 SP

---

#### [STORY-02.7] Implement `load_keys()` Manifest Loader with Validation (Sprint 1)
- **Sprint:** 1 | **FR:** FR-01
- **User Story:** As a Data Engineer, I want the S3 manifest file parsed with full input validation so that an invalid or missing `keys` array causes an immediate, descriptive error rather than a silent downstream crash.
- **Dependencies:** STORY-01.1 (S3 bucket)
- **Acceptance Criteria:**
  - *Given* a valid manifest `{"keys": ["a.json", "b.json"]}`, *When* `load_keys()` is called, *Then* it returns `["a.json", "b.json"]`.
  - *Sad path — Given* a manifest with no `keys` field, *Then* `ValueError` is raised with the message `"Manifest JSON missing 'keys' array"`.
  - *Sad path — Given* an S3 URI without a key path (`s3://bucket`), *Then* `ValueError` is raised immediately.
- **DoD:**
  - [ ] Unit tests for valid URI, missing `keys`, invalid URI format
  - [ ] No dead variable paths in the function (DA-01 fix verified)
- **Estimate:** 2 SP

---

#### [STORY-02.8] Implement DLQ Routing with Reason Metadata (Sprint 2)
- **Sprint:** 2 | **FR:** FR-04
- **User Story:** As an on-call engineer, I want malformed or missing files copied to the S3 DLQ prefix with the failure reason attached as S3 object metadata so that I can diagnose individual file failures without reading Spark logs.
- **Dependencies:** STORY-01.1 (S3)
- **Acceptance Criteria:**
  - *Given* a file with `ContentLength = 0`, *When* the pre-flight check runs, *Then* the file is copied to `s3://output/dlq/YYYY/MM/DD/<key>` with `Metadata: {dlq_reason: "EmptyFile"}`.
  - *Sad path — Given* the DLQ `copy_object` call itself fails, *Then* the error is logged but does NOT raise — the batch continues.
  - *NFR —* The reason string is truncated to 512 bytes to stay within S3 metadata limits.
- **DoD:**
  - [ ] Unit test: empty file → DLQ copy called with correct metadata
  - [ ] Unit test: head_object failure → DLQ bypass logged without raise
  - [ ] S3 DLQ key follows `dlq/YYYY/MM/DD/<original_key>` pattern
- **Estimate:** 3 SP

---

#### [STORY-02.9] Implement JsonFormatter Structured Logging (Sprint 1)
- **Sprint:** 1 | **FR:** FR-07 | **Fix:** DA-13
- **User Story:** As an on-call engineer, I want all Spark job logs emitted as valid JSON so that CloudWatch Logs Insights queries work reliably even when log messages contain exception text with embedded double-quotes.
- **Dependencies:** None
- **Acceptance Criteria:**
  - *Given* a log message containing `"error": "Key not found"`, *When* the JsonFormatter formats it, *Then* the output is parseable by `json.loads()`.
  - *Sad path — Given* an exception with a multi-line traceback, *When* logged at ERROR level, *Then* the `exception` field in the JSON is a single escaped string (not raw newlines breaking JSON structure).
- **DoD:**
  - [ ] `json.loads(formatter.format(record))` succeeds for all log levels in unit tests
  - [ ] CloudWatch Logs Insights query `fields msg | filter level = "ERROR"` returns correct results in dev
- **Estimate:** 2 SP

---

#### [STORY-02.10] Emit CloudWatch Custom Metrics (Sprint 2)
- **Sprint:** 2 | **FR:** FR-04
- **User Story:** As an ops engineer, I want `FilesProcessed`, `FilesSkipped`, and `DLQCount` emitted as custom CloudWatch metrics per batch so that alarms and dashboards can track pipeline health without parsing logs.
- **Dependencies:** STORY-01.6 (SNS), EMR IAM role with `cloudwatch:PutMetricData`
- **Acceptance Criteria:**
  - *Given* a batch of 50 files where 45 succeed and 5 go to DLQ, *When* the job completes, *Then* `FilesProcessed = 45`, `DLQCount = 5` appear in CloudWatch namespace `JsonPipeline` within 5 minutes.
  - *Sad path — Given* CloudWatch `put_metric_data` fails, *Then* the error is logged but does NOT cause the Spark job to fail (metrics are observability, not control-plane).
- **DoD:**
  - [ ] Metrics visible in CloudWatch console after a dev run
  - [ ] `DLQCount` alarm transitions to ALARM state when `DLQCount > 0`
- **Estimate:** 3 SP

---

#### [TASK-02.11] Package PySpark Job for EMR Serverless Deployment (Sprint 2)
- **Sprint:** 2 | **FR:** FR-07
- **Task Description:** Upload `flatten_json.py` to the output S3 bucket via Terraform `aws_s3_object` (keyed by MD5 for change detection). Validate that EMR Serverless can resolve the script URI and that `boto3` is available in the EMR runtime.
- **Acceptance Criteria:** `spark-submit s3://bucket/scripts/flatten_json.py --help` succeeds from within an EMR Serverless job run.
- **Estimate:** 3 SP

**EPIC-02 Total: 39 SP (16 SP in Sprint 1, 23 SP in Sprint 2)**

---

### [EPIC-03] Lambda Batch Aggregator & SQS Trigger
- **FR Coverage:** FR-01, FR-06
- **Description:** Implement and deploy the Lambda function that collects SQS messages in batches of 50, URL-decodes S3 keys, writes a manifest to S3, pre-assembles `spark_args`, and starts a Step Functions execution. Configure the SQS → Lambda event source mapping with `batch_size=50`, `batch_window=300s`, and `ReportBatchItemFailures`.
- **Business Capability:** The auto-trigger mechanism that converts individual S3 file arrivals into coordinated Spark batch jobs without human intervention.
- **Success Metrics (KPIs):**
  - Batch triggers within 60 seconds of the 50th file landing
  - Zero SQS messages silently lost due to missing `batchItemFailures` response
  - URL-encoded filenames processed successfully in 100% of test cases

**RACI:**

| Role | Responsible | Accountable | Consulted | Informed |
|---|---|---|---|---|
| Data Engineer | ✅ | ✅ | | |
| Cloud FinOps | | | | ✅ |

---

#### [STORY-03.1] Implement SQS Record Parsing with URL Decoding
- **Sprint:** 2 | **FR:** FR-01 | **Fix:** DA-08
- **User Story:** As a Data Engineer, I want S3 object keys URL-decoded when extracted from SQS messages so that filenames containing spaces, parentheses, or other special characters are correctly resolved.
- **Acceptance Criteria:**
  - *Given* an SQS record where the S3 key is `prefix/my%20file%20%282024%29.json`, *When* `_extract_keys_from_record()` runs, *Then* it returns `prefix/my file (2024).json`.
  - *Given* a direct S3 event body, *When* parsed, *Then* keys are extracted correctly.
  - *Given* an SNS-wrapped S3 event body, *When* parsed, *Then* the nested `Message` is unpacked and keys are extracted.
  - *Sad path — Given* a malformed JSON body, *When* parsing fails, *Then* `json.JSONDecodeError` is caught, the message ID is added to `batchItemFailures`, and other records in the batch continue processing.
- **DoD:**
  - [ ] Unit tests for direct S3 event, SNS-wrapped event, URL-encoded key, malformed body
  - [ ] `unquote_plus` import confirmed in source
- **Estimate:** 3 SP

---

#### [STORY-03.2] Implement `batchItemFailures` Response Contract
- **Sprint:** 2 | **FR:** FR-01 | **Fix:** DA-04
- **User Story:** As a Data Engineer, I want the Lambda handler to return `{"batchItemFailures": [...]}` for any SQS records that fail parsing so that AWS re-queues only the failed messages rather than deleting the entire batch.
- **Acceptance Criteria:**
  - *Given* 50 records where 2 have malformed bodies, *When* the handler completes, *Then* the response is `{"batchItemFailures": [{"itemIdentifier": "msg-id-1"}, {"itemIdentifier": "msg-id-2"}]}` and the 48 valid records are not re-queued.
  - *Given* all 50 records parse successfully, *When* the handler returns, *Then* `batchItemFailures` is an empty list `[]`.
  - *Sad path — Given* `sfn.start_execution` fails after manifest write, *Then* the Lambda raises (SQS re-delivers the full batch after visibility timeout).
- **DoD:**
  - [ ] Unit test for partial failure response
  - [ ] Unit test for all-success (empty batchItemFailures)
  - [ ] `function_response_types = ["ReportBatchItemFailures"]` confirmed on SQS event source mapping
- **Estimate:** 3 SP

---

#### [STORY-03.3] Implement Batch Manifest Write and SFN Trigger
- **Sprint:** 2 | **FR:** FR-01 | **Fix:** DA-12
- **User Story:** As a Data Engineer, I want the Lambda to write a JSON manifest to S3 and start a Step Functions execution with a pre-assembled `spark_args` list so that the state machine does not need to use unsupported ASL intrinsic functions.
- **Acceptance Criteria:**
  - *Given* 50 valid S3 keys, *When* the handler runs, *Then* a manifest is written to `s3://manifest-bucket/batch-manifests/batch-<ts>-<uuid>.json` containing `{"batch_id": ..., "keys": [...], "count": 50}`.
  - *Given* the SFN input, *When* parsed by Step Functions, *Then* `$.spark_args` is a valid JSON array of strings consumable by EMR `EntryPointArguments`.
  - *Sad path — Given* the MANIFEST_BUCKET environment variable is not set, *Then* `RuntimeError` is raised immediately on cold start with a descriptive message.
- **DoD:**
  - [ ] Manifest contents verified in S3 after dev run
  - [ ] `sfn.start_execution` called once per batch
  - [ ] All required env vars documented and set in Terraform Lambda `environment` block
- **Estimate:** 3 SP

---

#### [TASK-03.4] Configure SQS → Lambda Event Source Mapping
- **Sprint:** 2 | **FR:** FR-01, FR-06
- **Task Description:** Configure `aws_lambda_event_source_mapping` with `batch_size=50`, `maximum_batching_window_in_seconds=300`, and `function_response_types=["ReportBatchItemFailures"]`. Validate that the trigger fires at exactly batch_size=50 or at the 5-minute window, whichever comes first.
- **Acceptance Criteria:** Drop 50 JSON files in 30 seconds → Lambda fires within 45 seconds. Drop 30 files and wait 6 minutes → Lambda fires at the 5-minute mark with 30 files.
- **Estimate:** 3 SP

---

#### [TASK-03.5] Package and Deploy Lambda via Terraform
- **Sprint:** 2 | **FR:** FR-07
- **Task Description:** Package `batch_aggregator.py` via `archive_file` data source. Configure `source_code_hash` for automatic redeploy on code change. Set `reserved_concurrent_executions = 1000` and `timeout = 300`.
- **Acceptance Criteria:** Changing one line in `batch_aggregator.py`, running `terraform apply`, and invoking the Lambda confirms the new code version is active.
- **Estimate:** 2 SP

**EPIC-03 Total: 14 SP (all in Sprint 2)**

---

### [EPIC-04] Step Functions Orchestration

- **FR Coverage:** FR-01, FR-06
- **Description:** Deploy and validate the Step Functions Express Workflow that submits EMR Serverless jobs, polls for completion, retries on transient failure (2 retries, 2× backoff), and sends SNS alerts on total failure.
- **Business Capability:** Durable, observable orchestration of EMR jobs with automatic retries — decouples trigger logic from compute execution.
- **Success Metrics (KPIs):** Zero zombie EMR jobs (all executions tracked in SFN); SNS alert delivered within 5 minutes of batch failure after retries exhausted.

**RACI:**

| Role | Responsible | Accountable | Consulted | Informed |
|---|---|---|---|---|
| Data Engineer | ✅ | ✅ | | |
| Cloud Ops | | | ✅ | ✅ |

---

#### [STORY-04.1] Deploy Step Functions Express Workflow with EMR Integration
- **Sprint:** 2 | **FR:** FR-01 | **Fix:** DA-12
- **User Story:** As a Data Engineer, I want the Step Functions state machine to submit an EMR Serverless job using `$.spark_args` (pre-built by Lambda) so that the state machine definition is valid ASL and never fails with `InvalidDefinition` at runtime.
- **Acceptance Criteria:**
  - *Given* a valid SFN execution input with `spark_args` as a JSON array, *When* the `StartEMRServerlessJob` state runs, *Then* the EMR job starts and `EntryPointArguments` receives the correct list.
  - *Sad path — Given* the EMR job fails, *When* Step Functions applies the retry policy (2 retries, 30s interval, 2× backoff), *Then* the job is retried up to 2 times before transitioning to `NotifyFailure`.
  - *NFR —* Express Workflow execution history logged to CloudWatch at `ALL` level for full traceability.
- **DoD:**
  - [ ] State machine definition validates with `aws stepfunctions validate-state-machine-definition`
  - [ ] CloudWatch execution logs confirmed populated after dev run
  - [ ] Retry behaviour confirmed: simulated EMR failure triggers 2 retries before SNS alert
- **Estimate:** 5 SP

---

#### [STORY-04.2] Implement Failure Notification State with SNS
- **Sprint:** 2 | **FR:** FR-04
- **User Story:** As an on-call engineer, I want the Step Functions state machine to send an SNS notification containing the batch ID and error details when all retries are exhausted so that I am alerted without polling CloudWatch manually.
- **Acceptance Criteria:**
  - *Given* all 3 EMR job attempts fail, *When* `NotifyFailure` state runs, *Then* SNS message received contains `batch_id` and serialised error object.
  - *Sad path — Given* SNS `Publish` itself fails in `NotifyFailure`, *Then* Step Functions transitions to `BatchFailed` regardless (no infinite retry on notification).
- **DoD:**
  - [ ] `States.JsonToString($.error)` confirmed serialising error correctly in dev
  - [ ] Email alert received containing batch ID in subject line
- **Estimate:** 3 SP

---

#### [TASK-04.3] Configure Express Workflow CloudWatch Logging
- **Sprint:** 2 | **FR:** FR-07
- **Task Description:** Configure `logging_configuration` with `level = ALL` and `include_execution_data = true` on the state machine. Confirm log group `/aws/states/json-pipeline-<env>` is created with 30-day retention.
- **Acceptance Criteria:** After a dev execution, all state transitions (including input/output data) visible in CloudWatch Logs Insights.
- **Estimate:** 2 SP

**EPIC-04 Total: 10 SP (all in Sprint 2)**

---

### [EPIC-05] Observability, Alerting & Dashboard

- **FR Coverage:** FR-04, NFR-Availability, NFR-Observability
- **Description:** Build the operational visibility layer: CloudWatch alarms (DLQ, SQS age, SFN failures), EMR Serverless log routing, and a CloudWatch dashboard for real-time pipeline health.
- **Business Capability:** Enables the engineering team to detect, diagnose, and resolve pipeline issues before they impact SLA commitments to data consumers.
- **Success Metrics (KPIs):** MTTD (Mean Time to Detect) pipeline failures ≤ 5 minutes; dashboard shows p95 batch completion time, DLQ rate, and daily file throughput.

**RACI:**

| Role | Responsible | Accountable | Consulted | Informed |
|---|---|---|---|---|
| Data Engineer | ✅ | ✅ | | |
| Analytics / BI | | | | ✅ |
| Cloud FinOps | | | ✅ | ✅ |

---

#### [STORY-05.1] Configure CloudWatch Alarms (Sprint 2)
- **Sprint:** 2 | **FR:** FR-04
- **User Story:** As an on-call engineer, I want CloudWatch alarms for DLQ count, SQS backlog age, and SFN failures so that any pipeline degradation triggers an alert before it compounds.
- **Acceptance Criteria:**
  - *Given* `DLQCount > 0` in the `JsonPipeline` namespace, *When* the alarm evaluates, *Then* it transitions to ALARM and SNS alert fires.
  - *Given* SQS `ApproximateAgeOfOldestMessage > 600s` for 2 consecutive periods, *When* evaluated, *Then* ALARM state reached.
  - *Sad path —* Alarm must NOT fire during the 5-minute batch accumulation window (normal condition where message age < 600s).
- **DoD:**
  - [ ] All 3 alarms in Terraform; confirmed in CloudWatch console
  - [ ] Test-fire each alarm in dev by simulating threshold breach
- **Estimate:** 3 SP

---

#### [STORY-05.2] Configure EMR Structured Log Routing to CloudWatch
- **Sprint:** 2 | **FR:** FR-07
- **User Story:** As an on-call engineer, I want EMR Serverless driver and executor logs forwarded to CloudWatch so that I can run Logs Insights queries across all batch executions without downloading S3 log files.
- **Acceptance Criteria:**
  - *Given* a completed EMR job, *When* I query CloudWatch Logs Insights on `/aws/emr-serverless/json-pipeline`, *Then* I can find the batch ID and see the structured JSON log entries from `flatten_json.py`.
  - *Given* a batch that routes files to DLQ, *Then* `fields batch_id, msg | filter level = "WARNING"` returns the DLQ routing entries.
- **DoD:**
  - [ ] `CloudWatchLoggingConfiguration.Enabled = true` confirmed in SFN definition
  - [ ] Sample CloudWatch Logs Insights query documented in runbook
- **Estimate:** 3 SP

---

#### [STORY-05.3] Build CloudWatch Pipeline Health Dashboard (Sprint 3)
- **Sprint:** 3 | **FR:** FR-04
- **User Story:** As an engineering manager, I want a CloudWatch dashboard displaying real-time pipeline throughput, DLQ rate, and SFN execution outcomes so that I can assess pipeline health at a glance without querying metrics manually.
- **Acceptance Criteria:**
  - *Given* the dashboard is open, *When* viewed, *Then* it shows: Files Processed (24h sum), DLQ Count (24h sum), SFN Executions Succeeded/Failed (24h), SQS Oldest Message Age (5m max).
  - *Sad path —* Dashboard must load within 5 seconds even when CloudWatch returns no data (empty graph, not error).
- **DoD:**
  - [ ] Dashboard defined in Terraform (`aws_cloudwatch_dashboard`)
  - [ ] Screenshot of populated dashboard included in runbook
- **Estimate:** 5 SP

---

#### [TASK-05.4] Configure SNS Email Subscription Confirmation
- **Sprint:** 2 | **FR:** FR-04
- **Task Description:** Document and execute the manual step of confirming the SNS email subscription (AWS sends a confirmation link that must be clicked). Add to runbook as a post-deploy step.
- **Acceptance Criteria:** CloudWatch alarm test fire results in email received within 5 minutes.
- **Estimate:** 1 SP

**EPIC-05 Total: 12 SP (7 SP in Sprint 2, 5 SP in Sprint 3)**

---

### [EPIC-06] Testing, Security Hardening & Load Validation

- **FR Coverage:** All FRs, all NFRs
- **Description:** Comprehensive test coverage (unit, integration, load), IAM least-privilege audit, GitHub Actions CI/CD pipeline, and operational runbook.
- **Business Capability:** Validates that all NFR SLAs are met before production go-live, specifically the p95 ≤ 10 min batch completion and zero data loss guarantees.
- **Success Metrics (KPIs):** Unit test coverage > 80% on `flatten_json.py`; p95 batch time verified ≤ 10 min; zero IAM Access Analyzer findings; CI/CD green on first PR merge.

**RACI:**

| Role | Responsible | Accountable | Consulted | Informed |
|---|---|---|---|---|
| Data Engineer | ✅ | ✅ | | |
| Security/Compliance | | | ✅ | ✅ |
| Analytics / BI | | | | ✅ |

---

#### [STORY-06.1] Unit Test Suite — `flatten_json.py` (>80% Coverage)
- **Sprint:** 3 | **FR:** FR-02, FR-04, FR-05
- **User Story:** As a Data Engineer, I want a pytest unit test suite with >80% line coverage on `flatten_json.py` so that regressions are caught before any code reaches EMR Serverless.
- **Acceptance Criteria:**
  - *Given* `pytest pyspark_job/tests/ --cov=flatten_json --cov-report=term`, *When* run, *Then* coverage report shows ≥ 80%.
  - All 11 existing tests pass (including DA-14-fixed JSON serialisation tests).
  - *Sad path —* A test covering `load_keys()` with a non-`s3://` URI must pass (ValueError raised).
  - *NFR —* Full test suite must complete in < 3 minutes on a laptop Spark local session.
- **DoD:**
  - [ ] Coverage ≥ 80% confirmed in CI output
  - [ ] Tests run in GitHub Actions on every PR
  - [ ] No `str(dict)` serialisation in any test (DA-14 verified)
- **Estimate:** 5 SP

---

#### [STORY-06.2] End-to-End Integration Test: 50-File Batch
- **Sprint:** 3 | **FR:** All
- **User Story:** As a Data Engineer, I want an end-to-end integration test that drops 50 sample nested JSON files into the input S3 bucket and validates that flat Parquet output exists in the expected output prefix, so that the full pipeline is verified before production sign-off.
- **Dependencies:** All Epics 01-04 complete
- **Acceptance Criteria:**
  - *Given* 50 sample JSON files uploaded to the input bucket, *When* 300 seconds elapse (batch window), *Then* a Step Functions execution starts, completes successfully, and flat Parquet files exist under `s3://output/flattened/`.
  - *Given* `spark.read.parquet(output_path)` is run, *Then* all expected flat columns exist and row count matches expected exploded total.
  - *Sad path —* Include 2 intentionally malformed JSON files; confirm they appear in `s3://output/dlq/` and do NOT block the 48 valid files.
  - *NFR —* Total time from S3 upload to Parquet write confirmed ≤ 12 minutes (2 min trigger + 10 min Spark budget).
- **DoD:**
  - [ ] Integration test script (`test_e2e.sh` or Python) in repo and documented
  - [ ] DLQ files confirmed in S3 for malformed inputs
  - [ ] Output Parquet schema dump included in test output artefact
- **Estimate:** 8 SP

---

#### [STORY-06.3] Load Test: Validate Throughput Model for 1B Files/Day
- **Sprint:** 3 | **NFR:** Scalability, Throughput
- **User Story:** As a Data Engineer, I want a load test that submits 1,000 concurrent Step Functions executions and validates that EMR Serverless scales without throttle errors, so that the 1B files/day design claim is validated empirically.
- **Acceptance Criteria:**
  - *Given* 1,000 SFN Express executions triggered within 30 seconds, *When* monitored in CloudWatch, *Then* zero `ThrottlingException` from EMR Serverless and zero `ExecutionsFailed` from transient capacity issues.
  - *Given* DynamoDB under load, *When* 10,000 `put_item` calls are sent concurrently, *Then* zero `ProvisionedThroughputExceededException` (auto-scaling at 15,000 WCU baseline).
  - *NFR —* Auto-scaling scale-out must begin within 60 seconds of WCU utilisation crossing 70%.
- **DoD:**
  - [ ] Load test results (CloudWatch screenshot + SFN execution list) archived as test evidence
  - [ ] DynamoDB CloudWatch WCU graph captured showing auto-scaling response
  - [ ] EMR Serverless concurrent job count confirmed in console
- **Estimate:** 8 SP

---

#### [STORY-06.4] IAM Least-Privilege Security Audit
- **Sprint:** 3 | **NFR:** Security | **Threat:** STRIDE — Elevation of Privilege
- **User Story:** As a Security engineer, I want all three IAM roles (EMR job, Lambda, Step Functions) audited with `iam:SimulatePrincipalPolicy` and IAM Access Analyzer so that no role has any permission beyond its stated minimum.
- **Acceptance Criteria:**
  - *Given* the EMR job role, *When* simulated against `s3:PutObject` on a non-output bucket, *Then* result is `implicitDeny`.
  - *Given* IAM Access Analyzer runs, *Then* zero findings across all three roles.
  - *Sad path —* Document what happens if the `kms:Decrypt` permission is removed from the EMR role (expected: S3 writes fail with `KMS.DisabledException`).
- **DoD:**
  - [ ] `simulate-principal-policy` output logged for all 3 roles
  - [ ] IAM Access Analyzer scan result: 0 findings
  - [ ] Security audit summary appended to runbook
- **Estimate:** 5 SP

---

#### [TASK-06.5] GitHub Actions CI/CD Pipeline Setup
- **Sprint:** 3 | **FR:** FR-07
- **Task Description:** Create `.github/workflows/ci.yml` with stages: (1) Python lint (`ruff`), (2) Unit tests with coverage gate > 80%, (3) `terraform fmt -check`, (4) `terraform validate`, (5) `terraform plan` on PR (plan only, no apply). Apply blocked behind manual review gate.
- **Acceptance Criteria:** PR opened against `main` → all 5 CI stages green within 10 minutes. `terraform apply` only executes on merge to `main` after explicit approval.
- **Estimate:** 5 SP

---

#### [TASK-06.6] Operational Runbook
- **Sprint:** 3 | **FR:** FR-07
- **Task Description:** Write `RUNBOOK.md` covering: (1) Deployment steps (`terraform apply`), (2) How to replay DLQ files, (3) How to check DynamoDB for a specific file's processing status, (4) How to query CloudWatch Logs Insights for a batch ID, (5) Escalation contacts and on-call procedure.
- **Acceptance Criteria:** A new engineer with AWS console access can replay a DLQ batch by following the runbook alone, with no additional verbal guidance.
- **Estimate:** 3 SP

**EPIC-06 Total: 34 SP (all in Sprint 3)**

---

## Sprint Assignments Summary

| Sprint | Dates | Capacity (net) | Epics / Stories | SP |
|---|---|---|---|---|
| **Sprint 1** | 2026-03-31 → 2026-04-27 | 64 SP | EPIC-01 (all), EPIC-02 partial (Stories 02.1–02.4, 02.7, 02.9) | 29+17=46 SP features + 16 TD + 2 buffer = 64 SP |
| **Sprint 2** | 2026-04-28 → 2026-05-25 | 64 SP | EPIC-02 remaining (02.5, 02.6, 02.8, 02.10, Task-02.11), EPIC-03, EPIC-04, EPIC-05 partial (05.1, 05.2, Task-05.4) | 22+14+10+7=53 SP features + 11 buffer |
| **Sprint 3** | 2026-05-26 → 2026-06-22 | 64 SP | EPIC-05 remainder (05.3), EPIC-06 (all) | 5+34=39 SP features + 25 buffer |

---

## Phase 4: Risk Register

| # | Risk | Probability | Impact | Owner | Mitigation |
|---|---|---|---|---|---|
| R-01 | EMR Serverless cold start > 60s at peak throughput | Medium | High | Data Engineer | Pre-warm initial capacity (5 drivers, 20 executors); monitor cold-start p95 in Sprint 2 load test |
| R-02 | DynamoDB throttle during first cold-start spike | Medium | Critical | Data Engineer | Provisioned 15,000 WCU baseline + auto-scaling; pre-warm via `batch_write_item` in load test |
| R-03 | Spark schema inference fails on heterogeneous JSON across 50 files | Medium | High | Data Engineer | `mergeSchema = true` option on `spark.read.json`; add integration test fixture with heterogeneous schemas |
| R-04 | Step Functions Express Workflow execution history (90-day limit) causes audit gaps | Low | Medium | Data Engineer | Route all execution data to CloudWatch Logs (configured); set log retention = 365 days |
| R-05 | Single-engineer team — illness or leave blocks the entire delivery | High | Critical | Product Owner | Document all decisions in ADRs and runbook; peer review at code level via async PR review from external contributor |
| R-06 | `badRecordsPath` in Spark does not capture all malformed file types | Medium | Medium | Data Engineer | Supplement with explicit `head_object` empty-file check; add integration test with each malformed scenario |
| R-07 | AWS service limits (Lambda concurrency, SFN Express executions) hit before 1B/day target | Low | High | Data Engineer | Request limit increases proactively via AWS Support before Sprint 3 load test |

---

## Agile Ceremony Cadence (Real Dates)

| Ceremony | Sprint 1 Date | Sprint 2 Date | Sprint 3 Date | Duration | Owner |
|---|---|---|---|---|---|
| Sprint Planning | 2026-03-31 | 2026-04-28 | 2026-05-26 | 2 hrs | Scrum Master (solo) |
| Daily Standup | Daily Mon–Fri | Daily Mon–Fri | Daily Mon–Fri | 15 min | Engineer |
| Backlog Refinement | 2026-04-14 | 2026-05-12 | 2026-06-09 | 1 hr | PO + Tech Lead |
| Sprint Review / Demo | 2026-04-27 | 2026-05-25 | 2026-06-22 | 1 hr | Product Owner |
| Sprint Retrospective | 2026-04-27 | 2026-05-25 | 2026-06-22 | 45 min | Scrum Master |

> **Note for solo teams:** Daily standup should be replaced by a written async update (Slack/Notion) to avoid ceremony overhead with no collaborators. Sprint Review becomes a recorded demo sent to stakeholders.

---

## Definition of Ready (DoR) — No ticket enters a Sprint unless:

- [ ] Acceptance Criteria defined, including at least one sad-path and one NFR criterion
- [ ] All dependencies are unblocked (or flagged as risk)
- [ ] FR-ID traceability confirmed
- [ ] Story points assigned (Fibonacci: 1, 2, 3, 5, 8 — nothing > 8 enters backlog)
- [ ] Security and compliance implications reviewed

---

## Scope Creep Protocol

Any new requirement surfaced mid-sprint must:
1. Be added to the **product backlog** — NOT the current sprint
2. Be sized in the next Backlog Refinement session
3. Be traded for existing scope if the Product Owner declares it urgent

---

> ✅ **This sprint plan is ready for execution. Sprint 1 begins 2026-03-31.**
> Total delivery window: **12 weeks** | **3 sprints** | **145 SP** of estimated work across 6 Epics and 25 tickets.
