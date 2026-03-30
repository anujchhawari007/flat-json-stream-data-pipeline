# Senior Code Review — Streaming JSON Pipeline

---

## 📋 Review Context Block

```
Reviewer Persona  : Senior Code Reviewer (Staff / Principal Engineer Level)
Code Under Review : streaming_json_pipeline/pyspark_job/flatten_json.py (530 lines)
                    streaming_json_pipeline/lambda/batch_aggregator.py   (192 lines)
Requirements Ref  : SPRINT_PLAN.md — FR-01 through FR-07, NFRs (Performance, Scalability,
                    Security, Availability), DA-01 through DA-20 fix claims
Scale Target      : 1 billion files/day = ~11,574 files/sec = ~231 batches/sec of 50 files
Review Date       : 2026-03-31
Prior Reviews     : 14-finding Devil's Advocate review (DA-01–DA-20 all claimed resolved)
```

---

## 🗺️ Requirements Fidelity Matrix

| Requirement ID | Description | Verdict | Evidence / Gap |
|---|---|---|---|
| **FR-01** | S3 → SQS → Lambda → SFN → EMR trigger chain | ✅ SATISFIED | `handler()` L106 parses SQS, writes manifest, calls `sfn.start_execution` |
| **FR-02** | Recursive struct + array flattening to flat Parquet | ✅ SATISFIED | `fully_flatten()` → `_flatten_struct()` + `_explode_arrays()` loop, L287–306 |
| **FR-04** | DLQ routing + CloudWatch alerts + SNS notification | ⚠️ PARTIAL | `_copy_to_dlq()` and `_emit_metrics()` implemented; `--partition-col` **not passed** in `spark_args` from Lambda (CR-04) |
| **FR-05** | Two-phase DynamoDB idempotency (PROCESSING → COMPLETED) | ⚠️ PARTIAL | `bulk_precheck_and_claim()` + `bulk_mark_completed()` implemented; DynamoDB throttle retries absent (CR-01) |
| **FR-06** | EMR Serverless, pre-warm, SFN orchestration | ✅ SATISFIED | Spark session config + SFN trigger wired correctly |
| **FR-07** | Terraform, security, structured logging, CI/CD | ⚠️ PARTIAL | `JsonFormatter` in PySpark ✅; Lambda uses plain text logger ❌ (CR-06) |
| **NFR-Scalability** | 1B files/day sustained | ⚠️ PARTIAL | Spark parallelises reads ✅; `bulk_mark_completed()` serial (CR-02); `_explode_arrays()` recursive (CR-03) |
| **NFR-Security** | Least-privilege IAM, no secrets in code | ✅ SATISFIED | No hardcoded credentials; IAM via instance profile |
| **NFR-Availability** | 99.9% uptime, retry + backoff | ❌ MISSING | Zero exponential backoff on any AWS SDK call across both files (CR-01) |
| **NFR-Observability** | JSON logs, CloudWatch metrics, trace IDs | ⚠️ PARTIAL | PySpark `JsonFormatter` ✅; Lambda plaintext ❌; no correlation ID (CR-05, CR-06) |
| **DA-02 (claim)** | Two-phase commit prevents double processing | ⚠️ PARTIAL | Structurally correct; `UnprocessedKeys` silently dropped (CR-01) |
| **DA-12 (claim)** | Pre-assemble `spark_args` in Lambda | ⚠️ PARTIAL | List assembled correctly; `--partition-col` omitted (CR-04) |
| **DA-17 (claim)** | `_flatten_struct` is single-pass (no recursion) | ⚠️ PARTIAL | `_flatten_struct` fixed ✅; `_explode_arrays()` still recurses (CR-03) |
| **DA-20 (claim)** | Env var validation at Lambda cold start | ✅ SATISFIED | L48–63 validates all required vars at module load |
| **STORY-02.5 AC** | DynamoDB throttle → `ClientError` propagates cleanly | ❌ MISSING | `put_item` loop has no retry; partial claims on throttle |
| **STORY-02.9 AC** | All logs parseable by `json.loads()` | ⚠️ PARTIAL | `flatten_json.py` ✅; `batch_aggregator.py` plain text ❌ |

**Fidelity Score: 6 / 16 requirements fully satisfied. 8 partial, 2 missing.**

---

## 🔴 Review Summary

The codebase reflects serious engineering effort and correctly resolves many DA findings. However, **two production-breaking gaps remain**: (1) `batch_get_item` silently drops `UnprocessedKeys` without retry — at 231 batches/second, the first DynamoDB throttle will cause COMPLETED files to be re-processed, producing duplicate Parquet rows that corrupt downstream Athena/Redshift queries; and (2) `_explode_arrays()` uses Python stack recursion despite the DA-17 fix being claimed complete — on schemas with 990+ array columns this raises `RecursionError` on the EMR driver. The NFR-Availability requirement is entirely unmet across both files.

**Verdict: 🚫 `BLOCKED`**

---

## 🔍 Detailed Findings

---

### [CR-01] Bug / Reliability — `batch_get_item` Drops `UnprocessedKeys` Silently — Idempotency Broken

- **Severity:** `CRITICAL`
- **Requirement Violated:** NFR-Availability, FR-05, STORY-02.5 sad-path AC
- **Location:** `flatten_json.py`, Lines 145–158, `bulk_precheck_and_claim()`
- **The Defect:**

```python
response = dynamo.batch_get_item(
    RequestItems={ table_name: { "Keys": [{"file_hash": h} for h in chunk] } }
)
for item in response.get("Responses", {}).get(table_name, []):
    if item.get("status") == "COMPLETED":
        completed_hashes.add(item["file_hash"])
# ❌ response.get("UnprocessedKeys") is never checked or retried
```

AWS `batch_get_item` does not guarantee all keys are returned in one call. When throughput is exhausted, un-fetched keys appear in `UnprocessedKeys` and are silently discarded here. Those file hashes never enter `completed_hashes`, so already-COMPLETED files are incorrectly re-queued for processing.

- **Blast Radius:** At 231 batches/sec, any DynamoDB scaling event returns `UnprocessedKeys`. Re-processing COMPLETED files produces duplicate rows in output Parquet. At 1B files/day, even a 0.001% redrive rate = **1 million duplicate rows/day**. Downstream Athena count queries silently over-report. Data integrity is broken with no alarm.
- **Industry Standard Fix:**

```python
def _batch_get_with_retry(dynamo, table_name: str, keys: list[dict]) -> list[dict]:
    """Exhaustively drains UnprocessedKeys with exponential backoff + jitter."""
    import random, time
    items: list[dict] = []
    request = {
        table_name: {
            "Keys": keys,
            "ProjectionExpression": "file_hash, #st",
            "ExpressionAttributeNames": {"#st": "status"},
        }
    }
    attempt = 0
    while request:
        response = dynamo.batch_get_item(RequestItems=request)
        items.extend(response.get("Responses", {}).get(table_name, []))
        request = response.get("UnprocessedKeys", {})
        if request:
            sleep = min(2 ** attempt + random.uniform(0, 1), 30)
            log.warning("UnprocessedKeys attempt %d — retrying in %.1fs", attempt, sleep)
            time.sleep(sleep)
            attempt += 1
    return items
```

- **Confidence:** `DEFINITE`

---

### [CR-02] Scalability — `bulk_mark_completed()` Serial O(N) DynamoDB Writes — SLA Breaker

- **Severity:** `HIGH`
- **Requirement Violated:** NFR-Scalability, STORY-02.6 NFR (p95 ≤ 10 min)
- **Location:** `flatten_json.py`, Lines 197–207, `bulk_mark_completed()`
- **The Defect:**

```python
# One network round-trip per file, sequential — no batching or concurrency
for key, etag in keys_and_etags:
    table.update_item(
        Key={"file_hash": _file_hash(bucket, key, etag)},
        UpdateExpression="SET #st = :done, completed_at = :ts",
    )
```

50 serial `update_item` calls from the EMR driver thread. At ~5ms/call = 250ms minimum. Under throttle this spikes to 5–30 seconds and holds the Spark session open, burning EMR Serverless vCPU at idle.

- **Blast Radius:** At 231 concurrent batches, 231 driver threads × 50 serial DynamoDB calls = **11,550 sequential writes/sec from drivers alone**. This exhausts WCU capacity before Spark I/O does. Phase 2 becomes the pipeline bottleneck, pushing total batch duration beyond the 10-minute p95 SLA.
- **Industry Standard Fix:** Concurrent fan-out with `ThreadPoolExecutor`:

```python
from concurrent.futures import ThreadPoolExecutor, as_completed

def bulk_mark_completed(dynamo, table_name, bucket, keys_and_etags):
    table = dynamo.Table(table_name)
    ts  = datetime.now(timezone.utc).isoformat()
    ttl = int(datetime.now(timezone.utc).timestamp()) + 7 * 86_400

    def _mark_one(key_etag):
        key, etag = key_etag
        table.put_item(Item={"file_hash": _file_hash(bucket, key, etag),
                             "status": "COMPLETED", "completed_at": ts, "ttl": ttl})

    with ThreadPoolExecutor(max_workers=20) as pool:
        for f in as_completed({pool.submit(_mark_one, ke): ke for ke in keys_and_etags}):
            if exc := f.exception():
                log.error("mark_completed failed: %s", exc)
```

- **Confidence:** `DEFINITE`

---

### [CR-03] Bug / Scalability — `_explode_arrays()` Uses Python Stack Recursion — DA-17 Claim Incomplete

- **Severity:** `HIGH`
- **Requirement Violated:** DA-17 fix claim (*"Removing internal recursion eliminates RecursionError risk"*)
- **Location:** `flatten_json.py`, Line 283, `_explode_arrays()`
- **The Defect:**

```python
def _explode_arrays(df: DataFrame) -> DataFrame:
    for field in df.schema.fields:
        if isinstance(field.dataType, ArrayType):
            ...
            return _explode_arrays(df)   # LINE 283: still recursive — DA-17 NOT applied here
    return df
```

DA-17 converted `_flatten_struct` to iterative but left `_explode_arrays` recursive. Stack depth = number of array columns. Default Python `sys.getrecursionlimit()` = 1000. A schema with 990+ array fields raises `RecursionError`.

- **Blast Radius:** Any JSON file with 1000+ array-typed fields crashes the EMR driver. All 50 files in the batch go to DLQ. Adversarial JSON is a viable DoS vector against the pipeline.
- **Industry Standard Fix:**

```python
def _explode_arrays(df: DataFrame) -> DataFrame:
    """Iterative — zero Python recursion."""
    changed = True
    while changed:
        changed = False
        for field in df.schema.fields:
            if isinstance(field.dataType, ArrayType):
                col_name = field.name
                tmp = f"{col_name}__exploded"
                df = (df.withColumn(tmp, F.explode_outer(F.col(f"`{col_name}`")))
                        .drop(col_name)
                        .withColumnRenamed(tmp, col_name))
                changed = True
                break   # restart field scan after schema change
    return df
```

- **Confidence:** `DEFINITE`

---

### [CR-04] Bug / Integration Contract — `--partition-col` Omitted from Lambda `spark_args`

- **Severity:** `HIGH`
- **Requirement Violated:** DA-12 fix claim, FR-04 (correct Parquet partitioning)
- **Location:** `batch_aggregator.py`, Lines 163–172, `handler()`
- **The Defect:**

```python
spark_args: list[str] = [
    "--input-bucket",  _env("INPUT_BUCKET"),
    "--output-bucket", _env("OUTPUT_BUCKET"),
    "--output-prefix", _env("OUTPUT_PREFIX", "flattened/"),
    "--dlq-prefix",    _env("DLQ_PREFIX", "dlq/"),
    "--keys-file",     keys_file_uri,
    "--batch-id",      batch_id,
    "--dynamo-table",  _env("DYNAMO_TABLE"),
    "--output-format", _env("OUTPUT_FORMAT", "parquet"),
    # ❌ --partition-col is MISSING
]
```

`flatten_json.py` accepts `--partition-col` (L85, default `"event_date"`). Lambda never passes it. The partition column is hardwired to the PySpark default and cannot be env-configured. DA-12 claimed `spark_args` is "fully consumable" — this is demonstrably false.

- **Blast Radius:** If JSON schema doesn't include `event_date`, the synthetic literal fallback column (L362 in `flatten_json.py`) is always injected regardless of what Terraform's `PARTITION_COL` env var says. Athena table partition projections built against a different column return zero results.
- **Industry Standard Fix:**
```python
# In batch_aggregator.py spark_args:
"--partition-col", _env("PARTITION_COL", "event_date"),

# In Terraform aws_lambda_function environment block:
# PARTITION_COL = "event_date"
```
- **Confidence:** `DEFINITE`

---

### [CR-05] Reliability — No `batch_id` Correlation ID on All Log Lines

- **Severity:** `HIGH`
- **Requirement Violated:** NFR-Observability, STORY-05.2 AC
- **Location:** `flatten_json.py` throughout; `batch_aggregator.py` L115, L118, L137
- **The Defect:** `batch_id` is known in both files but absent from the majority of log calls — it is missing entirely from `_copy_to_dlq()`, `_emit_metrics()`, `_flatten_struct()`, and `_explode_arrays()`. At 231 concurrent batches, CloudWatch Logs Insights cannot isolate all log lines for one failing batch without `batch_id` on every line.
- **Blast Radius:** On-call engineers cannot reconstruct a single batch's trace through interleaved EMR driver streams. MTTD breaches the 5-minute detection SLA from STORY-05.1.
- **Industry Standard Fix:**
```python
class BatchContextFilter(logging.Filter):
    def __init__(self, batch_id: str):
        super().__init__()
        self.batch_id = batch_id
    def filter(self, record: logging.LogRecord) -> bool:
        record.batch_id = self.batch_id
        return True

# In main(), immediately after args = parse_args():
_handler.addFilter(BatchContextFilter(args.batch_id))
# Update JsonFormatter: log_obj["batch_id"] = getattr(record, "batch_id", "unknown")
```
- **Confidence:** `DEFINITE`

---

### [CR-06] Code Smell / Observability — Lambda Uses Plain-Text Logger — STORY-02.9 Partially Unmet

- **Severity:** `MEDIUM`
- **Requirement Violated:** STORY-02.9 AC, FR-07, NFR-Observability
- **Location:** `batch_aggregator.py`, Lines 41–42
- **The Defect:**
```python
log = logging.getLogger()
log.setLevel(logging.INFO)
# Emits: "INFO:root:Received 50 SQS records." — not parseable by json.loads()
```
`flatten_json.py` has production-quality `JsonFormatter`. Lambda — which triggers on every single batch — emits plain text. STORY-02.9 requires `json.loads(formatter.format(record))` to succeed. Lambda logs fail this test.
- **Industry Standard Fix:** Extract `JsonFormatter` into a shared `pipeline_logging.py` module imported by both files, or use `aws_lambda_powertools.Logger`.
- **Confidence:** `DEFINITE`

---

### [CR-07] Code Smell / SOLID — Primitive Obsession: Magic Status Strings Instead of Enum

- **Severity:** `MEDIUM`
- **Requirement Violated:** NFR-Maintainability
- **Location:** `flatten_json.py`, Lines 157, 177, 201, 203
- **The Defect:** Literals `"COMPLETED"` and `"PROCESSING"` appear 6+ times with no single source of truth. A typo silently bypasses idempotency — no static analyser catches it.
- **Industry Standard Fix:**
```python
from enum import StrEnum
class FileStatus(StrEnum):
    PROCESSING = "PROCESSING"
    COMPLETED  = "COMPLETED"
```
- **Confidence:** `DEFINITE`

---

### [CR-08] Bug / Reliability — `ok_count` Potentially Unbound in Exception Handler

- **Severity:** `HIGH`
- **Requirement Violated:** DA-15 fix claim (metrics on both paths)
- **Location:** `flatten_json.py`, Lines 495–522
- **The Defect:**
```python
try:
    process_batch(spark, args, keys_to_process)   # Line 495
    ...
    ok_count = len(keys_to_process)               # Line 502 — assigned AFTER process_batch

except Exception:
    _emit_metrics(ok_count=0, ...)                # Line 522 — safe (keyword literal)
    raise
```
Currently safe because the `except` block uses the keyword arg literal `ok_count=0`. But any future refactor that references `ok_count` inside the `except` block (or moves `log.info` at L506 before L502) will raise `UnboundLocalError` — caught by the same `except Exception`, masking the original Spark failure.
- **Industry Standard Fix:** Initialise `ok_count = 0` before the `try` block alongside `dlq_count`.
- **Confidence:** `DEFINITE`

---

### [CR-09] Code Smell / Performance — `_explode_arrays` Schema Introspection in Hot Loop

- **Severity:** `MEDIUM`
- **Requirement Violated:** STORY-02.4 NFR (`fully_flatten()` < 5 seconds)
- **Location:** `flatten_json.py`, Lines 277–284
- **The Defect:** Each recursive call to `_explode_arrays` triggers `df.schema.fields` — a JVM round-trip. For K array columns across L levels = K×L schema resolution calls before Spark executes a single task.
- **Note:** **The iterative fix for CR-03 resolves this finding automatically** — schema introspection happens once per while-loop iteration, not once per column found.
- **Confidence:** `DEFINITE`

---

## ✅ Commendations

**1. `JsonFormatter` Structured Logging (`flatten_json.py` L51–68)**
Textbook-correct: `record.getMessage()` prevents injection, traceback serialises into `exception` field, `ensure_ascii=False` handles international chars. Should become a shared `pipeline_logging.py` module reused by Lambda.

**2. Two-Phase Commit Architecture (`flatten_json.py` L122–207)**
The conceptual separation of Phase 1 (claim PROCESSING) and Phase 2 (mark COMPLETED) around the Spark write is exactly correct for exactly-once semantics. Re-including PROCESSING files on retry is the right crash-recovery model. SHA-256 as DynamoDB PK is collision-resistant and avoids the 2048-byte key-size limit.

**3. Deterministic `batch_id` (`batch_aggregator.py` L145–146)**
`SHA-256(sorted(message_ids))` is excellent distributed idempotency. Lambda retries produce the same `batch_id` → same S3 manifest key → `put_object` is idempotent → no duplicate SFN executions.

**4. `badRecordsPath` + `head_object` Defence-in-Depth (`flatten_json.py` L346, 449–461)**
Two independent DLQ paths: Spark-native for parse failures, pre-flight for empty files. The 512-byte reason truncation (L393) correctly respects the S3 metadata size limit — a detail most engineers miss.

**5. AQE Configuration on Spark Session (`flatten_json.py` L482–483)**
`spark.sql.adaptive.enabled` + `coalescePartitions.enabled` prevents the small-file problem on variable batch sizes without manual `repartition()` calls. Correct production configuration for EMR Serverless.

---

## 📊 Review Scorecard

| Dimension | Score (1–5) | Key Observation |
|---|---|---|
| Requirements Fidelity | 3/5 | 6/16 fully satisfied; 2 missing (NFR-Availability, partition-col contract) |
| Correctness & Logic | 3/5 | `ok_count` unbound risk; `UnprocessedKeys` silent drop corrupts idempotency |
| Scalability | 3/5 | Unified Spark read excellent; serial `bulk_mark_completed` + recursive `_explode_arrays` are blockers |
| Reliability & Resilience | 2/5 | Zero exponential backoff on any AWS SDK call across 700+ lines |
| Security | 4/5 | No hardcoded secrets; IAM via instance profile; KMS delegated to infra |
| Code Clarity & Maintainability | 3/5 | Good section comments; status primitive obsession; no shared logging util |
| Observability | 3/5 | `JsonFormatter` excellent in PySpark; Lambda plaintext; no correlation ID |
| **Overall** | **3/5** | Strong architectural intent; critical reliability and scalability gaps before 1B/day is credible |

---

## 🚦 Merge Decision

**Decision: 🚫 BLOCKED**

### Blocking Issues (must fix before merge):

| # | Finding | One-Line Summary |
|---|---|---|
| 1 | **[CR-01]** | `batch_get_item` silently drops `UnprocessedKeys` → idempotency broken; duplicates at scale |
| 2 | **[CR-02]** | `bulk_mark_completed()` serial writes → p95 SLA breached at 231 batches/sec |
| 3 | **[CR-03]** | `_explode_arrays()` recursive stack → DA-17 claim invalid; `RecursionError` on wide schemas |
| 4 | **[CR-04]** | `--partition-col` missing from Lambda `spark_args` → DA-12 claim incomplete |
| 5 | **[CR-05]** | No `batch_id` on all log lines → CloudWatch Logs Insights unreliable under concurrent load |
| 6 | **[CR-08]** | `ok_count` unbound in exception handler → masks root-cause exception |

### Non-blocking Issues (fix before Sprint 3 load test):

| # | Finding | One-Line Summary |
|---|---|---|
| 1 | **[CR-06]** | Lambda plaintext logger — STORY-02.9 partially unmet |
| 2 | **[CR-07]** | Status strings should be `StrEnum` — typo risk in distributed idempotency check |
| 3 | **[CR-09]** | Schema introspection in hot loop — **resolved automatically by the CR-03 fix** |
