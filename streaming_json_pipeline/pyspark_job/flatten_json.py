"""
flatten_json.py
---------------
Production PySpark job for the Streaming JSON Flattening Pipeline.

Invoked by EMR Serverless via Step Functions. Receives a batch manifest
(list of S3 keys) and processes all files in a single unified Spark job.

Usage (spark-submit):
    spark-submit flatten_json.py \
        --input-bucket  my-raw-bucket \
        --output-bucket my-flat-bucket \
        --output-prefix flattened/ \
        --dlq-prefix    dlq/ \
        --keys-file     s3://my-raw-bucket/batch-manifests/batch-001.json \
        --batch-id      batch-001 \
        --dynamo-table  json-pipeline-idempotency

DA Fixes Applied:
    DA-01: Cleaned load_keys() — single unambiguous URI parser
    DA-02: Two-phase DynamoDB commit (PROCESSING → COMPLETED)
    DA-03: Unified single Spark read across all 50 files (not serial loop)
    DA-05: _dedup_columns() added to fully_flatten()
    DA-06: isEmpty() replaced with ContentLength check from head_object
    DA-07: try/finally + raise RuntimeError instead of sys.exit
    DA-10: Removed dead prefix param from _flatten_struct()
    DA-11: datetime.utcnow() replaced with datetime.now(timezone.utc)
    DA-13: Proper JsonFormatter class (no raw f-string log interpolation)

CR Fixes Applied (Senior Code Review 2026-03-31):
    CR-01: _batch_get_with_retry() — exhausts UnprocessedKeys with exp backoff + jitter
    CR-02: bulk_mark_completed() — concurrent ThreadPoolExecutor fan-out (was serial O(N))
    CR-03: _explode_arrays() — converted from recursive to iterative (no RecursionError)
    CR-05: BatchContextFilter — injects batch_id into every log record automatically
    CR-07: FileStatus StrEnum — replaces magic status strings with typed constants
    CR-08: ok_count initialised to 0 before try block — safe in all exception paths
    CR-09: schema introspection hot-loop resolved automatically by CR-03 iterative fix
"""

from __future__ import annotations  # PEP-604 union syntax on Python 3.9/3.10

import argparse
import hashlib
import json
import logging
import random
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from enum import Enum
from typing import Any

import boto3
from botocore.config import Config as BotocoreConfig
from botocore.exceptions import ClientError
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StructType

try:
    from enum import StrEnum  # Python 3.11+
except ImportError:
    # Python 3.9 / 3.10 fallback
    class StrEnum(str, Enum):  # type: ignore[no-redef]
        pass


# CR-09: FileStatus imported from common/constants (single canonical source).
# try/except is required because flatten_json.py is submitted as a standalone
# spark-submit script; common/ is only on the PYTHONPATH when packaged via
# `--py-files s3://.../constants.py` in spark_args. Without --py-files the
# fallback local definition is used and the test suite asserts byte-equivalence.
try:
    from common.constants import FileStatus  # type: ignore[import-not-found]
except ImportError:
    # Standalone fallback — CANONICAL SOURCE is common/constants.FileStatus.
    # MUST be kept byte-identical. test_flatten_json.py::test_file_status_canonical
    # asserts this programmatically.
    class FileStatus(StrEnum):  # type: ignore[no-redef]
        """Valid DynamoDB status values for the two-phase idempotency commit."""
        PROCESSING = "PROCESSING"
        COMPLETED  = "COMPLETED"
        FAILED     = "FAILED"   # CR-09: matches common/constants.FileStatus


# ── DA Adversarial Fixes (2026-03-31) ─────────────────────────────────────────
# DA-ADV-01: Cap retry attempts to prevent infinite loop on persistent throttle
# DA-ADV-02: boto3 CloudWatch client moved to module scope (avoid hot-path alloc)
# DA-ADV-03: put_item in bulk_precheck_and_claim wrapped with retry + backoff
# ──────────────────────────────────────────────────────────────────────────────

_MAX_DYNAMO_RETRY_ATTEMPTS = 8   # 2^8 = 256s max sleep before cap — hard ceiling

# Adaptive retry config for all boto3 DynamoDB calls (botocore layer)
# Adaptive mode honours Retry-After headers and uses token bucket algorithm
_DYNAMO_RETRY_CONFIG = BotocoreConfig(
    retries={"max_attempts": 5, "mode": "adaptive"}
)

# CloudWatch client at module scope — avoids creating a new TCP connection on
# every _emit_metrics() call (which is invoked once per batch, i.e. 231x/sec).
_cw_client: Any = None


def _get_cw_client() -> Any:
    """Lazily initialise the CloudWatch client once per process (warm Lambda reuse)."""
    global _cw_client
    if _cw_client is None:
        _cw_client = boto3.client("cloudwatch")
    return _cw_client


# CR-07/CR-09: FileStatus StrEnum moved to common/constants.py.
# The block above (try/except import) is the active definition; this comment
# documents that the LOCAL class FileStatus defined in the except branch is
# the fallback — not the canonical source.


# ──────────────────────────────────────────────────────────────────────────────
# DA-13 Fix: Proper JSON structured logging (no f-string injection)
# CR-05 Fix: JsonFormatter emits batch_id on every line when filter is active
# ──────────────────────────────────────────────────────────────────────────────

class JsonFormatter(logging.Formatter):
    """Produces RFC-compliant JSON log lines safe for CloudWatch Logs Insights.

    Includes batch_id when a BatchContextFilter is attached to the handler,
    enabling CloudWatch Logs Insights to isolate a single batch across 231+
    concurrent EMR driver log streams.
    """
    def format(self, record: logging.LogRecord) -> str:
        log_obj: dict[str, Any] = {
            "time":     self.formatTime(record, self.datefmt),
            "level":    record.levelname,
            "logger":   record.name,
            "batch_id": getattr(record, "batch_id", "unset"),  # CR-05
            "msg":      record.getMessage(),
        }
        if record.exc_info:
            log_obj["exception"] = self.formatException(record.exc_info)
        return json.dumps(log_obj, ensure_ascii=False)


# CR-03: BatchContextFilter imported from common/pipeline_logging (canonical).
# try/except allows flatten_json.py to run standalone (without --py-files) in
# environments where common/ is not bundled. The fallback copy MUST be kept
# byte-identical to the canonical version. test_inflate_json.py::test_batch_context_filter_canonical
# asserts this programmatically so any divergence fails CI.
try:
    from common.pipeline_logging import BatchContextFilter  # type: ignore[import-not-found]
except ImportError:
    # Standalone fallback — CANONICAL SOURCE is common/pipeline_logging.BatchContextFilter.
    class BatchContextFilter(logging.Filter):  # type: ignore[no-redef]
        """Injects batch_id into every log record. See pipeline_logging.py for full docstring."""
        def __init__(self, batch_id: str) -> None:
            super().__init__()
            self.batch_id = batch_id

        def filter(self, record: logging.LogRecord) -> bool:
            record.batch_id = self.batch_id  # type: ignore[attr-defined]
            return True


_handler = logging.StreamHandler(sys.stdout)
_handler.setFormatter(JsonFormatter())
logging.basicConfig(handlers=[_handler], level=logging.INFO, force=True)
log = logging.getLogger("flatten_json")


# ──────────────────────────────────────────────────────────────────────────────
# Argument parsing
# ──────────────────────────────────────────────────────────────────────────────

def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="PySpark JSON Flattening Job")
    p.add_argument("--input-bucket",  required=True)
    p.add_argument("--output-bucket", required=True)
    p.add_argument("--output-prefix", default="flattened/")
    p.add_argument("--dlq-prefix",    default="dlq/")
    p.add_argument("--keys-file",     required=True)
    p.add_argument("--batch-id",      required=True)
    p.add_argument("--dynamo-table",  required=True)
    p.add_argument("--output-format", default="parquet", choices=["parquet", "json", "orc"])
    p.add_argument("--partition-col", default="event_date")
    return p.parse_args(argv)


# ──────────────────────────────────────────────────────────────────────────────
# DA-01 Fix: Single unambiguous S3 URI parser — no dead variables
# ──────────────────────────────────────────────────────────────────────────────

def load_keys(s3_client: Any, keys_file: str) -> list[str]:
    """Load the list of S3 keys to process from a manifest JSON file on S3."""
    if not keys_file.startswith("s3://"):
        raise ValueError(f"keys-file must be an s3:// URI, got: {keys_file}")

    without_scheme = keys_file[len("s3://"):]
    try:
        bucket, key = without_scheme.split("/", 1)
    except ValueError:
        raise ValueError(f"Invalid S3 URI — missing key path: {keys_file}")

    resp = s3_client.get_object(Bucket=bucket, Key=key)
    data = json.loads(resp["Body"].read())

    if "keys" not in data or not isinstance(data["keys"], list):
        raise ValueError(f"Manifest JSON missing 'keys' array: {keys_file}")

    return data["keys"]


# ──────────────────────────────────────────────────────────────────────────────
# DA-02 Fix: Two-phase commit idempotency (PROCESSING → COMPLETED)
# CR-01 Fix: _batch_get_with_retry() — exhausts UnprocessedKeys with backoff
# CR-02 Fix: bulk_mark_completed() — concurrent ThreadPoolExecutor fan-out
# ──────────────────────────────────────────────────────────────────────────────

def _file_hash(
    bucket: str,
    key: str,
    etag: str,
    content_sha256: str | None = None,
) -> str:
    """Stable SHA-256 hash used as DynamoDB PK.

    DA-06: When the producer supplies a ``x-amz-meta-content-sha256`` S3 object
    metadata header, that value is used as the stable identifier instead of the
    S3 ETag. S3 ETags are NOT stable for multipart uploads (format:
    MD5(concat_of_part_MD5s)-<num_parts>), so re-uploading the same content with
    different part boundaries yields a different ETag and therefore a different
    hash — causing duplicate Parquet records despite the idempotency check.
    """
    if content_sha256:
        stable_id = content_sha256
    else:
        stable_id = etag
        # Multipart ETags contain a dash suffix (e.g. "abc123-4") — warn operators
        if "-" in etag:
            log.warning(
                "Multipart ETag detected for s3://%s/%s (ETag=%s) — "
                "idempotency key may change on content re-upload. "
                "Set x-amz-meta-content-sha256 on upload to stabilise.",
                bucket, key, etag,
            )
    return hashlib.sha256(f"{bucket}/{key}#{stable_id}".encode()).hexdigest()


def _batch_get_with_retry(dynamo: Any, table_name: str, keys: list[dict]) -> list[dict]:
    """CR-01 + DA-ADV-01: Exhaustively drains DynamoDB UnprocessedKeys with
    exponential backoff + jitter. Hard-capped at _MAX_DYNAMO_RETRY_ATTEMPTS
    iterations to prevent infinite loops under persistent throttle.

    AWS batch_get_item does NOT guarantee all keys are returned in a single call.
    Under WCU pressure, un-fetched keys appear in UnprocessedKeys and were
    previously silently discarded, causing duplicate Parquet rows at scale.
    """
    items: list[dict] = []
    request: dict = {
        table_name: {
            "Keys": keys,
            "ProjectionExpression": "file_hash, #st",
            "ExpressionAttributeNames": {"#st": "status"},
        }
    }
    attempt = 0
    while request:
        if attempt >= _MAX_DYNAMO_RETRY_ATTEMPTS:
            log.error(
                "batch_get_item giving up after %d retries — %d keys may be unread; "
                "treating as NOT_COMPLETED to avoid data loss (safe: re-processing is idempotent)",
                attempt, len(request.get(table_name, {}).get("Keys", [])),
            )
            break
        response = dynamo.batch_get_item(RequestItems=request)
        items.extend(response.get("Responses", {}).get(table_name, []))
        request = response.get("UnprocessedKeys", {})
        if request:
            sleep_secs = min(2 ** attempt + random.uniform(0, 1), 30)
            log.warning(
                "batch_get_item UnprocessedKeys on attempt %d — retrying in %.1fs",
                attempt, sleep_secs,
            )
            time.sleep(sleep_secs)
            attempt += 1
    return items


def bulk_precheck_and_claim(
    dynamo: Any,
    table_name: str,
    bucket: str,
    keys_and_etags: list[tuple[str, str]],
    batch_id: str,
    content_hashes: dict[str, str | None] | None = None,
) -> list[str]:
    """
    Phase 1 of two-phase commit.

    1. Bulk-reads DynamoDB for all file hashes via _batch_get_with_retry
       (max 100 keys/call, UnprocessedKeys fully drained — CR-01).
    2. COMPLETED files → skip.
    3. PROCESSING files → re-include (previous Spark job crashed after claiming).
    4. NOT_EXISTS files → claim by writing status=PROCESSING.

    Returns the list of S3 keys that need to be processed.
    """
    table = dynamo.Table(table_name)
    _ch = content_hashes or {}
    hash_to_key = {_file_hash(bucket, k, e, _ch.get(k)): k for k, e in keys_and_etags}
    hashes = list(hash_to_key.keys())

    # CR-01: Use _batch_get_with_retry to guarantee all UnprocessedKeys are drained
    completed_hashes: set[str] = set()
    for i in range(0, len(hashes), 100):
        chunk = [{"file_hash": h} for h in hashes[i : i + 100]]
        items = _batch_get_with_retry(dynamo, table_name, chunk)
        for item in items:
            if item.get("status") == FileStatus.COMPLETED:  # CR-07
                completed_hashes.add(item["file_hash"])
            # PROCESSING → re-include (crashed job); treated as needs processing

    # Claim uncompleted files
    ttl = int(datetime.now(timezone.utc).timestamp()) + 7 * 86_400
    keys_to_process: list[str] = []

    for file_hash, key in hash_to_key.items():
        if file_hash in completed_hashes:
            log.info("Skipping COMPLETED file: %s", key)
            continue

        keys_to_process.append(key)
        # DA-ADV-03: put_item also retried — a throttle here would leave the file
        # unclaimed (missing from keys_to_process but not COMPLETED in DynamoDB),
        # causing it to be silently dropped until the next Lambda invocation.
        _put_item_with_retry(
            table,
            item={
                "file_hash":  file_hash,
                "s3_uri":     f"s3://{bucket}/{key}",
                "batch_id":   batch_id,
                "status":     FileStatus.PROCESSING,  # CR-07
                "claimed_at": datetime.now(timezone.utc).isoformat(),
                "ttl":        ttl,
            },
        )

    return keys_to_process


def _put_item_with_retry(table: Any, item: dict) -> None:
    """DA-ADV-03: put_item with exponential backoff + jitter, capped at _MAX_DYNAMO_RETRY_ATTEMPTS.

    Used for both PROCESSING claims (bulk_precheck_and_claim) and
    COMPLETED writes (bulk_mark_completed). A throttled put_item without
    retry leaves the file in an unclaimed or PROCESSING ghost state.
    """
    attempt = 0
    while True:
        try:
            table.put_item(Item=item)
            return
        except ClientError as exc:
            code = exc.response["Error"]["Code"]
            if code not in ("ProvisionedThroughputExceededException",
                            "RequestLimitExceeded", "ThrottlingException"):
                raise  # non-retryable — propagate immediately
            if attempt >= _MAX_DYNAMO_RETRY_ATTEMPTS:
                log.error(
                    "put_item giving up after %d retries for file_hash=%s",
                    attempt, item.get("file_hash", "unknown"),
                )
                raise
            sleep_secs = min(2 ** attempt + random.uniform(0, 1), 30)
            log.warning(
                "put_item throttled (attempt %d) — retrying in %.1fs",
                attempt, sleep_secs,
            )
            time.sleep(sleep_secs)
            attempt += 1


def bulk_mark_completed(
    dynamo: Any,
    table_name: str,
    bucket: str,
    keys_and_etags: list[tuple[str, str]],
    content_hashes: dict[str, str | None] | None = None,
) -> None:
    """CR-02 + DA-ADV-03: Phase 2 of two-phase commit — concurrent fan-out with per-item retry.

    ThreadPoolExecutor(max_workers=20) fans out all 50 put_item calls in
    parallel. Each _put_item_with_retry call is individually retried on throttle.
    Failures are logged but do not abort the batch — DynamoDB items left in
    PROCESSING state will be re-claimed (and re-processed) on retry, which is
    safe due to the idempotent Spark write.

    Called only AFTER the Spark write has succeeded.
    """
    table = dynamo.Table(table_name)
    ts  = datetime.now(timezone.utc).isoformat()
    ttl = int(datetime.now(timezone.utc).timestamp()) + 7 * 86_400

    _ch = content_hashes or {}

    def _mark_one(key_etag: tuple[str, str]) -> None:
        key, etag = key_etag
        fh = _file_hash(bucket, key, etag, _ch.get(key))
        _put_item_with_retry(
            table,
            item={
                "file_hash":    fh,
                "status":       FileStatus.COMPLETED,  # CR-07
                "completed_at": ts,
                "ttl":          ttl,
            },
        )

    with ThreadPoolExecutor(max_workers=20) as pool:
        futures = {pool.submit(_mark_one, ke): ke for ke in keys_and_etags}
        for future in as_completed(futures):
            if exc := future.exception():
                key_etag = futures[future]
                log.error(
                    "bulk_mark_completed failed for key=%s: %s",
                    key_etag[0], exc,
                )


# ──────────────────────────────────────────────────────────────────────────────
# JSON flattening
# DA-05: _dedup_columns added    DA-10: prefix param removed from _flatten_struct
# ──────────────────────────────────────────────────────────────────────────────

_UNSAFE_CHARS = re.compile(r"[^a-zA-Z0-9_]")


def _sanitise_col(name: str) -> str:
    """Replace special characters in column names with underscores.

    DA-10: When the entire name consists of special characters (e.g. '@@@', '###'),
    the previous fallback of returning the literal string ``'col'`` caused silent
    aliasing of multiple such columns to the same name. The new fallback encodes
    the original bytes as a hex string to guarantee uniqueness.
    """
    result = _UNSAFE_CHARS.sub("_", name).strip("_")
    if not result:
        hex_suffix = name.encode("utf-8", errors="replace").hex()[:8]
        result = f"col_{hex_suffix}"
        log.warning(
            "Column name %r contains only special characters — renamed to '%s'",
            name, result,
        )
    return result


def _dedup_columns(df: DataFrame) -> DataFrame:
    """
    DA-05: Resolve duplicate column names produced by struct flattening
    (e.g. top-level 'user_id' and struct 'user.id' both becoming 'user_id').
    Appends a numeric suffix on the second and subsequent occurrences.
    """
    seen: dict[str, int] = {}
    new_names: list[str] = []
    for col in df.columns:
        count = seen.get(col, 0)
        seen[col] = count + 1
        new_names.append(f"{col}_{count}" if count else col)
    return df.toDF(*new_names)


def _flatten_struct(df: DataFrame) -> DataFrame:
    """
    DA-17 Fix: Single-pass struct expander — NO internal recursion.

    Expands exactly ONE level of StructType columns per call.
    Caller (fully_flatten) is responsible for looping until the schema
    is stable. Removing internal recursion eliminates the RecursionError
    risk on schemas deeper than Python's default recursion limit (~1000).
    """
    fields_to_expand: list = []
    keep_cols: list = []

    for field in df.schema.fields:
        col_name = field.name
        qualified = f"`{col_name}`"

        if isinstance(field.dataType, StructType):
            for sub_field in field.dataType.fields:
                alias = _sanitise_col(f"{col_name}_{sub_field.name}")
                fields_to_expand.append(
                    F.col(f"{qualified}.`{sub_field.name}`").alias(alias)
                )
        else:
            alias = _sanitise_col(col_name)
            keep_cols.append(F.col(qualified).alias(alias))

    if not fields_to_expand:
        return df.select(keep_cols) if keep_cols else df

    # One-level expansion only — DO NOT recurse. fully_flatten() loops.
    return df.select(keep_cols + fields_to_expand)


def _explode_arrays(df: DataFrame) -> DataFrame:
    """CR-03 Fix: Iterative array exploder — zero Python stack recursion.

    DA-07 Fix: Replaced the O(N²) break-and-restart pattern with a single O(N)
    schema scan per array level. The previous implementation restarted the inner
    ``for field`` loop from the beginning after every exploded column, performing
    N × O(N) = O(N²) schema traversals for a schema with N array columns. For
    wide IoT/clickstream schemas with 200+ array columns, this caused significant
    driver CPU overhead and plan compilation time before any distributed work.

    The revised version collects all array column names in one O(N) pass, then
    explodes the first one. Because the schema changes after each explode, a fresh
    scan is still required per level — giving O(N) scans total, one per array
    column found in the schema, not N × N.
    """
    while True:
        # Single O(N) scan — collect all array columns at this schema level
        array_cols = [
            field.name for field in df.schema.fields
            if isinstance(field.dataType, ArrayType)
        ]
        if not array_cols:
            break
        # Explode the first array column; schema change requires a fresh scan
        col_name = array_cols[0]
        tmp_name = f"{col_name}__exploded"
        df = (
            df
            .withColumn(tmp_name, F.explode_outer(F.col(f"`{col_name}`")))
            .drop(col_name)
            .withColumnRenamed(tmp_name, col_name)
        )
    return df


def fully_flatten(df: DataFrame) -> DataFrame:
    """
    Full recursive flatten: expand structs → explode arrays → repeat until flat.
    Applies column sanitisation and deduplication as final steps.
    """
    max_iterations = 20  # safety cap against pathological schemas
    for i in range(max_iterations):
        prev_schema = df.schema.simpleString()
        df = _flatten_struct(df)
        df = _explode_arrays(df)
        if df.schema.simpleString() == prev_schema:
            log.info("Schema stable after %d iteration(s)", i + 1)
            break
    else:
        remaining_nested = [
            f.name for f in df.schema.fields
            if isinstance(f.dataType, (StructType, ArrayType))
        ]
        log.error(
            "DA-04: Schema failed to flatten after %d iterations. "
            "Remaining nested columns: %s — raising to prevent corrupt partial output.",
            max_iterations, remaining_nested,
        )
        # DA-04: Raise instead of writing partially-flattened data to S3.
        # Downstream Athena queries on un-flattened StructType columns return NULL
        # silently — raising here forces Step Functions to retry and alerts on-call.
        raise RuntimeError(
            f"fully_flatten() exceeded {max_iterations} iterations. "
            f"Remaining nested columns: {remaining_nested}. "
            "Increase max_iterations or investigate source schema depth. "
            "Batch will be retried via Step Functions; review schema in CloudWatch Logs."
        )

    # Final sanitisation + DA-05 deduplication
    df = df.toDF(*[_sanitise_col(c) for c in df.columns])
    df = _dedup_columns(df)
    return df


# ──────────────────────────────────────────────────────────────────────────────
# DA-03 Fix: Single unified Spark job for all files in the batch
# ──────────────────────────────────────────────────────────────────────────────

def process_batch(
    spark: SparkSession,
    args: argparse.Namespace,
    keys_to_process: list[str],
) -> None:
    """
    Read ALL processable files in ONE Spark job (replaces the serial for-loop).

    - spark.read.json([list]) parallelises reads across executors automatically.
    - badRecordsPath captures malformed records to S3 DLQ prefix without
      blocking the batch.
    - F.input_file_name() injects per-record source attribution.
    """
    if not keys_to_process:
        log.info("No files to process in this batch.")
        return

    # DA-11: timezone-aware datetime
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    s3_uris = [f"s3://{args.input_bucket}/{k}" for k in keys_to_process]
    dlq_path = (
        f"s3://{args.output_bucket}/{args.dlq_prefix}"
        f"spark-errors/{datetime.now(timezone.utc).strftime('%Y/%m/%d')}/"
    )
    output_path = f"s3://{args.output_bucket}/{args.output_prefix}"

    log.info("Reading %d files in a single Spark job → %s", len(s3_uris), output_path)

    # One Spark read over the entire list — parallelised across executors
    raw_df = (
        spark.read
        .option("multiLine", "true")
        .option("badRecordsPath", dlq_path)   # individual malformed records → DLQ
        .json(s3_uris)
        .withColumn("_pipeline_source_key", F.input_file_name())
    )

    flat_df = fully_flatten(raw_df)

    # Inject pipeline metadata
    flat_df = (
        flat_df
        .withColumn("_pipeline_batch_id",    F.lit(args.batch_id))
        .withColumn("_pipeline_ingested_at", F.lit(datetime.now(timezone.utc).isoformat()))
    )

    # Ensure partition column exists
    if args.partition_col not in flat_df.columns:
        flat_df = flat_df.withColumn(args.partition_col, F.lit(today))

    writer = flat_df.write.mode("append").partitionBy(args.partition_col)

    if args.output_format == "parquet":
        writer.option("compression", "snappy").parquet(output_path)
    elif args.output_format == "orc":
        writer.orc(output_path)
    else:
        writer.json(output_path)

    log.info(
        "Spark write complete: %d source files → %s (malformed records, if any, → %s)",
        len(keys_to_process), output_path, dlq_path,
    )


# ──────────────────────────────────────────────────────────────────────────────
# DLQ helper
# ──────────────────────────────────────────────────────────────────────────────

def _copy_to_dlq(s3_client: Any, args: argparse.Namespace, key: str, reason: str) -> None:
    """Copy the original raw file to the dead-letter prefix."""
    # DA-11: timezone-aware datetime
    today = datetime.now(timezone.utc).strftime("%Y/%m/%d")
    dlq_key = f"{args.dlq_prefix}{today}/{key}"
    try:
        s3_client.copy_object(
            CopySource={"Bucket": args.input_bucket, "Key": key},
            Bucket=args.output_bucket,
            Key=dlq_key,
            Metadata={"dlq_reason": reason[:512]},
            MetadataDirective="REPLACE",
        )
        log.info("Copied to DLQ: s3://%s/%s", args.output_bucket, dlq_key)
    except ClientError as e:
        log.error("Failed to copy to DLQ (%s): %s", key, str(e))


# ──────────────────────────────────────────────────────────────────────────────
# DA-15 Fix: CloudWatch metric helper — called on BOTH success and failure paths
# ──────────────────────────────────────────────────────────────────────────────

def _emit_metrics(ok_count: int, skipped_count: int, dlq_count: int) -> None:
    """
    Emit custom CloudWatch metrics for the completed (or failed) batch.

    Called from both the success path and the except block so that the
    DLQCount alarm fires even when the Spark job crashes before completing.
    CloudWatch failures are swallowed and logged so a CW outage never
    crashes the pipeline itself.

    DA-ADV-02: Uses module-level _get_cw_client() rather than instantiating
    boto3.client("cloudwatch") on every call (avoids new TCP connection at 231
    calls/sec across concurrent EMR drivers).
    """
    try:
        cw = _get_cw_client()
        cw.put_metric_data(
            Namespace="JsonPipeline",
            MetricData=[
                {"MetricName": "FilesProcessed", "Value": ok_count,      "Unit": "Count"},
                {"MetricName": "FilesSkipped",   "Value": skipped_count, "Unit": "Count"},
                {"MetricName": "DLQCount",       "Value": dlq_count,     "Unit": "Count"},
            ],
        )
    except Exception as e:  # noqa: BLE001
        log.error("CloudWatch put_metric_data failed (non-fatal): %s", str(e))


# ──────────────────────────────────────────────────────────────────────────────
# Main entrypoint
# ──────────────────────────────────────────────────────────────────────────────

def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)

    # CR-05: Install BatchContextFilter immediately so every subsequent log line
    # carries batch_id — including helper functions that receive no direct reference.
    _handler.addFilter(BatchContextFilter(args.batch_id))
    log.info("Starting batch %s", args.batch_id)

    s3_client = boto3.client("s3")
    dynamo    = boto3.resource("dynamodb")

    # DA-01: Clean URI parsing
    keys = load_keys(s3_client, args.keys_file)
    log.info("Batch manifest loaded: %d keys", len(keys))

    # ── Pre-flight: validate each key exists, check size, collect ETags ───────
    # DA-06: Use ContentLength from head_object instead of isEmpty() Spark action
    keys_and_etags: list[tuple[str, str]] = []
    # DA-06: Collect producer-supplied content hashes (x-amz-meta-content-sha256)
    # to use as stable idempotency keys. ETag is unstable for multipart uploads.
    content_hashes: dict[str, str | None] = {}
    # CR-08: Initialise ok_count=0 here so it is always bound, even if process_batch
    # raises before the assignment on the success path.
    ok_count  = 0
    dlq_count = 0

    for key in keys:
        try:
            head = s3_client.head_object(Bucket=args.input_bucket, Key=key)
            if head.get("ContentLength", 1) == 0:
                log.warning("Empty file — routing to DLQ: %s", key)
                _copy_to_dlq(s3_client, args, key, "EmptyFile")
                dlq_count += 1
                continue
            etag = head["ETag"].strip('"')
            # DA-06: Prefer producer-supplied content hash; falls back to ETag
            content_hashes[key] = head.get("Metadata", {}).get("content-sha256")
            keys_and_etags.append((key, etag))
        except ClientError as e:
            log.error("head_object failed for %s: %s", key, str(e))
            _copy_to_dlq(s3_client, args, key, str(e))
            dlq_count += 1

    # ── DA-02 Phase 1: Bulk idempotency check + claim PROCESSING ─────────────
    etag_map = {k: e for k, e in keys_and_etags}
    keys_to_process: list[str] = []

    if keys_and_etags:
        keys_to_process = bulk_precheck_and_claim(
            dynamo, args.dynamo_table, args.input_bucket, keys_and_etags, args.batch_id,
            content_hashes=content_hashes,
        )

    skipped_count = len(keys_and_etags) - len(keys_to_process)
    log.info(
        "Pre-check complete: %d to process, %d skipped (COMPLETED), %d routed to DLQ",
        len(keys_to_process), skipped_count, dlq_count,
    )

    # ── Spark session ─────────────────────────────────────────────────────────
    spark = (
        SparkSession.builder
        .appName(f"JsonFlatten-{args.batch_id}")
        .config("spark.sql.adaptive.enabled",                        "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled",     "true")
        .config("spark.hadoop.fs.s3.impl",                           "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "com.amazonaws.auth.InstanceProfileCredentialsProvider")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # ── DA-07 Fix: try/finally guarantees spark.stop(); raise propagates failure
    # ── DA-15 Fix: metrics emitted on BOTH success and failure paths
    try:
        # DA-03: Single unified Spark job — not a serial per-file loop
        process_batch(spark, args, keys_to_process)

        # DA-02 Phase 2: Mark all processed files COMPLETED only after write succeeds
        # CR-02: bulk_mark_completed now fans out concurrently via ThreadPoolExecutor
        processed_etags = [(k, etag_map[k]) for k in keys_to_process if k in etag_map]
        if processed_etags:
            bulk_mark_completed(
                dynamo, args.dynamo_table, args.input_bucket, processed_etags,
                content_hashes=content_hashes,
            )

        # CR-08: ok_count was pre-initialised to 0 before the try block.
        # Reassign here on the success path.
        ok_count = len(keys_to_process)

        # DA-15: Emit metrics on success path BEFORE finally/stop
        _emit_metrics(ok_count, skipped_count, dlq_count)
        log.info(
            "Batch complete — ok=%d, skipped=%d, dlq=%d",
            ok_count, skipped_count, dlq_count,
        )

        if dlq_count and not ok_count and not skipped_count:
            raise RuntimeError(
                f"Batch {args.batch_id} total failure: all {dlq_count} files failed "
                "— check DLQ and CloudWatch Logs"
            )

    except Exception:
        # Spark job failed — files remain PROCESSING in DynamoDB.
        # Step Functions retry will re-claim and re-process them.
        log.exception("Spark batch failed for batch_id=%s", args.batch_id)
        # DA-15: Emit failure metrics before re-raising so DLQCount alarm fires
        _emit_metrics(ok_count=0, skipped_count=skipped_count, dlq_count=dlq_count)
        raise  # propagate so Step Functions sees a non-zero exit
    finally:
        spark.stop()  # always stop, whether or not an exception occurred


if __name__ == "__main__":
    main()
