"""
json_flattener.py
------------------
Pure-Python JSON flattening utility for the CDK Lambda pipeline.

This is the Lambda equivalent of fully_flatten() in the PySpark pipeline
(streaming_json_pipeline/pyspark_job/flatten_json.py), but operates on
Python dicts instead of Spark DataFrames, enabling it to run inside a
Lambda function without any Spark or JVM dependency.

Key differences from the PySpark version:
  - Arrays are expanded by index (tag_0, tag_1, ...) rather than by
    explode_outer() which creates one DataFrame row per element.
    One input file → one output file: the array expansion is handled
    by flattening in-place rather than by row multiplication.
  - Operates on a single JSON object (dict) at a time, not a batch.
  - Uses an iterative stack-based approach to avoid Python recursion limits
    on deeply nested JSON (same safety motivation as _flatten_struct's
    max_iterations cap in the PySpark version).

Design guarantees:
  - Never raises on valid Python dicts/lists/scalars.
  - Returns an empty dict for empty input.
  - Column names are sanitised to contain only [a-zA-Z0-9_] characters.
  - Colliding column names get a numeric suffix (_1, _2, ...).
  - Terminates within max_depth iterations regardless of nesting depth.
"""
from __future__ import annotations

import re
import time
from typing import Any

# Column name sanitisation: replace any character that is not alphanumeric
# or underscore with an underscore. Matches _UNSAFE_CHARS regex in flatten_json.py.
_UNSAFE_CHARS = re.compile(r"[^a-zA-Z0-9_]+")


def _sanitise_key(raw: str) -> str:
    """Normalise a JSON key to a safe column name.

    Steps:
      1. Replace unsafe characters with underscore.
      2. Strip leading/trailing underscores.
      3. Collapse consecutive underscores to one.
      4. Fall back to "unknown" if the result is empty.
    """
    sanitised = _UNSAFE_CHARS.sub("_", raw)
    sanitised = sanitised.strip("_")
    sanitised = re.sub(r"_+", "_", sanitised)
    return sanitised or "unknown"


def _dedup_key(key: str, seen: dict[str, int]) -> str:
    """Append a numeric suffix to key if it already exists in seen.

    Mutates `seen` to track the next suffix number.

    Example:
        seen = {}
        _dedup_key("user_id", seen)  → "user_id",   seen = {"user_id": 1}
        _dedup_key("user_id", seen)  → "user_id_1", seen = {"user_id": 2}
        _dedup_key("user_id", seen)  → "user_id_2", seen = {"user_id": 3}
    """
    if key not in seen:
        seen[key] = 1
        return key
    suffix = seen[key]
    seen[key] += 1
    return f"{key}_{suffix}"


def flatten_json(
    obj: dict[str, Any] | list[Any],
    separator: str = "_",
    max_depth: int = 20,
) -> dict[str, Any]:
    """Flatten a nested JSON object to a single-level dict.

    Handles nested dicts and arrays (of both primitives and objects).
    Uses an iterative stack approach — no Python recursion — so it is
    safe for arbitrarily deep JSON up to max_depth levels.

    Args:
        obj:        The JSON object to flatten. May be a dict or a list.
                    If a list, it is treated as {"item_0": ..., "item_1": ...}.
        separator:  Character(s) used to join nested key paths.
                    Default "_" matches the PySpark pipeline's convention.
        max_depth:  Maximum nesting depth to process. Beyond this depth, the
                    value is stored as its JSON string representation.
                    Default 20 matches max_iterations in flatten_json.py.

    Returns:
        A flat dict mapping string keys to scalar values (str, int, float,
        bool, None). No nested dicts or lists in the output.

    Examples:
        >>> flatten_json({"user": {"id": 1, "addr": {"city": "NYC"}}, "score": 99})
        {"user_id": 1, "user_addr_city": "NYC", "score": 99}

        >>> flatten_json({"tags": ["python", "aws"]})
        {"tags_0": "python", "tags_1": "aws"}

        >>> flatten_json({"orders": [{"id": 1, "amt": 9.99}, {"id": 2, "amt": 4.99}]})
        {"orders_0_id": 1, "orders_0_amt": 9.99, "orders_1_id": 2, "orders_1_amt": 4.99}
    """
    if not obj:
        return {}

    # Normalise a top-level list to a dict so we always start from a dict node
    if isinstance(obj, list):
        obj = {str(i): v for i, v in enumerate(obj)}

    result: dict[str, Any] = {}
    seen_keys: dict[str, int] = {}  # tracks duplicate column names for dedup

    # Stack entries: (current_node, prefix_path, current_depth)
    # prefix_path is the dot-path accumulated so far (joined with separator at leaf)
    stack: list[tuple[Any, str, int]] = [(obj, "", 0)]

    while stack:
        node, prefix, depth = stack.pop()

        if isinstance(node, dict):
            for raw_key, value in node.items():
                safe_key = _sanitise_key(str(raw_key))
                full_key = f"{prefix}{separator}{safe_key}" if prefix else safe_key

                if depth >= max_depth:
                    # Safety cap: beyond max_depth, store the raw value as-is
                    import json as _json
                    deduplicated = _dedup_key(full_key, seen_keys)
                    result[deduplicated] = _json.dumps(value, ensure_ascii=False) if isinstance(value, (dict, list)) else value
                elif isinstance(value, dict):
                    # Recurse into nested dict by pushing onto stack
                    stack.append((value, full_key, depth + 1))
                elif isinstance(value, list):
                    # Recurse into list items with index suffixes
                    stack.append((_list_to_indexed_dict(value), full_key, depth + 1))
                else:
                    # Scalar leaf — store in result
                    deduplicated = _dedup_key(full_key, seen_keys)
                    result[deduplicated] = value

        else:
            # Should not reach here for well-formed JSON; handle gracefully
            deduplicated = _dedup_key(prefix, seen_keys)
            result[deduplicated] = str(node)

    return result


def _list_to_indexed_dict(lst: list[Any]) -> dict[str, Any]:
    """Convert a list to an index-keyed dict for uniform stack processing.

    Primitive values and None are stored directly.
    Nested lists are wrapped recursively.

    Example:
        ["a", "b"]                 → {"0": "a", "1": "b"}
        [{"x": 1}, {"x": 2}]      → {"0": {"x": 1}, "1": {"x": 2}}
        ["a", ["b", "c"], "d"]     → {"0": "a", "1": {"0": "b", "1": "c"}, "2": "d"}
    """
    result: dict[str, Any] = {}
    for i, item in enumerate(lst):
        if isinstance(item, list):
            result[str(i)] = _list_to_indexed_dict(item)
        else:
            result[str(i)] = item
    return result


def add_pipeline_metadata(
    flat: dict[str, Any],
    source_bucket: str,
    source_key: str,
    invocation_id: str,
) -> dict[str, Any]:
    """Inject standard pipeline tracking fields into a flattened record.

    These fields are prefixed with "_pipeline_" to avoid collisions with
    user data. They mirror the batch_id and metadata fields injected by
    the PySpark pipeline's bulk_mark_completed() into DynamoDB.

    Args:
        flat:           Already-flattened dict from flatten_json().
        source_bucket:  S3 bucket the file was read from.
        source_key:     S3 object key (URL-decoded).
        invocation_id:  Lambda request ID for correlation with CloudWatch Logs.

    Returns:
        The same flat dict with metadata fields added (mutated in place and
        returned for convenience).
    """
    flat["_pipeline_source_bucket"] = source_bucket
    flat["_pipeline_source_key"] = source_key
    flat["_pipeline_invocation_id"] = invocation_id
    flat["_pipeline_ingested_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    return flat
