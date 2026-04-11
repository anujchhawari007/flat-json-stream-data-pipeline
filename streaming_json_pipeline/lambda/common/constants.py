"""
common/constants.py
--------------------
Shared typed constants for the Streaming JSON Flattening Pipeline.

CR-09: Moves FileStatus StrEnum to a single canonical location so both
flatten_json.py (PySpark) and reaper.py (Lambda) reference the same source of
truth rather than maintaining parallel definitions that can silently diverge.

IMPORTANT — packaging note:
  • Lambda functions (batch_aggregator.py, reaper.py): import directly from
    this module — it is bundled in the Lambda zip via archive_file.source_dir.
  • flatten_json.py (PySpark): uses a try/except fallback. The canonical import
    path is ``from common.constants import FileStatus`` which works when
    common/constants.py is bundled via ``--py-files s3://.../constants.py``
    in spark_args. Without --py-files, flatten_json.py falls back to its own
    local StrEnum definition (which MUST be kept identical via the assertion
    test in pyspark_job/tests/test_flatten_json.py::test_file_status_canonical).
"""
from __future__ import annotations

from enum import Enum

try:
    from enum import StrEnum  # Python 3.11+
except ImportError:
    # Python 3.9 / 3.10 fallback — str mixin produces identical string behaviour
    class StrEnum(str, Enum):  # type: ignore[no-redef]
        pass


class FileStatus(StrEnum):
    """Valid DynamoDB status values for the two-phase idempotency commit.

    PROCESSING : File has been claimed by a Spark job. If the job crashes before
                 completing, this item becomes a 'ghost' that the reaper re-queues.
    COMPLETED  : File has been successfully written to the output bucket. The
                 idempotency check skips COMPLETED files on retry.
    FAILED     : Set by the reaper after a ghost PROCESSING item is re-queued to
                 the recovery queue. Prevents the same item from being reaped in
                 successive 15-minute cycles.
    """
    PROCESSING = "PROCESSING"
    COMPLETED  = "COMPLETED"
    FAILED     = "FAILED"   # CR-09: added — previously a bare magic string in reaper.py
