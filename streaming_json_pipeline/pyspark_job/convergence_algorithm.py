"""
Daily Convergence Algorithm — PySpark
======================================
Runs on full historical data each day.

Algorithm per parameter:
  1. Sort records by (datetime ASC, parameter_value ASC) and assign to
     fixed-size buckets.  Only complete buckets are analysed.
  2. Bucket mismatch_rate  = sum(mismatch) / bucket_size
  3. avg_mismatch_rate     = rolling mean of mismatch_rate over
                             AVG_MISMATCH_WINDOW preceding buckets
                             (includes current bucket)
  4. residual              = mismatch_rate − avg_mismatch_rate
  5. avg_residual          = rolling mean of residual over
                             AVG_RESIDUAL_WINDOW preceding buckets
  6. within_threshold flag = 1 if |avg_residual| ≤ CONVERGENCE_THRESHOLD
  7. Converged             = CONSECUTIVE_CONVERGED consecutive buckets
                             all have within_threshold == 1

Output: one row per convergence event, partitioned by convergence_date.
"""

from __future__ import annotations

import argparse
from datetime import date

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType


# ============================================================
# HYPERPARAMETERS
# Centralised dict — change values here to experiment without
# touching algorithm logic anywhere else in the file.
# ============================================================
DEFAULT_HYPERPARAMS: dict = {
    # Number of records per bucket (volume-based bucketing)
    "bucket_size": 30,

    # Rolling window (in buckets) for computing avg mismatch rate
    "avg_mismatch_window": 5,

    # Rolling window (in buckets) for computing avg residual
    "avg_residual_window": 2,

    # Abs threshold: |avg_residual| must be ≤ this value to be "within threshold"
    # 0.01 == ±1 %
    "convergence_threshold": 0.01,

    # How many *consecutive* buckets must satisfy the threshold to declare convergence
    "consecutive_converged": 2,
}


# ============================================================
# PATHS — override via CLI args or environment
# ============================================================
DEFAULT_INPUT_PATH = "s3://your-bucket/llm-data/"
DEFAULT_OUTPUT_PATH = "s3://your-bucket/convergence-results/"


# ============================================================
# CORE LOGIC
# ============================================================

def build_buckets(df, params: dict):
    """
    Assign each record to a volume-based bucket within its parameter group.

    Sorting: datetime ASC, then parameter_value ASC (as requested).
    Returns a DataFrame with added columns: row_num, bucket_id.
    """
    bucket_size: int = params["bucket_size"]

    w_row = (
        Window
        .partitionBy("parameter")
        .orderBy(F.col("datetime").asc(), F.col("parameter_value").asc())
    )

    return (
        df
        .withColumn("row_num", F.row_number().over(w_row))
        # Integer floor-division gives 0-based bucket index
        .withColumn("bucket_id", F.floor((F.col("row_num") - 1) / bucket_size).cast(IntegerType()))
    )


def compute_bucket_metrics(df, params: dict):
    """
    Aggregate to one row per (parameter, bucket_id).

    Drops incomplete buckets (count < bucket_size) so only full 30-volume
    buckets are used.
    """
    bucket_size: int = params["bucket_size"]

    return (
        df
        .groupBy("parameter", "bucket_id")
        .agg(
            F.count("*").alias("bucket_count"),
            (F.sum("mismatch") / F.lit(bucket_size)).alias("mismatch_rate"),
            F.min("datetime").alias("bucket_start_date"),
            F.max("datetime").alias("bucket_end_date"),
            # Carry queue / market from the majority value for reference
            F.first("queue").alias("queue"),
            F.first("market").alias("market"),
        )
        .filter(F.col("bucket_count") == bucket_size)
    )


def compute_rolling_metrics(bucket_df, params: dict):
    """
    Add avg_mismatch_rate, residual, avg_residual, within_threshold,
    and is_converged columns.
    """
    avg_mismatch_window: int   = params["avg_mismatch_window"]
    avg_residual_window: int   = params["avg_residual_window"]
    threshold: float           = params["convergence_threshold"]
    consecutive: int           = params["consecutive_converged"]

    # Base window spec ordered by bucket_id within each parameter
    w_base = Window.partitionBy("parameter").orderBy("bucket_id")

    # Rolling window for avg mismatch (includes current bucket)
    w_mismatch = w_base.rowsBetween(-(avg_mismatch_window - 1), 0)

    # Rolling window for avg residual (includes current bucket)
    w_residual = w_base.rowsBetween(-(avg_residual_window - 1), 0)

    # Rolling window for consecutive convergence check
    w_consec = w_base.rowsBetween(-(consecutive - 1), 0)

    return (
        bucket_df
        # Step 3
        .withColumn("avg_mismatch_rate", F.avg("mismatch_rate").over(w_mismatch))
        # Step 4
        .withColumn("residual", F.col("mismatch_rate") - F.col("avg_mismatch_rate"))
        # Step 5
        .withColumn("avg_residual", F.avg("residual").over(w_residual))
        # Step 6 — flag each bucket
        .withColumn(
            "within_threshold",
            (F.abs(F.col("avg_residual")) <= F.lit(threshold)).cast(IntegerType()),
        )
        # Step 7 — sum of flags over the consecutive window; equals `consecutive`
        #          only when every bucket in that window was within threshold
        .withColumn("consec_within", F.sum("within_threshold").over(w_consec))
        .withColumn("is_converged", F.col("consec_within") == F.lit(consecutive))
    )


def extract_convergence_events(metrics_df, params: dict):
    """
    Keep only the buckets where convergence is first detected.

    convergence_date is the bucket_end_date of the triggering bucket —
    i.e. the date on which the algorithm identifies the parameter as converged.
    """
    converged = metrics_df.filter(F.col("is_converged"))

    return converged.select(
        "parameter",
        "bucket_id",
        F.col("bucket_end_date").cast("date").alias("convergence_date"),
        "bucket_start_date",
        "bucket_end_date",
        "queue",
        "market",
        "mismatch_rate",
        "avg_mismatch_rate",
        "residual",
        "avg_residual",
        "within_threshold",
        "consec_within",
        # Attach hyperparams used so results are self-documenting
        F.lit(params["bucket_size"]).alias("hp_bucket_size"),
        F.lit(params["avg_mismatch_window"]).alias("hp_avg_mismatch_window"),
        F.lit(params["avg_residual_window"]).alias("hp_avg_residual_window"),
        F.lit(params["convergence_threshold"]).alias("hp_convergence_threshold"),
        F.lit(params["consecutive_converged"]).alias("hp_consecutive_converged"),
        F.lit(str(date.today())).alias("run_date"),
    )


def run(
    spark: SparkSession,
    input_path: str,
    output_path: str,
    params: dict = DEFAULT_HYPERPARAMS,
    run_date: str | None = None,
) -> None:
    """
    End-to-end daily convergence pipeline.

    Parameters
    ----------
    spark       : active SparkSession
    input_path  : path/glob to source data (parquet recommended; adjust read below)
    output_path : root path for convergence results
    params      : hyperparameter dict (defaults to DEFAULT_HYPERPARAMS)
    run_date    : YYYY-MM-DD string for output sub-path; defaults to today
    """
    effective_run_date = run_date or str(date.today())

    # ── 1. Load ────────────────────────────────────────────────────────────
    # Expected columns: datetime, parameter, parameter_value,
    #                   llm_value, queue, market, mismatch
    raw = spark.read.parquet(input_path)

    # ── 2. Bucket assignment ───────────────────────────────────────────────
    with_buckets = build_buckets(raw, params)

    # ── 3. Bucket-level aggregation (drops partial buckets) ───────────────
    bucket_metrics = compute_bucket_metrics(with_buckets, params)

    # ── 4. Rolling statistics & convergence flags ─────────────────────────
    full_metrics = compute_rolling_metrics(bucket_metrics, params)

    # ── 5. Filter to convergence events ───────────────────────────────────
    convergence_events = extract_convergence_events(full_metrics, params)

    # ── 6. Persist ─────────────────────────────────────────────────────────
    # Partition by convergence_date for efficient downstream date-range queries.
    # Overwrite only today's run partition to keep historical results intact.
    (
        convergence_events
        .write
        .mode("overwrite")
        .partitionBy("convergence_date")
        .parquet(f"{output_path.rstrip('/')}/run_date={effective_run_date}/")
    )

    total = convergence_events.count()
    print(f"[convergence_algorithm] run_date={effective_run_date}  "
          f"convergence_events_written={total}  params={params}")


# ============================================================
# ENTRY POINT
# ============================================================

def _parse_args():
    parser = argparse.ArgumentParser(description="Daily convergence algorithm")
    parser.add_argument("--input-path",  default=DEFAULT_INPUT_PATH)
    parser.add_argument("--output-path", default=DEFAULT_OUTPUT_PATH)
    parser.add_argument("--run-date",    default=None,
                        help="Override run date (YYYY-MM-DD)")

    # Expose every hyperparameter as a CLI flag for easy experimentation
    parser.add_argument("--bucket-size",           type=int,   default=DEFAULT_HYPERPARAMS["bucket_size"])
    parser.add_argument("--avg-mismatch-window",   type=int,   default=DEFAULT_HYPERPARAMS["avg_mismatch_window"])
    parser.add_argument("--avg-residual-window",   type=int,   default=DEFAULT_HYPERPARAMS["avg_residual_window"])
    parser.add_argument("--convergence-threshold", type=float, default=DEFAULT_HYPERPARAMS["convergence_threshold"])
    parser.add_argument("--consecutive-converged", type=int,   default=DEFAULT_HYPERPARAMS["consecutive_converged"])

    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()

    hyperparams = {
        "bucket_size":            args.bucket_size,
        "avg_mismatch_window":    args.avg_mismatch_window,
        "avg_residual_window":    args.avg_residual_window,
        "convergence_threshold":  args.convergence_threshold,
        "consecutive_converged":  args.consecutive_converged,
    }

    spark = (
        SparkSession.builder
        .appName("ConvergenceAlgorithm")
        .config("spark.sql.shuffle.partitions", "200")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    run(
        spark=spark,
        input_path=args.input_path,
        output_path=args.output_path,
        params=hyperparams,
        run_date=args.run_date,
    )

    spark.stop()
