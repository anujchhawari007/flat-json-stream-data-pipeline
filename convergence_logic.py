"""
Prompt Convergence Detection Pipeline  —  Cradle / PySpark
===========================================================
Reads consensus data from a TSV file, applies the convergence detection
algorithm at the (parameter, label) level, and writes three date-partitioned
CSV reports:
  1. converged_parameters      — pairs that have reached stability
  2. not_converged_parameters  — pairs still being monitored
  3. convergence_full_detail   — all intervals with every computed metric

Algorithm (PromptConvergenceCriterion.md):
  1. Volume Interval   — 30 records per (parameter, label), sorted by creation date
  2. Mismatch Rate     — avg(1 − consensus) × 100  → PERCENTAGE POINTS (0–100)
  3. Moving Average    — 5-interval rolling mean of mismatch rate
  4. Residual          — MA_t − MA_{t−1}
  5. Moving Residual   — 2-interval rolling mean of residual
  6. Converged         — |moving residual| < 1 pp for 5 consecutive intervals

Scale convention
----------------
All mismatch rates, MAs, residuals, and moving residuals are expressed in
**percentage points** (e.g. 28.7, not 0.287).  The convergence threshold of
1 therefore means "the moving average shifted by less than 1 percentage point
between consecutive intervals", which is the intended interpretation of the
spec.  Keeping the rate as a proportion [0,1] would make the residual always
< 1 and every label converge trivially after a handful of intervals.

PySpark optimisations applied
------------------------------
  • Column projection in prepare_data minimises shuffle data width.
  • caseelementid used as a secondary sort key for deterministic interval
    ordering when timestamps tie (~8.8 rows/unique timestamp in sample data);
    dropped immediately after use.
  • mismatch_df cached after the groupBy — the most compact materialisation
    point (224k rows → O(params × labels × intervals), typically a few
    thousand rows).  All four window passes run on this small set.
  • repartition("parameter","label") before window ops co-locates each pair
    on one executor, eliminating cross-partition data movement.
  • Steps 1–3 (MA, residual, moving residual) share one WindowSpec base
    defined once in compute_statistics, avoiding duplicate Sort nodes in
    the physical plan.
  • Residual computed inline with lag() — no intermediate prev_ma column.
  • convergence_df cached before the three report branches so window work
    is not repeated for each action (count, write).
  • ever_converged lookup broadcasted in build_not_converged_report —
    small set (≤ params × labels) drives a left-anti-join without shuffle.
  • Adaptive Query Execution (AQE) enabled for automatic partition coalescing.
"""

from __future__ import annotations

import argparse
import logging
import sys
from dataclasses import dataclass
from typing import Optional

from pyspark.sql import DataFrame, SparkSession, Window, WindowSpec
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

# ── Logging ───────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(name)s — %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    stream=sys.stdout,
)
logger = logging.getLogger("convergence_pipeline")

# ── Constants ─────────────────────────────────────────────────────────────────

# Labels that indicate an LLM failure, not a real answer
LABEL_SENTINELS: frozenset[str] = frozenset({
    "string_value_missing",
    "llm_value_missing",
})

# Columns the pipeline requires in the raw input
REQUIRED_COLUMNS: frozenset[str] = frozenset({
    "llm_paramtername",
    "llm_answer",
    "consensus",
    "approximatecreationdatetime",
    "caseelementid",
})


# ── Configuration ─────────────────────────────────────────────────────────────

@dataclass
class PipelineConfig:
    """
    All tunable parameters for the convergence detection pipeline.
    Defaults match the spec in PromptConvergenceCriterion.md.
    Override via CLI args when submitting as a Cradle job.
    """
    # I/O paths (required)
    input_path: str
    output_converged: str
    output_not_converged: str
    output_full_detail: str

    # Algorithm parameters
    volume_interval_size: int   = 30    # records per volume interval
    ma_window: int              = 5     # moving-average window (# intervals)
    residual_window: int        = 2     # moving-residual window (# intervals)
    consecutive_threshold: int  = 5     # consecutive below-threshold intervals required
    convergence_threshold: float = 1.0  # |moving residual| < N percentage points
    accuracy_threshold: float   = 98.0  # accuracy below which → "Pull prompt"
    min_label_volume: int       = 0     # min total records per (param,label); 0 = no filter

    # Output parameters
    output_partitions: int = 1  # CSV partitions per report (1 = single file per partition)


# ── Spark session ─────────────────────────────────────────────────────────────

def create_spark_session(app_name: str = "PromptConvergenceDetection") -> SparkSession:
    """
    Create or retrieve the active Spark session.
    In Cradle the session is pre-created; .getOrCreate() is a no-op.
    AQE is enabled so Spark can automatically coalesce shuffle partitions
    after the groupBy aggregation.
    """
    spark = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .getOrCreate()
    )
    # Ensure AQE is active even if session was pre-created by Cradle
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
    return spark


# ── Schema validation ─────────────────────────────────────────────────────────

def validate_schema(df: DataFrame) -> None:
    """Raise ValueError immediately if any required column is absent."""
    missing = REQUIRED_COLUMNS - set(df.columns)
    if missing:
        raise ValueError(
            f"Input data is missing required columns: {sorted(missing)}\n"
            f"Available columns: {sorted(df.columns)}"
        )


# ── Data loading ──────────────────────────────────────────────────────────────

def load_data(spark: SparkSession, input_path: str) -> DataFrame:
    """
    Load the TSV consensus data and validate the schema.

    inferSchema is used for flexibility across TSV variants from different
    ETL runs.  For a locked-down production schema, replace with an explicit
    StructType to skip the two-pass scan.
    """
    logger.info("Loading data from: %s", input_path)
    df = spark.read.csv(input_path, sep="\t", header=True, inferSchema=True)
    validate_schema(df)
    logger.info("Loaded %d columns; schema validated.", len(df.columns))
    return df


# ── Data preparation ──────────────────────────────────────────────────────────

def prepare_data(df: DataFrame) -> DataFrame:
    """
    Project to the minimal column set, apply type casts, normalise labels,
    and filter invalid rows.

    Optimisation notes
    ------------------
    - Projecting early reduces the width of every downstream shuffle and
      window operation.
    - Lower-casing llm_answer collapses "False"/"false"/"FALSE" → "false",
      preventing spurious label splits that would dilute per-label volume.
    - caseelementid is kept only as a tiebreaker for row_number ordering;
      it is dropped inside assign_volume_intervals after use.
    """
    return (
        df.select(
            F.col("llm_paramtername").alias("parameter"),
            F.lower(F.col("llm_answer")).alias("label"),
            F.col("consensus").cast(IntegerType()).alias("consensus"),
            F.col("approximatecreationdatetime").cast("timestamp").alias("created_at"),
            F.col("caseelementid").alias("case_element_id"),
        )
        .filter(
            F.col("parameter").isNotNull()
            & F.col("label").isNotNull()
            & ~F.col("label").isin(*LABEL_SENTINELS)
        )
    )


# ── Volume interval assignment ────────────────────────────────────────────────

def assign_volume_intervals(df: DataFrame, interval_size: int = 30) -> DataFrame:
    """
    Assign each record to a volume interval within its (parameter, label)
    group using a deterministic chronological ordering.

    Determinism: multiple records can share the same creation timestamp
    (~8.8 rows per unique timestamp in the sample data).  Adding
    case_element_id as a secondary sort key produces a stable ordering
    without requiring a full timestamp dedup.

    row_num and case_element_id are dropped immediately — they are not
    needed beyond this step and would increase shuffle width downstream.
    """
    row_win: WindowSpec = (
        Window
        .partitionBy("parameter", "label")
        .orderBy("created_at", "case_element_id")
    )
    return (
        df
        .withColumn("row_num", F.row_number().over(row_win))
        .withColumn(
            "interval_id",
            F.ceil(F.col("row_num") / F.lit(interval_size)).cast(IntegerType()),
        )
        .drop("row_num", "case_element_id")
    )


# ── Mismatch rate ─────────────────────────────────────────────────────────────

def compute_mismatch_rate(df: DataFrame, cfg: PipelineConfig) -> DataFrame:
    """
    Aggregate raw records to (parameter, label, interval_id) and compute
    the mismatch rate in PERCENTAGE POINTS.

    mismatch_rate = avg(1 − consensus) × 100   →  range [0, 100]

    Scale rationale
    ---------------
    The spec's convergence threshold is "moving residual < 1".  For this to
    be non-trivial, residuals must be in percentage points.  A proportion-
    scale residual is always in (−1, 1) because mismatch_rate ∈ [0,1], so
    the threshold would fire immediately for every label.

    Optional minimum-volume guard
    -----------------------------
    If cfg.min_label_volume > 0, pairs with fewer total raw records than the
    threshold are excluded before the groupBy.  The exclusion set is
    broadcast-joined because it is small relative to the raw data.
    """
    if cfg.min_label_volume > 0:
        sufficient_pairs = (
            df.groupBy("parameter", "label")
              .agg(F.count("*").alias("_vol"))
              .filter(F.col("_vol") >= cfg.min_label_volume)
              .drop("_vol")
        )
        df = df.join(F.broadcast(sufficient_pairs), ["parameter", "label"])
        logger.info(
            "min_label_volume filter applied (threshold = %d).",
            cfg.min_label_volume,
        )

    return df.groupBy("parameter", "label", "interval_id").agg(
        (F.avg(F.lit(1) - F.col("consensus")) * F.lit(100.0)).alias("mismatch_rate"),
        F.count("*").alias("interval_volume"),
        F.min("created_at").alias("interval_start"),
        F.max("created_at").alias("interval_end"),
    )


# ── Statistics: Steps 1–3 in one pass ────────────────────────────────────────

def compute_statistics(
    df: DataFrame,
    ma_window_size: int = 5,
    residual_window_size: int = 2,
) -> DataFrame:
    """
    Compute the moving average (Step 1), residual (Step 2), and moving
    residual (Step 3) in a single function.

    Optimisation notes
    ------------------
    - A single WindowSpec base (ordered_win) is defined once and shared
      across all three steps, preventing Spark from emitting duplicate
      Sort/Exchange nodes in the physical plan.
    - Residual is computed inline using lag() — no intermediate prev_ma
      column is created, saving one column materialisation per row.
    - NULL handling for residual: col − NULL = NULL, so the first interval
      automatically gets residual = NULL without an explicit WHEN/THEN.
    - ma_window_count is retained for diagnostic transparency: values
      below ma_window_size indicate warm-up intervals (partial windows).
    """
    ordered_win: WindowSpec = (
        Window.partitionBy("parameter", "label").orderBy("interval_id")
    )
    ma_win: WindowSpec = ordered_win.rowsBetween(-(ma_window_size - 1), 0)
    mr_win: WindowSpec = ordered_win.rowsBetween(-(residual_window_size - 1), 0)

    return (
        df
        # Step 1 — Moving average of mismatch rate
        .withColumn("ma_mismatch_rate", F.avg("mismatch_rate").over(ma_win))
        .withColumn("ma_window_count",  F.count("mismatch_rate").over(ma_win))
        # Step 2 — Residual (inline lag; NULL for first interval by design)
        .withColumn(
            "residual",
            F.col("ma_mismatch_rate") - F.lag("ma_mismatch_rate", 1).over(ordered_win),
        )
        # Step 3 — Moving residual
        .withColumn("moving_residual", F.avg("residual").over(mr_win))
    )


# ── Convergence detection: Step 4 ────────────────────────────────────────────

def detect_convergence(
    df: DataFrame,
    consecutive_required: int = 5,
    threshold: float = 1.0,
) -> DataFrame:
    """
    Flag each interval where |moving_residual| < threshold and count
    consecutive such intervals using the streak-breaker cumulative-sum
    pattern.

    Why absolute value
    ------------------
    Convergence means *stability*, not merely *improvement*.  A rapidly
    improving label (large negative residual, e.g. −8 pp) is not yet
    stable.  Using abs() correctly treats both improving and worsening
    fast-moving labels as unconverged.

    Streak-breaker pattern (SQL-native, no self-join)
    --------------------------------------------------
    1. below_threshold   — 1 when |MR| < threshold, else 0.
    2. streak_breaker    — running count of below_threshold = 0 events.
                           Groups consecutive 1-runs under the same key.
    3. consecutive_below — cumulative sum of below_threshold within each
                           (parameter, label, streak_breaker) group.
    4. is_converged      — True when consecutive_below ≥ consecutive_required.

    All frames are declared explicitly (unboundedPreceding → currentRow)
    to avoid relying on Spark's implicit RANGE frame for ordered aggregations.
    """
    cumul_win: WindowSpec = (
        Window
        .partitionBy("parameter", "label")
        .orderBy("interval_id")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    streak_win: WindowSpec = (
        Window
        .partitionBy("parameter", "label", "streak_breaker")
        .orderBy("interval_id")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )

    return (
        df
        .withColumn(
            "below_threshold",
            F.when(
                F.col("moving_residual").isNotNull()
                & (F.abs("moving_residual") < F.lit(threshold)),
                F.lit(1),
            ).otherwise(F.lit(0)),
        )
        .withColumn(
            "streak_breaker",
            F.sum(
                F.when(F.col("below_threshold") == 0, F.lit(1)).otherwise(F.lit(0))
            ).over(cumul_win),
        )
        .withColumn("consecutive_below", F.sum("below_threshold").over(streak_win))
        .withColumn("is_converged", F.col("consecutive_below") >= F.lit(consecutive_required))
    )


# ── Report builders ───────────────────────────────────────────────────────────

def build_convergence_report(
    df: DataFrame,
    accuracy_threshold: float = 98.0,
) -> DataFrame:
    """
    Return the first convergence point per (parameter, label) with accuracy
    and recommended action.

    accuracy = 100 − mismatch_rate  (mismatch_rate is in percentage points;
    using (1 − mismatch_rate) × 100 would give negative values here).
    """
    first_conv_win: WindowSpec = (
        Window.partitionBy("parameter", "label").orderBy("interval_id")
    )
    action_above = f"No action needed - at/above {accuracy_threshold:.0f}% accuracy"

    return (
        df.filter("is_converged")
          .withColumn("_rn", F.row_number().over(first_conv_win))
          .filter(F.col("_rn") == 1)
          .drop("_rn")
          .withColumn(
              "accuracy_at_convergence",
              F.round(F.lit(100.0) - F.col("mismatch_rate"), 2),
          )
          .withColumn(
              "recommended_action",
              F.when(
                  F.col("accuracy_at_convergence") < F.lit(accuracy_threshold),
                  F.lit("Pull prompt for refinement"),
              ).otherwise(F.lit(action_above)),
          )
          .withColumn("convergence_date", F.to_date("interval_end"))
          .select(
              "parameter",
              "label",
              "convergence_date",
              F.round("mismatch_rate", 4).alias("mismatch_rate_at_convergence"),
              "accuracy_at_convergence",
              F.round("moving_residual", 4).alias("moving_residual_at_convergence"),
              "interval_id",
              "interval_volume",
              "recommended_action",
          )
    )


def build_not_converged_report(df: DataFrame) -> DataFrame:
    """
    Return the latest-interval snapshot for every (parameter, label) pair
    that has NEVER reached convergence.

    Anti-join strategy
    ------------------
    The ever-converged set is small (≤ params × labels, typically a few
    hundred rows).  Broadcasting it avoids a full shuffle in the left-anti-
    join and also prevents pairs that converged then broke their streak from
    appearing in both reports simultaneously.
    """
    ever_converged: DataFrame = (
        df.filter("is_converged")
          .select("parameter", "label")
          .distinct()
    )

    latest_win: WindowSpec = (
        Window
        .partitionBy("parameter", "label")
        .orderBy(F.col("interval_id").desc())
    )

    return (
        df
        .withColumn("_rn", F.row_number().over(latest_win))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .join(F.broadcast(ever_converged), ["parameter", "label"], "left_anti")
        .select(
            "parameter",
            "label",
            F.to_date("interval_end").alias("latest_interval_date"),
            F.round("mismatch_rate", 4).alias("latest_mismatch_rate"),
            F.round(F.lit(100.0) - F.col("mismatch_rate"), 2).alias("latest_accuracy"),
            F.round("moving_residual", 4).alias("latest_moving_residual"),
            "interval_id",
            F.lit("Continue monitoring").alias("status"),
        )
    )


def build_full_detail_report(df: DataFrame) -> DataFrame:
    """
    All intervals with every computed metric — intended for debugging,
    auditing, and visualising the convergence trajectory over time.
    ma_window_count < cfg.ma_window flags warm-up intervals.
    """
    return df.select(
        "parameter",
        "label",
        "interval_id",
        F.to_date("interval_start").alias("interval_start_date"),
        F.to_date("interval_end").alias("interval_end_date"),
        "interval_volume",
        F.round("mismatch_rate", 4).alias("mismatch_rate"),
        F.round("ma_mismatch_rate", 4).alias("ma_mismatch_rate"),
        "ma_window_count",
        F.round("residual", 4).alias("residual"),
        F.round("moving_residual", 4).alias("moving_residual"),
        "below_threshold",
        "consecutive_below",
        "is_converged",
    )


# ── I/O ───────────────────────────────────────────────────────────────────────

def save_report(
    df: DataFrame,
    output_path: str,
    partition_col: str,
    num_partitions: int = 1,
) -> None:
    """
    Write a report as partitioned CSV, overwriting any previous run output.
    num_partitions=1 produces a single file per date partition, which is
    appropriate for the small summary reports (converged, not-converged).
    Increase for the full-detail report on large datasets.
    """
    logger.info("Writing → %s  (partitioned by %s)", output_path, partition_col)
    (
        df.coalesce(num_partitions)
          .write
          .mode("overwrite")
          .partitionBy(partition_col)
          .option("header", "true")
          .csv(output_path)
    )


# ── Pipeline orchestration ────────────────────────────────────────────────────

def run(cfg: PipelineConfig) -> None:
    """
    Execute the full convergence detection pipeline.

    Caching strategy
    ----------------
    Two cache points are used:

    1. mismatch_df (after groupBy)
       The groupBy aggregation collapses 224k raw rows to O(params × labels
       × intervals) — typically a few thousand rows.  Caching here means all
       four window passes (MA, residual, MR, convergence) operate on the small
       set rather than re-reading and re-aggregating the raw TSV.
       repartition("parameter","label") is applied first so each pair's data
       is co-located on one executor, eliminating cross-partition exchanges for
       every subsequent window spec.

    2. convergence_df (after all window computations)
       Cached before the three report branches so window work is not repeated
       for each action (converged write, not-converged write, full-detail write,
       and the final distinct().count() call).
       mismatch_df is unpersisted at this point — it is no longer needed.
    """
    spark = create_spark_session()
    logger.info("Pipeline started. Config: %s", cfg)

    # ── Load & prepare ────────────────────────────────────────────────
    raw_df      = load_data(spark, cfg.input_path)
    prepared_df = prepare_data(raw_df)

    # ── Interval assignment ───────────────────────────────────────────
    interval_df = assign_volume_intervals(prepared_df, cfg.volume_interval_size)

    # ── Mismatch rate (groupBy → small DataFrame) ─────────────────────
    mismatch_df = compute_mismatch_rate(interval_df, cfg)
    # Co-locate all data for each (parameter, label) pair on one partition
    # before window operations to avoid cross-partition shuffles.
    mismatch_df = mismatch_df.repartition("parameter", "label").cache()
    interval_count = mismatch_df.count()     # materialise cache
    logger.info("Interval-level rows after aggregation: %d (cached)", interval_count)

    # ── Steps 1–3: MA → Residual → Moving Residual ───────────────────
    stats_df = compute_statistics(mismatch_df, cfg.ma_window, cfg.residual_window)

    # ── Step 4: Convergence detection ────────────────────────────────
    convergence_df = detect_convergence(
        stats_df, cfg.consecutive_threshold, cfg.convergence_threshold
    )
    convergence_df = convergence_df.cache()
    convergence_df.count()                   # materialise cache
    mismatch_df.unpersist()                  # mismatch_df no longer needed
    logger.info("Convergence detection complete.")

    # ── Build reports ─────────────────────────────────────────────────
    converged_report     = build_convergence_report(convergence_df, cfg.accuracy_threshold)
    not_converged_report = build_not_converged_report(convergence_df)
    full_detail_report   = build_full_detail_report(convergence_df)

    # ── Write outputs ─────────────────────────────────────────────────
    save_report(converged_report,     cfg.output_converged,     "convergence_date",     cfg.output_partitions)
    save_report(not_converged_report, cfg.output_not_converged, "latest_interval_date", cfg.output_partitions)
    save_report(full_detail_report,   cfg.output_full_detail,   "interval_end_date",    cfg.output_partitions)

    # ── Summary ───────────────────────────────────────────────────────
    total_pairs     = convergence_df.select("parameter", "label").distinct().count()
    converged_count = converged_report.count()

    logger.info("=" * 60)
    logger.info("PROMPT CONVERGENCE DETECTION — SUMMARY")
    logger.info("=" * 60)
    logger.info("Total (parameter, label) pairs  : %d", total_pairs)
    logger.info("Converged                        : %d", converged_count)
    logger.info("Not yet converged                : %d", total_pairs - converged_count)
    logger.info("Volume interval size             : %d records", cfg.volume_interval_size)
    logger.info(
        "Convergence threshold            : |moving residual| < %.1f pp "
        "for %d consecutive intervals",
        cfg.convergence_threshold,
        cfg.consecutive_threshold,
    )
    logger.info("=" * 60)

    if converged_count > 0:
        logger.info(
            "Converged pairs below %.0f%% accuracy (requiring refinement):",
            cfg.accuracy_threshold,
        )
        (
            converged_report
            .filter(F.col("accuracy_at_convergence") < cfg.accuracy_threshold)
            .show(50, truncate=False)
        )

    convergence_df.unpersist()
    spark.stop()
    logger.info("Pipeline complete.")


# ── CLI / Cradle job entry point ──────────────────────────────────────────────

def parse_args(argv: Optional[list[str]] = None) -> PipelineConfig:
    """
    Parse command-line arguments.
    All paths and algorithm parameters can be overridden at Cradle
    job-submission time via --key value flags.

    Example Cradle invocation:
        spark-submit convergence_logic.py \
            --input-path          s3://bucket/consensus/2026-04-08/*.tsv \
            --output-converged    s3://bucket/reports/converged \
            --output-not-converged s3://bucket/reports/not_converged \
            --output-full-detail  s3://bucket/reports/full_detail \
            --min-label-volume    200
    """
    p = argparse.ArgumentParser(
        prog="convergence_logic",
        description="Prompt Convergence Detection Pipeline (Cradle / PySpark)",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )

    # I/O
    p.add_argument("--input-path",           required=True,  help="S3/HDFS path to input TSV(s)")
    p.add_argument("--output-converged",     required=True,  help="Output path for converged report")
    p.add_argument("--output-not-converged", required=True,  help="Output path for not-converged report")
    p.add_argument("--output-full-detail",   required=True,  help="Output path for full-detail report")

    # Algorithm
    p.add_argument("--volume-interval-size",  type=int,   default=30,   help="Records per volume interval")
    p.add_argument("--ma-window",             type=int,   default=5,    help="Moving-average window (# intervals)")
    p.add_argument("--residual-window",       type=int,   default=2,    help="Moving-residual window (# intervals)")
    p.add_argument("--consecutive-threshold", type=int,   default=5,    help="Consecutive below-threshold intervals required")
    p.add_argument("--convergence-threshold", type=float, default=1.0,  help="|moving residual| threshold (percentage points)")
    p.add_argument("--accuracy-threshold",    type=float, default=98.0, help="Accuracy %% below which → Pull prompt")
    p.add_argument("--min-label-volume",      type=int,   default=0,    help="Min total records per (param,label); 0 = no filter")

    # Output
    p.add_argument("--output-partitions",     type=int,   default=1,    help="CSV partitions per report")

    a = p.parse_args(argv)
    return PipelineConfig(
        input_path            = a.input_path,
        output_converged      = a.output_converged,
        output_not_converged  = a.output_not_converged,
        output_full_detail    = a.output_full_detail,
        volume_interval_size  = a.volume_interval_size,
        ma_window             = a.ma_window,
        residual_window       = a.residual_window,
        consecutive_threshold = a.consecutive_threshold,
        convergence_threshold = a.convergence_threshold,
        accuracy_threshold    = a.accuracy_threshold,
        min_label_volume      = a.min_label_volume,
        output_partitions     = a.output_partitions,
    )


def main() -> None:
    cfg = parse_args()
    run(cfg)


if __name__ == "__main__":
    main()
