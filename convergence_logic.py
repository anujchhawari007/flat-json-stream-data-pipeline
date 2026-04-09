"""
Prompt Convergence Detection Pipeline (PySpark / Cradle)
========================================================
Reads consensus data from a TSV file, applies the convergence detection
algorithm at the (parameter, label) level, and saves a date-wise report
of converged parameter-label pairs.

Convergence Algorithm (from promptConvergenceCriterion.md):
  1. Volume Interval  = 30 records per (parameter, label), sorted by creation date
  2. Mismatch Rate    = proportion of non-consensus records in each interval
                        expressed as a PERCENTAGE (0–100) so that the
                        convergence threshold of 1 means "< 1 percentage point"
  3. Moving Average   = 5-interval rolling mean of mismatch rate
  4. Residual         = MA_t - MA_{t-1}
  5. Moving Residual  = 2-interval rolling mean of residual
  6. Converged        = |moving residual| < 1 for 5 consecutive intervals

NOTE — scale convention:
  All mismatch rates, moving averages, residuals, and moving residuals are
  expressed in **percentage points** (e.g. 28.7, not 0.287).  The convergence
  threshold of 1 therefore means "the prompt's moving average shifted by less
  than 1 percentage point", which is the intended interpretation of the spec.
"""

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, DoubleType


def create_spark_session():
    """Create or retrieve the Spark session."""
    return SparkSession.builder \
        .appName("PromptConvergenceDetection") \
        .getOrCreate()


def load_data(spark, input_path):
    """
    Load the TSV consensus data.
    Adjust the path for your Cradle/S3 environment as needed.
    """
    df = spark.read.csv(
        input_path,
        sep="\t",
        header=True,
        inferSchema=True,
    )
    return df


def prepare_data(df):
    """
    Select relevant columns, cast types, and filter out rows where
    the label (llm_answer) is null or a known missing-value sentinel.

    Changes vs. original:
    - llm_answer is lower-cased so "False"/"false"/"FALSE" map to the same label.
    - caseelementid is kept as a tie-breaker for deterministic interval ordering
      when multiple records share the same creation timestamp (~8.8 rows per
      unique timestamp in the sample data).
    """
    df = df.select(
        F.col("llm_paramtername").alias("parameter"),
        F.lower(F.col("llm_answer")).alias("label"),
        F.col("consensus").cast(IntegerType()).alias("consensus"),
        F.col("approximatecreationdatetime").cast("timestamp").alias("created_at"),
        F.col("caseelementid").alias("case_element_id"),
    ).filter(
        (F.col("parameter").isNotNull())
        & (F.col("label").isNotNull())
        & (~F.col("label").isin("string_value_missing", "llm_value_missing"))
    )
    return df


def assign_volume_intervals(df, interval_size=30):
    """
    Assign each record to a volume interval of `interval_size` records
    within each (parameter, label) group, ordered by created_at.
    Interval numbering starts at 1.

    Secondary sort on case_element_id ensures deterministic ordering when
    multiple records share the same creation timestamp.
    """
    row_window = Window.partitionBy("parameter", "label") \
                       .orderBy("created_at", "case_element_id")

    df = df.withColumn("row_num", F.row_number().over(row_window))
    df = df.withColumn(
        "interval_id",
        F.ceil(F.col("row_num") / F.lit(interval_size)).cast(IntegerType()),
    )
    return df


def compute_mismatch_rate(df):
    """
    Compute the mismatch rate per (parameter, label, interval_id).

    mismatch = 1 - consensus  (consensus=1 → match, 0 → mismatch)
    mismatch_rate = avg(mismatch) * 100   → expressed in PERCENTAGE POINTS

    Expressing the rate as a percentage (0–100) is essential for the
    convergence threshold: the spec's "moving residual < 1" means
    "< 1 percentage point change", which is only meaningful at this scale.
    If the rate were kept as a proportion [0,1] the residual would always
    be < 1 and every label would appear converged almost immediately.
    """
    interval_df = df.groupBy("parameter", "label", "interval_id").agg(
        (F.avg(F.lit(1) - F.col("consensus")) * F.lit(100.0)).alias("mismatch_rate"),
        F.count("*").alias("interval_volume"),
        F.min("created_at").alias("interval_start"),
        F.max("created_at").alias("interval_end"),
    )
    return interval_df


def compute_moving_average(df, window_size=5):
    """
    Step 1: Compute the moving average of mismatch rate over the last
    `window_size` (5) intervals for each (parameter, label).

    ma_window_count < window_size indicates a warm-up interval (fewer than
    5 prior intervals available); these partial windows are included in the
    calculation but flagged for transparency.
    """
    ma_window = Window.partitionBy("parameter", "label") \
                      .orderBy("interval_id") \
                      .rowsBetween(-(window_size - 1), 0)

    df = df.withColumn(
        "ma_mismatch_rate",
        F.avg("mismatch_rate").over(ma_window),
    )
    df = df.withColumn(
        "ma_window_count",
        F.count("mismatch_rate").over(ma_window),
    )
    return df


def compute_residual(df):
    """
    Step 2: Residual_t = MA_t - MA_{t-1}
    """
    lag_window = Window.partitionBy("parameter", "label") \
                       .orderBy("interval_id")

    df = df.withColumn(
        "prev_ma",
        F.lag("ma_mismatch_rate", 1).over(lag_window),
    )
    df = df.withColumn(
        "residual",
        F.when(F.col("prev_ma").isNotNull(),
               F.col("ma_mismatch_rate") - F.col("prev_ma"))
         .otherwise(F.lit(None).cast(DoubleType())),
    )
    return df


def compute_moving_residual(df, window_size=2):
    """
    Step 3: Moving Residual = average of residuals over the past
    `window_size` (2) intervals.
    """
    mr_window = Window.partitionBy("parameter", "label") \
                      .orderBy("interval_id") \
                      .rowsBetween(-(window_size - 1), 0)

    df = df.withColumn(
        "moving_residual",
        F.avg("residual").over(mr_window),
    )
    return df


def detect_convergence(df, consecutive_required=5, threshold=1.0):
    """
    Step 4: A label is converged when |moving_residual| < `threshold`
    (default 1.0 percentage point) for `consecutive_required` (5)
    consecutive intervals.

    The absolute value is used because convergence means *stability* —
    both improving (negative residual) and worsening (positive residual)
    trends that exceed 1 pp indicate the prompt has not yet stabilised.

    Implementation uses a "streak-breaker" cumulative sum to count
    consecutive below-threshold intervals without non-SQL self-joins:
      1. streak_breaker  – running count of threshold-violation events;
                           increments every time below_threshold = 0.
      2. consecutive_below – cumulative sum of below_threshold within
                             each (parameter, label, streak_breaker) group.
      3. is_converged    – True when consecutive_below >= consecutive_required.

    Window frame is declared explicitly (unboundedPreceding → currentRow)
    to avoid relying on Spark's default RANGE frame.
    """
    df = df.withColumn(
        "below_threshold",
        F.when(
            (F.col("moving_residual").isNotNull())
            & (F.abs(F.col("moving_residual")) < F.lit(threshold)),
            F.lit(1),
        ).otherwise(F.lit(0)),
    )

    order_window = Window.partitionBy("parameter", "label") \
                         .orderBy("interval_id") \
                         .rowsBetween(Window.unboundedPreceding, Window.currentRow)

    df = df.withColumn(
        "streak_breaker",
        F.sum(
            F.when(F.col("below_threshold") == 0, F.lit(1)).otherwise(F.lit(0))
        ).over(order_window),
    )

    streak_window = Window.partitionBy("parameter", "label", "streak_breaker") \
                          .orderBy("interval_id") \
                          .rowsBetween(Window.unboundedPreceding, Window.currentRow)

    df = df.withColumn(
        "consecutive_below",
        F.sum("below_threshold").over(streak_window),
    )

    df = df.withColumn(
        "is_converged",
        F.col("consecutive_below") >= consecutive_required,
    )

    return df


def build_convergence_report(df):
    """
    Build the final convergence report:
    - For each (parameter, label), find the first interval where
      convergence was detected.
    - Compute the overall accuracy (100 - mismatch_rate_pct at convergence).
    - Determine the recommended action based on the 98% accuracy threshold.

    NOTE: mismatch_rate is in percentage points (0–100), so accuracy is
    computed as (100 - mismatch_rate), not (1 - mismatch_rate) * 100.
    """
    converged_df = df.filter(F.col("is_converged"))

    first_convergence_window = Window.partitionBy("parameter", "label") \
                                     .orderBy("interval_id")

    converged_df = converged_df.withColumn(
        "rank",
        F.row_number().over(first_convergence_window),
    ).filter(F.col("rank") == 1).drop("rank")

    converged_df = converged_df.withColumn(
        "accuracy_at_convergence",
        F.round(F.lit(100.0) - F.col("mismatch_rate"), 2),
    )

    converged_df = converged_df.withColumn(
        "recommended_action",
        F.when(
            F.col("accuracy_at_convergence") < 98,
            F.lit("Pull prompt for refinement"),
        ).otherwise(F.lit("No action needed - at/above 98% accuracy")),
    )

    converged_df = converged_df.withColumn(
        "convergence_date",
        F.to_date("interval_end"),
    )

    report = converged_df.select(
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

    return report


def build_not_converged_report(df):
    """
    Build a summary of (parameter, label) pairs that have NEVER converged.
    Shows the latest interval stats for monitoring purposes.

    Uses a left-anti-join against ever-converged pairs to ensure labels
    that previously converged but later broke their streak do not appear
    in both reports simultaneously.

    NOTE: mismatch_rate is in percentage points (0–100).
    """
    # Pairs that reached convergence at any interval
    ever_converged = df.filter(F.col("is_converged")) \
                       .select("parameter", "label") \
                       .distinct()

    # Latest interval per (parameter, label)
    max_interval_window = Window.partitionBy("parameter", "label") \
                                .orderBy(F.col("interval_id").desc())

    latest = df.withColumn(
        "rank", F.row_number().over(max_interval_window)
    ).filter(F.col("rank") == 1).drop("rank")

    # Keep only pairs that NEVER converged
    never_converged = latest.join(ever_converged, ["parameter", "label"], "left_anti")

    report = never_converged.select(
        "parameter",
        "label",
        F.to_date("interval_end").alias("latest_interval_date"),
        F.round("mismatch_rate", 4).alias("latest_mismatch_rate"),
        F.round(F.lit(100.0) - F.col("mismatch_rate"), 2).alias("latest_accuracy"),
        F.round("moving_residual", 4).alias("latest_moving_residual"),
        "interval_id",
        F.lit("Continue monitoring").alias("status"),
    )

    return report


def save_report(df, output_path, partition_col="convergence_date"):
    """
    Save the report partitioned by date for easy downstream consumption.
    Uses overwrite mode so re-runs replace previous output.
    """
    df.coalesce(1).write \
        .mode("overwrite") \
        .partitionBy(partition_col) \
        .option("header", "true") \
        .csv(output_path)


# ─────────────────────────────────────────────────────────────────────
# Main entry point
# ─────────────────────────────────────────────────────────────────────

def main():
    # ── Configuration ────────────────────────────────────────────────
    # Update these paths for your Cradle / S3 environment.
    INPUT_PATH = "8ed704a6-5bb7-4c8e-acc9-ee59f8804aca-0.tsv"
    OUTPUT_CONVERGED = "output/converged_parameters"
    OUTPUT_NOT_CONVERGED = "output/not_converged_parameters"
    OUTPUT_FULL_DETAIL = "output/convergence_full_detail"

    VOLUME_INTERVAL_SIZE = 30   # records per interval
    MA_WINDOW = 5               # moving average window (intervals)
    RESIDUAL_WINDOW = 2         # moving residual window (intervals)
    CONSECUTIVE_THRESHOLD = 5   # consecutive intervals below threshold
    CONVERGENCE_THRESHOLD = 1.0 # percentage points

    # ── Pipeline ─────────────────────────────────────────────────────
    spark = create_spark_session()

    # Load and prepare
    raw_df = load_data(spark, INPUT_PATH)
    prepared_df = prepare_data(raw_df)

    # Assign volume intervals
    interval_df = assign_volume_intervals(prepared_df, VOLUME_INTERVAL_SIZE)

    # Compute mismatch rate per interval (percentage points, 0–100)
    mismatch_df = compute_mismatch_rate(interval_df)

    # Step 1: Moving average
    ma_df = compute_moving_average(mismatch_df, MA_WINDOW)

    # Step 2: Residual
    residual_df = compute_residual(ma_df)

    # Step 3: Moving residual
    mr_df = compute_moving_residual(residual_df, RESIDUAL_WINDOW)

    # Step 4: Convergence detection
    convergence_df = detect_convergence(mr_df, CONSECUTIVE_THRESHOLD, CONVERGENCE_THRESHOLD)

    # Cache for reuse across reports
    convergence_df.cache()

    # ── Reports ──────────────────────────────────────────────────────
    # 1. Converged parameters — partitioned by convergence_date
    converged_report = build_convergence_report(convergence_df)
    save_report(converged_report, OUTPUT_CONVERGED, "convergence_date")

    # 2. Not-yet-converged parameters — partitioned by latest date
    not_converged_report = build_not_converged_report(convergence_df)
    save_report(not_converged_report, OUTPUT_NOT_CONVERGED, "latest_interval_date")

    # 3. Full detail — all intervals with convergence metrics
    full_detail = convergence_df.select(
        "parameter", "label", "interval_id",
        F.to_date("interval_start").alias("interval_start_date"),
        F.to_date("interval_end").alias("interval_end_date"),
        "interval_volume",
        F.round("mismatch_rate", 4).alias("mismatch_rate"),
        F.round("ma_mismatch_rate", 4).alias("ma_mismatch_rate"),
        F.round("residual", 4).alias("residual"),
        F.round("moving_residual", 4).alias("moving_residual"),
        "ma_window_count",
        "below_threshold",
        "consecutive_below",
        "is_converged",
    )
    save_report(full_detail, OUTPUT_FULL_DETAIL, "interval_end_date")

    # ── Summary to stdout ────────────────────────────────────────────
    total_pairs = convergence_df.select("parameter", "label").distinct().count()
    converged_count = converged_report.count()

    print("=" * 60)
    print("PROMPT CONVERGENCE DETECTION — SUMMARY")
    print("=" * 60)
    print(f"Total (parameter, label) pairs analyzed : {total_pairs}")
    print(f"Converged                               : {converged_count}")
    print(f"Not yet converged                       : {total_pairs - converged_count}")
    print(f"Volume interval size                    : {VOLUME_INTERVAL_SIZE} records")
    print(f"Convergence threshold                   : |moving residual| < {CONVERGENCE_THRESHOLD} pp "
          f"for {CONSECUTIVE_THRESHOLD} consecutive intervals")
    print("=" * 60)

    if converged_count > 0:
        print("\nConverged parameters requiring refinement (accuracy < 98%):")
        converged_report.filter(
            F.col("accuracy_at_convergence") < 98
        ).show(50, truncate=False)

    convergence_df.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
