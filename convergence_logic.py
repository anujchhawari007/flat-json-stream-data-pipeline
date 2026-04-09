"""
Prompt Convergence Detection Pipeline (PySpark / Cradle)
========================================================
Reads consensus data from a TSV file, applies the convergence detection
algorithm at the (parameter, label) level, and saves a date-wise report
of converged parameter-label pairs.

Convergence Algorithm (from promptConvergenceCriterion.md):
  1. Volume Interval  = 30 records per (parameter, label), sorted by creation date
  2. Mismatch Rate    = proportion of non-consensus records in each interval
  3. Moving Average   = 5-interval rolling mean of mismatch rate
  4. Residual         = MA_t - MA_{t-1}
  5. Moving Residual  = 2-interval rolling mean of residual
  6. Converged        = moving residual < 1 for 5 consecutive intervals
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
    the label (llm_answer) is null or missing.
    """
    df = df.select(
        F.col("llm_paramtername").alias("parameter"),
        F.col("llm_answer").alias("label"),
        F.col("consensus").cast(IntegerType()).alias("consensus"),
        F.col("approximatecreationdatetime").cast("timestamp").alias("created_at"),
        F.col("etl_run_date").alias("etl_run_date"),
    ).filter(
        (F.col("parameter").isNotNull())
        & (F.col("label").isNotNull())
        & (~F.col("label").isin("STRING_VALUE_MISSING", "llm_value_missing"))
    )
    return df


def assign_volume_intervals(df, interval_size=30):
    """
    Assign each record to a volume interval of `interval_size` records
    within each (parameter, label) group, ordered by created_at.
    Interval numbering starts at 1.
    """
    row_window = Window.partitionBy("parameter", "label") \
                       .orderBy("created_at")

    df = df.withColumn("row_num", F.row_number().over(row_window))
    df = df.withColumn(
        "interval_id",
        F.ceil(F.col("row_num") / F.lit(interval_size)).cast(IntegerType()),
    )
    return df


def compute_mismatch_rate(df):
    """
    Compute the mismatch rate per (parameter, label, interval_id).
    mismatch = 1 - consensus  (consensus=1 means match, 0 means mismatch)
    mismatch_rate = avg(mismatch) per interval
    Also capture the interval date range for reporting.
    """
    interval_df = df.groupBy("parameter", "label", "interval_id").agg(
        F.avg(F.lit(1) - F.col("consensus")).alias("mismatch_rate"),
        F.count("*").alias("interval_volume"),
        F.min("created_at").alias("interval_start"),
        F.max("created_at").alias("interval_end"),
    )
    return interval_df


def compute_moving_average(df, window_size=5):
    """
    Step 1: Compute the moving average of mismatch rate over the last
    `window_size` (5) intervals for each (parameter, label).
    """
    ma_window = Window.partitionBy("parameter", "label") \
                      .orderBy("interval_id") \
                      .rowsBetween(-(window_size - 1), 0)

    df = df.withColumn(
        "ma_mismatch_rate",
        F.avg("mismatch_rate").over(ma_window),
    )
    # Count how many intervals are available in the window so we can
    # flag intervals that don't yet have a full 5-interval window.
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


def detect_convergence(df, consecutive_required=5):
    """
    Step 4: A label is converged when the absolute value of the moving
    residual is < 1 (percentage point) for `consecutive_required` (5)
    consecutive intervals.

    Returns a DataFrame with a boolean `is_converged` flag per interval
    and the convergence date (interval_end of the interval where
    convergence was first detected).
    """
    # Flag each interval where |moving_residual| < 1
    df = df.withColumn(
        "below_threshold",
        F.when(
            (F.col("moving_residual").isNotNull())
            & (F.abs(F.col("moving_residual")) < 1),
            F.lit(1),
        ).otherwise(F.lit(0)),
    )

    # Count consecutive below-threshold intervals using a running sum
    # technique: create a group-breaker whenever below_threshold == 0.
    order_window = Window.partitionBy("parameter", "label") \
                         .orderBy("interval_id")

    df = df.withColumn(
        "streak_breaker",
        F.sum(
            F.when(F.col("below_threshold") == 0, F.lit(1)).otherwise(F.lit(0))
        ).over(order_window),
    )

    streak_window = Window.partitionBy("parameter", "label", "streak_breaker") \
                          .orderBy("interval_id")

    df = df.withColumn(
        "consecutive_below",
        F.sum("below_threshold").over(streak_window),
    )

    # Mark converged when consecutive count reaches the threshold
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
    - Compute the overall accuracy (1 - mismatch_rate at convergence).
    - Determine the recommended action based on the 98% accuracy threshold.
    """
    converged_df = df.filter(F.col("is_converged"))

    # First convergence point per (parameter, label)
    first_convergence_window = Window.partitionBy("parameter", "label") \
                                     .orderBy("interval_id")

    converged_df = converged_df.withColumn(
        "rank",
        F.row_number().over(first_convergence_window),
    ).filter(F.col("rank") == 1).drop("rank")

    converged_df = converged_df.withColumn(
        "accuracy_at_convergence",
        F.round((1 - F.col("mismatch_rate")) * 100, 2),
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
    Build a summary of (parameter, label) pairs that have NOT converged.
    Shows the latest interval stats for monitoring purposes.
    """
    # Get the max interval per (parameter, label)
    max_interval_window = Window.partitionBy("parameter", "label") \
                                .orderBy(F.col("interval_id").desc())

    latest = df.withColumn(
        "rank", F.row_number().over(max_interval_window)
    ).filter(F.col("rank") == 1).drop("rank")

    # Filter to only those that never converged
    never_converged = latest.filter(~F.col("is_converged"))

    report = never_converged.select(
        "parameter",
        "label",
        F.to_date("interval_end").alias("latest_interval_date"),
        F.round("mismatch_rate", 4).alias("latest_mismatch_rate"),
        F.round((1 - F.col("mismatch_rate")) * 100, 2).alias("latest_accuracy"),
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
    MA_WINDOW = 5               # moving average window
    RESIDUAL_WINDOW = 2         # moving residual window
    CONSECUTIVE_THRESHOLD = 5   # consecutive intervals below threshold

    # ── Pipeline ─────────────────────────────────────────────────────
    spark = create_spark_session()

    # Load and prepare
    raw_df = load_data(spark, INPUT_PATH)
    prepared_df = prepare_data(raw_df)

    # Assign volume intervals
    interval_df = assign_volume_intervals(prepared_df, VOLUME_INTERVAL_SIZE)

    # Compute mismatch rate per interval
    mismatch_df = compute_mismatch_rate(interval_df)

    # Step 1: Moving average
    ma_df = compute_moving_average(mismatch_df, MA_WINDOW)

    # Step 2: Residual
    residual_df = compute_residual(ma_df)

    # Step 3: Moving residual
    mr_df = compute_moving_residual(residual_df, RESIDUAL_WINDOW)

    # Step 4: Convergence detection
    convergence_df = detect_convergence(mr_df, CONSECUTIVE_THRESHOLD)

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
    print(f"Volume interval size                    : {VOLUME_INTERVAL_SIZE}")
    print(f"Convergence threshold                   : moving residual < 1 for {CONSECUTIVE_THRESHOLD} consecutive intervals")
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
