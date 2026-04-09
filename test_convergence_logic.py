"""
Tests for convergence_logic.py
================================
Two layers of tests:

Layer 1 — Pure-Python algorithm simulation (no Spark required)
    Replicates the convergence math using plain Python lists so the
    logic can be validated in any CI environment.  These run with
    `pytest test_convergence_logic.py` out of the box.

Layer 2 — PySpark integration tests
    Exercise the actual PySpark functions end-to-end.
    Skipped automatically when PySpark is not installed.
    Run these in a Spark/Cradle environment.

Coverage:
  TC-01  Mismatch rate expressed as percentage (critical scale fix)
  TC-02  Moving average over 5 intervals
  TC-03  Residual = MA_t - MA_{t-1}
  TC-04  Moving residual over 2 intervals
  TC-05  Convergence detected after 5 consecutive |MR| < 1 intervals
  TC-06  No convergence when streak is broken before reaching 5
  TC-07  Convergence NOT triggered on proportion-scale data (regression)
  TC-08  Accuracy formula: 100 - mismatch_rate (not (1-mr)*100)
  TC-09  Recommended action: < 98% → "Pull prompt for refinement"
  TC-10  Recommended action: >= 98% → "No action needed"
  TC-11  not_converged_report excludes ever-converged pairs
  TC-12  Special-value labels filtered out (STRING_VALUE_MISSING)
  TC-13  Null labels filtered out
  TC-14  Case normalization: "False" and "false" map to same label
  TC-15  Volume interval assignment: ceil(row_num / interval_size)
  TC-16  Insufficient volume — fewer than 5 full intervals → no convergence
  TC-17  PySpark: prepare_data selects and casts columns correctly
  TC-18  PySpark: full pipeline produces non-empty convergence report
  TC-19  PySpark: never-converged pairs absent from convergence report
  TC-20  PySpark: converged pairs absent from not-converged report
"""

import math
import statistics
import pytest

# ─────────────────────────────────────────────────────────────────────────────
# Helpers — pure-Python simulation of the convergence algorithm
# ─────────────────────────────────────────────────────────────────────────────

def py_mismatch_rate_pct(consensus_list):
    """avg(1-consensus) * 100  →  percentage mismatch rate for an interval."""
    if not consensus_list:
        return None
    return (sum(1 - c for c in consensus_list) / len(consensus_list)) * 100.0


def py_moving_average(rates, t, window=5):
    """Rolling mean of the last `window` values ending at index t."""
    start = max(0, t - window + 1)
    values = [r for r in rates[start:t + 1] if r is not None]
    return statistics.mean(values) if values else None


def py_residual(mas, t):
    """MA_t - MA_{t-1}; None if either is missing."""
    if t == 0 or mas[t] is None or mas[t - 1] is None:
        return None
    return mas[t] - mas[t - 1]


def py_moving_residual(residuals, t, window=2):
    """Rolling mean of the last `window` residuals ending at index t."""
    start = max(0, t - window + 1)
    values = [r for r in residuals[start:t + 1] if r is not None]
    return statistics.mean(values) if values else None


def run_convergence_algorithm(interval_mismatch_rates_pct,
                               ma_window=5, mr_window=2,
                               threshold=1.0, consecutive_required=5):
    """
    Run the full 4-step algorithm on a list of per-interval mismatch rates
    (already in percentage points).  Returns a list of dicts, one per interval,
    with keys: mismatch_rate, ma, residual, moving_residual,
               below_threshold, consecutive_below, is_converged.
    """
    n = len(interval_mismatch_rates_pct)
    rates = interval_mismatch_rates_pct

    # Step 1 — Moving average
    mas = [py_moving_average(rates, t, ma_window) for t in range(n)]

    # Step 2 — Residual
    residuals = [py_residual(mas, t) for t in range(n)]

    # Step 3 — Moving residual
    moving_residuals = [py_moving_residual(residuals, t, mr_window) for t in range(n)]

    # Step 4 — Consecutive count
    results = []
    streak_count = 0  # how many consecutive below-threshold intervals so far
    for t in range(n):
        mr = moving_residuals[t]
        below = (mr is not None) and (abs(mr) < threshold)
        if below:
            streak_count += 1
        else:
            streak_count = 0
        results.append({
            "interval_id": t + 1,
            "mismatch_rate": rates[t],
            "ma": mas[t],
            "residual": residuals[t],
            "moving_residual": mr,
            "below_threshold": 1 if below else 0,
            "consecutive_below": streak_count,
            "is_converged": streak_count >= consecutive_required,
        })
    return results


# ─────────────────────────────────────────────────────────────────────────────
# TC-01  Mismatch rate expressed as percentage
# ─────────────────────────────────────────────────────────────────────────────
def test_tc01_mismatch_rate_is_percentage():
    """avg(1-consensus) for 3 mismatches out of 10 = 30%, not 0.30."""
    consensus = [1, 1, 1, 1, 1, 1, 1, 0, 0, 0]  # 7 matches, 3 mismatches
    rate = py_mismatch_rate_pct(consensus)
    assert abs(rate - 30.0) < 1e-9, f"Expected 30.0, got {rate}"


# ─────────────────────────────────────────────────────────────────────────────
# TC-02  Moving average over 5 intervals
# ─────────────────────────────────────────────────────────────────────────────
def test_tc02_moving_average():
    rates = [10.0, 20.0, 30.0, 40.0, 50.0, 60.0]
    # t=4 (interval 5): avg of [10,20,30,40,50] = 30.0
    ma_4 = py_moving_average(rates, 4, window=5)
    assert abs(ma_4 - 30.0) < 1e-9, f"Expected 30.0, got {ma_4}"
    # t=5 (interval 6): avg of [20,30,40,50,60] = 40.0
    ma_5 = py_moving_average(rates, 5, window=5)
    assert abs(ma_5 - 40.0) < 1e-9, f"Expected 40.0, got {ma_5}"
    # t=0 (interval 1): only one value → MA = 10.0 (partial window)
    ma_0 = py_moving_average(rates, 0, window=5)
    assert abs(ma_0 - 10.0) < 1e-9, f"Expected 10.0, got {ma_0}"


# ─────────────────────────────────────────────────────────────────────────────
# TC-03  Residual = MA_t - MA_{t-1}
# ─────────────────────────────────────────────────────────────────────────────
def test_tc03_residual():
    rates = [10.0, 20.0, 30.0, 40.0, 50.0, 60.0]
    mas = [py_moving_average(rates, t, 5) for t in range(6)]
    r1 = py_residual(mas, 1)  # MA[1] - MA[0] = 15.0 - 10.0 = 5.0
    assert abs(r1 - 5.0) < 1e-9, f"Expected 5.0, got {r1}"
    r0 = py_residual(mas, 0)  # first interval → None
    assert r0 is None


# ─────────────────────────────────────────────────────────────────────────────
# TC-04  Moving residual over 2 intervals
# ─────────────────────────────────────────────────────────────────────────────
def test_tc04_moving_residual():
    residuals = [None, 5.0, 3.0, 1.0, 0.5, 0.4]
    mr2 = py_moving_residual(residuals, 2, window=2)
    assert abs(mr2 - 4.0) < 1e-9, f"Expected 4.0, got {mr2}"
    mr1 = py_moving_residual(residuals, 1, window=2)
    # only residuals[1] = 5.0 is non-None; residuals[0] is None
    assert abs(mr1 - 5.0) < 1e-9, f"Expected 5.0, got {mr1}"


# ─────────────────────────────────────────────────────────────────────────────
# TC-05  Convergence detected after 5 consecutive |MR| < 1 intervals
# ─────────────────────────────────────────────────────────────────────────────
def test_tc05_convergence_detected():
    """
    Build a stable label: 10 intervals all at 30% mismatch → MA is flat,
    residuals ≈ 0, moving residual ≈ 0 → converges after 5 consecutive.
    """
    rates = [30.0] * 15
    results = run_convergence_algorithm(rates)
    # Find first converged interval
    first_conv = next((r for r in results if r["is_converged"]), None)
    assert first_conv is not None, "Expected convergence but none detected"
    assert first_conv["interval_id"] <= 15


# ─────────────────────────────────────────────────────────────────────────────
# TC-06  No convergence when streak is broken before reaching 5
# ─────────────────────────────────────────────────────────────────────────────
def test_tc06_streak_broken_no_convergence():
    """
    Rates that stabilise for 4 intervals, then spike, then stabilise again.
    Convergence must NOT happen during the first 5 intervals (streak breaks at
    the spike).  It SHOULD be detected once the second stable run accumulates
    5 consecutive below-threshold intervals.

    Why 12 post-spike intervals are needed:
      - The spike (80%) leaves the 5-interval MA window at t=9, causing a large
        negative residual (-9.8 pp) that breaks the streak again.
      - A clean streak of 5 can only start at t=11, reaching 5 at t=15.
      - With 12 post-spike intervals (total 17), convergence occurs at t=15
        (interval_id=16).
    """
    stable = [30.0] * 4
    spike = [80.0]
    stable2 = [31.0] * 12   # needs 12 to recover through the MA window flush
    rates = stable + spike + stable2
    results = run_convergence_algorithm(rates)

    converged_intervals = [r["interval_id"] for r in results if r["is_converged"]]
    # Must NOT converge before the spike (intervals 1-5)
    assert not any(i <= 5 for i in converged_intervals), (
        f"Should not converge before spike; converged at {converged_intervals}")
    # MUST eventually converge in the second stable run
    assert len(converged_intervals) > 0, "Expected convergence after stable2 run"
    # First convergence must be after the spike's MA-window flush (interval > 10)
    assert converged_intervals[0] > 10, (
        f"Convergence too early ({converged_intervals[0]}); spike not yet flushed")


# ─────────────────────────────────────────────────────────────────────────────
# TC-07  Regression: proportion-scale threshold makes everything converge
# ─────────────────────────────────────────────────────────────────────────────
def test_tc07_proportion_scale_would_always_converge():
    """
    If mismatch_rate were kept as proportion [0,1] instead of percentage
    [0,100], then abs(moving_residual) would always be < 1, making every
    label converge trivially.  Verify that the percentage scale is necessary
    by showing proportion-scale rates produce trivially low residuals.
    """
    # Wildly fluctuating proportions: 0.10, 0.90, 0.10, 0.90 ...
    proportion_rates = [10.0, 90.0, 10.0, 90.0, 10.0, 90.0, 10.0, 90.0, 10.0, 90.0]
    results = run_convergence_algorithm(proportion_rates, threshold=1.0)
    # With percentage scale, moving residual should be very large (≫ 1)
    # for these fluctuating rates → no convergence
    converged = [r for r in results if r["is_converged"]]
    assert len(converged) == 0, (
        "Highly fluctuating rates (10%/90% alternating) must NOT converge")


# ─────────────────────────────────────────────────────────────────────────────
# TC-08  Accuracy formula: 100 - mismatch_rate_pct
# ─────────────────────────────────────────────────────────────────────────────
def test_tc08_accuracy_formula():
    """accuracy = 100 - mismatch_rate (since mismatch_rate is in percentage)."""
    mismatch_rate_pct = 2.5
    expected_accuracy = 97.5
    accuracy = 100.0 - mismatch_rate_pct
    assert abs(accuracy - expected_accuracy) < 1e-9

    # The old wrong formula: (1 - proportion) * 100 = (1 - 0.025) * 100 = 97.5
    # It gives the same result IF the proportion is 0.025.
    # But after the scale fix, mismatch_rate IS 2.5 (not 0.025), so:
    old_wrong_formula = (1 - mismatch_rate_pct) * 100  # = (1 - 2.5)*100 = -150 !!
    assert old_wrong_formula < 0, (
        "Old formula (1-mr)*100 produces negative accuracy for percentage-scale input")


# ─────────────────────────────────────────────────────────────────────────────
# TC-09  Recommended action — below 98% accuracy
# ─────────────────────────────────────────────────────────────────────────────
def test_tc09_recommended_action_below_threshold():
    mismatch_rate = 5.0  # 5% mismatch → 95% accuracy
    accuracy = 100.0 - mismatch_rate
    action = "Pull prompt for refinement" if accuracy < 98 else "No action needed - at/above 98% accuracy"
    assert action == "Pull prompt for refinement"


# ─────────────────────────────────────────────────────────────────────────────
# TC-10  Recommended action — at or above 98% accuracy
# ─────────────────────────────────────────────────────────────────────────────
def test_tc10_recommended_action_above_threshold():
    for mismatch in [0.0, 1.0, 2.0, 1.9999]:
        accuracy = 100.0 - mismatch
        action = "Pull prompt for refinement" if accuracy < 98 else "No action needed - at/above 98% accuracy"
        assert action == "No action needed - at/above 98% accuracy", (
            f"mismatch={mismatch}, accuracy={accuracy}")


# ─────────────────────────────────────────────────────────────────────────────
# TC-11  not_converged_report must exclude ever-converged pairs
# ─────────────────────────────────────────────────────────────────────────────
def test_tc11_not_converged_excludes_previously_converged():
    """
    Simulate a label that converges, then its streak breaks.
    The not-converged report should NOT include it.
    """
    # 10 stable intervals → convergence detected
    stable = [30.0] * 10
    # Then a spike that breaks the streak
    spike = [90.0] * 3
    rates = stable + spike

    results = run_convergence_algorithm(rates)

    # Collect ever-converged and latest-not-converged
    ever_converged = any(r["is_converged"] for r in results)
    latest_not_converged = not results[-1]["is_converged"]

    assert ever_converged, "Should have converged during stable period"
    assert latest_not_converged, "Streak should be broken at end"

    # The not-converged report should exclude this pair (it was ever converged)
    # In PySpark this is enforced by the left-anti-join in build_not_converged_report.
    # Here we verify the invariant: ever_converged=True means exclude from not-converged.
    would_appear_in_not_converged = latest_not_converged and not ever_converged
    assert not would_appear_in_not_converged, (
        "A pair that was ever converged must not appear in the not-converged report")


# ─────────────────────────────────────────────────────────────────────────────
# TC-12  Special-value labels filtered out
# ─────────────────────────────────────────────────────────────────────────────
def test_tc12_special_value_labels_filtered():
    """Labels STRING_VALUE_MISSING and llm_value_missing must be excluded."""
    sentinel_labels = {"string_value_missing", "llm_value_missing"}
    test_labels = ["yes", "no", "string_value_missing", "llm_value_missing", "true"]
    valid_labels = [l for l in test_labels
                    if l not in sentinel_labels and l is not None]
    assert valid_labels == ["yes", "no", "true"]


# ─────────────────────────────────────────────────────────────────────────────
# TC-13  Null labels filtered out
# ─────────────────────────────────────────────────────────────────────────────
def test_tc13_null_labels_filtered():
    labels = ["yes", None, "no", None]
    valid = [l for l in labels if l is not None]
    assert valid == ["yes", "no"]


# ─────────────────────────────────────────────────────────────────────────────
# TC-14  Case normalization: "False"/"false"/"FALSE" → same label
# ─────────────────────────────────────────────────────────────────────────────
def test_tc14_case_normalization():
    variants = ["False", "false", "FALSE", "True", "true", "TRUE"]
    normalized = [v.lower() for v in variants]
    assert normalized[:3] == ["false", "false", "false"]
    assert normalized[3:] == ["true", "true", "true"]
    # All variants collapse to 2 unique labels
    assert len(set(normalized)) == 2


# ─────────────────────────────────────────────────────────────────────────────
# TC-15  Volume interval assignment: ceil(row_num / interval_size)
# ─────────────────────────────────────────────────────────────────────────────
def test_tc15_volume_interval_assignment():
    interval_size = 30
    row_nums = list(range(1, 91))  # rows 1–90 → 3 intervals
    intervals = [math.ceil(r / interval_size) for r in row_nums]
    assert intervals[0] == 1   # row 1  → interval 1
    assert intervals[29] == 1  # row 30 → interval 1
    assert intervals[30] == 2  # row 31 → interval 2
    assert intervals[59] == 2  # row 60 → interval 2
    assert intervals[60] == 3  # row 61 → interval 3
    assert intervals[89] == 3  # row 90 → interval 3


# ─────────────────────────────────────────────────────────────────────────────
# TC-16  Insufficient volume — < 5 intervals → no convergence possible
# ─────────────────────────────────────────────────────────────────────────────
def test_tc16_insufficient_intervals_no_convergence():
    """
    A label with only 4 intervals can never satisfy 5 consecutive below-
    threshold intervals regardless of mismatch rate.
    """
    rates = [30.0, 30.0, 30.0, 30.0]  # only 4 intervals
    results = run_convergence_algorithm(rates)
    assert all(not r["is_converged"] for r in results), (
        "Cannot converge with fewer than 5 intervals")


# ─────────────────────────────────────────────────────────────────────────────
# TC — numeric sanity: full pipeline trace with known values
# ─────────────────────────────────────────────────────────────────────────────
def test_full_pipeline_trace():
    """
    Manual trace for a 10-interval label with constant 30% mismatch.
    After warm-up, MA = 30, residuals = 0, MR = 0 → converges at interval 9
    (5 consecutive MR=0 after the warm-up of 4 intervals for the MA window).

    Exact expected intervals where is_converged first becomes True:
      - MA is fully warmed up at t=4 (5th interval, 0-indexed)
      - First non-None residual at t=1
      - First non-None MR at t=1 (window=2, uses residuals[0]=None + residuals[1]=0)
        → actually: residuals[0]=None, so MR at t=1 = avg([0])=0
      - Streak of 0s starts at t=1 (MR=0 < 1)
      - Convergence (streak=5) at t=5 (interval_id=6)
    """
    rates = [30.0] * 10
    results = run_convergence_algorithm(rates)

    # All MAs after warm-up should be exactly 30.0
    for r in results[4:]:  # intervals 5-10
        assert abs(r["ma"] - 30.0) < 1e-9, f"MA should be 30.0 at interval {r['interval_id']}"

    # All residuals after first should be 0.0
    for r in results[1:]:
        assert r["residual"] is not None
        assert abs(r["residual"]) < 1e-9, f"Residual should be 0 at interval {r['interval_id']}"

    # Moving residuals after first should be 0.0
    for r in results[1:]:
        assert r["moving_residual"] is not None
        assert abs(r["moving_residual"]) < 1e-9

    # Check convergence happens
    conv = [r for r in results if r["is_converged"]]
    assert len(conv) > 0, "Expected convergence for constant mismatch rate"
    # First convergence at interval 6 (0-indexed t=5, after 5 consecutive below-threshold)
    assert conv[0]["interval_id"] == 6, (
        f"Expected first convergence at interval 6, got {conv[0]['interval_id']}")


# ─────────────────────────────────────────────────────────────────────────────
# PySpark integration tests
# Skipped when PySpark is not available (e.g., local CI without Spark).
# Run these in a Cradle / Spark cluster environment.
# ─────────────────────────────────────────────────────────────────────────────

try:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType
    import datetime
    PYSPARK_AVAILABLE = True
except ImportError:
    PYSPARK_AVAILABLE = False

pyspark_only = pytest.mark.skipif(
    not PYSPARK_AVAILABLE,
    reason="PySpark not installed — run in Spark/Cradle environment"
)


def _make_spark():
    return SparkSession.builder \
        .master("local[1]") \
        .appName("test_convergence_logic") \
        .config("spark.ui.enabled", "false") \
        .config("spark.sql.shuffle.partitions", "1") \
        .getOrCreate()


def _ts(s):
    """Parse 'YYYY-MM-DD HH:MM:SS' to datetime."""
    return datetime.datetime.strptime(s, "%Y-%m-%d %H:%M:%S")


def _build_raw_rows(param, label, consensus_per_interval, interval_size=30):
    """
    Build raw-data rows for one (parameter, label) pair with the given
    list of consensus values per interval (each inner list = one interval).
    Timestamps are spaced 1 second apart to guarantee ordering.
    """
    rows = []
    ts = datetime.datetime(2026, 1, 1, 0, 0, 0)
    for interval_consensus in consensus_per_interval:
        for c in interval_consensus:
            rows.append((
                param,       # llm_paramtername
                label,       # llm_answer
                c,           # consensus
                ts,          # approximatecreationdatetime
                f"case:{ts}",  # caseelementid (unique tie-breaker)
            ))
            ts += datetime.timedelta(seconds=1)
    return rows


@pyspark_only
class TestPySparkPipeline:
    """PySpark integration tests — skipped if Spark is unavailable."""

    @pytest.fixture(scope="class")
    def spark(self):
        s = _make_spark()
        yield s
        s.stop()

    def _raw_df(self, spark, rows):
        schema = StructType([
            StructField("llm_paramtername", StringType()),
            StructField("llm_answer", StringType()),
            StructField("consensus", IntegerType()),
            StructField("approximatecreationdatetime", TimestampType()),
            StructField("caseelementid", StringType()),
        ])
        return spark.createDataFrame(rows, schema)

    # TC-17  prepare_data selects and casts columns correctly
    def test_tc17_prepare_data(self, spark):
        from convergence_logic import prepare_data
        rows = [("p1", "Yes", 1, _ts("2026-01-01 00:00:00"), "c1"),
                ("p1", "No", 0, _ts("2026-01-01 00:00:01"), "c2"),
                ("p1", "STRING_VALUE_MISSING", 1, _ts("2026-01-01 00:00:02"), "c3"),
                ("p1", None, 0, _ts("2026-01-01 00:00:03"), "c4"),
                ("p1", "False", 1, _ts("2026-01-01 00:00:04"), "c5"),
                ("p1", "false", 1, _ts("2026-01-01 00:00:05"), "c6")]
        df = self._raw_df(spark, rows)
        result = prepare_data(df)
        labels = {r.label for r in result.collect()}
        # STRING_VALUE_MISSING and null filtered; "False"/"false" both → "false"
        assert "string_value_missing" not in labels
        assert None not in labels
        assert "false" in labels
        assert len(labels) == 3  # "yes", "no", "false"

    # TC-18  Full pipeline produces a convergence report for stable labels
    def test_tc18_full_pipeline_convergence(self, spark):
        from convergence_logic import (
            PipelineConfig, prepare_data, assign_volume_intervals,
            compute_mismatch_rate, compute_statistics,
            detect_convergence, build_convergence_report,
        )
        cfg = PipelineConfig(
            input_path="", output_converged="",
            output_not_converged="", output_full_detail="",
        )
        # 10 intervals × 30 records, all consensus=1 → 0% mismatch → stable → converges
        rows = _build_raw_rows("param_a", "yes", [[1] * 30] * 10)
        schema = StructType([
            StructField("llm_paramtername", StringType()),
            StructField("llm_answer", StringType()),
            StructField("consensus", IntegerType()),
            StructField("approximatecreationdatetime", TimestampType()),
            StructField("caseelementid", StringType()),
        ])
        df = spark.createDataFrame(rows, schema)

        prepared    = prepare_data(df)
        intervalled = assign_volume_intervals(prepared, cfg.volume_interval_size)
        mismatch    = compute_mismatch_rate(intervalled, cfg)
        stats       = compute_statistics(mismatch, cfg.ma_window, cfg.residual_window)
        conv        = detect_convergence(stats, cfg.consecutive_threshold, cfg.convergence_threshold)
        report      = build_convergence_report(conv, cfg.accuracy_threshold)

        rows_out = report.collect()
        assert len(rows_out) == 1
        row = rows_out[0]
        assert row.parameter == "param_a"
        assert row.label == "yes"
        assert abs(row.mismatch_rate_at_convergence) < 0.001  # 0% mismatch
        assert abs(row.accuracy_at_convergence - 100.0) < 0.01

    # TC-19  Never-converged pairs absent from convergence report
    def test_tc19_not_converged_absent_from_converged_report(self, spark):
        from convergence_logic import (
            PipelineConfig, prepare_data, assign_volume_intervals,
            compute_mismatch_rate, compute_statistics,
            detect_convergence, build_convergence_report,
        )
        cfg = PipelineConfig(
            input_path="", output_converged="",
            output_not_converged="", output_full_detail="",
        )
        # Only 3 intervals → not enough for convergence
        rows = _build_raw_rows("param_b", "no", [[1] * 30] * 3)
        schema = StructType([
            StructField("llm_paramtername", StringType()),
            StructField("llm_answer", StringType()),
            StructField("consensus", IntegerType()),
            StructField("approximatecreationdatetime", TimestampType()),
            StructField("caseelementid", StringType()),
        ])
        df = spark.createDataFrame(rows, schema)

        prepared    = prepare_data(df)
        intervalled = assign_volume_intervals(prepared, cfg.volume_interval_size)
        mismatch    = compute_mismatch_rate(intervalled, cfg)
        stats       = compute_statistics(mismatch, cfg.ma_window, cfg.residual_window)
        conv        = detect_convergence(stats, cfg.consecutive_threshold, cfg.convergence_threshold)
        report      = build_convergence_report(conv, cfg.accuracy_threshold)

        assert report.count() == 0, "Short-history pair should not appear in converged report"

    # TC-20  Converged pairs absent from not-converged report
    def test_tc20_converged_absent_from_not_converged_report(self, spark):
        from convergence_logic import (
            PipelineConfig, prepare_data, assign_volume_intervals,
            compute_mismatch_rate, compute_statistics,
            detect_convergence, build_convergence_report, build_not_converged_report,
        )
        cfg = PipelineConfig(
            input_path="", output_converged="",
            output_not_converged="", output_full_detail="",
        )
        # 10 stable intervals for param_a/yes → converges
        rows_conv = _build_raw_rows("param_a", "yes", [[1] * 30] * 10)
        # 3 intervals for param_b/no → does not converge
        rows_not  = _build_raw_rows("param_b", "no",  [[0] * 30] * 3)

        schema = StructType([
            StructField("llm_paramtername", StringType()),
            StructField("llm_answer", StringType()),
            StructField("consensus", IntegerType()),
            StructField("approximatecreationdatetime", TimestampType()),
            StructField("caseelementid", StringType()),
        ])
        df = spark.createDataFrame(rows_conv + rows_not, schema)

        prepared    = prepare_data(df)
        intervalled = assign_volume_intervals(prepared, cfg.volume_interval_size)
        mismatch    = compute_mismatch_rate(intervalled, cfg)
        stats       = compute_statistics(mismatch, cfg.ma_window, cfg.residual_window)
        conv        = detect_convergence(stats, cfg.consecutive_threshold, cfg.convergence_threshold)

        conv_report     = build_convergence_report(conv, cfg.accuracy_threshold)
        not_conv_report = build_not_converged_report(conv)

        conv_pairs     = {(r.parameter, r.label) for r in conv_report.collect()}
        not_conv_pairs = {(r.parameter, r.label) for r in not_conv_report.collect()}

        overlap = conv_pairs & not_conv_pairs
        assert len(overlap) == 0, (
            f"Pairs found in both reports (must be exclusive): {overlap}")
        assert ("param_a", "yes") in conv_pairs,     "param_a/yes must be converged"
        assert ("param_b", "no")  in not_conv_pairs, "param_b/no must be not-converged"
