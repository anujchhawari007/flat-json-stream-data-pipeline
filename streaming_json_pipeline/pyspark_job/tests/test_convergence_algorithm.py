"""
Unit tests for convergence_algorithm.py

Uses a local SparkSession with a minimal synthetic dataset so the full
pipeline can be validated without any external dependencies.
"""

import pytest
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from convergence_algorithm import (
    DEFAULT_HYPERPARAMS,
    build_buckets,
    compute_bucket_metrics,
    compute_rolling_metrics,
    extract_convergence_events,
)


# ── Fixtures ────────────────────────────────────────────────────────────────

@pytest.fixture(scope="session")
def spark():
    sess = (
        SparkSession.builder
        .master("local[2]")
        .appName("test_convergence")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    sess.sparkContext.setLogLevel("ERROR")
    yield sess
    sess.stop()


def _make_params(**overrides):
    p = dict(DEFAULT_HYPERPARAMS)
    p.update(overrides)
    return p


def _make_rows(param: str, n: int, mismatch_pattern: list[int], base_dt=None):
    """
    Build n rows for one parameter.
    mismatch_pattern is cycled to fill n rows.
    """
    base_dt = base_dt or datetime(2024, 1, 1)
    rows = []
    for i in range(n):
        rows.append({
            "datetime":        base_dt + timedelta(hours=i),
            "parameter":       param,
            "parameter_value": float(i),
            "llm_value":       float(i) * 1.1,
            "queue":           "q1",
            "market":          "US",
            "mismatch":        mismatch_pattern[i % len(mismatch_pattern)],
        })
    return rows


# ── Tests ───────────────────────────────────────────────────────────────────

class TestBuildBuckets:

    def test_bucket_ids_assigned_correctly(self, spark):
        rows = _make_rows("p1", 90, [0])
        df   = spark.createDataFrame(rows)
        params = _make_params(bucket_size=30)

        result = build_buckets(df, params)

        # 90 rows / 30 = 3 buckets (ids 0, 1, 2)
        bucket_ids = sorted(
            [r.bucket_id for r in result.select("bucket_id").distinct().collect()]
        )
        assert bucket_ids == [0, 1, 2]

    def test_row_ordering_by_datetime_then_parameter_value(self, spark):
        # Two records with same datetime — lower parameter_value gets lower row_num
        rows = [
            {"datetime": datetime(2024, 1, 1), "parameter": "p1",
             "parameter_value": 5.0, "llm_value": 0.0, "queue": "q", "market": "US", "mismatch": 0},
            {"datetime": datetime(2024, 1, 1), "parameter": "p1",
             "parameter_value": 2.0, "llm_value": 0.0, "queue": "q", "market": "US", "mismatch": 0},
        ]
        df     = spark.createDataFrame(rows)
        result = build_buckets(df, _make_params(bucket_size=30))

        ordered = (
            result
            .orderBy("row_num")
            .select("parameter_value", "row_num")
            .collect()
        )
        assert ordered[0].parameter_value == 2.0
        assert ordered[1].parameter_value == 5.0


class TestComputeBucketMetrics:

    def test_drops_incomplete_buckets(self, spark):
        # 65 rows → 2 complete buckets of 30, 1 partial of 5 (dropped)
        rows   = _make_rows("p1", 65, [1])
        df     = spark.createDataFrame(rows)
        params = _make_params(bucket_size=30)

        bucketed = build_buckets(df, params)
        metrics  = compute_bucket_metrics(bucketed, params)

        bucket_ids = sorted([r.bucket_id for r in metrics.collect()])
        assert bucket_ids == [0, 1]

    def test_mismatch_rate_calculation(self, spark):
        # 30 rows: 15 mismatches → rate = 0.5
        pattern = [1] * 15 + [0] * 15
        rows    = _make_rows("p1", 30, pattern)
        df      = spark.createDataFrame(rows)
        params  = _make_params(bucket_size=30)

        bucketed = build_buckets(df, params)
        metrics  = compute_bucket_metrics(bucketed, params)

        row = metrics.collect()[0]
        assert abs(row.mismatch_rate - 0.5) < 1e-9

    def test_zero_mismatch_rate(self, spark):
        rows    = _make_rows("p1", 30, [0])
        df      = spark.createDataFrame(rows)
        params  = _make_params(bucket_size=30)
        bucketed = build_buckets(df, params)
        metrics  = compute_bucket_metrics(bucketed, params)

        assert metrics.collect()[0].mismatch_rate == 0.0


class TestComputeRollingMetrics:

    def _pipeline(self, spark, rows, params):
        df       = spark.createDataFrame(rows)
        bucketed = build_buckets(df, params)
        metrics  = compute_bucket_metrics(bucketed, params)
        return compute_rolling_metrics(metrics, params)

    def test_avg_mismatch_rate_single_bucket(self, spark):
        # Single complete bucket — avg must equal mismatch_rate
        rows   = _make_rows("p1", 30, [1] * 6 + [0] * 24)  # 6/30 = 0.2
        params = _make_params(bucket_size=30, avg_mismatch_window=5)
        result = self._pipeline(spark, rows, params)

        row = result.collect()[0]
        assert abs(row.avg_mismatch_rate - row.mismatch_rate) < 1e-9

    def test_residual_equals_zero_when_uniform_mismatch(self, spark):
        # All buckets have same mismatch_rate → residual = 0 everywhere
        rows   = _make_rows("p1", 150, [0] * 15 + [1] * 15)  # 0.5 rate always
        params = _make_params(bucket_size=30, avg_mismatch_window=5)
        result = self._pipeline(spark, rows, params)

        for row in result.collect():
            assert abs(row.residual) < 1e-9

    def test_within_threshold_flag(self, spark):
        # Uniform pattern → residual=0 → always within ±1%
        rows   = _make_rows("p1", 90, [0])
        params = _make_params(bucket_size=30, avg_mismatch_window=5,
                              avg_residual_window=2, convergence_threshold=0.01)
        result = self._pipeline(spark, rows, params)

        for row in result.collect():
            assert row.within_threshold == 1

    def test_not_within_threshold_when_large_residual(self, spark):
        # First 30 all mismatch=0, next 30 all mismatch=1 → big residual in bucket 1
        rows = _make_rows("p1", 30, [0]) + _make_rows(
            "p1", 30, [1], base_dt=datetime(2024, 2, 1)
        )
        params = _make_params(bucket_size=30, avg_mismatch_window=5,
                              avg_residual_window=2, convergence_threshold=0.01)

        df       = spark.createDataFrame(rows)
        bucketed = build_buckets(df, params)
        metrics  = compute_bucket_metrics(bucketed, params)
        result   = compute_rolling_metrics(metrics, params)

        rows_out = result.orderBy("bucket_id").collect()
        # Bucket 1 should have a non-zero residual and be outside threshold
        assert rows_out[1].within_threshold == 0


class TestExtractConvergenceEvents:

    def _full_pipeline(self, spark, rows, params):
        df       = spark.createDataFrame(rows)
        bucketed = build_buckets(df, params)
        metrics  = compute_bucket_metrics(bucketed, params)
        rolled   = compute_rolling_metrics(metrics, params)
        return extract_convergence_events(rolled, params)

    def test_converged_with_zero_mismatch(self, spark):
        # 6 complete buckets of all 0s — should converge
        rows   = _make_rows("p1", 180, [0])
        params = _make_params(bucket_size=30, avg_mismatch_window=5,
                              avg_residual_window=2, convergence_threshold=0.01,
                              consecutive_converged=2)
        result = self._full_pipeline(spark, rows, params)

        assert result.count() > 0

    def test_no_convergence_for_alternating_mismatch(self, spark):
        # Alternating high/low mismatch rates so residual swings ±
        # bucket 0: all 0s (rate=0), bucket 1: all 1s (rate=1), repeat
        rows = []
        for b in range(6):
            mm = 0 if b % 2 == 0 else 1
            rows += _make_rows(
                "p1", 30, [mm],
                base_dt=datetime(2024, 1, 1) + timedelta(days=b * 2)
            )
        params = _make_params(bucket_size=30, avg_mismatch_window=5,
                              avg_residual_window=2, convergence_threshold=0.01,
                              consecutive_converged=2)
        result = self._full_pipeline(spark, rows, params)
        assert result.count() == 0

    def test_hyperparams_written_to_output(self, spark):
        rows   = _make_rows("p1", 180, [0])
        params = _make_params(bucket_size=30, avg_mismatch_window=5,
                              avg_residual_window=2, convergence_threshold=0.01,
                              consecutive_converged=2)
        result = self._full_pipeline(spark, rows, params)

        if result.count() > 0:
            row = result.first()
            assert row.hp_bucket_size           == 30
            assert row.hp_avg_mismatch_window   == 5
            assert row.hp_avg_residual_window   == 2
            assert abs(row.hp_convergence_threshold - 0.01) < 1e-9
            assert row.hp_consecutive_converged == 2

    def test_multiple_parameters_converge_independently(self, spark):
        rows_p1 = _make_rows("param_A", 180, [0])
        rows_p2 = _make_rows("param_B", 180, [0])
        params  = _make_params(bucket_size=30, avg_mismatch_window=5,
                               avg_residual_window=2, convergence_threshold=0.01,
                               consecutive_converged=2)

        df       = spark.createDataFrame(rows_p1 + rows_p2)
        bucketed = build_buckets(df, params)
        metrics  = compute_bucket_metrics(bucketed, params)
        rolled   = compute_rolling_metrics(metrics, params)
        result   = extract_convergence_events(rolled, params)

        parameters = {r.parameter for r in result.select("parameter").collect()}
        assert "param_A" in parameters
        assert "param_B" in parameters

    def test_custom_hyperparams_larger_bucket(self, spark):
        # Experiment: bucket_size=60, everything else same
        rows   = _make_rows("p1", 360, [0])
        params = _make_params(bucket_size=60, avg_mismatch_window=5,
                              avg_residual_window=2, convergence_threshold=0.01,
                              consecutive_converged=2)
        result = self._full_pipeline(spark, rows, params)
        # Should still detect convergence; fewer but larger buckets
        assert result.count() > 0
        assert result.first().hp_bucket_size == 60
