"""
test_flatten_json.py
---------------------
Unit tests for the JSON flattening logic in flatten_json.py.
Run with:  pytest pyspark_job/tests/test_flatten_json.py -v

Requires: pyspark, pytest

DA Fixes Applied:
    DA-14: Use json.dumps() instead of str() for test data serialisation.
           str(dict) produces Python repr (single quotes, True/None) which
           is not valid JSON — Spark infers schemas incorrectly from it.
"""

import json
import sys
import os

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    ArrayType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

# Make the parent module importable
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from flatten_json import fully_flatten, _sanitise_col


# ──────────────────────────────────────────────────────────────────────────────
# Spark session fixture
# ──────────────────────────────────────────────────────────────────────────────

@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("test-flatten-json")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


# ──────────────────────────────────────────────────────────────────────────────
# Tests — _sanitise_col
# ──────────────────────────────────────────────────────────────────────────────

class TestSanitiseCol:
    def test_plain_name(self):
        assert _sanitise_col("hello_world") == "hello_world"

    def test_dot_replaced(self):
        assert _sanitise_col("a.b.c") == "a_b_c"

    def test_spaces_replaced(self):
        assert _sanitise_col("first name") == "first_name"

    def test_special_chars(self):
        # @, #, $ → underscores; trailing ! → _ → stripped by .strip("_")
        assert _sanitise_col("col@#$name!") == "col___name"

    def test_leading_trailing_underscores_stripped(self):
        assert _sanitise_col("_col_") == "col"


# ──────────────────────────────────────────────────────────────────────────────
# Tests — fully_flatten
# ──────────────────────────────────────────────────────────────────────────────

class TestFullyFlatten:

    def test_flat_input_unchanged(self, spark):
        """A schema with no nesting should emerge identical."""
        data = [{"id": 1, "name": "Alice", "score": 99.5}]
        df = spark.createDataFrame(data)
        flat = fully_flatten(df)
        assert set(flat.columns) == {"id", "name", "score"}
        assert flat.count() == 1

    def test_column_name_collision_deduped(self, spark):
        """DA-05: Top-level 'user_id' and struct 'user.id' both flatten to 'user_id'.
        _dedup_columns must rename the second occurrence to 'user_id_1'."""
        data = [{"user_id": 1, "user": {"id": 2, "name": "Alice"}}]
        df = spark.read.json(spark.sparkContext.parallelize([json.dumps(r) for r in data]))
        flat = fully_flatten(df)
        # Should have no ambiguous duplicate column names
        assert len(flat.columns) == len(set(flat.columns)), "Duplicate columns remain after flatten"
        # Both values should be present
        assert flat.count() == 1

    def test_one_level_struct(self, spark):
        """StructType one level deep should be expanded."""
        schema = StructType([
            StructField("id", IntegerType()),
            StructField("address", StructType([
                StructField("street", StringType()),
                StructField("city", StringType()),
            ])),
        ])
        data = [(1, ("123 Main St", "Springfield"))]
        df = spark.createDataFrame(data, schema)
        flat = fully_flatten(df)
        assert "address_street" in flat.columns
        assert "address_city" in flat.columns
        assert "address" not in flat.columns

    def test_two_level_nested_struct(self, spark):
        """Two levels of nesting should both be expanded."""
        schema = StructType([
            StructField("id", IntegerType()),
            StructField("user", StructType([
                StructField("profile", StructType([
                    StructField("age", IntegerType()),
                ])),
            ])),
        ])
        data = [(1, ((25,),))]
        df = spark.createDataFrame(data, schema)
        flat = fully_flatten(df)
        assert "user_profile_age" in flat.columns

    def test_array_explode(self, spark):
        """ArrayType fields should be exploded — one row per array element."""
        schema = StructType([
            StructField("id", IntegerType()),
            StructField("tags", ArrayType(StringType())),
        ])
        data = [(1, ["python", "spark"]), (2, ["aws"])]
        df = spark.createDataFrame(data, schema)
        flat = fully_flatten(df)
        # id=1 had 2 tags → 2 rows; id=2 had 1 tag → 1 row
        assert flat.count() == 3

    def test_null_array_preserved(self, spark):
        """explode_outer should keep rows where array is null."""
        schema = StructType([
            StructField("id", IntegerType()),
            StructField("tags", ArrayType(StringType())),
        ])
        data = [(1, None), (2, ["spark"])]
        df = spark.createDataFrame(data, schema)
        flat = fully_flatten(df)
        assert flat.count() == 2

    def test_mixed_nested(self, spark):
        """Struct inside array element should fully flatten after explode."""
        data = [
            {"id": 1, "items": [{"name": "a", "qty": 2}, {"name": "b", "qty": 5}]},
            {"id": 2, "items": []},
        ]
        # DA-14: json.dumps() produces valid JSON; str() produces Python repr
        df = spark.read.json(spark.sparkContext.parallelize([json.dumps(r) for r in data]))
        flat = fully_flatten(df)
        # Should have exploded items and flattened items.name / items.qty
        assert flat.count() >= 2   # id=1 → 2 rows; id=2 → 1 null row from explode_outer
        nested_cols = [c for c in flat.columns if "." in c]
        assert not nested_cols, f"Dot notation columns still present: {nested_cols}"

    def test_column_name_sanitised(self, spark):
        """Column names with special characters must be sanitised."""
        data = [{"id": 1}]
        df = spark.createDataFrame(data)
        # Rename column to contain a space and dot
        df = df.withColumnRenamed("id", "my id")
        flat = fully_flatten(df)
        for col in flat.columns:
            assert " " not in col, f"Space in column name: {col}"
            assert "." not in col, f"Dot in column name: {col}"

    def test_empty_dataframe(self, spark):
        """Flattening an empty DataFrame should not raise."""
        schema = StructType([
            StructField("id", IntegerType()),
            StructField("nested", StructType([StructField("val", StringType())])),
        ])
        df = spark.createDataFrame([], schema)
        flat = fully_flatten(df)
        assert flat.count() == 0
        assert "nested_val" in flat.columns

    def test_deeply_nested_five_levels(self, spark):
        """5-level nesting should be fully unpacked."""
        data = [{"a": {"b": {"c": {"d": {"e": "leaf"}}}}}]
        # DA-14: json.dumps() ensures valid JSON input to Spark
        df = spark.read.json(spark.sparkContext.parallelize([json.dumps(d) for d in data]))
        flat = fully_flatten(df)
        assert all("." not in c for c in flat.columns), "Nested columns remain"

    def test_idempotent(self, spark):
        """Running fully_flatten twice on an already-flat DF is safe."""
        data = [{"x": 1, "y": "hello"}]
        df = spark.createDataFrame(data)
        flat1 = fully_flatten(df)
        flat2 = fully_flatten(flat1)
        assert set(flat1.columns) == set(flat2.columns)
