"""Positive and negative unit tests for PySpark transforms and data-quality gates."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal

import pytest
from chispa.dataframe_comparer import assert_df_equality
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from contoso_analytics.transforms import (
    apply_data_types_with_dq,
    build_gold_fact_sales,
    check_referential_integrity,
    clean_string_columns,
    deduplicate_customer_latest,
    normalize_column_name,
    normalize_dataframe_columns,
    require_non_empty,
    require_unique_key,
)


def test_normalize_column_name_positive():
    assert normalize_column_name("  Net Price ($) ") == "net_price"
    assert normalize_column_name("Order__DateKey") == "order_datekey"


def test_normalize_dataframe_columns_negative_collision(spark: SparkSession):
    df = spark.createDataFrame([(1, 2)], ["Net Price", "net_price"])
    with pytest.raises(ValueError, match="collision"):
        normalize_dataframe_columns(df)


def test_clean_string_columns_positive(spark: SparkSession):
    schema = StructType(
        [StructField(c, StringType(), True) for c in ["name", "c1", "c2", "c3", "c4"]]
    )
    df = spark.createDataFrame(
        [("  Contoso  ", "n/a", "NULL", " ", None)],
        schema=schema,
    )
    actual = clean_string_columns(df)
    expected = spark.createDataFrame(
        [("Contoso", None, None, None, None)],
        schema=schema,
    )
    assert_df_equality(actual, expected, ignore_nullable=True)


def test_apply_data_types_with_dq_splits_valid_and_quarantine(spark: SparkSession):
    raw_df = spark.createDataFrame(
        [
            ("10", "2024-05-01", "12.5000", "ok"),
            ("bad_key", "2024-05-01", "12.5000", "bad_int"),
            ("11", "not-a-date", "bad_dec", "bad_multi"),
        ],
        ["orderkey", "orderdate", "netprice", "note"],
    )
    valid_df, quarantine_df = apply_data_types_with_dq(raw_df, "sales")

    expected_schema = StructType(
        [
            StructField("orderkey", LongType(), True),
            StructField("orderdate", DateType(), True),
            StructField("netprice", DecimalType(18, 4), True),
            StructField("note", StringType(), True),
        ]
    )
    expected_valid = spark.createDataFrame(
        [(10, dt.date(2024, 5, 1), Decimal("12.5000"), "ok")],
        schema=expected_schema,
    )
    assert_df_equality(valid_df, expected_valid, ignore_nullable=True)

    reasons = {r["note"]: r["_dq_reason"] for r in quarantine_df.collect()}
    assert reasons["bad_int"] == "invalid_cast:orderkey"
    assert reasons["bad_multi"] == "invalid_cast:orderdate; invalid_cast:netprice"


def test_require_non_empty_negative(spark: SparkSession):
    empty_df = spark.createDataFrame([], StructType([StructField("id", IntegerType(), True)]))
    with pytest.raises(RuntimeError, match="0 rows"):
        require_non_empty(empty_df, "bronze_sales")


def test_require_unique_key_negative_null_and_duplicate(spark: SparkSession):
    null_df = spark.createDataFrame([(None,), (1,)], ["productkey"])
    with pytest.raises(RuntimeError, match="NULL"):
        require_unique_key(null_df, "gold_dim_product", ["productkey"])

    dup_df = spark.createDataFrame([(1,), (1,)], ["productkey"])
    with pytest.raises(RuntimeError, match="duplicate"):
        require_unique_key(dup_df, "gold_dim_product", ["productkey"])


def test_deduplicate_customer_latest_deterministic_tie_breaker(spark: SparkSession):
    schema = StructType(
        [
            StructField("customerkey", LongType(), True),
            StructField("geoareakey", LongType(), True),
            StructField("startdt", DateType(), True),
            StructField("enddt", DateType(), True),
            StructField("continent", StringType(), True),
            StructField("gender", StringType(), True),
            StructField("title", StringType(), True),
            StructField("givenname", StringType(), True),
            StructField("middleinitial", StringType(), True),
            StructField("surname", StringType(), True),
            StructField("streetaddress", StringType(), True),
            StructField("city", StringType(), True),
            StructField("state", StringType(), True),
            StructField("statefull", StringType(), True),
            StructField("zipcode", StringType(), True),
            StructField("country", StringType(), True),
            StructField("countryfull", StringType(), True),
            StructField("birthday", DateType(), True),
            StructField("age", IntegerType(), True),
            StructField("occupation", StringType(), True),
            StructField("company", StringType(), True),
            StructField("vehicle", StringType(), True),
            StructField("latitude", DecimalType(10, 6), True),
            StructField("longitude", DecimalType(10, 6), True),
        ]
    )
    rows = [
        (
            1,
            10,
            dt.date(2020, 1, 1),
            dt.date(2022, 1, 1),
            "Europe",
            "M",
            "Mr.",
            "Jan",
            None,
            "Kowalski",
            "Main 1",
            "Warsaw",
            "MZ",
            "Mazowieckie",
            "00-001",
            "PL",
            "Poland",
            dt.date(1990, 1, 1),
            36,
            "Engineer",
            "Contoso",
            "Car",
            Decimal("52.229700"),
            Decimal("21.012200"),
        ),
        (
            1,
            10,
            dt.date(2023, 1, 1),
            None,
            "Europe",
            "M",
            "Mr.",
            "Jan",
            "A",
            "Kowalski",
            "Main 2",
            "Warsaw",
            "MZ",
            "Mazowieckie",
            "00-002",
            "PL",
            "Poland",
            dt.date(1990, 1, 1),
            36,
            "Architect",
            "Contoso",
            "Car",
            Decimal("52.229700"),
            Decimal("21.012200"),
        ),
    ]
    df = spark.createDataFrame(rows, schema=schema)
    result = deduplicate_customer_latest(df).collect()
    assert len(result) == 1
    assert result[0]["occupation"] == "Architect"
    assert result[0]["customer_name"] == "Jan A Kowalski"


def test_build_gold_fact_sales_positive_and_quarantine(spark: SparkSession):
    schema = StructType(
        [
            StructField("orderkey", LongType(), True),
            StructField("linenumber", IntegerType(), True),
            StructField("orderdate", DateType(), True),
            StructField("deliverydate", DateType(), True),
            StructField("customerkey", LongType(), True),
            StructField("storekey", LongType(), True),
            StructField("productkey", LongType(), True),
            StructField("currencycode", StringType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("unitprice", DecimalType(18, 4), True),
            StructField("netprice", DecimalType(18, 4), True),
            StructField("unitcost", DecimalType(18, 4), True),
            StructField("exchangerate", DecimalType(18, 4), True),
        ]
    )
    df = spark.createDataFrame(
        [
            (
                100,
                1,
                dt.date(2024, 3, 15),
                dt.date(2024, 3, 18),
                1,
                2,
                3,
                " usd ",
                2,
                Decimal("100.0000"),
                Decimal("90.0000"),
                Decimal("50.0000"),
                Decimal("1.0000"),
            ),
            (
                101,
                1,
                dt.date(2024, 3, 15),
                dt.date(2024, 3, 18),
                1,
                2,
                3,
                "USD",
                0,
                Decimal("100.0000"),
                Decimal("90.0000"),
                Decimal("50.0000"),
                Decimal("1.0000"),
            ),
        ],
        schema=schema,
    )
    fact_df, quarantine_df = build_gold_fact_sales(df)
    rows = fact_df.collect()
    assert len(rows) == 1
    assert rows[0]["order_date_key"] == 20240315
    assert rows[0]["currency_code"] == "USD"
    assert rows[0]["gross_sales_amount"] == Decimal("200.0000")
    assert rows[0]["net_sales_amount"] == Decimal("180.0000")
    assert rows[0]["margin_amount"] == Decimal("80.0000")
    assert quarantine_df.count() == 1


def test_build_gold_fact_sales_negative_duplicate_grain_fails(spark: SparkSession):
    schema = StructType(
        [
            StructField("orderkey", LongType(), True),
            StructField("linenumber", IntegerType(), True),
            StructField("orderdate", DateType(), True),
            StructField("deliverydate", DateType(), True),
            StructField("customerkey", LongType(), True),
            StructField("storekey", LongType(), True),
            StructField("productkey", LongType(), True),
            StructField("currencycode", StringType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("unitprice", DecimalType(18, 4), True),
            StructField("netprice", DecimalType(18, 4), True),
            StructField("unitcost", DecimalType(18, 4), True),
            StructField("exchangerate", DecimalType(18, 4), True),
        ]
    )
    dup_row = (
        100,
        1,
        dt.date(2024, 3, 15),
        dt.date(2024, 3, 18),
        1,
        2,
        3,
        "USD",
        1,
        Decimal("10.0000"),
        Decimal("10.0000"),
        Decimal("5.0000"),
        Decimal("1.0000"),
    )
    df = spark.createDataFrame([dup_row, dup_row], schema=schema)
    with pytest.raises(RuntimeError, match="duplicate"):
        build_gold_fact_sales(df)


def test_check_referential_integrity_detects_orphans(spark: SparkSession):
    fact = spark.createDataFrame([(1,), (999,)], ["customerkey"])
    dim = spark.createDataFrame([(1,)], ["customerkey"])
    res = check_referential_integrity(fact, [("customerkey", dim, "customerkey")])
    assert res == [("customerkey", 1, "FAIL")]
