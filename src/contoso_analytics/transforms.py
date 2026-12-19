"""Pure, testable PySpark transformation and data-quality functions."""

from __future__ import annotations

import re

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

EXPECTED_FILES: list[str] = [
    "currencyexchange.csv",
    "customer.csv",
    "date.csv",
    "orderrows.csv",
    "orders.csv",
    "product.csv",
    "sales.csv",
    "store.csv",
]

INTEGER_COLUMNS: set[str] = {
    "year",
    "yearquarternumber",
    "yearmonthnumber",
    "monthnumber",
    "dayofweeknumber",
    "workingday",
    "workingdaynumber",
    "quantity",
    "linenumber",
    "age",
}

LONG_COLUMNS: set[str] = {
    "datekey",
    "productkey",
    "categorykey",
    "subcategorykey",
    "customerkey",
    "storekey",
    "geoareakey",
    "orderkey",
}

DECIMAL_COLUMNS: set[str] = {
    "weight",
    "cost",
    "price",
    "squaremeters",
    "exchange",
    "exchangerate",
    "unitprice",
    "netprice",
    "unitcost",
    "discount",
    "discountamount",
    "salesamount",
    "totalamount",
}

COORDINATE_COLUMNS: set[str] = {"latitude", "longitude"}

DATE_COLUMNS: set[str] = {
    "date",
    "orderdate",
    "deliverydate",
    "shipdate",
    "opendate",
    "closedate",
    "birthdate",
    "startdt",
    "enddt",
    "birthday",
}


def normalize_column_name(column_name: str) -> str:
    """Normalize raw CSV column names to safe snake_case identifiers."""
    normalized_name = column_name.strip().lower()
    normalized_name = re.sub(r"[^a-z0-9_]", "_", normalized_name)
    normalized_name = re.sub(r"_+", "_", normalized_name)
    return normalized_name.strip("_")


def normalize_dataframe_columns(df: DataFrame) -> DataFrame:
    """Rename all DataFrame columns to snake_case and fail on empty or colliding names."""
    seen: dict[str, str] = {}
    projections: list[Column] = []

    for original in df.columns:
        normalized = normalize_column_name(original)
        if not normalized:
            raise ValueError(f"Column name {original!r} normalized to an empty identifier.")
        if normalized in seen:
            raise ValueError(
                f"Column normalization collision: {seen[normalized]!r} and "
                f"{original!r} both map to {normalized!r}."
            )
        seen[normalized] = original
        projections.append(F.col(f"`{original}`").alias(normalized))

    return df.select(*projections)


def clean_string_columns(df: DataFrame) -> DataFrame:
    """Trim whitespace and normalize sentinel null tokens on all string columns."""
    expressions: list[Column] = []
    for field in df.schema.fields:
        col_name = field.name
        if isinstance(field.dataType, StringType):
            trimmed = F.trim(F.col(col_name))
            expressions.append(
                F.when(
                    trimmed.isNull()
                    | (trimmed == "")
                    | F.lower(trimmed).isin("null", "none", "n/a", "na"),
                    F.lit(None).cast("string"),
                )
                .otherwise(trimmed)
                .alias(col_name)
            )
        else:
            expressions.append(F.col(col_name))
    return df.select(*expressions)


def parse_multi_format_date(col_name: str) -> Column:
    """Parse ISO or US slash-delimited date strings cleanly across Spark 3.5 and 4.x."""
    raw = F.col(col_name)
    date_parser = getattr(F, "try_to_date", F.to_date)
    return F.coalesce(
        date_parser(raw, "yyyy-MM-dd"),
        date_parser(raw, "M/d/yyyy"),
        date_parser(raw, "MM/dd/yyyy"),
    )


def _try_cast(col_name: str, sql_type: str) -> Column:
    return F.expr(f"try_cast(`{col_name}` AS {sql_type})")


def _target_cast_expr(col_name: str) -> Column | None:
    if col_name in DATE_COLUMNS:
        return parse_multi_format_date(col_name)
    if col_name in LONG_COLUMNS or col_name.endswith("key"):
        return _try_cast(col_name, "BIGINT")
    if col_name in INTEGER_COLUMNS:
        return _try_cast(col_name, "INT")
    if col_name in COORDINATE_COLUMNS:
        return _try_cast(col_name, "DECIMAL(10,6)")
    if col_name in DECIMAL_COLUMNS:
        return _try_cast(col_name, "DECIMAL(18,4)")
    return None


def apply_data_types_with_dq(df: DataFrame, entity_name: str) -> tuple[DataFrame, DataFrame]:
    """Enforce Silver physical types and route unparseable values to DQ quarantine."""
    reason_exprs: list[Column] = []
    typed_projections: list[Column] = []

    for col_name in df.columns:
        if col_name.startswith("_"):
            typed_projections.append(F.col(col_name))
            continue

        cast_expr = _target_cast_expr(col_name)
        if cast_expr is None:
            typed_projections.append(F.col(col_name))
            continue

        reason_exprs.append(
            F.when(
                F.col(col_name).isNotNull() & cast_expr.isNull(),
                F.lit(f"invalid_cast:{col_name}"),
            )
        )
        typed_projections.append(cast_expr.alias(col_name))

    if not reason_exprs:
        empty_quarantine = (
            df.limit(0)
            .withColumn("_dq_entity", F.lit(entity_name))
            .withColumn("_dq_reason", F.lit(""))
            .withColumn("_dq_quarantined_at_utc", F.current_timestamp())
        )
        return df.select(*typed_projections), empty_quarantine

    flagged_df = df.withColumn(
        "_dq_reason",
        F.concat_ws("; ", *reason_exprs),
    )

    quarantine_df = (
        flagged_df.filter(F.col("_dq_reason") != "")
        .withColumn("_dq_entity", F.lit(entity_name))
        .withColumn("_dq_quarantined_at_utc", F.current_timestamp())
        .select(
            "_dq_entity",
            "_dq_reason",
            "_dq_quarantined_at_utc",
            *[c for c in df.columns if not c.startswith("_")],
        )
    )

    valid_df = (
        flagged_df.filter(F.col("_dq_reason") == "").drop("_dq_reason").select(*typed_projections)
    )

    return valid_df, quarantine_df


def require_non_empty(df: DataFrame, table_name: str) -> int:
    """Assert that a DataFrame has at least one row and return its count."""
    row_count = df.count()
    if row_count == 0:
        raise RuntimeError(f"{table_name} produced 0 rows.")
    return row_count


def require_unique_key(df: DataFrame, table_name: str, key_columns: list[str]) -> None:
    """Fail loudly if any key column contains NULL or duplicate key combinations."""
    null_condition = F.lit(False)
    for col_name in key_columns:
        null_condition = null_condition | F.col(col_name).isNull()

    null_count = df.filter(null_condition).count()
    if null_count > 0:
        raise RuntimeError(
            f"{table_name} contains {null_count} row(s) with NULL in key {key_columns}."
        )

    dup_count = df.groupBy(*key_columns).count().filter(F.col("count") > 1).count()
    if dup_count > 0:
        raise RuntimeError(
            f"{table_name} contains {dup_count} duplicate key combination(s) in {key_columns}."
        )


def deduplicate_customer_latest(silver_customer_df: DataFrame) -> DataFrame:
    """Select the latest deterministic customer record per customerkey."""
    customer_window = Window.partitionBy("customerkey").orderBy(
        F.col("startdt").desc_nulls_last(),
        F.col("enddt").desc_nulls_last(),
        F.col("birthday").desc_nulls_last(),
        F.col("surname").asc_nulls_last(),
        F.col("givenname").asc_nulls_last(),
    )

    return (
        silver_customer_df.filter(F.col("customerkey").isNotNull())
        .withColumn("_record_rank", F.row_number().over(customer_window))
        .filter(F.col("_record_rank") == 1)
        .select(
            F.col("customerkey"),
            F.col("geoareakey"),
            F.col("startdt").alias("start_date"),
            F.col("enddt").alias("end_date"),
            F.col("continent"),
            F.col("gender"),
            F.col("title"),
            F.col("givenname"),
            F.col("middleinitial"),
            F.col("surname"),
            F.concat_ws(
                " ",
                F.col("givenname"),
                F.col("middleinitial"),
                F.col("surname"),
            ).alias("customer_name"),
            F.col("streetaddress"),
            F.col("city"),
            F.col("state"),
            F.col("statefull"),
            F.col("zipcode"),
            F.col("country"),
            F.col("countryfull"),
            F.col("birthday").alias("birth_date"),
            F.col("age"),
            F.col("occupation"),
            F.col("company"),
            F.col("vehicle"),
            F.col("latitude"),
            F.col("longitude"),
        )
        .withColumn("_gold_processed_at_utc", F.current_timestamp())
    )


def build_gold_fact_sales(silver_sales_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Build gold_fact_sales, enforce grain uniqueness BEFORE writes, and quarantine bad rows."""
    invalid_cond = (
        F.col("orderkey").isNull()
        | F.col("linenumber").isNull()
        | F.col("orderdate").isNull()
        | F.col("quantity").isNull()
        | (F.col("quantity") <= 0)
    )

    invalid_reason = F.concat_ws(
        "; ",
        F.when(F.col("orderkey").isNull(), F.lit("null_orderkey")),
        F.when(F.col("linenumber").isNull(), F.lit("null_linenumber")),
        F.when(F.col("orderdate").isNull(), F.lit("null_orderdate")),
        F.when(
            F.col("quantity").isNull() | (F.col("quantity") <= 0),
            F.lit("invalid_quantity"),
        ),
    )

    quarantine_df = (
        silver_sales_df.filter(invalid_cond)
        .withColumn("_dq_entity", F.lit("gold_fact_sales"))
        .withColumn("_dq_reason", invalid_reason)
        .withColumn("_dq_quarantined_at_utc", F.current_timestamp())
        .select(
            "_dq_entity",
            "_dq_reason",
            "_dq_quarantined_at_utc",
            "orderkey",
            "linenumber",
            "orderdate",
            "quantity",
        )
    )

    valid_sales = silver_sales_df.filter(~invalid_cond)

    require_unique_key(valid_sales, "gold_fact_sales", ["orderkey", "linenumber"])

    fact_df = (
        valid_sales.select(
            F.col("orderkey"),
            F.col("linenumber"),
            F.date_format(F.col("orderdate"), "yyyyMMdd").cast("long").alias("order_date_key"),
            F.date_format(F.col("deliverydate"), "yyyyMMdd")
            .cast("long")
            .alias("delivery_date_key"),
            F.col("orderdate").alias("order_date"),
            F.col("deliverydate").alias("delivery_date"),
            F.col("customerkey"),
            F.col("storekey"),
            F.col("productkey"),
            F.upper(F.trim(F.col("currencycode"))).alias("currency_code"),
            F.col("quantity"),
            F.col("unitprice").cast("decimal(18,4)").alias("unit_price"),
            F.col("netprice").cast("decimal(18,4)").alias("net_price"),
            F.col("unitcost").cast("decimal(18,4)").alias("unit_cost"),
            F.col("exchangerate").cast("decimal(18,6)").alias("exchange_rate"),
        )
        .withColumn(
            "gross_sales_amount",
            (F.col("quantity") * F.col("unit_price")).cast("decimal(18,4)"),
        )
        .withColumn(
            "net_sales_amount",
            (F.col("quantity") * F.col("net_price")).cast("decimal(18,4)"),
        )
        .withColumn(
            "cost_amount",
            (F.col("quantity") * F.col("unit_cost")).cast("decimal(18,4)"),
        )
        .withColumn(
            "discount_amount",
            (F.col("gross_sales_amount") - F.col("net_sales_amount")).cast("decimal(18,4)"),
        )
        .withColumn(
            "margin_amount",
            (F.col("net_sales_amount") - F.col("cost_amount")).cast("decimal(18,4)"),
        )
        .withColumn(
            "margin_percentage",
            F.when(
                F.col("net_sales_amount") != 0,
                (F.col("margin_amount") / F.col("net_sales_amount")).cast("decimal(18,6)"),
            ).otherwise(F.lit(None).cast("decimal(18,6)")),
        )
        .withColumn("_gold_processed_at_utc", F.current_timestamp())
    )

    return fact_df, quarantine_df


def check_referential_integrity(
    fact_df: DataFrame,
    checks: list[tuple[str, DataFrame, str]],
) -> list[tuple[str, int, str]]:
    """Verify foreign keys in fact_df against dimension DataFrames via left_anti joins."""
    results: list[tuple[str, int, str]] = []
    for fact_col, dim_df, dim_col in checks:
        orphan_count = (
            fact_df.filter(F.col(fact_col).isNotNull())
            .join(
                dim_df.select(F.col(dim_col).alias("_dim_key")),
                F.col(fact_col) == F.col("_dim_key"),
                "left_anti",
            )
            .count()
        )
        results.append((fact_col, orphan_count, "PASS" if orphan_count == 0 else "FAIL"))
    return results
