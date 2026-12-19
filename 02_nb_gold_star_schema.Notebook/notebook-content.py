# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "1b8cfaa0-9a53-45f8-9c1c-dd0aa4a7c09d",
# META       "default_lakehouse_name": "lh_contoso_commerce",
# META       "default_lakehouse_workspace_id": "71d36168-3a0c-4516-b47f-e0f1a71660bc",
# META       "known_lakehouses": [
# META         {
# META           "id": "1b8cfaa0-9a53-45f8-9c1c-dd0aa4a7c09d"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

import uuid

from pyspark.sql import Row, Window
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

spark.conf.set("spark.sql.session.timeZone", "UTC")

RUN_ID = str(uuid.uuid4())
GOLD_PROCESSED_COLUMN = "_gold_processed_at_utc"


def save_gold_table(dataframe, table_name: str) -> None:
    (
        dataframe.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_name)
    )


def require_unique_key(dataframe, table_name: str, key_columns: list[str]) -> None:
    null_condition = F.lit(False)
    for col_name in key_columns:
        null_condition = null_condition | F.col(col_name).isNull()

    null_count = dataframe.filter(null_condition).count()
    if null_count > 0:
        raise RuntimeError(
            f"{table_name} contains {null_count} row(s) with NULL in key {key_columns}."
        )

    dup_count = dataframe.groupBy(*key_columns).count().filter(F.col("count") > 1).count()
    if dup_count > 0:
        raise RuntimeError(
            f"{table_name} contains {dup_count} duplicate key combination(s) in {key_columns}."
        )


def make_quarantine_rows(dataframe, entity_name: str, reason_expr):
    business_cols = [c for c in dataframe.columns if not c.startswith("_")]
    return (
        dataframe.select(
            F.lit(RUN_ID).alias("_etl_run_id"),
            F.lit("gold").alias("_dq_layer"),
            F.lit(entity_name).alias("_dq_entity"),
            reason_expr.alias("_dq_reason"),
            F.to_json(F.struct(*[F.col(c) for c in business_cols])).alias("_raw_payload"),
        )
        .withColumn("_dq_quarantined_at_utc", F.current_timestamp())
    )


gold_quarantine_frames = []

# ---------------------------------------------------------------------------
# Date dimension
# ---------------------------------------------------------------------------
silver_date_df = spark.table("silver_date")
null_date_keys = silver_date_df.filter(F.col("datekey").isNull())
if null_date_keys.count() > 0:
    gold_quarantine_frames.append(
        make_quarantine_rows(null_date_keys, "gold_dim_date", F.lit("null_datekey"))
    )

gold_dim_date = (
    silver_date_df.filter(F.col("datekey").isNotNull())
    .select(
        F.col("datekey"),
        F.col("date"),
        F.col("year"),
        F.col("yearquarter"),
        F.col("yearquarternumber"),
        F.col("quarter"),
        F.col("yearmonth"),
        F.col("yearmonthshort"),
        F.col("yearmonthnumber"),
        F.col("month"),
        F.col("monthshort"),
        F.col("monthnumber"),
        F.col("dayofweek"),
        F.col("dayofweekshort"),
        F.col("dayofweeknumber"),
        F.col("workingday"),
        F.col("workingdaynumber"),
    )
    .withColumn(GOLD_PROCESSED_COLUMN, F.current_timestamp())
)

require_unique_key(gold_dim_date, "gold_dim_date", ["datekey"])
save_gold_table(gold_dim_date, "gold_dim_date")


# ---------------------------------------------------------------------------
# Customer dimension (deterministic latest record per customerkey)
# ---------------------------------------------------------------------------
silver_customer_df = spark.table("silver_customer")
null_customer_keys = silver_customer_df.filter(F.col("customerkey").isNull())
if null_customer_keys.count() > 0:
    gold_quarantine_frames.append(
        make_quarantine_rows(null_customer_keys, "gold_dim_customer", F.lit("null_customerkey"))
    )

customer_window = Window.partitionBy("customerkey").orderBy(
    F.col("startdt").desc_nulls_last(),
    F.col("enddt").desc_nulls_last(),
    F.col("birthday").desc_nulls_last(),
    F.col("surname").asc_nulls_last(),
    F.col("givenname").asc_nulls_last(),
)

gold_dim_customer = (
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
    .withColumn(GOLD_PROCESSED_COLUMN, F.current_timestamp())
)

require_unique_key(gold_dim_customer, "gold_dim_customer", ["customerkey"])
save_gold_table(gold_dim_customer, "gold_dim_customer")


# ---------------------------------------------------------------------------
# Product dimension
# ---------------------------------------------------------------------------
silver_product_df = spark.table("silver_product")
null_product_keys = silver_product_df.filter(F.col("productkey").isNull())
if null_product_keys.count() > 0:
    gold_quarantine_frames.append(
        make_quarantine_rows(null_product_keys, "gold_dim_product", F.lit("null_productkey"))
    )

gold_dim_product = (
    silver_product_df.filter(F.col("productkey").isNotNull())
    .select(
        F.col("productkey"),
        F.col("productcode"),
        F.col("productname"),
        F.col("manufacturer"),
        F.col("brand"),
        F.col("color"),
        F.col("weightunit"),
        F.col("weight"),
        F.col("cost"),
        F.col("price"),
        F.col("categorykey"),
        F.col("categoryname"),
        F.col("subcategorykey"),
        F.col("subcategoryname"),
    )
    .withColumn(GOLD_PROCESSED_COLUMN, F.current_timestamp())
)

require_unique_key(gold_dim_product, "gold_dim_product", ["productkey"])
save_gold_table(gold_dim_product, "gold_dim_product")


# ---------------------------------------------------------------------------
# Store dimension
# ---------------------------------------------------------------------------
silver_store_df = spark.table("silver_store")
null_store_keys = silver_store_df.filter(F.col("storekey").isNull())
if null_store_keys.count() > 0:
    gold_quarantine_frames.append(
        make_quarantine_rows(null_store_keys, "gold_dim_store", F.lit("null_storekey"))
    )

gold_dim_store = (
    silver_store_df.filter(F.col("storekey").isNotNull())
    .select(
        F.col("storekey"),
        F.col("storecode"),
        F.col("geoareakey"),
        F.col("countrycode"),
        F.col("countryname"),
        F.col("state"),
        F.col("opendate").alias("open_date"),
        F.col("closedate").alias("close_date"),
        F.col("description"),
        F.col("squaremeters").alias("square_meters"),
        F.col("status"),
    )
    .withColumn(GOLD_PROCESSED_COLUMN, F.current_timestamp())
)

require_unique_key(gold_dim_store, "gold_dim_store", ["storekey"])
save_gold_table(gold_dim_store, "gold_dim_store")


# ---------------------------------------------------------------------------
# Currency dimension
# ---------------------------------------------------------------------------
gold_dim_currency = (
    spark.table("silver_sales")
    .select(F.upper(F.trim(F.col("currencycode"))).alias("currency_code"))
    .filter(F.col("currency_code").isNotNull())
    .dropDuplicates(["currency_code"])
    .withColumn(GOLD_PROCESSED_COLUMN, F.current_timestamp())
)

require_unique_key(gold_dim_currency, "gold_dim_currency", ["currency_code"])
save_gold_table(gold_dim_currency, "gold_dim_currency")


# ---------------------------------------------------------------------------
# Sales fact (Grain: one row per orderkey + linenumber)
# Note: unitprice/netprice/unitcost in Contoso V2 source are USD-normalized.
# ---------------------------------------------------------------------------
silver_sales_df = spark.table("silver_sales")
sales_source_count = silver_sales_df.count()

invalid_fact_cond = (
    F.col("orderkey").isNull()
    | F.col("linenumber").isNull()
    | F.col("orderdate").isNull()
    | F.col("quantity").isNull()
    | (F.col("quantity") <= 0)
)

invalid_fact_rows = silver_sales_df.filter(invalid_fact_cond)
invalid_fact_count = invalid_fact_rows.count()
if invalid_fact_count > 0:
    reason_col = F.concat_ws(
        "; ",
        F.when(F.col("orderkey").isNull(), F.lit("null_orderkey")),
        F.when(F.col("linenumber").isNull(), F.lit("null_linenumber")),
        F.when(F.col("orderdate").isNull(), F.lit("null_orderdate")),
        F.when(F.col("quantity").isNull() | (F.col("quantity") <= 0), F.lit("invalid_quantity")),
    )
    gold_quarantine_frames.append(
        make_quarantine_rows(invalid_fact_rows, "gold_fact_sales", reason_col)
    )

valid_sales_df = silver_sales_df.filter(~invalid_fact_cond)

# Enforce grain uniqueness BEFORE writing (fails loudly on duplicate order-line keys)
require_unique_key(valid_sales_df, "gold_fact_sales", ["orderkey", "linenumber"])

gold_fact_sales = (
    valid_sales_df.select(
        F.col("orderkey"),
        F.col("linenumber"),
        F.date_format(F.col("orderdate"), "yyyyMMdd").cast("long").alias("order_date_key"),
        F.date_format(F.col("deliverydate"), "yyyyMMdd").cast("long").alias("delivery_date_key"),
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
    .withColumn(GOLD_PROCESSED_COLUMN, F.current_timestamp())
)

save_gold_table(gold_fact_sales, "gold_fact_sales")

if gold_quarantine_frames:
    gold_quarantine_df = gold_quarantine_frames[0]
    for q_df in gold_quarantine_frames[1:]:
        gold_quarantine_df = gold_quarantine_df.unionByName(q_df)
    (
        gold_quarantine_df.write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable("dq_quarantine")
    )


# ---------------------------------------------------------------------------
# Referential integrity validation
# ---------------------------------------------------------------------------
integrity_checks = [
    ("customerkey", gold_dim_customer.select("customerkey"), "customerkey"),
    ("storekey", gold_dim_store.select("storekey"), "storekey"),
    ("productkey", gold_dim_product.select("productkey"), "productkey"),
    (
        "order_date_key",
        gold_dim_date.select(F.col("datekey").alias("order_date_key")),
        "order_date_key",
    ),
    (
        "delivery_date_key",
        gold_dim_date.select(F.col("datekey").alias("delivery_date_key")),
        "delivery_date_key",
    ),
    ("currency_code", gold_dim_currency.select("currency_code"), "currency_code"),
]

integrity_results = []
for fact_column, dimension_keys, dimension_column in integrity_checks:
    orphan_count = (
        gold_fact_sales.filter(F.col(fact_column).isNotNull())
        .join(
            dimension_keys,
            gold_fact_sales[fact_column] == dimension_keys[dimension_column],
            "left_anti",
        )
        .count()
    )
    integrity_results.append(
        (fact_column, orphan_count, "PASS" if orphan_count == 0 else "FAIL")
    )

gold_tables = [
    ("gold_dim_date", gold_dim_date.count(), 0),
    ("gold_dim_customer", gold_dim_customer.count(), null_customer_keys.count()),
    ("gold_dim_product", gold_dim_product.count(), null_product_keys.count()),
    ("gold_dim_store", gold_dim_store.count(), null_store_keys.count()),
    ("gold_dim_currency", gold_dim_currency.count(), 0),
    ("gold_fact_sales", gold_fact_sales.count(), invalid_fact_count),
]

log_schema = StructType(
    [
        StructField("run_id", StringType(), False),
        StructField("layer", StringType(), False),
        StructField("table_name", StringType(), False),
        StructField("source_rows", LongType(), False),
        StructField("target_rows", LongType(), False),
        StructField("quarantined_rows", LongType(), False),
        StructField("status", StringType(), False),
    ]
)
run_log_rows = [
    (RUN_ID, "gold", tname, cnt + q_cnt, cnt, q_cnt, "SUCCESS")
    for tname, cnt, q_cnt in gold_tables
]
run_log_df = spark.createDataFrame(run_log_rows, schema=log_schema).withColumn(
    "logged_at_utc", F.current_timestamp()
)
(
    run_log_df.write.format("delta")
    .mode("append")
    .option("mergeSchema", "true")
    .saveAsTable("etl_run_log")
)

summary_dataframe = spark.createDataFrame(
    [(t, c) for t, c, _ in gold_tables],
    ["table_name", "row_count"],
)
integrity_dataframe = spark.createDataFrame(
    integrity_results,
    ["relationship_key", "orphan_row_count", "status"],
)

display(summary_dataframe.orderBy("table_name"))
display(integrity_dataframe.orderBy("relationship_key"))

failed_checks = integrity_dataframe.filter(F.col("status") == "FAIL").count()
if failed_checks > 0:
    raise RuntimeError("Gold tables were created, but referential integrity checks failed.")

measures_table = spark.createDataFrame([Row(measures_container=1)])
save_gold_table(measures_table, "gold_measures")

print(f"Gold star schema and gold_measures validated successfully (run_id={RUN_ID}).")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
