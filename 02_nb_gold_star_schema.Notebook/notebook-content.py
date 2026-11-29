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

from pyspark.sql import functions as F

SILVER_TABLES = [
    "silver_currencyexchange",
    "silver_customer",
    "silver_date",
    "silver_orderrows",
    "silver_orders",
    "silver_product",
    "silver_sales",
    "silver_store"
]

inventory_rows = []

for table_name in SILVER_TABLES:
    dataframe = spark.table(table_name)
    row_count = dataframe.count()

    business_columns = [
        field
        for field in dataframe.schema.fields
        if not field.name.startswith("_")
    ]

    for field in business_columns:
        inventory_rows.append(
            (
                table_name,
                row_count,
                field.name,
                field.dataType.simpleString(),
                field.nullable
            )
        )

inventory_dataframe = spark.createDataFrame(
    inventory_rows,
    [
        "table_name",
        "row_count",
        "column_name",
        "data_type",
        "nullable"
    ]
)

display(
    inventory_dataframe.orderBy(
        "table_name",
        "column_name"
    )
)

for table_name in SILVER_TABLES:
    print(f"\n{'=' * 80}")
    print(f"TABLE: {table_name}")
    print(f"{'=' * 80}")

    spark.table(table_name).printSchema()

print("\nSilver schema inventory completed successfully.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

for table_name in SILVER_TABLES:
    business_schema = [
        f"{field.name}:{field.dataType.simpleString()}"
        for field in spark.table(table_name).schema.fields
        if not field.name.startswith("_")
    ]

    print(f"{table_name}|" + ",".join(business_schema))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.window import Window

GOLD_PROCESSED_COLUMN = "_gold_processed_at_utc"


def save_gold_table(dataframe, table_name):
    (
        dataframe.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_name)
    )


def require_unique_key(dataframe, table_name, key_column):
    duplicate_count = (
        dataframe
        .groupBy(key_column)
        .count()
        .filter(
            F.col(key_column).isNull()
            | (F.col("count") > 1)
        )
        .count()
    )

    if duplicate_count > 0:
        raise RuntimeError(
            f"{table_name} contains null or duplicate values in {key_column}."
        )


# ---------------------------------------------------------------------------
# Date dimension
# ---------------------------------------------------------------------------

gold_dim_date = (
    spark.table("silver_date")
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
        F.col("workingdaynumber")
    )
    .filter(F.col("datekey").isNotNull())
    .dropDuplicates(["datekey"])
    .withColumn(GOLD_PROCESSED_COLUMN, F.current_timestamp())
)

require_unique_key(
    gold_dim_date,
    "gold_dim_date",
    "datekey"
)

save_gold_table(
    gold_dim_date,
    "gold_dim_date"
)


# ---------------------------------------------------------------------------
# Customer dimension
# ---------------------------------------------------------------------------

customer_source = (
    spark.table("silver_customer")
    .withColumn(
        "start_date",
        F.coalesce(
            F.to_date("startdt", "yyyy-MM-dd"),
            F.to_date("startdt", "M/d/yyyy"),
            F.to_date("startdt", "MM/dd/yyyy")
        )
    )
    .withColumn(
        "end_date",
        F.coalesce(
            F.to_date("enddt", "yyyy-MM-dd"),
            F.to_date("enddt", "M/d/yyyy"),
            F.to_date("enddt", "MM/dd/yyyy")
        )
    )
    .withColumn(
        "birth_date",
        F.coalesce(
            F.to_date("birthday", "yyyy-MM-dd"),
            F.to_date("birthday", "M/d/yyyy"),
            F.to_date("birthday", "MM/dd/yyyy")
        )
    )
    .withColumn(
        "age",
        F.col("age").cast("integer")
    )
    .withColumn(
        "latitude",
        F.col("latitude").cast("decimal(10,6)")
    )
    .withColumn(
        "longitude",
        F.col("longitude").cast("decimal(10,6)")
    )
)

customer_window = (
    Window
    .partitionBy("customerkey")
    .orderBy(
        F.col("start_date").desc_nulls_last(),
        F.col("end_date").desc_nulls_last()
    )
)

gold_dim_customer = (
    customer_source
    .filter(F.col("customerkey").isNotNull())
    .withColumn(
        "_record_rank",
        F.row_number().over(customer_window)
    )
    .filter(F.col("_record_rank") == 1)
    .select(
        F.col("customerkey"),
        F.col("geoareakey"),
        F.col("start_date"),
        F.col("end_date"),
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
            F.col("surname")
        ).alias("customer_name"),
        F.col("streetaddress"),
        F.col("city"),
        F.col("state"),
        F.col("statefull"),
        F.col("zipcode"),
        F.col("country"),
        F.col("countryfull"),
        F.col("birth_date"),
        F.col("age"),
        F.col("occupation"),
        F.col("company"),
        F.col("vehicle"),
        F.col("latitude"),
        F.col("longitude")
    )
    .withColumn(GOLD_PROCESSED_COLUMN, F.current_timestamp())
)

require_unique_key(
    gold_dim_customer,
    "gold_dim_customer",
    "customerkey"
)

save_gold_table(
    gold_dim_customer,
    "gold_dim_customer"
)


# ---------------------------------------------------------------------------
# Product dimension
# ---------------------------------------------------------------------------

gold_dim_product = (
    spark.table("silver_product")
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
        F.col("subcategoryname")
    )
    .filter(F.col("productkey").isNotNull())
    .dropDuplicates(["productkey"])
    .withColumn(GOLD_PROCESSED_COLUMN, F.current_timestamp())
)

require_unique_key(
    gold_dim_product,
    "gold_dim_product",
    "productkey"
)

save_gold_table(
    gold_dim_product,
    "gold_dim_product"
)


# ---------------------------------------------------------------------------
# Store dimension
# ---------------------------------------------------------------------------

gold_dim_store = (
    spark.table("silver_store")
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
        F.col("status")
    )
    .filter(F.col("storekey").isNotNull())
    .dropDuplicates(["storekey"])
    .withColumn(GOLD_PROCESSED_COLUMN, F.current_timestamp())
)

require_unique_key(
    gold_dim_store,
    "gold_dim_store",
    "storekey"
)

save_gold_table(
    gold_dim_store,
    "gold_dim_store"
)


# ---------------------------------------------------------------------------
# Currency dimension
# ---------------------------------------------------------------------------

gold_dim_currency = (
    spark.table("silver_sales")
    .select(
        F.upper(F.trim(F.col("currencycode"))).alias("currency_code")
    )
    .filter(F.col("currency_code").isNotNull())
    .dropDuplicates(["currency_code"])
    .withColumn(GOLD_PROCESSED_COLUMN, F.current_timestamp())
)

require_unique_key(
    gold_dim_currency,
    "gold_dim_currency",
    "currency_code"
)

save_gold_table(
    gold_dim_currency,
    "gold_dim_currency"
)


# ---------------------------------------------------------------------------
# Sales fact
# Grain: one row per order and line number
# ---------------------------------------------------------------------------

gold_fact_sales = (
    spark.table("silver_sales")
    .select(
        F.col("orderkey"),
        F.col("linenumber"),
        F.date_format(
            F.col("orderdate"),
            "yyyyMMdd"
        ).cast("long").alias("order_date_key"),
        F.date_format(
            F.col("deliverydate"),
            "yyyyMMdd"
        ).cast("long").alias("delivery_date_key"),
        F.col("orderdate").alias("order_date"),
        F.col("deliverydate").alias("delivery_date"),
        F.col("customerkey"),
        F.col("storekey"),
        F.col("productkey"),
        F.upper(
            F.trim(F.col("currencycode"))
        ).alias("currency_code"),
        F.col("quantity"),
        F.col("unitprice").cast("decimal(18,4)").alias("unit_price"),
        F.col("netprice").cast("decimal(18,4)").alias("net_price"),
        F.col("unitcost").cast("decimal(18,4)").alias("unit_cost"),
        F.col("exchangerate").cast("decimal(18,6)").alias("exchange_rate")
    )
    .filter(
        F.col("orderkey").isNotNull()
        & F.col("linenumber").isNotNull()
    )
    .withColumn(
        "gross_sales_amount",
        (
            F.col("quantity")
            * F.col("unit_price")
        ).cast("decimal(18,4)")
    )
    .withColumn(
        "net_sales_amount",
        (
            F.col("quantity")
            * F.col("net_price")
        ).cast("decimal(18,4)")
    )
    .withColumn(
        "cost_amount",
        (
            F.col("quantity")
            * F.col("unit_cost")
        ).cast("decimal(18,4)")
    )
    .withColumn(
        "discount_amount",
        (
            F.col("gross_sales_amount")
            - F.col("net_sales_amount")
        ).cast("decimal(18,4)")
    )
    .withColumn(
        "margin_amount",
        (
            F.col("net_sales_amount")
            - F.col("cost_amount")
        ).cast("decimal(18,4)")
    )
    .withColumn(
        "margin_percentage",
        F.when(
            F.col("net_sales_amount") != 0,
            (
                F.col("margin_amount")
                / F.col("net_sales_amount")
            ).cast("decimal(18,6)")
        )
    )
    .dropDuplicates(
        [
            "orderkey",
            "linenumber"
        ]
    )
    .withColumn(GOLD_PROCESSED_COLUMN, F.current_timestamp())
)


# ---------------------------------------------------------------------------
# Fact validation
# ---------------------------------------------------------------------------

duplicate_fact_keys = (
    gold_fact_sales
    .groupBy(
        "orderkey",
        "linenumber"
    )
    .count()
    .filter(F.col("count") > 1)
    .count()
)

if duplicate_fact_keys > 0:
    raise RuntimeError(
        "gold_fact_sales contains duplicate order-line keys."
    )

invalid_quantities = (
    gold_fact_sales
    .filter(
        F.col("quantity").isNull()
        | (F.col("quantity") <= 0)
    )
    .count()
)

if invalid_quantities > 0:
    raise RuntimeError(
        f"gold_fact_sales contains {invalid_quantities} invalid quantities."
    )

save_gold_table(
    gold_fact_sales,
    "gold_fact_sales"
)


# ---------------------------------------------------------------------------
# Referential integrity validation
# ---------------------------------------------------------------------------

integrity_checks = [
    (
        "customerkey",
        gold_dim_customer.select("customerkey"),
        "customerkey"
    ),
    (
        "storekey",
        gold_dim_store.select("storekey"),
        "storekey"
    ),
    (
        "productkey",
        gold_dim_product.select("productkey"),
        "productkey"
    ),
    (
        "order_date_key",
        gold_dim_date.select(
            F.col("datekey").alias("order_date_key")
        ),
        "order_date_key"
    ),
    (
        "delivery_date_key",
        gold_dim_date.select(
            F.col("datekey").alias("delivery_date_key")
        ),
        "delivery_date_key"
    ),
    (
        "currency_code",
        gold_dim_currency.select("currency_code"),
        "currency_code"
    )
]

integrity_results = []

for fact_column, dimension_keys, dimension_column in integrity_checks:
    orphan_count = (
        gold_fact_sales
        .filter(F.col(fact_column).isNotNull())
        .join(
            dimension_keys,
            gold_fact_sales[fact_column]
            == dimension_keys[dimension_column],
            "left_anti"
        )
        .count()
    )

    integrity_results.append(
        (
            fact_column,
            orphan_count,
            "PASS" if orphan_count == 0 else "FAIL"
        )
    )


# ---------------------------------------------------------------------------
# Final summary
# ---------------------------------------------------------------------------

gold_tables = [
    ("gold_dim_date", gold_dim_date.count()),
    ("gold_dim_customer", gold_dim_customer.count()),
    ("gold_dim_product", gold_dim_product.count()),
    ("gold_dim_store", gold_dim_store.count()),
    ("gold_dim_currency", gold_dim_currency.count()),
    ("gold_fact_sales", gold_fact_sales.count())
]

summary_dataframe = spark.createDataFrame(
    gold_tables,
    [
        "table_name",
        "row_count"
    ]
)

integrity_dataframe = spark.createDataFrame(
    integrity_results,
    [
        "relationship_key",
        "orphan_row_count",
        "status"
    ]
)

display(summary_dataframe.orderBy("table_name"))
display(integrity_dataframe.orderBy("relationship_key"))

failed_checks = integrity_dataframe.filter(
    F.col("status") == "FAIL"
).count()

if failed_checks > 0:
    raise RuntimeError(
        "Gold tables were created, but referential integrity checks failed."
    )

print("Gold star schema created and validated successfully.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import Row

measures_table = spark.createDataFrame(
    [Row(measures_container=1)]
)

(
    measures_table.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_measures")
)

print("gold_measures created successfully.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
