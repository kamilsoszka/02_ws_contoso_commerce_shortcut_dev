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
from pyspark.sql.types import StringType

SOURCE_TABLES = [
    "currencyexchange",
    "customer",
    "date",
    "orderrows",
    "orders",
    "product",
    "sales",
    "store"
]

INTEGER_COLUMNS = {
    "year",
    "yearquarternumber",
    "yearmonthnumber",
    "monthnumber",
    "dayofweeknumber",
    "workingday",
    "workingdaynumber",
    "quantity",
    "linenumber"
}

LONG_COLUMNS = {
    "datekey",
    "productkey",
    "categorykey",
    "subcategorykey",
    "customerkey",
    "storekey",
    "geoareakey",
    "orderkey"
}

DECIMAL_COLUMNS = {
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
    "totalamount"
}

DATE_COLUMNS = {
    "date",
    "orderdate",
    "deliverydate",
    "shipdate",
    "opendate",
    "closedate",
    "birthdate"
}


def clean_string_columns(dataframe):
    expressions = []

    for field in dataframe.schema.fields:
        column_name = field.name

        if isinstance(field.dataType, StringType):
            cleaned_value = F.trim(F.col(column_name))

            expressions.append(
                F.when(
                    cleaned_value.isNull()
                    | (cleaned_value == "")
                    | (F.lower(cleaned_value).isin("null", "none", "n/a", "na")),
                    F.lit(None)
                )
                .otherwise(cleaned_value)
                .alias(column_name)
            )
        else:
            expressions.append(F.col(column_name))

    return dataframe.select(*expressions)


def apply_data_types(dataframe):
    result = dataframe

    for column_name in dataframe.columns:
        if column_name.startswith("_"):
            continue

        if column_name in DATE_COLUMNS:
            result = result.withColumn(
                column_name,
                F.to_date(F.col(column_name), "yyyy-MM-dd")
            )
        elif column_name in LONG_COLUMNS or column_name.endswith("key"):
            result = result.withColumn(
                column_name,
                F.col(column_name).cast("long")
            )
        elif column_name in INTEGER_COLUMNS:
            result = result.withColumn(
                column_name,
                F.col(column_name).cast("integer")
            )
        elif column_name in DECIMAL_COLUMNS:
            result = result.withColumn(
                column_name,
                F.col(column_name).cast("decimal(18,4)")
            )

    return result


transformation_results = []

for entity_name in SOURCE_TABLES:
    source_table = f"bronze_{entity_name}"
    target_table = f"silver_{entity_name}"

    bronze_dataframe = spark.table(source_table)
    source_row_count = bronze_dataframe.count()

    business_columns = [
        column_name
        for column_name in bronze_dataframe.columns
        if not column_name.startswith("_")
    ]

    silver_dataframe = (
        bronze_dataframe
        .transform(clean_string_columns)
        .transform(apply_data_types)
        .dropDuplicates(business_columns)
        .withColumn("_silver_processed_at_utc", F.current_timestamp())
        .withColumn("_silver_source_table", F.lit(source_table))
    )

    target_row_count = silver_dataframe.count()
    duplicate_rows_removed = source_row_count - target_row_count

    if target_row_count > source_row_count:
        raise RuntimeError(
            f"Silver table {target_table} contains more rows than its source."
        )

    (
        silver_dataframe.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target_table)
    )

    transformation_results.append(
        (
            source_table,
            target_table,
            source_row_count,
            target_row_count,
            duplicate_rows_removed,
            "SUCCESS"
        )
    )

result_dataframe = spark.createDataFrame(
    transformation_results,
    [
        "source_table",
        "target_table",
        "source_row_count",
        "target_row_count",
        "duplicate_rows_removed",
        "status"
    ]
)

display(result_dataframe.orderBy("target_table"))

if result_dataframe.filter(F.col("status") != "SUCCESS").count() > 0:
    raise RuntimeError("One or more Silver transformations failed.")

print("Silver transformation completed successfully.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
