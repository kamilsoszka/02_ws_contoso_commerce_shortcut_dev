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

import re
import uuid

from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

spark.conf.set("spark.sql.session.timeZone", "UTC")

SOURCE_FOLDER = "Files/contoso-clean-source"
RUN_ID = str(uuid.uuid4())

EXPECTED_FILES = [
    "currencyexchange.csv",
    "customer.csv",
    "date.csv",
    "orderrows.csv",
    "orders.csv",
    "product.csv",
    "sales.csv",
    "store.csv",
]


def normalize_column_name(column_name: str) -> str:
    normalized_name = column_name.strip().lower()
    normalized_name = re.sub(r"[^a-z0-9_]", "_", normalized_name)
    normalized_name = re.sub(r"_+", "_", normalized_name)
    return normalized_name.strip("_")


def normalize_dataframe_columns(dataframe):
    seen = {}
    projections = []
    for original in dataframe.columns:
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
    return dataframe.select(*projections)


load_results = []
run_log_rows = []

for file_name in EXPECTED_FILES:
    source_path = f"{SOURCE_FOLDER}/{file_name}"
    table_name = f"bronze_{file_name.replace('.csv', '')}"

    raw_dataframe = (
        spark.read.option("header", "true")
        .option("inferSchema", "false")
        .option("mode", "FAILFAST")
        .csv(source_path)
    )

    bronze_dataframe = (
        normalize_dataframe_columns(raw_dataframe)
        .withColumn("_source_file", F.lit(file_name))
        .withColumn("_source_path", F.lit(source_path))
        .withColumn("_ingested_at_utc", F.current_timestamp())
        .withColumn("_etl_run_id", F.lit(RUN_ID))
    )

    row_count = bronze_dataframe.count()
    if row_count == 0:
        raise RuntimeError(f"Source file {source_path} produced 0 rows.")

    (
        bronze_dataframe.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_name)
    )

    load_results.append((file_name, table_name, row_count))
    run_log_rows.append((RUN_ID, "bronze", table_name, row_count, row_count, 0, "SUCCESS"))

if len(load_results) != len(EXPECTED_FILES):
    raise RuntimeError("Not all expected source files were loaded.")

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

run_log_df = spark.createDataFrame(run_log_rows, schema=log_schema).withColumn(
    "logged_at_utc", F.current_timestamp()
)
(
    run_log_df.write.format("delta")
    .mode("append")
    .option("mergeSchema", "true")
    .saveAsTable("etl_run_log")
)

result_dataframe = spark.createDataFrame(
    load_results,
    ["source_file", "target_table", "row_count"],
)
display(result_dataframe.orderBy("target_table"))
print(f"Bronze ingestion completed successfully (run_id={RUN_ID}).")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
