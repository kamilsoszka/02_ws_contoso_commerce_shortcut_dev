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
import re

SOURCE_FOLDER = "Files/contoso-clean-source"

EXPECTED_FILES = [
    "currencyexchange.csv",
    "customer.csv",
    "date.csv",
    "orderrows.csv",
    "orders.csv",
    "product.csv",
    "sales.csv",
    "store.csv"
]


def normalize_column_name(column_name: str) -> str:
    normalized_name = column_name.strip().lower()
    normalized_name = re.sub(r"[^a-z0-9_]", "_", normalized_name)
    normalized_name = re.sub(r"_+", "_", normalized_name)
    return normalized_name.strip("_")


load_results = []

for file_name in EXPECTED_FILES:
    source_path = f"{SOURCE_FOLDER}/{file_name}"
    table_name = f"bronze_{file_name.replace('.csv', '')}"

    dataframe = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .option("mode", "FAILFAST")
        .csv(source_path)
    )

    normalized_columns = [
        F.col(f"`{column_name}`").alias(normalize_column_name(column_name))
        for column_name in dataframe.columns
    ]

    bronze_dataframe = (
        dataframe
        .select(*normalized_columns)
        .withColumn("_source_file", F.lit(file_name))
        .withColumn("_source_path", F.lit(source_path))
        .withColumn("_ingested_at_utc", F.current_timestamp())
    )

    row_count = bronze_dataframe.count()

    (
        bronze_dataframe.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_name)
    )

    load_results.append((file_name, table_name, row_count))

result_dataframe = spark.createDataFrame(
    load_results,
    ["source_file", "target_table", "row_count"]
)

display(result_dataframe.orderBy("target_table"))

if len(load_results) != len(EXPECTED_FILES):
    raise RuntimeError("Not all expected source files were loaded.")

print("Bronze ingestion completed successfully.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
