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

from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

spark.conf.set("spark.sql.session.timeZone", "UTC")

RUN_ID = str(uuid.uuid4())

SOURCE_TABLES = [
    "currencyexchange",
    "customer",
    "date",
    "orderrows",
    "orders",
    "product",
    "sales",
    "store",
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
    "linenumber",
    "age",
}

LONG_COLUMNS = {
    "datekey",
    "productkey",
    "categorykey",
    "subcategorykey",
    "customerkey",
    "storekey",
    "geoareakey",
    "orderkey",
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
    "totalamount",
}

COORDINATE_COLUMNS = {"latitude", "longitude"}

DATE_COLUMNS = {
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
                    | F.lower(cleaned_value).isin("null", "none", "n/a", "na"),
                    F.lit(None).cast("string"),
                )
                .otherwise(cleaned_value)
                .alias(column_name)
            )
        else:
            expressions.append(F.col(column_name))
    return dataframe.select(*expressions)


def parse_multi_format_date(column_name: str):
    raw = F.col(column_name)
    date_parser = getattr(F, "try_to_date", F.to_date)
    return F.coalesce(
        date_parser(raw, "yyyy-MM-dd"),
        date_parser(raw, "M/d/yyyy"),
        date_parser(raw, "MM/dd/yyyy"),
    )


def target_cast_expr(column_name: str):
    if column_name in DATE_COLUMNS:
        return parse_multi_format_date(column_name)
    if column_name in LONG_COLUMNS or column_name.endswith("key"):
        return F.expr(f"try_cast(`{column_name}` AS BIGINT)")
    if column_name in INTEGER_COLUMNS:
        return F.expr(f"try_cast(`{column_name}` AS INT)")
    if column_name in COORDINATE_COLUMNS:
        return F.expr(f"try_cast(`{column_name}` AS DECIMAL(10,6))")
    if column_name in DECIMAL_COLUMNS:
        return F.expr(f"try_cast(`{column_name}` AS DECIMAL(18,4))")
    return None


def apply_data_types_with_dq(dataframe, entity_name: str):
    reason_exprs = []
    typed_projections = []
    business_columns = [c for c in dataframe.columns if not c.startswith("_")]

    for column_name in dataframe.columns:
        if column_name.startswith("_"):
            typed_projections.append(F.col(column_name))
            continue

        cast_expr = target_cast_expr(column_name)
        if cast_expr is None:
            typed_projections.append(F.col(column_name))
            continue

        reason_exprs.append(
            F.when(
                F.col(column_name).isNotNull() & cast_expr.isNull(),
                F.lit(f"invalid_cast:{column_name}"),
            )
        )
        typed_projections.append(cast_expr.alias(column_name))

    if not reason_exprs:
        empty_q = spark.createDataFrame(
            [],
            StructType(
                [
                    StructField("_etl_run_id", StringType(), False),
                    StructField("_dq_layer", StringType(), False),
                    StructField("_dq_entity", StringType(), False),
                    StructField("_dq_reason", StringType(), False),
                    StructField("_raw_payload", StringType(), True),
                ]
            ),
        ).withColumn("_dq_quarantined_at_utc", F.current_timestamp())
        return dataframe.select(*typed_projections), empty_q

    flagged_df = dataframe.withColumn("_dq_reason", F.concat_ws("; ", *reason_exprs))

    quarantine_df = (
        flagged_df.filter(F.col("_dq_reason") != "")
        .select(
            F.lit(RUN_ID).alias("_etl_run_id"),
            F.lit("silver").alias("_dq_layer"),
            F.lit(entity_name).alias("_dq_entity"),
            F.col("_dq_reason"),
            F.to_json(F.struct(*[F.col(c) for c in business_columns])).alias("_raw_payload"),
        )
        .withColumn("_dq_quarantined_at_utc", F.current_timestamp())
    )

    valid_df = (
        flagged_df.filter(F.col("_dq_reason") == "").drop("_dq_reason").select(*typed_projections)
    )
    return valid_df, quarantine_df


transformation_results = []
quarantine_frames = []
run_log_rows = []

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

    cleaned_df = clean_string_columns(bronze_dataframe)
    typed_valid_df, entity_quarantine_df = apply_data_types_with_dq(cleaned_df, target_table)

    quarantined_count = entity_quarantine_df.count()
    if quarantined_count > 0:
        quarantine_frames.append(entity_quarantine_df)

    silver_dataframe = (
        typed_valid_df.dropDuplicates(business_columns)
        .withColumn("_silver_processed_at_utc", F.current_timestamp())
        .withColumn("_silver_source_table", F.lit(source_table))
        .withColumn("_etl_run_id", F.lit(RUN_ID))
    )

    target_row_count = silver_dataframe.count()
    duplicate_rows_removed = source_row_count - quarantined_count - target_row_count

    if target_row_count == 0:
        raise RuntimeError(f"Silver table {target_table} produced 0 valid rows.")
    if target_row_count > source_row_count:
        raise RuntimeError(
            f"Silver table {target_table} contains more rows than its source."
        )

    (
        silver_dataframe.write.format("delta")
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
            quarantined_count,
            "SUCCESS",
        )
    )
    run_log_rows.append(
        (
            RUN_ID,
            "silver",
            target_table,
            source_row_count,
            target_row_count,
            quarantined_count,
            "SUCCESS",
        )
    )

if quarantine_frames:
    combined_quarantine_df = quarantine_frames[0]
    for q_df in quarantine_frames[1:]:
        combined_quarantine_df = combined_quarantine_df.unionByName(q_df)
else:
    combined_quarantine_df = spark.createDataFrame(
        [],
        StructType(
            [
                StructField("_etl_run_id", StringType(), False),
                StructField("_dq_layer", StringType(), False),
                StructField("_dq_entity", StringType(), False),
                StructField("_dq_reason", StringType(), False),
                StructField("_raw_payload", StringType(), True),
            ]
        ),
    ).withColumn("_dq_quarantined_at_utc", F.current_timestamp())

(
    combined_quarantine_df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("dq_quarantine")
)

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
    transformation_results,
    [
        "source_table",
        "target_table",
        "source_row_count",
        "target_row_count",
        "duplicate_rows_removed",
        "quarantined_rows",
        "status",
    ],
)
display(result_dataframe.orderBy("target_table"))
print(f"Silver transformation completed successfully (run_id={RUN_ID}).")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
