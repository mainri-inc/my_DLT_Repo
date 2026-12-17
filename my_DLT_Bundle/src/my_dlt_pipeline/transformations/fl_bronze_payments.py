# 1. Import
from pyspark import pipelines as dp
from pyspark.sql import functions as F

target_catalog = spark.conf.get("target_catalog")

# 2. Source Path
payments_path = f"/Volumes/{target_catalog}/raw/landing/payments"


# 3. Source Schema
payments_schema = """
    payment_id STRING,
    order_id STRING,
    payment_date STRING,
    payment_amount STRING,
    payment_status STRING,
    currency STRING
"""

# 4. Data Quality Rules
# Technical checks for Bronze and quarantine routing
payments_rules_technical = {
    "valid_payment_id": "payment_id IS NOT NULL",
    "valid_order_id": "order_id IS NOT NULL",
    "valid_payment_date": "TRY_CAST(payment_date AS DATE) IS NOT NULL",
    "valid_payment_amount": "TRY_CAST(payment_amount AS DECIMAL(18,2)) IS NOT NULL"
}

# Data Quality Rules - Payments
# Critical - Stop the flow
payments_rules_fail = {
    "valid_payment_id":
        "payment_id IS NOT NULL",

    "valid_order_id":
        "order_id IS NOT NULL"
}


# Error - Drop invalid records
payments_rules_drop = {
    "positive_payment_amount":
        "TRY_CAST(payment_amount AS DECIMAL(18,2)) IS NOT NULL"
}


# Warning - Keep invalid records
payments_rules_warn = {
    "valid_payment_status":
        "payment_status IN ('SUCCESS', 'FAILED', 'PENDING')",

    "valid_currency":
        "currency = 'CAD'"
}


# 5. Table Definition
# Define Bronze Streaming Table
@dp.table(
    name="tbl_payments_dlt",
    comment="Bronze payments ingested from RAW JSON files",
    table_properties={
    "pipelines.reset.allowed": "false"
    }
)

# 6. Expectations
@dp.expect_all(payments_rules_warn)
# 7. Keep technically valid payments and preserve the Bronze schema.
def fn_load_bronze_payments():
    return (
        spark.readStream.table("vw_payments_validated")
        .filter(F.col("is_valid"))
        .drop("failed_rules", "is_valid")
    )


# 8. Validate each payment before routing it to Bronze or quarantine
@dp.temporary_view(name="vw_payments_validated")
def fn_validate_payments():
    raw = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .schema(payments_schema)
        .load(payments_path)
        .selectExpr("*", "_metadata.file_name AS source_file")
    )

    # Keep the name of every failed rule, even if several fail on one row.
    failures = [
        F.when(F.expr(condition), F.lit(None)).otherwise(F.lit(name))
        for name, condition in payments_rules_technical.items()
    ]
    return (
        raw.withColumn("failed_rules", F.array_compact(F.array(*failures)))
        .withColumn("is_valid", F.size("failed_rules") == 0)
    )


# 9. Quarantine Streaming Table
@dp.table(
    name="tbl_payments_quarantine",
    comment="Payments that failed technical validation"
)
def fn_load_payments_quarantine():

    return (
        spark.readStream.table("vw_payments_validated")
        .filter(~F.col("is_valid"))
    )