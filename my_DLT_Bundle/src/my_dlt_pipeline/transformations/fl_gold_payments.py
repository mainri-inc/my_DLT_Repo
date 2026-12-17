from pyspark import pipelines as dp
from pyspark.sql import functions as F


target_catalog = spark.conf.get("target_catalog")

def fn_summarize_payments(grain_column):
    payments = spark.read.table(f"{target_catalog}.silver.tbl_payments_silver")
    is_successful = F.col("payment_status") == "SUCCESS"
    zero_amount = F.lit("0.00").cast("decimal(18,2)")

    return (
        payments.groupBy(grain_column, "currency")
        .agg(
            F.count("*").alias("payment_count"),
            F.count(F.when(is_successful, F.lit(1))).alias(
                "successful_payment_count"
            ),
            F.sum(
                F.when(is_successful, F.col("payment_amount")).otherwise(
                    zero_amount
                )
            )
            .cast("decimal(28,2)")
            .alias("successful_payment_amount"),
        )
        .select(
            grain_column,
            "currency",
            "payment_count",
            "successful_payment_count",
            "successful_payment_amount",
        )
    )


@dp.materialized_view(
    name=f"{target_catalog}.gold.tbl_payment_daily_summary",
    schema="""
        payment_date DATE,
        currency STRING,
        payment_count BIGINT,
        successful_payment_count BIGINT,
        successful_payment_amount DECIMAL(28,2)
    """,
)
def fn_load_payment_daily_summary():
    return fn_summarize_payments("payment_date")


@dp.materialized_view(
    name=f"{target_catalog}.gold.tbl_payment_order_summary",
    schema="""
        order_id STRING,
        currency STRING,
        payment_count BIGINT,
        successful_payment_count BIGINT,
        successful_payment_amount DECIMAL(28,2)
    """,
)
def fn_load_payment_order_summary():
    return fn_summarize_payments("order_id")