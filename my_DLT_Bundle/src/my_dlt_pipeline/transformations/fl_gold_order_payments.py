from pyspark import pipelines as dp
from pyspark.sql import functions as F


target_catalog = spark.conf.get("target_catalog")

@dp.materialized_view(
    name=f"{target_catalog}.gold.tbl_order_payment_overview",
    schema="""
        order_id STRING,
        order_date DATE,
        currency STRING,
        order_amount DECIMAL(18,2),
        successful_payment_amount DECIMAL(28,2),
        customer_id STRING,
        customer_name STRING
    """,
)
def fn_load_order_payment_overview():
    orders = spark.read.table(f"{target_catalog}.silver.tbl_orders_silver")

    payment_totals = spark.read.table(
        f"{target_catalog}.gold.tbl_payment_order_summary"
    ).select("order_id", "currency", "successful_payment_amount")

    customers = spark.read.table(
        f"{target_catalog}.silver.tbl_customers_silver"
    ).select("customer_id", "customer_name")

    return (
        orders.join(payment_totals, on=["order_id", "currency"], how="left")
        .join(customers, on="customer_id", how="left")
        .select(
            "order_id",
            "order_date",
            "currency",
            "order_amount",
            F.coalesce(
                F.col("successful_payment_amount"),
                F.lit("0.00").cast("decimal(28,2)"),
            ).alias("successful_payment_amount"),
            "customer_id",
            "customer_name",
        )
    )