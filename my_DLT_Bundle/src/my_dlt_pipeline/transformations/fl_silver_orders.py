from pyspark import pipelines as dp
from pyspark.sql import functions as F


target_catalog = spark.conf.get("target_catalog")


orders_silver_schema = """
    order_id STRING,
    order_date DATE,
    order_amount DECIMAL(18,2),
    currency STRING,
    customer_id STRING,
    source_file STRING
"""


@dp.temporary_view(name="vw_orders_business_validated")
def fn_validate_silver_orders():
    orders = spark.read.table(f"{target_catalog}.bronze.tbl_orders_dlt").selectExpr(
        "TRIM(order_id) AS order_id",
        "TRY_CAST(order_date AS DATE) AS order_date",
        "TRY_CAST(order_amount AS DECIMAL(18,2)) AS order_amount",
        "UPPER(TRIM(currency)) AS currency",
        "NULLIF(TRIM(customer_id), '') AS customer_id",
        "source_file",
    )

    failed_rules = F.array(
        F.when(F.col("order_date").isNull(), F.lit("INVALID_ORDER_DATE")),
        F.when(
            F.col("order_amount").isNull() | (F.col("order_amount") <= 0),
            F.lit("INVALID_ORDER_AMOUNT"),
        ),
        F.when(
            F.col("currency").isNull() | (F.col("currency") != "CAD"),
            F.lit("INVALID_CURRENCY"),
        ),
    )

    return orders.withColumn(
        "failed_rules", F.filter(failed_rules, lambda rule: rule.isNotNull())
    )


@dp.materialized_view(
    name=f"{target_catalog}.silver.tbl_orders_silver",
    schema=orders_silver_schema,
)
def fn_load_silver_orders():
    return (
        spark.read.table("vw_orders_business_validated")
        .filter(F.size("failed_rules") == 0)
        .drop("failed_rules")
    )


@dp.materialized_view(
    name=f"{target_catalog}.silver.tbl_orders_silver_quarantine",
    schema=orders_silver_schema + ", failed_rules ARRAY<STRING>",
)
def fn_load_silver_orders_quarantine():
    return spark.read.table("vw_orders_business_validated").filter(
        F.size("failed_rules") > 0
    )