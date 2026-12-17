from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F


target_catalog = spark.conf.get("target_catalog")

customers_silver_schema = """
    customer_id STRING,
    customer_name STRING,
    source_file STRING
"""


@dp.temporary_view(name="vw_customers_business_validated")
def fn_validate_silver_customers():
    customers = spark.read.table(f"{target_catalog}.bronze.tbl_customers_dlt").selectExpr(
        "TRIM(customer_id) AS customer_id",
        "NULLIF(TRIM(customer_name), '') AS customer_name",
        "source_file",
    )

    by_customer_id = Window.partitionBy("customer_id")
    valid_name_count = F.count("customer_name").over(by_customer_id)

    return customers.withColumn(
        "failed_rule",
        F.when(F.col("customer_name").isNull(), F.lit("MISSING_CUSTOMER_NAME"))
        .when(valid_name_count > 1, F.lit("DUPLICATE_CUSTOMER_ID")),
    )


@dp.materialized_view(
    name=f"{target_catalog}.silver.tbl_customers_silver",
    schema=customers_silver_schema,
)
def fn_load_silver_customers():
    return (
        spark.read.table("vw_customers_business_validated")
        .filter("failed_rule IS NULL")
        .select("customer_id", "customer_name", "source_file")
    )


@dp.materialized_view(
    name=f"{target_catalog}.silver.tbl_customers_silver_quarantine",
    schema=customers_silver_schema + ", failed_rule STRING",
)
def fn_load_silver_customers_quarantine():
    return (
        spark.read.table("vw_customers_business_validated")
        .filter("failed_rule IS NOT NULL")
        .select("customer_id", "customer_name", "source_file", "failed_rule")
    )