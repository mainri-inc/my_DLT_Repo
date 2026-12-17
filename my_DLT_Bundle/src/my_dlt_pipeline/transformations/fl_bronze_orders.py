from pyspark import pipelines as dp
from pyspark.sql import functions as F

target_catalog = spark.conf.get("target_catalog")

orders_path = f"/Volumes/{target_catalog}/raw/landing/orders"

orders_source_schema = """
    order_id STRING,
    order_date STRING,
    order_amount STRING,
    currency STRING,
    customer_id STRING
"""

orders_bronze_schema = orders_source_schema + ", source_file STRING"


@dp.temporary_view(name="vw_orders_technical_validated")
def fn_validate_orders():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("rescuedDataColumn", "_rescued_data")
        .schema(orders_source_schema)
        .load(orders_path)
        .select(
            "order_id",
            "order_date",
            "order_amount",
            "currency",
            "customer_id",
            F.col("_metadata.file_path").alias("source_file"),
            "_rescued_data",
        )
        .withColumn(
            "is_valid",
            F.col("order_id").isNotNull()
            & (F.trim("order_id") != "")
            & F.col("_rescued_data").isNull(),
        )
    )


@dp.table(
    name=f"{target_catalog}.bronze.tbl_orders_quarantine",
    schema=orders_bronze_schema + ", _rescued_data STRING",
)
def fn_load_bronze_orders_quarantine():
    return (
        spark.readStream.table("vw_orders_technical_validated")
        .filter("NOT is_valid")
        .drop("is_valid")
    )


@dp.table(
    name=f"{target_catalog}.bronze.tbl_orders_dlt",
    schema=orders_bronze_schema,
)
def fn_load_bronze_orders():
    return (
        spark.readStream.table("vw_orders_technical_validated")
        .filter("is_valid")
        .select(
            "order_id",
            "order_date",
            "order_amount",
            "currency",
            "customer_id",
            "source_file",
        )
    )