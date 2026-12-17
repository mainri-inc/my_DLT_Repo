from pyspark import pipelines as dp
from pyspark.sql import functions as F

target_catalog = spark.conf.get("target_catalog")


customers_path = f"/Volumes/{target_catalog}/raw/landing/customers"

customers_source_schema = """
    customer_id STRING,
    customer_name STRING
"""

customers_bronze_schema = customers_source_schema + ", source_file STRING"


@dp.temporary_view(name="vw_customers_technical_validated")
def fn_validate_customers():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("pathGlobFilter", "*.json")
        .option("rescuedDataColumn", "_rescued_data")
        .schema(customers_source_schema)
        .load(customers_path)
        .select(
            "customer_id",
            "customer_name",
            F.col("_metadata.file_path").alias("source_file"),
            "_rescued_data",
        )
        .withColumn(
            "is_valid",
            F.col("customer_id").isNotNull()
            & (F.trim("customer_id") != "")
            & F.col("_rescued_data").isNull(),
        )
    )


@dp.table(
    name=f"{target_catalog}.bronze.tbl_customers_dlt",
    schema=customers_bronze_schema,
)
def fn_load_bronze_customers():
    return (
        spark.readStream.table("vw_customers_technical_validated")
        .filter("is_valid")
        .select("customer_id", "customer_name", "source_file")
    )


@dp.table(
    name=f"{target_catalog}.bronze.tbl_customers_quarantine",
    schema=customers_bronze_schema + ", _rescued_data STRING",
)
def fn_load_bronze_customers_quarantine():
    return (
        spark.readStream.table("vw_customers_technical_validated")
        .filter("NOT is_valid")
        .drop("is_valid")
    )




    