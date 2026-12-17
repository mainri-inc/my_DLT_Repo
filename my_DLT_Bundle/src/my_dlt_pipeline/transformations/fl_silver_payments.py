from pyspark import pipelines as dp
from pyspark.sql import functions as F

target_catalog = spark.conf.get("target_catalog")

 

# ============================================================
# Part 1 — Schema Definitions
# Part 1 — 表结构定义
# ============================================================

# Target schema for Silver production
# Silver 生产表结构

silver_schema = """
    payment_id       STRING,
    order_id         STRING,
    payment_date     DATE,
    payment_amount   DECIMAL(18,2),
    payment_status   STRING,
    currency         STRING,
    source_file      STRING
"""


# Target schema for Silver quarantine
# Silver 隔离表结构

quarantine_schema = """
    payment_id       STRING,
    order_id         STRING,
    payment_date     DATE,
    payment_amount   DECIMAL(18,2),
    payment_status   STRING,
    currency         STRING,
    source_file      STRING,
    failed_rules     ARRAY<STRING>
"""


# Business columns used for deduplication
# 用于业务去重的字段

business_columns = [
    "payment_id",
    "order_id",
    "payment_date",
    "payment_amount",
    "payment_status",
    "currency"
]


# ============================================================
# Part 2 — Data Standardization
# Part 2 — 数据标准化
# ============================================================

@dp.temporary_view(name="vw_payments_standardized")
def fn_standardize_payments():
    return (
        spark.read.table(f"{target_catalog}.bronze.tbl_payments_dlt")
        .selectExpr(
            "TRIM(payment_id) AS payment_id",
            "TRIM(order_id) AS order_id",
            "TRY_CAST(payment_date AS DATE) AS payment_date",
            "TRY_CAST(payment_amount AS DECIMAL(18,2)) AS payment_amount",
            "UPPER(TRIM(payment_status)) AS payment_status",
            "UPPER(TRIM(currency)) AS currency",
            "CAST(source_file AS STRING) AS source_file"
        )
    )


# ============================================================
# Part 3 — Business Validation
# Part 3 — 业务规则验证
# ============================================================

silver_rules = {

    "BR01_valid_payment_id":
        "payment_id IS NOT NULL AND payment_id <> ''",

    "BR02_valid_order_id":
        "order_id IS NOT NULL AND order_id <> ''",

    "BR03_valid_payment_date":
        "payment_date IS NOT NULL",

    "BR04_valid_payment_amount":
        "payment_amount IS NOT NULL AND payment_amount > 0",

    "BR05_valid_payment_status":
        """
        payment_status IS NOT NULL
        AND payment_status IN ('SUCCESS', 'FAILED', 'PENDING')
        """,

    "BR06_valid_currency":
        "currency IS NOT NULL AND currency = 'CAD'"
}


@dp.temporary_view(name="vw_payments_business_validated")
@dp.expect_all(silver_rules)
def fn_validate_silver_payments():

    df = spark.read.table("vw_payments_standardized")

    failed_rules = F.filter(
        F.array(*[
            F.when(
                ~F.coalesce(
                    F.expr(condition),
                    F.lit(False)
                ),
                F.lit(rule_name)
            )
            for rule_name, condition in silver_rules.items()
        ]),
        lambda x: x.isNotNull()
    )

    return (
        df
        .withColumn("failed_rules", failed_rules)
        .withColumn("is_valid", F.size("failed_rules") == 0)
    )


# ============================================================
# Part 4 — Conflict Detection
# Part 4 — 冲突检测
# ============================================================

@dp.temporary_view(name="vw_payments_conflicts")
def fn_detect_payment_conflicts():

    df = (
        spark.read.table("vw_payments_business_validated")
        .filter("is_valid = true")
    )

    return (
        df
        .select(*business_columns)
        .distinct()
        .groupBy("payment_id")
        .agg(
            F.count("*").alias("version_count")
        )
        .filter("version_count > 1")
        .select("payment_id")
    )


# ============================================================
# Temporarily disable Part 5 and Part 6 for ST-to-MV migration
# 为了完成 ST 到 MV 的迁移，暂时停用 Part 5 和 Part 6
# ============================================================

 

# ============================================================
# Part 5 — Silver Production Table
# Part 5 — Silver 生产表
# ============================================================

@dp.materialized_view(
    name=f"{target_catalog}.silver.tbl_payments_silver",
    comment="Validated and deduplicated payments",
    schema=silver_schema
)
def fn_load_silver_payments():

    valid_df = (
        spark.read.table("vw_payments_business_validated")
        .filter("is_valid = true")
    )

    conflict_df = spark.read.table("vw_payments_conflicts")

    return (
        valid_df
        .join(
            conflict_df,
            on="payment_id",
            how="left_anti"
        )
        .groupBy(*business_columns)
        .agg(
            F.min("source_file").alias("source_file")
        )
        .select(
            "payment_id",
            "order_id",
            "payment_date",
            "payment_amount",
            "payment_status",
            "currency",
            "source_file"
        )
    )


# ============================================================
# Part 6 — Silver Quarantine Table
# Part 6 — Silver 隔离表
# ============================================================

@dp.materialized_view(
    name=f"{target_catalog}.silver.tbl_payments_silver_quarantine",
    comment="Invalid or conflicting payment records",
    schema=quarantine_schema
)
def fn_load_silver_quarantine():

    df = spark.read.table("vw_payments_business_validated")

    conflict_df = spark.read.table("vw_payments_conflicts")

    # Business validation failures
    # 业务规则不合格的数据

    invalid_df = (
        df
        .filter("is_valid = false")
        .drop("is_valid")
    )

    # Conflicting payment records
    # 存在冲突的付款记录

    conflicting_df = (
        df
        .filter("is_valid = true")
        .join(
            conflict_df,
            on="payment_id",
            how="inner"
        )
        .withColumn(
            "failed_rules",
            F.array(F.lit("BR07_payment_id_conflict"))
        )
        .drop("is_valid")
    )

    return (
        invalid_df
        .unionByName(conflicting_df)
        .select(
            "payment_id",
            "order_id",
            "payment_date",
            "payment_amount",
            "payment_status",
            "currency",
            "source_file",
            "failed_rules"
        )
    )

 