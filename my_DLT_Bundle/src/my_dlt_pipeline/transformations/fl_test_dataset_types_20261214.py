from pyspark import pipelines as dp

@dp.table(name="st_test_payments")
def fn_st_test_payments():
    return (
        spark.readStream.table("tbl_payments_dlt")
        .filter("TRY_CAST(payment_amount AS DECIMAL(18,2)) > 0")
    )


@dp.materialized_view(name="mv_test_payments")
def fn_mv_test_payments():
    return (
        spark.read.table("tbl_payments_dlt")
        .filter("TRY_CAST(payment_amount AS DECIMAL(18,2)) > 0")
    )    


@dp.temporary_view(name="vw_test_payments")
def fn_vw_test_payments():
    return (
        spark.read.table("tbl_payments_dlt")
        .filter("TRY_CAST(payment_amount AS DECIMAL(18,2)) > 0")
    )    