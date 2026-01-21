# src/schwab_etl/bronze_ingest.py

from typing import Optional
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

from schwab_etl.jdbc import jdbc_properties, read_table_full, read_table_incremental


def _get_last_watermark(spark: SparkSession, full_bronze_table: str, watermark_col: str) -> Optional[str]:
    try:
        max_row = (spark.table(full_bronze_table)
                   .select(F.max(F.col(watermark_col)).alias("max_ts"))
                   .collect()[0])
        max_ts = max_row["max_ts"]
        return None if max_ts is None else str(max_ts)
    except Exception:
        return None


def _ensure_external_delta_table(spark: SparkSession, full_table_name: str, path: str) -> None:
    spark.sql(f"CREATE TABLE IF NOT EXISTS {full_table_name} USING DELTA LOCATION '{path}'")


def write_bronze(df: DataFrame, bronze_path: str, full_bronze_table: str) -> None:
    spark = df.sparkSession

    out = (df
           .withColumn("_ingested_at", F.current_timestamp())
           .withColumn("_ingest_date", F.to_date(F.col("_ingested_at"))))

    (out.write
        .format("delta")
        .mode("append")
        .partitionBy("_ingest_date")
        .save(bronze_path))

    _ensure_external_delta_table(spark, full_bronze_table, bronze_path)


def ingest_bronze(
    spark: SparkSession,
    jdbc_url: str,
    source_table: str,
    user: str,
    password: str,
    bronze_path: str,
    full_bronze_table: str,
    watermark_col: str,
    initial_load: bool = False,
    lower_bound: Optional[str] = None,
) -> str:
    props = jdbc_properties(user, password)

    if initial_load:
        df = read_table_full(spark, jdbc_url, source_table, props)
        write_bronze(df, bronze_path, full_bronze_table)
        return "BRONZE_FULL_LOAD"

    last_wm = lower_bound or _get_last_watermark(spark, full_bronze_table, watermark_col)
    df = read_table_incremental(spark, jdbc_url, source_table, props, watermark_col, last_wm)

    # Avoid Spark action if you expect very large frames; but this is acceptable as a basic guard.
    if df.rdd.isEmpty():
        return f"BRONZE_INCREMENTAL_NOOP last_watermark={last_wm}"

    write_bronze(df, bronze_path, full_bronze_table)
    return f"BRONZE_INCREMENTAL_APPEND last_watermark={last_wm}"
