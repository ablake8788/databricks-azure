
# src/schwab_etl/silver_transform.py

from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F


def transform_silver(bronze_df: DataFrame) -> DataFrame:
    df = bronze_df

    # Normalize Symbol
    df = df.withColumn("Symbol", F.when(F.col("Symbol").isNotNull(), F.upper(F.col("Symbol"))).otherwise(F.col("Symbol")))

    # Example: ensure key columns exist and drop rows without keys
    df = df.filter(F.col("StageId").isNotNull() & F.col("RawId").isNotNull())

    return df


def dedup_latest_by_key(df: DataFrame) -> DataFrame:
    # Latest per (StageId, RawId) using InsertedAt as ordering
    w = Window.partitionBy("StageId", "RawId").orderBy(F.col("InsertedAt").desc_nulls_last())
    return (df.withColumn("_rn", F.row_number().over(w))
              .filter(F.col("_rn") == 1)
              .drop("_rn"))


def ensure_external_delta_table(spark: SparkSession, full_table_name: str, path: str) -> None:
    spark.sql(f"CREATE TABLE IF NOT EXISTS {full_table_name} USING DELTA LOCATION '{path}'")


def upsert_to_silver(
    spark: SparkSession,
    full_bronze_table: str,
    silver_path: str,
    full_silver_table: str,
) -> None:
    bronze_df = spark.table(full_bronze_table)
    cleaned = transform_silver(bronze_df)
    latest = dedup_latest_by_key(cleaned)

    ensure_external_delta_table(spark, full_silver_table, silver_path)

    latest.createOrReplaceTempView("src_latest")

    spark.sql(f"""
      MERGE INTO {full_silver_table} AS tgt
      USING src_latest AS src
      ON tgt.StageId = src.StageId AND tgt.RawId = src.RawId
      WHEN MATCHED THEN UPDATE SET *
      WHEN NOT MATCHED THEN INSERT *
    """)
