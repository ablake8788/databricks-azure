# src/schwab_etl/gold_aggregates.py

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


def ensure_external_delta_table(spark: SparkSession, full_table_name: str, path: str) -> None:
    spark.sql(f"CREATE TABLE IF NOT EXISTS {full_table_name} USING DELTA LOCATION '{path}'")


def build_gold_latest_by_symbol(
    spark: SparkSession,
    full_silver_table: str,
    gold_latest_path: str,
    full_gold_latest_table: str,
) -> None:
    df = spark.table(full_silver_table).filter(F.col("Symbol").isNotNull())

    w = Window.partitionBy("Symbol").orderBy(F.col("InsertedAt").desc_nulls_last())
    latest = (df.withColumn("_rn", F.row_number().over(w))
                .filter(F.col("_rn") == 1)
                .drop("_rn"))

    latest.write.format("delta").mode("overwrite").save(gold_latest_path)
    ensure_external_delta_table(spark, full_gold_latest_table, gold_latest_path)


def build_gold_daily_stats(
    spark: SparkSession,
    full_silver_table: str,
    gold_daily_path: str,
    full_gold_daily_table: str,
) -> None:
    df = spark.table(full_silver_table).filter(F.col("Symbol").isNotNull())

    daily = (df
        .withColumn("quote_date", F.to_date(F.col("InsertedAt")))
        .groupBy("Symbol", "quote_date")
        .agg(
            F.max("QuoteHighPrice").alias("high_price"),
            F.min("QuoteLowPrice").alias("low_price"),
            F.max("QuoteClosePrice").alias("close_price"),
            F.max("QuoteTotalVolume").alias("total_volume"),
            F.max("InsertedAt").alias("last_seen_at"),
        ))

    daily.write.format("delta").mode("overwrite").save(gold_daily_path)
    ensure_external_delta_table(spark, full_gold_daily_table, gold_daily_path)
