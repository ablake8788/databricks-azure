# src/schwab_etl/jdbc.py

from typing import Dict, Optional
from pyspark.sql import DataFrame, SparkSession

SQLSERVER_DRIVER = "com.microsoft.sqlserver.jdbc.SQLServerDriver"


def jdbc_properties(user: str, password: str) -> Dict[str, str]:
    return {
        "user": user,
        "password": password,
        "driver": SQLSERVER_DRIVER,
    }


def read_table_full(spark: SparkSession, jdbc_url: str, table: str, props: Dict[str, str]) -> DataFrame:
    return spark.read.jdbc(url=jdbc_url, table=table, properties=props)


def read_table_incremental(
    spark: SparkSession,
    jdbc_url: str,
    table: str,
    props: Dict[str, str],
    watermark_col: str,
    last_watermark: Optional[str],
) -> DataFrame:
    where_clause = "1=1" if not last_watermark else f"{watermark_col} > '{last_watermark}'"
    query = f"(SELECT * FROM {table} WHERE {where_clause}) AS src"
    return spark.read.jdbc(url=jdbc_url, table=query, properties=props)
