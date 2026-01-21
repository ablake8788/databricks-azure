# src/schwab_etl/config.py

from dataclasses import dataclass
from typing import Optional


@dataclass(frozen=True)
class SqlConfig:
    host: str
    port: int
    database: str
    user: str
    password: str
    encrypt: bool = True
    trust_server_certificate: bool = False

    @property
    def jdbc_url(self) -> str:
        enc = "true" if self.encrypt else "false"
        tsc = "true" if self.trust_server_certificate else "false"
        return (
            f"jdbc:sqlserver://{self.host}:{self.port};"
            f"databaseName={self.database};"
            f"encrypt={enc};trustServerCertificate={tsc};"
        )


@dataclass(frozen=True)
class PathsConfig:
    bronze_path: str
    silver_path: str
    gold_path: str


@dataclass(frozen=True)
class PipelineConfig:
    source_table: str = "dbo.SchwabQuotes_History"
    bronze_schema: str = "bronze"
    silver_schema: str = "silver"
    gold_schema: str = "gold"

    bronze_table: str = "schwabquotes_history"
    silver_table: str = "schwabquotes_history"

    gold_latest_table: str = "latest_quote_by_symbol"
    gold_daily_table: str = "daily_symbol_stats"

    watermark_column: str = "InsertedAt"
    initial_load: bool = False
    lower_bound: Optional[str] = None  # optional override watermark start

