# src/schwab_etl/__main__.py
# databricks_azure/
# ├─ notebooks/                         # Databricks-facing orchestration
# │  └─ run_pipeline.py                 # Driver to launch pipeline (params, environment)
# │
# ├─ resources/                         # Databricks Asset Bundle / deployment descriptors
# │  └─ bundle.yml                      # Jobs/tasks/cluster definitions
# │
# ├─ src/                               # Installable Python package source
# │  └─ schwab_etl/                     # Core ETL library (medallion pattern)
# │     ├─ __init__.py                  # Package init
# │     ├─ __main__.py                  # CLI/module entrypoint (python -m schwab_etl)
# │     ├─ main.py                      # Pipeline coordinator / dispatcher
# │     ├─ config.py                    # Env/config management
# │     ├─ jdbc.py                      # External DB connectivity helpers
# │     ├─ bronze_ingest.py             # Bronze stage ingestion
# │     ├─ silver_transform.py          # Silver stage transformations
# │     └─ gold_aggregates.py           # Gold stage aggregates/curation
# │
# ├─ pyproject.toml                     # Packaging + tooling config
# ├─ requirements-dev.txt               # Dev dependencies
# ├─ project_info.docx                  # Documentation
# ├─ required_packages.docx             # Documentation
# └─ .venv/                             # Local virtual environment (local only)


import os

def _env_bool(name: str, default: str = "false") -> bool:
    return os.environ.get(name, default).strip().lower() == "true"

def main():
    from pyspark.sql import SparkSession
    from schwab_etl.main import run_pipeline, RuntimeSecrets

    spark = SparkSession.builder.getOrCreate()

    secrets = RuntimeSecrets(
        sql_host=os.environ["SQL_HOST"],
        sql_port=int(os.environ.get("SQL_PORT", "1433")),
        sql_database=os.environ["SQL_DATABASE"],
        sql_user=os.environ["SQL_USER"],
        sql_password=os.environ["SQL_PASSWORD"],
        sql_encrypt=_env_bool("SQL_ENCRYPT", "true"),
        sql_trust_server_certificate=_env_bool("SQL_TRUST_SERVER_CERTIFICATE", "false"),
        adls_bronze_path=os.environ["ADLS_BRONZE_PATH"],
        adls_silver_path=os.environ["ADLS_SILVER_PATH"],
        adls_gold_path=os.environ["ADLS_GOLD_PATH"],
    )

    initial_load = _env_bool("INITIAL_LOAD", "false")
    lower_bound = os.environ.get("LOWER_BOUND")

    run_pipeline(spark=spark, secrets=secrets, initial_load=initial_load, lower_bound=lower_bound)

if __name__ == "__main__":
    main()
