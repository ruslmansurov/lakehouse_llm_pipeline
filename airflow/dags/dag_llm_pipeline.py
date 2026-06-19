from datetime import datetime, timedelta
from pathlib import Path
from airflow import DAG
from cosmos import DbtDag, ProjectConfig, ProfileConfig, ExecutionConfig
from cosmos.profiles import PostgresUserPasswordProfileMapping

# Базовые параметры SLA и запусков
DEFAULT_ARGS = {
    "owner": "Ruslan.DataEng",
    "depends_on_past": False,
    "start_date": datetime(2026, 1, 1),
    "email_on_failure": True,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
}

# Маппинг продакшн-подключения к СУБД
profile_config = ProfileConfig(
    profile_name="lakehouse_profile",
    target_name="prod",
    profile_mapping=PostgresUserPasswordProfileMapping(
        conn_id="trino_dwh_prod",
        profile_args={"schema": "analytics_marts"},
    )
)

# Автоматический рендеринг dbt-моделей в Airflow
dag_llm_pipeline = DbtDag(
    project_config=ProjectConfig(
        manifest_path=Path("/usr/local/airflow/dbt_project/target/manifest.json"),
        project_dir=Path("/usr/local/airflow/dbt_project"),
    ),
    profile_config=profile_config,
    execution_config=ExecutionConfig(
        dbt_executable_path="/usr/local/airflow/.venv/bin/dbt",
    ),
    schedule_interval="0 4 * * *",  # Каждый день в 04:00 утра
    default_args=DEFAULT_ARGS,
    dag_id="enterprise_llm_lakehouse_pipeline",
    catchup=False,
    tags=["AI_Platform", "LLM", "dbt_Cosmos", "Data_Quality"],
)