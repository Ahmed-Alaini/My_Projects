from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago

default_args = {
    "owner":           "ahmed",
    "depends_on_past": False,
    "retries":         2,
    "retry_delay":     timedelta(minutes=5),
    "email_on_failure": False,
}

with DAG(
    dag_id="yemen_wallet_pipeline",
    description="Yemen Wallet End-to-End ETL — Hourly batch pipeline",
    default_args=default_args,
    start_date=days_ago(1),
    schedule_interval="@hourly",
    catchup=False,
    tags=["yemen-wallet", "etl", "batch"],
) as dag:

    # ── Task 1: Extract — ingest CSV to Bronze ──────────────────────────────
    t1_extract = BashOperator(
        task_id="extract_bronze",
        bash_command="cd /opt/airflow && python processing/batch/bronze_layer.py",
    )

    # ── Task 2: Validate ────────────────────────────────────────────────────
    def validate_data(**ctx):
        import glob
        import pandas as pd

        files  = glob.glob("/opt/airflow/data/raw/transactions/*.csv")
        issues = []
        total  = 0

        for f in files:
            df = pd.read_csv(f)
            if df["transaction_id"].isnull().any():
                issues.append(f"{f}: null transaction_ids")
            if (df["amount"] <= 0).any():
                issues.append(f"{f}: non-positive amounts")
            total += len(df)

        if issues:
            raise ValueError(f"Validation FAILED: {issues}")

        print(f" Validation passed. Files: {len(files)}, Rows: {total:,}")

    t2_validate = PythonOperator(
        task_id="validate_data",
        python_callable=validate_data,
    )

    # ── Task 3: Transform — Silver ──────────────────────────────────────────
    t3_silver = BashOperator(
        task_id="transform_silver",
        bash_command="cd /opt/airflow && python processing/batch/silver_layer.py",
    )

    # ── Task 4: Build Gold ──────────────────────────────────────────────────
    t4_gold = BashOperator(
        task_id="build_gold",
        bash_command="cd /opt/airflow && python processing/batch/gold_layer.py",
    )

    # ── Task 5: Load to ClickHouse ──────────────────────────────────────────
    t5_clickhouse = BashOperator(
        task_id="load_clickhouse",
        bash_command="cd /opt/airflow && python storage/clickhouse/load_to_clickhouse.py",
    )

    # ── Task 6: Generate Report ─────────────────────────────────────────────
    def generate_report(**ctx):
        exec_date = ctx["execution_date"].strftime("%Y-%m-%d %H:00")
        print(f"Yemen Wallet pipeline complete for window: {exec_date}")

    t6_report = PythonOperator(
        task_id="generate_report",
        python_callable=generate_report,
    )

    # ── Task Dependencies ───────────────────────────────────────────────────
    t1_extract >> t2_validate >> t3_silver >> t4_gold >> t5_clickhouse >> t6_report
