from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "cloud",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="daily_stock_pipeline",
    description="Crawl stocks daily to MinIO then Spark ETL to MySQL",
    start_date=datetime(2026, 1, 1),
    schedule_interval="0 0 * * *",   
    catchup=False,
    default_args=default_args,
    tags=["stocks", "minio", "spark", "mysql"],
) as dag:

    crawl_daily = BashOperator(
        task_id="crawl_daily",
        bash_command=(
            "export INGEST_DT={{ ds }} && "
            "python3 /opt/spark-apps/crawl_his_data.py"
        ),
    )

    spark_etl_daily = BashOperator(
        task_id="spark_etl_daily",
        bash_command=(
            "export INGEST_DT={{ ds }} && "
            "spark-submit "
            "--master spark://spark-master:7077 "
            "--deploy-mode client "
            "/opt/spark-apps/ETL_job.py"
        ),
    )

    crawl_daily >> spark_etl_daily
