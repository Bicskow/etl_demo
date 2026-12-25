from datetime import datetime, timedelta, timezone

import airflow
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

import transformation


def etl():
    spark = transformation.create_spark_session()
    try:
        movies_df, users_df = transformation.extract(spark)
        ratings_df = transformation.transform(movies_df, users_df)
        transformation.load(ratings_df)
    finally:
        spark.stop()


default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="movie_ratings_etl",
    default_args=default_args,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
) as dag:
    etl_task = PythonOperator(
        task_id="etl_task",
        python_callable=etl,
    )
