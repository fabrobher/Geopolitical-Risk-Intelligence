from datetime import datetime, timedelta
import sys

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

sys.path.append("/opt/airflow")

from scripts.extract.extract_gdelt import upload_to_datalake as extract_gdelt_fn
from scripts.extract.extract_commodities import download_commodity_prices as extract_commodities_fn
from scripts.extract.validate_raw_data import validate_raw_layers as validate_fn


default_args = {
    "owner": "student_team",
    "depends_on_past": False,
    "start_date": datetime(2026, 5, 24),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


with DAG(
    dag_id="global_geopolitical_risk_pipeline",
    default_args=default_args,
    description="End-to-end Big Data pipeline for geopolitical risk analysis",
    schedule_interval="@daily",
    catchup=False,
    tags=["big-data", "gdelt", "commodities", "elasticsearch"],
) as dag:

    extract_gdelt_events = PythonOperator(
        task_id="extract_gdelt_events",
        python_callable=extract_gdelt_fn,
    )

    extract_commodity_prices = PythonOperator(
        task_id="extract_commodity_prices",
        python_callable=extract_commodities_fn,
    )

    validate_raw_data = PythonOperator(
        task_id="validate_raw_data",
        python_callable=validate_fn,
    )

    format_gdelt_with_spark = BashOperator(
        task_id="format_gdelt_with_spark",
        bash_command="python /opt/airflow/scripts/transform/format_gdelt.py",
    )

    format_commodities_with_spark = BashOperator(
        task_id="format_commodities_with_spark",
        bash_command="python /opt/airflow/scripts/transform/format_commodities.py",
    )

    build_risk_index = BashOperator(
        task_id="build_risk_index",
        bash_command="python /opt/airflow/scripts/analytics/build_risk_index.py",
    )

    index_to_elasticsearch = BashOperator(
        task_id="index_to_elasticsearch",
        bash_command="python /opt/airflow/scripts/analytics/index_to_elasticsearch.py",
    )

    [extract_gdelt_events, extract_commodity_prices] >> validate_raw_data

    validate_raw_data >> [
        format_gdelt_with_spark,
        format_commodities_with_spark,
    ]

    [
        format_gdelt_with_spark,
        format_commodities_with_spark,
    ] >> build_risk_index

    build_risk_index >> index_to_elasticsearch