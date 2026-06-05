from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
import sys

# Permette ad Airflow di trovare i tuoi script Python
sys.path.append('/opt/airflow')

# Importiamo le funzioni dai file che hai creato in precedenza
from scripts.extract.extract_gdelt import upload_to_datalake as extract_gdelt_fn
from scripts.extract.extract_commodities import download_commodity_prices as extract_commodities_fn
from scripts.extract.validate_raw_data import validate_raw_layers as validate_fn

# Configurazione di base del DAG
default_args = {
    'owner': 'student_1',
    'depends_on_past': False,
    'start_date': datetime(2026, 5, 24),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Definizione della Pipeline
with DAG(
    'global_geopolitical_risk_pipeline',
    default_args=default_args,
    description='End-to-End Big Data pipeline for Geopolitical Risk',
    schedule_interval='@daily',
    catchup=False,
) as dag:

    # Task 1: Estrazione GDELT
    task_extract_gdelt = PythonOperator(
        task_id='extract_gdelt_events',
        python_callable=extract_gdelt_fn,
    )

    # Task 2: Estrazione Commodities (Yahoo Finance)
    task_extract_commodities = PythonOperator(
        task_id='extract_commodity_prices',
        python_callable=extract_commodities_fn,
    )

    # Task 3: Controllo Qualità Dati
    task_validate_raw_data = PythonOperator(
        task_id='validate_raw_data',
        python_callable=validate_fn,
    )

    # Placeholder per Studente 2 (Spark)
    task_format_gdelt = DummyOperator(task_id='format_gdelt_with_spark')
    task_format_commodities = DummyOperator(task_id='format_commodities_with_spark')
    task_combine = DummyOperator(task_id='combine_datasets_with_spark')
    task_anomaly = DummyOperator(task_id='detect_anomalies')
    task_risk_score = DummyOperator(task_id='calculate_risk_score')

    # Placeholder per Studente 3 (Elasticsearch)
    task_index_es = DummyOperator(task_id='index_to_elasticsearch')

    # ORDINE DI ESECUZIONE COMPLETO DELLA PIPELINE
    [task_extract_gdelt, task_extract_commodities] >> task_validate_raw_data
    
    task_validate_raw_data >> [task_format_gdelt, task_format_commodities] >> task_combine
    
    task_combine >> [task_anomaly, task_risk_score] >> task_index_es