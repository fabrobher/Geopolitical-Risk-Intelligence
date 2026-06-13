import subprocess
import time
import sys
import urllib.request


AIRFLOW_CONTAINER = "geopolitical_airflow"
DAG_ID = "global_geopolitical_risk_pipeline"


def run_command(command, description):
    print(f"\n=== {description} ===")
    print(f"Running: {command}")

    result = subprocess.run(command, shell=True)

    if result.returncode != 0:
        print(f"\nERROR: {description} failed.")
        sys.exit(result.returncode)

    print(f"OK: {description}")


def wait_for_url(url, service_name, timeout_seconds=180):
    print(f"\nWaiting for {service_name} at {url}...")

    start_time = time.time()

    while time.time() - start_time < timeout_seconds:
        try:
            with urllib.request.urlopen(url, timeout=5) as response:
                if response.status < 500:
                    print(f"OK: {service_name} is available.")
                    return
        except Exception:
            pass

        time.sleep(5)

    print(f"ERROR: {service_name} did not become available in time.")
    sys.exit(1)


def main():
    print("\nStarting Global Geopolitical Risk Pipeline launcher...")

    wait_for_url(
        "http://localhost:5566/_localstack/health",
        "LocalStack",
        timeout_seconds=120
    )

    wait_for_url(
        "http://localhost:9200",
        "Elasticsearch",
        timeout_seconds=180
    )

    wait_for_url(
        "http://localhost:8888",
        "Airflow",
        timeout_seconds=180
    )

    run_command(
        "python init_datalake.py",
        "Initializing LocalStack S3 bucket"
    )

    run_command(
        f"docker exec {AIRFLOW_CONTAINER} airflow dags unpause {DAG_ID}",
        "Unpausing Airflow DAG"
    )

    run_command(
        f"docker exec {AIRFLOW_CONTAINER} airflow dags trigger {DAG_ID}",
        "Triggering Airflow DAG"
    )

    print("\nPipeline triggered successfully.")
    print("Monitor the execution in Airflow:")
    print("http://localhost:8888")
    print("Username: airflow")
    print("Password: airflow")

    print("Open Kibana after the Airflow DAG finishes.")
    print("http://localhost:5601")


if __name__ == "__main__":
    main()