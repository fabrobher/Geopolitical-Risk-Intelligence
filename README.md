# Global Geopolitical Risk & Commodity Shock Tracker

An end-to-end Big Data architecture built to ingest, store, validate, transform, and prepare geopolitical and financial data for downstream analytical processing.

This workspace currently contains the **Data Ingestion, Pipeline Orchestration, and Spark Transformation layers** of the project.

The system collects data from external sources, stores it in a local S3-compatible Data Lake, validates the raw ingestion layer, and transforms the raw data into optimized Parquet datasets using Apache Spark.

---

## 🏗️ Architecture Overview

The system architecture is containerized using **Docker Compose** to emulate cloud-native components locally without using real AWS resources.

* **Orchestration:** Apache Airflow.
* **Storage Emulation:** LocalStack S3.
* **Distributed Processing:** Apache Spark / PySpark.
* **Data Sources:** GDELT Project API and Yahoo Finance.
* **Storage Format:** Apache Parquet.
* **Data Lake Layers:** Raw Layer and Formatted Layer.

The current pipeline follows this flow:

```text
External Data Sources
        ↓
Raw Data Ingestion
        ↓
LocalStack S3 Raw Layer
        ↓
Raw Data Validation
        ↓
Spark Transformation
        ↓
Formatted Parquet Layer
```

---

## 📁 Repository Structure

```text
├── dags/
│   └── global_geopolitical_risk_pipeline.py      # Airflow DAG defining the full pipeline flow
│
├── scripts/
│   ├── extract/
│   │   ├── extract_gdelt.py                      # Downloads raw GDELT global event files (.zip)
│   │   ├── extract_commodities.py                # Downloads commodity prices and daily returns (.json)
│   │   └── validate_raw_data.py                  # Validates raw ingestion outputs
│   │
│   └── transform/
│       ├── format_gdelt.py                       # Spark transformation for GDELT events
│       └── format_commodities.py                 # Spark transformation for commodity prices
│
├── data/                                         # Local mounted data folder
├── docker-compose.yaml                           # Provisions Airflow, LocalStack, and networking
├── Dockerfile                                    # Custom Airflow image with Java and PySpark
├── init_datalake.py                              # Creates the LocalStack S3 bucket
├── check_s3.py                                   # Helper script to inspect S3 bucket contents
├── download_samples.py                           # Downloads S3 objects into the local data folder
└── README.md
```

---

## 📦 Data Sources

### GDELT Project

The pipeline downloads the latest available GDELT event file from the GDELT public data feed.

The raw files are stored as compressed ZIP files in the Data Lake:

```text
data/raw/gdelt/events/date=YYYY-MM-DD/
```

These files contain global geopolitical events extracted from international news sources.

---

### Yahoo Finance Commodities

The project uses the `yfinance` Python library to collect recent market information for selected commodities.

The monitored commodities are:

```text
Brent_Oil
WTI_Oil
Natural_Gas
Wheat
Corn
Copper
```

For each commodity, the pipeline stores:

```text
ticker
price_close
daily_return_pct
source
```

The raw commodity data is stored as JSON:

```text
data/raw/finance/commodities/date=YYYY-MM-DD/
```

---

## 🗂️ Data Lake Structure

The project follows a layered Data Lake approach.

### Raw Layer

The raw layer stores the original downloaded data without transformation.

```text
data/raw/gdelt/events/date=YYYY-MM-DD/
data/raw/finance/commodities/date=YYYY-MM-DD/
```

Expected raw files:

```text
*.zip
commodity_prices_YYYY-MM-DD.json
```

---

### Formatted Layer

The formatted layer stores cleaned and structured datasets generated with Apache Spark.

```text
data/formatted/gdelt/events/
data/formatted/finance/commodities/
```

The formatted datasets are written in **Parquet** format and partitioned by date.

Expected Spark output files include:

```text
_SUCCESS
part-00000-....snappy.parquet
```

---

## ⚙️ Technologies Used

| Technology             | Purpose                                           |
| ---------------------- | ------------------------------------------------- |
| Docker                 | Containerized execution environment               |
| Docker Compose         | Multi-container orchestration                     |
| Apache Airflow         | Workflow orchestration                            |
| LocalStack             | Local AWS S3-compatible storage                   |
| Apache Spark / PySpark | Distributed data transformation                   |
| Java 11                | Spark runtime requirement                         |
| Python                 | Ingestion, validation, and transformation scripts |
| boto3                  | Communication with LocalStack S3                  |
| requests               | GDELT file download                               |
| yfinance               | Commodity price extraction                        |
| Parquet                | Optimized columnar storage                        |

---

## 🚀 Quick Start Guide

Follow these steps to launch the project and execute the current pipeline.

---

## 1. Prerequisites

Make sure Docker Desktop is installed and running.

Check Docker with:

```powershell
docker --version
docker compose version
```

Also make sure Python is available:

```powershell
python --version
```

If `python` does not work on Windows, try:

```powershell
py --version
```

---

## 2. Install Local Python Dependencies

Some helper scripts are executed from the host machine, so local Python dependencies are required.

```powershell
python -m pip install boto3 requests yfinance
```

If needed, use:

```powershell
py -m pip install boto3 requests yfinance
```

---

## 3. Start the Infrastructure

Open a terminal in the project root directory and run:

```powershell
docker compose up -d
```

This starts the containerized environment, including LocalStack and Airflow.

Verify that the containers are running:

```powershell
docker ps
```

You should see containers such as:

```text
geopolitical_localstack
geopolitical_airflow
```

Depending on the project version, Airflow may appear as separate webserver and scheduler containers.

---

## 4. Initialize the S3 Data Lake

Create the required S3 bucket inside LocalStack:

```powershell
python init_datalake.py
```

Expected output:

```text
Bucket 'geopolitical-data-lake' successfully created on LocalStack S3!
```

If the bucket already exists, the script may return a warning. This is not necessarily a problem.

---

## 5. Open Airflow

Access the Airflow web interface:

```text
http://localhost:8888
```

Default credentials:

```text
Username: airflow
Password: airflow
```

Locate the DAG:

```text
global_geopolitical_risk_pipeline
```

Activate it if necessary and click:

```text
Trigger DAG
```

---

## 🔄 Pipeline Flow

The current pipeline is composed of the following stages:

```text
extract_gdelt_events
extract_commodity_prices
        ↓
validate_raw_data
        ↓
format_gdelt_with_spark
format_commodities_with_spark
```

---

## 1. Raw Data Extraction

### GDELT Extraction

The GDELT extraction task downloads the latest available compressed global event file and stores it in LocalStack S3.

Output path:

```text
data/raw/gdelt/events/date=YYYY-MM-DD/
```

Expected format:

```text
*.zip
```

---

### Commodity Extraction

The commodity extraction task queries Yahoo Finance and stores the latest commodity market data as JSON.

Output path:

```text
data/raw/finance/commodities/date=YYYY-MM-DD/
```

Expected format:

```text
commodity_prices_YYYY-MM-DD.json
```

---

## 2. Raw Data Validation

The validation task checks that the raw files exist and have the expected characteristics.

The validation includes:

```text
GDELT raw file exists
GDELT raw file is not empty
GDELT raw file has .zip format
Commodity raw file exists
Commodity raw file is not empty
Commodity raw file has .json format
```

If validation fails, the pipeline stops.

---

## 3. Spark Transformation Layer

After successful raw data validation, the Spark transformation scripts convert the raw data into structured Parquet datasets.

---

### GDELT Formatting

The GDELT transformation script reads raw GDELT ZIP files from:

```text
s3a://geopolitical-data-lake/data/raw/gdelt/events/*/*.zip
```

It extracts and maps relevant GDELT fields such as:

```text
actor1_country
actor2_country
country_code
event_code
event_root_code
goldstein_score
avg_tone
num_mentions
source_url
event_date
```

The script filters events related to the following target countries:

```text
UKR
RUS
ISR
PSE
IRN
CHN
TWN
USA
```

The formatted GDELT dataset is written to:

```text
s3a://geopolitical-data-lake/data/formatted/gdelt/events
```

The output is partitioned by:

```text
event_date
```

---

### Commodities Formatting

The commodities transformation script reads raw JSON files from:

```text
s3a://geopolitical-data-lake/data/raw/finance/commodities/*/*.json
```

It flattens the nested commodity JSON into a structured dataset with the following columns:

```text
price_date
commodity
series_id
price_close
daily_return_pct
source
```

The formatted commodities dataset is written to:

```text
s3a://geopolitical-data-lake/data/formatted/finance/commodities
```

The output is partitioned by:

```text
price_date
```

---

## ▶️ Running Transformation Scripts Manually

The Spark transformation scripts can also be executed manually inside the Airflow container.

### Run GDELT Formatting

```powershell
docker exec -it geopolitical_airflow python /opt/airflow/scripts/transform/format_gdelt.py
```

If your project uses separate Airflow containers:

```powershell
docker exec -it geopolitical_airflow_webserver python /opt/airflow/scripts/transform/format_gdelt.py
```

---

### Run Commodities Formatting

```powershell
docker exec -it geopolitical_airflow python /opt/airflow/scripts/transform/format_commodities.py
```

If your project uses separate Airflow containers:

```powershell
docker exec -it geopolitical_airflow_webserver python /opt/airflow/scripts/transform/format_commodities.py
```

---

## 🔍 Inspecting the Data Lake

To check the current contents of the LocalStack S3 bucket, run:

```powershell
python check_s3.py
```

Expected raw layer output:

```text
data/raw/gdelt/events/date=YYYY-MM-DD/...
data/raw/finance/commodities/date=YYYY-MM-DD/...
```

Expected formatted layer output:

```text
data/formatted/gdelt/events/...
data/formatted/finance/commodities/...
```

---

## 📥 Downloading Samples Locally

To download the S3 objects into the local project folder, run:

```powershell
python download_samples.py
```

This recreates the S3 folder structure locally under:

```text
data/
```

Example:

```text
data/raw/gdelt/events/date=YYYY-MM-DD/
data/raw/finance/commodities/date=YYYY-MM-DD/
data/formatted/gdelt/events/
data/formatted/finance/commodities/
```

---

## ✅ Expected Successful Execution

The project is correctly executed if the following checklist is completed:

```text
[OK] Docker containers are running
[OK] LocalStack bucket exists
[OK] Airflow is accessible
[OK] Raw GDELT ZIP file exists
[OK] Raw commodities JSON file exists
[OK] Raw validation succeeds
[OK] GDELT Spark formatting succeeds
[OK] Commodities Spark formatting succeeds
[OK] Formatted GDELT Parquet files are created
[OK] Formatted commodities Parquet files are created
[OK] _SUCCESS files are present in the formatted layer
```

---

## 🛠️ Troubleshooting

### Docker is not running

Start Docker Desktop and run:

```powershell
docker compose up -d
```

---

### The S3 bucket does not exist

Run:

```powershell
python init_datalake.py
```

---

### Airflow is not accessible

Check whether the container is running:

```powershell
docker ps
```

Then inspect the logs:

```powershell
docker logs geopolitical_airflow
```

If your project uses separate Airflow containers:

```powershell
docker logs geopolitical_airflow_webserver
docker logs geopolitical_airflow_scheduler
```

---

### No raw data appears in S3

Run:

```powershell
python check_s3.py
```

Then verify that the following paths exist:

```text
data/raw/gdelt/events/date=YYYY-MM-DD/
data/raw/finance/commodities/date=YYYY-MM-DD/
```

If they do not exist, trigger the Airflow DAG again.

---

### Spark cannot connect to LocalStack

Make sure LocalStack is running:

```powershell
docker ps
```

The Spark scripts are configured to connect to LocalStack through:

```text
http://172.17.0.1:5566
```

This endpoint allows Spark inside Docker to access the LocalStack service exposed on the host.

---

### Spark tasks appear green but no formatted data is created

Check whether the DAG tasks are still placeholders.

The Spark transformation tasks must execute:

```text
/opt/airflow/scripts/transform/format_gdelt.py
/opt/airflow/scripts/transform/format_commodities.py
```

If they are implemented as dummy tasks, they will not generate formatted data.

---

## 🎯 Current Project Output

At this stage, the project produces two formatted Parquet datasets:

```text
s3a://geopolitical-data-lake/data/formatted/gdelt/events
s3a://geopolitical-data-lake/data/formatted/finance/commodities
```

These datasets are ready for downstream analytical processing and visualization layers.
