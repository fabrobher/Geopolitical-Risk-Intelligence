# Global Geopolitical Risk & Commodity Shock Tracker

An end-to-end Big Data project that ingests, stores, validates, transforms, combines, enriches with machine learning, indexes and visualizes geopolitical and financial data.

The project builds a local Data Lake architecture using Docker, Apache Airflow, LocalStack S3, Apache Spark, Spark MLlib, Elasticsearch and Kibana.

The final goal is to generate a **Global Geopolitical Risk Index** by combining geopolitical event data from GDELT with commodity market data from Yahoo Finance. The resulting dataset is enriched with machine-learning-based risk patterns, indexed into Elasticsearch and exposed through a Kibana dashboard.

---

## Table of Contents

* [Project Overview](#project-overview)
* [Architecture Overview](#architecture-overview)
* [Repository Structure](#repository-structure)
* [Data Sources](#data-sources)
* [Data Lake Structure](#data-lake-structure)
* [Pipeline Stages](#pipeline-stages)
* [Machine Learning Risk Clustering](#machine-learning-risk-clustering)
* [Technologies Used](#technologies-used)
* [Quick Start Guide](#quick-start-guide)
* [One-command Pipeline Execution](#one-command-pipeline-execution)
* [Running the Pipeline with Airflow](#running-the-pipeline-with-airflow)
* [Running Scripts Manually](#running-scripts-manually)
* [Inspecting the Data Lake](#inspecting-the-data-lake)
* [Downloading Data Lake Files Locally](#downloading-data-lake-files-locally)
* [Elasticsearch and Kibana](#elasticsearch-and-kibana)
* [Dashboard Visualizations](#dashboard-visualizations)
* [Expected Output](#expected-output)
* [Troubleshooting](#troubleshooting)
* [Project Notes](#project-notes)
* [Final Project Output](#final-project-output)
* [Authors](#authors)

---

## Project Overview

This project implements a complete Big Data pipeline with the following objectives:

1. Ingest external data from the Internet.
2. Store raw data in a local S3-compatible Data Lake.
3. Validate the raw ingestion layer.
4. Transform raw data into clean analytical datasets using Apache Spark.
5. Combine multiple data sources into a final usage layer.
6. Calculate geopolitical and commodity-based risk indicators.
7. Enrich the final risk index with machine-learning-based clusters using Spark MLlib.
8. Index the final results into Elasticsearch.
9. Build a Kibana dashboard to expose the results to end users.

The project focuses on geopolitical risk analysis and commodity market shocks.

The final analytical output is a dataset called:

```text
geopolitical-risk-index
```

This dataset contains aggregated geopolitical indicators, commodity price movement indicators, anomaly flags, rule-based risk scores, risk levels and machine-learning risk patterns.

---

## Architecture Overview

The system is fully containerized using Docker Compose.

The architecture emulates a cloud-native Big Data environment locally:

```text
External Data Sources
        ↓
Airflow Orchestration
        ↓
Raw Data Ingestion
        ↓
LocalStack S3 Raw Layer
        ↓
Raw Data Validation
        ↓
Spark Formatting Layer
        ↓
Formatted Parquet Layer
        ↓
Spark Usage / Combination Layer
        ↓
Spark MLlib Risk Clustering
        ↓
Usage Parquet Layer
        ↓
Elasticsearch Indexing
        ↓
Kibana Dashboard
```

Main components:

* **Apache Airflow** orchestrates the complete pipeline.
* **LocalStack S3** emulates AWS S3 locally.
* **Apache Spark / PySpark** performs distributed data transformations.
* **Spark MLlib** enriches the final result with machine-learning risk clusters.
* **Elasticsearch** stores the final indexed analytical dataset.
* **Kibana** exposes the final results through an interactive dashboard.
* **Docker Compose** runs all services locally.

---

## Repository Structure

```text
.
├── dags/
│   └── global_geopolitical_risk_pipeline.py
│
├── data/
│
├── kibana/
│   └── export.ndjson
│
├── scripts/
│   ├── analytics/
│   │   ├── build_risk_index.py
│   │   └── index_to_elasticsearch.py
│   │
│   ├── extract/
│   │   ├── extract_commodities.py
│   │   ├── extract_gdelt.py
│   │   └── validate_raw_data.py
│   │
│   └── transform/
│       ├── format_commodities.py
│       └── format_gdelt.py
│
├── check_s3.py
├── docker-compose.yaml
├── Dockerfile
├── download_samples.py
├── init_datalake.py
├── run_pipeline.py
├── README.md
└── .gitignore
```

Runtime folders and generated files such as `data/raw/`, `data/formatted/`, `data/usage/`, `logs/`, `__pycache__/`, LocalStack cache files and temporary certificates are created during execution and should not be committed to the repository.

The `data/` folder may exist in the repository as an empty base folder, but the generated Data Lake files can be recreated by running the pipeline.

### Main files

| File                                   | Purpose                                                                                      |
| -------------------------------------- | -------------------------------------------------------------------------------------------- |
| `global_geopolitical_risk_pipeline.py` | Airflow DAG that orchestrates the complete pipeline                                          |
| `extract_gdelt.py`                     | Downloads raw GDELT event files                                                              |
| `extract_commodities.py`               | Downloads commodity market data                                                              |
| `validate_raw_data.py`                 | Validates the raw ingestion layer                                                            |
| `format_gdelt.py`                      | Converts raw GDELT ZIP files into formatted Parquet                                          |
| `format_commodities.py`                | Converts commodity JSON files into formatted Parquet                                         |
| `build_risk_index.py`                  | Builds the final usage layer, calculates risk indicators and applies ML clustering           |
| `index_to_elasticsearch.py`            | Indexes the final usage layer into Elasticsearch                                             |
| `init_datalake.py`                     | Initializes the LocalStack S3 bucket                                                         |
| `run_pipeline.py`                      | One-command launcher that initializes the Data Lake bucket and triggers the full Airflow DAG |
| `check_s3.py`                          | Lists the content of the S3 Data Lake                                                        |
| `download_samples.py`                  | Downloads S3 objects into the local `data/` folder                                           |
| `kibana/export.ndjson`                 | Kibana dashboard export file                                                                 |

---

## Data Sources

## 1. GDELT Project

The pipeline uses GDELT event files as the geopolitical data source.

GDELT provides global event data extracted from international news sources. The raw files are downloaded as compressed ZIP files.

Raw GDELT files are stored in:

```text
data/raw/gdelt/events/date=YYYY-MM-DD/
```

Expected raw format:

```text
*.zip
```

The transformation layer extracts the CSV content from the ZIP files and maps relevant event fields.

Main fields extracted:

```text
event_date
actor1_country
actor2_country
country_code
event_code
event_root_code
goldstein_score
avg_tone
num_mentions
source_url
```

The GDELT transformation filters events related to the following target countries:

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

---

## 2. Yahoo Finance Commodities

The project uses Yahoo Finance through the `yfinance` Python library to collect commodity market data.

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
commodity
series_id
price_close
daily_return_pct
source
price_date
```

Raw commodity data is stored in JSON format:

```text
data/raw/finance/commodities/date=YYYY-MM-DD/
```

Expected raw file:

```text
commodity_prices_YYYY-MM-DD.json
```

---

## Data Lake Structure

The project follows a layered Data Lake architecture.

---

## Raw Layer

The raw layer stores the original downloaded data without analytical transformation.

```text
data/raw/gdelt/events/date=YYYY-MM-DD/
data/raw/finance/commodities/date=YYYY-MM-DD/
```

Expected files:

```text
*.zip
commodity_prices_YYYY-MM-DD.json
```

---

## Formatted Layer

The formatted layer stores cleaned and structured datasets in Parquet format.

```text
data/formatted/gdelt/events/
data/formatted/finance/commodities/
```

The formatted datasets are partitioned by date.

GDELT formatted output:

```text
data/formatted/gdelt/events/event_date=YYYY-MM-DD/
```

Commodities formatted output:

```text
data/formatted/finance/commodities/price_date=YYYY-MM-DD/
```

Expected Spark output files:

```text
_SUCCESS
part-00000-....snappy.parquet
```

---

## Usage Layer

The usage layer stores the final analytical output of the project.

```text
data/usage/geopolitical_risk_index/
```

This layer combines:

* Aggregated GDELT geopolitical event indicators.
* Commodity price movement indicators.
* Price anomaly detection.
* Rule-based risk score calculation.
* Risk level classification.
* Machine-learning risk clusters generated with Spark MLlib KMeans.

Expected usage layer output:

```text
data/usage/geopolitical_risk_index/market_date=YYYY-MM-DD/
part-00000-....snappy.parquet
_SUCCESS
```

---

## Pipeline Stages

The complete Airflow DAG is composed of the following tasks:

```text
extract_gdelt_events
extract_commodity_prices
        ↓
validate_raw_data
        ↓
format_gdelt_with_spark
format_commodities_with_spark
        ↓
build_risk_index
        ↓
index_to_elasticsearch
```

---

## 1. Raw Data Extraction

### GDELT Extraction

The GDELT extraction task downloads the latest available compressed GDELT event file and uploads it to LocalStack S3.

Output path:

```text
s3://geopolitical-data-lake/data/raw/gdelt/events/date=YYYY-MM-DD/
```

Expected file type:

```text
.zip
```

---

### Commodity Extraction

The commodity extraction task queries Yahoo Finance and stores the latest commodity data as JSON.

Output path:

```text
s3://geopolitical-data-lake/data/raw/finance/commodities/date=YYYY-MM-DD/
```

Expected file type:

```text
.json
```

---

## 2. Raw Data Validation

The validation task checks that the raw files exist and have the expected format.

Validation checks include:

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

## 3. Spark Formatting Layer

The formatting layer converts raw data into clean Parquet datasets.

---

### GDELT Formatting

The GDELT formatting script reads raw ZIP files from:

```text
s3a://geopolitical-data-lake/data/raw/gdelt/events/*/*.zip
```

Because GDELT files are compressed ZIP files, the script reads them as binary files, extracts the inner CSV content, parses tab-separated rows, maps the relevant columns and writes the result as Parquet.

Formatted output:

```text
s3a://geopolitical-data-lake/data/formatted/gdelt/events
```

Partition column:

```text
event_date
```

Main columns:

```text
event_date
actor1_country
actor2_country
country_code
event_code
event_root_code
goldstein_score
avg_tone
num_mentions
source_url
```

---

### Commodities Formatting

The commodities formatting script reads raw JSON files from:

```text
s3a://geopolitical-data-lake/data/raw/finance/commodities/*/*.json
```

It flattens the nested JSON structure into a tabular dataset.

Formatted output:

```text
s3a://geopolitical-data-lake/data/formatted/finance/commodities
```

Partition column:

```text
price_date
```

Main columns:

```text
price_date
commodity
series_id
price_close
daily_return_pct
source
```

---

## 4. Usage Layer: Geopolitical Risk Index

The usage layer is created by:

```text
scripts/analytics/build_risk_index.py
```

This script reads:

```text
s3a://geopolitical-data-lake/data/formatted/gdelt/events
s3a://geopolitical-data-lake/data/formatted/finance/commodities
```

It aggregates GDELT events by:

```text
event_date
country_code
```

The aggregation computes:

```text
event_count
avg_tone
avg_goldstein_score
total_mentions
sample_source_url
```

It also prepares commodity data with:

```text
market_date
commodity
series_id
price_close
daily_return_pct
commodity_source
```

Because the GDELT sample data may contain historical event dates while the commodity data is collected from the current market date, the usage layer combines both sources using a cross-join strategy.

This allows the project to build a demonstrable analytical output even when the two sources do not share the exact same date.

Final output columns:

```text
event_date
market_date
country_code
commodity
series_id
event_count
avg_tone
avg_goldstein_score
total_mentions
price_close
daily_return_pct
price_anomaly
price_anomaly_score
risk_score
risk_level
ml_risk_cluster
ml_risk_profile
cluster_avg_risk_score
sample_source_url
commodity_source
```

---

## Risk Score Logic

The final rule-based risk score combines geopolitical event intensity, media tone, Goldstein score and commodity price anomaly.

The current formula is:

```text
risk_score =
    event_count * 0.35
  + abs(avg_tone) * 8.0
  + abs(avg_goldstein_score) * 5.0
  + abs(daily_return_pct) * 10.0
```

The result is rounded to two decimals.

---

## Price Anomaly Logic

A commodity price anomaly is detected when the absolute daily return is greater than or equal to 2%.

```text
price_anomaly = abs(daily_return_pct) >= 2.0
```

The anomaly score is:

```text
price_anomaly_score = abs(daily_return_pct)
```

---

## Risk Level Classification

The project classifies risk into three levels:

```text
High    → risk_score >= 80
Medium  → risk_score >= 50 and risk_score < 80
Low     → risk_score < 50
```

---

## Machine Learning Risk Clustering

The project enriches the final usage layer with a machine learning step based on Spark MLlib KMeans clustering.

The model uses the following numerical features:

```text
event_count
avg_tone
avg_goldstein_score
total_mentions
daily_return_pct
price_anomaly_score
risk_score
```

These features are assembled into a feature vector, standardized and then used to train a KMeans model with three clusters.

The machine learning model produces the following fields:

```text
ml_risk_cluster
ml_risk_profile
cluster_avg_risk_score
```

The `ml_risk_cluster` field stores the numerical cluster assigned by the KMeans model.

The `ml_risk_profile` field provides a human-readable interpretation of the cluster:

```text
ML Low-risk pattern
ML Medium-risk pattern
ML High-risk pattern
```

The `cluster_avg_risk_score` field stores the average risk score of the cluster.

This machine-learning enrichment allows the dashboard to show not only manually designed risk levels, but also data-driven risk patterns learned from the final analytical dataset.

---

## 5. Elasticsearch Indexing

The final usage layer is indexed into Elasticsearch by:

```text
scripts/analytics/index_to_elasticsearch.py
```

The Elasticsearch index is:

```text
geopolitical-risk-index
```

The indexing script:

1. Connects to Elasticsearch.
2. Creates the index if it does not exist.
3. Defines field mappings.
4. Reads the usage layer from S3.
5. Converts Spark rows into JSON-safe documents.
6. Uses bulk indexing to send documents to Elasticsearch.

Document IDs follow this structure:

```text
event_date_market_date_country_code_commodity
```

Example:

```text
2014-02-18_2026-06-12_020_Brent_Oil
```

---

## 6. Kibana Dashboard

The project exposes the final Elasticsearch index through Kibana.

Kibana URL:

```text
http://localhost:5601
```

Data View:

```text
geopolitical-risk-index
```

Time field:

```text
market_date
```

Dashboard name:

```text
Global Geopolitical Risk Dashboard
```

The dashboard is designed as a risk intelligence tool. It combines a rule-based risk score with machine-learning clustering, allowing users to analyze geopolitical and commodity risk not only by country and commodity, but also by data-driven ML risk patterns.

---

## Technologies Used

| Technology             | Purpose                                                               |
| ---------------------- | --------------------------------------------------------------------- |
| Docker                 | Containerized execution environment                                   |
| Docker Compose         | Multi-container orchestration                                         |
| Apache Airflow         | Pipeline orchestration                                                |
| LocalStack             | Local AWS S3-compatible storage                                       |
| Apache Spark / PySpark | Distributed data formatting and analytical processing                 |
| Spark MLlib            | Machine-learning risk clustering                                      |
| Java 11                | Spark runtime requirement                                             |
| Python                 | Ingestion, validation, transformation, analytics and indexing scripts |
| boto3                  | Communication with LocalStack S3                                      |
| requests               | GDELT file download                                                   |
| yfinance               | Commodity price extraction                                            |
| Parquet                | Optimized columnar storage                                            |
| Elasticsearch          | Search and analytical index                                           |
| Kibana                 | Dashboard and visualization layer                                     |

---

## Quick Start Guide

## 1. Prerequisites

Make sure Docker Desktop is installed and running.

Check Docker:

```powershell
docker --version
docker compose version
```

Check Python:

```powershell
python --version
```

If needed on Windows:

```powershell
py --version
```

---

## 2. Install Local Python Dependencies

Some helper scripts are executed from the host machine.

Install the local Python dependencies:

```powershell
python -m pip install boto3 requests yfinance
```

If needed:

```powershell
py -m pip install boto3 requests yfinance
```

---

## 3. Start the Infrastructure

From the project root directory:

```powershell
docker compose up -d
```

Verify containers:

```powershell
docker ps
```

Expected containers:

```text
geopolitical_localstack
geopolitical_airflow
geopolitical_elasticsearch
geopolitical_kibana
```

Service URLs:

```text
Airflow:        http://localhost:8888
Elasticsearch: http://localhost:9200
Kibana:         http://localhost:5601
LocalStack S3:  http://localhost:5566
```

Airflow credentials:

```text
Username: airflow
Password: airflow
```

---

## 4. Launch the Full Pipeline

After the infrastructure is running, the complete pipeline can be launched with one command:

```powershell
python run_pipeline.py
```

This launcher script performs the following actions:

```text
1. Waits until LocalStack is available.
2. Waits until Elasticsearch is available.
3. Waits until Airflow is available.
4. Initializes the LocalStack S3 bucket by calling init_datalake.py.
5. Unpauses the Airflow DAG.
6. Triggers the full Airflow pipeline.
```

The bucket initialization is handled automatically by `run_pipeline.py`, so it is not necessary to run `init_datalake.py` manually during the normal execution flow.

The complete startup sequence is:

```powershell
docker compose up -d
python run_pipeline.py
```

---

## 5. Monitor the Pipeline

Access Airflow:

```text
http://localhost:8888
```

Default credentials:

```text
Username: airflow
Password: airflow
```

Find the DAG:

```text
global_geopolitical_risk_pipeline
```

After running `python run_pipeline.py`, the DAG should already be triggered automatically.

The full DAG execution can be monitored from the Airflow web interface.

After the DAG finishes successfully, open Kibana:

```text
http://localhost:5601
```

---

## One-command Pipeline Execution

The project includes a launcher script:

```text
run_pipeline.py
```

This script is designed to simplify the execution of the whole project.

After starting the Docker infrastructure:

```powershell
docker compose up -d
```

the full data pipeline can be started with:

```powershell
python run_pipeline.py
```

This script automatically initializes the Data Lake bucket and triggers the Airflow DAG.

Internally, it runs the Data Lake initialization step through:

```text
init_datalake.py
```

The purpose of `init_datalake.py` is to create or verify the LocalStack S3 bucket used by the project:

```text
geopolitical-data-lake
```

This bucket is required because all raw, formatted and usage datasets are stored under:

```text
s3://geopolitical-data-lake/
```

The Docker containers only start the infrastructure. They do not automatically create the S3 bucket. Therefore, `init_datalake.py` prepares the local Data Lake before the Airflow DAG starts writing data.

The complete one-command execution flow is:

```text
docker compose up -d
        ↓
python run_pipeline.py
        ↓
init_datalake.py creates/verifies the S3 bucket
        ↓
Airflow DAG is unpaused
        ↓
Airflow DAG is triggered
        ↓
extract → validate → format → combine → ML clustering → index
```

This supports the “run all in once” requirement, since the whole data pipeline can be launched from a single command after the Docker infrastructure is running.

---

## Running the Pipeline with Airflow

The recommended way to execute the full pipeline is:

```powershell
docker compose up -d
python run_pipeline.py
```

The `run_pipeline.py` script initializes the Data Lake bucket, unpauses the DAG and triggers the complete Airflow workflow.

The full DAG runs all stages:

```text
extract_gdelt_events
extract_commodity_prices
validate_raw_data
format_gdelt_with_spark
format_commodities_with_spark
build_risk_index
index_to_elasticsearch
```

After a successful execution:

1. Raw data is available in the raw layer.
2. Formatted Parquet data is available in the formatted layer.
3. The final ML-enriched risk index is available in the usage layer.
4. Elasticsearch contains the `geopolitical-risk-index` index.
5. Kibana can display the dashboard.

The DAG can also be triggered manually from the Airflow UI if needed:

```text
http://localhost:8888
```

---

## Running Scripts Manually

The scripts can also be executed manually for debugging or development purposes.

---

## Initialize LocalStack S3 Bucket Manually

Normally, this step is executed automatically by `run_pipeline.py`.

If needed, the bucket can also be initialized manually with:

```powershell
python init_datalake.py
```

---

## Inspect S3 Data Lake

```powershell
python check_s3.py
```

---

## Run GDELT Extraction Manually

```powershell
docker exec -it geopolitical_airflow python /opt/airflow/scripts/extract/extract_gdelt.py
```

---

## Run Commodities Extraction Manually

```powershell
docker exec -it geopolitical_airflow python /opt/airflow/scripts/extract/extract_commodities.py
```

---

## Run Raw Data Validation Manually

```powershell
docker exec -it geopolitical_airflow python /opt/airflow/scripts/extract/validate_raw_data.py
```

---

## Run GDELT Formatting Manually

```powershell
docker exec -it geopolitical_airflow python /opt/airflow/scripts/transform/format_gdelt.py
```

---

## Run Commodities Formatting Manually

```powershell
docker exec -it geopolitical_airflow python /opt/airflow/scripts/transform/format_commodities.py
```

---

## Build Risk Index Manually

```powershell
docker exec -it geopolitical_airflow python /opt/airflow/scripts/analytics/build_risk_index.py
```

---

## Index to Elasticsearch Manually

```powershell
docker exec -it geopolitical_airflow python /opt/airflow/scripts/analytics/index_to_elasticsearch.py
```

---

## Check Elasticsearch Index

```powershell
curl http://localhost:9200/geopolitical-risk-index/_search?pretty
```

Or open in the browser:

```text
http://localhost:9200/geopolitical-risk-index/_search?pretty
```

---

## Inspecting the Data Lake

The main Data Lake output is written to LocalStack S3.

To inspect the content of the simulated S3 Data Lake, run:

```powershell
python check_s3.py
```

Expected output after a full successful run:

```text
data/raw/gdelt/events/date=YYYY-MM-DD/...
data/raw/finance/commodities/date=YYYY-MM-DD/...

data/formatted/gdelt/events/event_date=YYYY-MM-DD/...
data/formatted/finance/commodities/price_date=YYYY-MM-DD/...

data/usage/geopolitical_risk_index/market_date=YYYY-MM-DD/...
```

This command lists the objects stored inside the LocalStack S3 bucket. These objects may not appear immediately as local folders in the project directory because the pipeline writes to S3-compatible storage.

---

## Downloading Data Lake Files Locally

The pipeline stores the generated datasets inside LocalStack S3, not directly as local folders in the project directory.

After running the full pipeline:

```powershell
docker compose up -d
python run_pipeline.py
```

the Data Lake content can be checked with:

```powershell
python check_s3.py
```

This command lists the objects stored in the LocalStack S3 bucket, including the raw, formatted and usage layers:

```text
data/raw/...
data/formatted/...
data/usage/...
```

If local copies of these files are needed, they can be downloaded from LocalStack S3 into the project folder with:

```powershell
python download_samples.py
```

This script downloads the S3 objects and recreates the Data Lake folder structure locally:

```text
data/
├── raw/
├── formatted/
└── usage/
```

The local `data/raw/`, `data/formatted/` and `data/usage/` folders are generated outputs and can be recreated by running the pipeline again.

LocalStack may also create internal runtime folders such as:

```text
data/cache/
data/lib/
data/logs/
data/tmp/
```

These folders are used internally by the local infrastructure and are not part of the analytical Data Lake output.

---

## Elasticsearch and Kibana

## Elasticsearch

Elasticsearch URL:

```text
http://localhost:9200
```

Health check:

```powershell
curl http://localhost:9200
```

Cluster health:

```powershell
curl http://localhost:9200/_cluster/health?pretty
```

Search the final index:

```powershell
curl http://localhost:9200/geopolitical-risk-index/_search?pretty
```

Delete the index if reindexing from scratch is needed:

```powershell
curl -X DELETE http://localhost:9200/geopolitical-risk-index
```

Then run:

```powershell
docker exec -it geopolitical_airflow python /opt/airflow/scripts/analytics/index_to_elasticsearch.py
```

---

## Kibana

Kibana URL:

```text
http://localhost:5601
```

Create a Data View:

```text
Stack Management → Data Views → Create data view
```

Data View configuration:

```text
Name: geopolitical-risk-index
Index pattern: geopolitical-risk-index
Timestamp field: market_date
```

Recommended time range:

```text
Last 15 years
```

Recommended dashboard:

```text
Global Geopolitical Risk Dashboard
```

---

## Dashboard Visualizations

The final dashboard includes global KPIs, risk distribution charts, commodity and country analysis, machine-learning risk patterns and analytical matrices.

### 1. Global Risk Intelligence Overview

Type:

```text
Text panel
```

Purpose:

```text
Explains the final analytical output of the project and the purpose of the dashboard.
```

---

### 2. Total Risk Records

Type:

```text
Metric / KPI
```

Metric:

```text
Count of records
```

Description:

```text
Total number of geopolitical-commodity risk records indexed in Elasticsearch.
```

---

### 3. Average Risk Score

Type:

```text
Metric / KPI
```

Metric:

```text
Average of risk_score
```

Description:

```text
Average value of the final risk score across all indexed records.
```

---

### 4. High Risk Records

Type:

```text
Metric / KPI
```

Formula:

```text
count(kql='risk_level: "High"')
```

Description:

```text
Number of records classified as high risk according to the final risk level.
```

---

### 5. Price Anomalies Count

Type:

```text
Metric / KPI
```

Formula:

```text
count(kql='price_anomaly: true')
```

Description:

```text
Number of records where a commodity price anomaly was detected.
```

---

### 6. Risk Level Distribution

Type:

```text
Donut chart
```

Configuration:

```text
Slice by: Top values of risk_level
Metric: Count of records
```

Description:

```text
Distribution of records across low, medium and high risk levels.
```

---

### 7. Average Risk Score by Commodity

Type:

```text
Bar vertical
```

Configuration:

```text
Horizontal axis: Top values of commodity
Vertical axis: Average of risk_score
```

Description:

```text
Comparison of the average geopolitical risk score associated with each commodity.
```

---

### 8. Average Risk Score by Country

Type:

```text
Bar vertical
```

Configuration:

```text
Horizontal axis: Top values of country_code
Vertical axis: Average of risk_score
```

Description:

```text
Comparison of the average risk score by country code.
```

---

### 9. Machine Learning Risk Analysis

Type:

```text
Text panel
```

Purpose:

```text
Explains the Spark MLlib KMeans clustering model and the fields generated by the ML enrichment.
```

---

### 10. ML Risk Pattern Distribution

Type:

```text
Donut chart
```

Configuration:

```text
Slice by: Top values of ml_risk_profile.keyword
Metric: Count of records
```

Description:

```text
Distribution of the machine-learning risk patterns generated by the KMeans model.
```

---

### 11. Average Price Anomaly Score by ML Pattern

Type:

```text
Bar vertical
```

Configuration:

```text
Horizontal axis: Top values of ml_risk_profile.keyword
Vertical axis: Average of price_anomaly_score
```

Description:

```text
Average commodity price anomaly intensity for each machine-learning risk pattern.
```

---

### 12. Average Risk Score by ML Pattern

Type:

```text
Bar vertical
```

Configuration:

```text
Horizontal axis: Top values of ml_risk_profile.keyword
Vertical axis: Average of risk_score
```

Description:

```text
Average risk score for each machine-learning risk pattern.
```

---

### 13. Commodity Exposure by ML Risk Pattern

Type:

```text
Heatmap
```

Configuration:

```text
Rows: Top values of commodity
Columns: Top values of ml_risk_profile.keyword
Cell value: Average of risk_score
```

Description:

```text
Relationship between commodities and machine-learning risk patterns based on average risk score.
```

---

### 14. Price Anomalies by Commodity, Country and ML Pattern

Type:

```text
Table
```

Filter:

```text
price_anomaly: true
```

Configuration:

```text
Rows:
- Top values of commodity
- Top values of country_code
- Top values of risk_level
- Top values of ml_risk_profile.keyword

Metric:
- Count of records
```

Description:

```text
Detailed view of price anomalies grouped by commodity, country, risk level and ML pattern.
```

---

### 15. ML Cluster Risk Matrix: Commodity, Country and Anomaly Indicators

Type:

```text
Table
```

Configuration:

```text
Rows:
- Top values of ml_risk_profile.keyword
- Top values of ml_risk_cluster
- Top values of commodity
- Top values of country_code
- Top values of risk_level

Metrics:
- Count of records
- Average of risk_score
- Maximum of risk_score
- Average of price_anomaly_score
- Average of event_count
- Average of avg_tone
- Average of avg_goldstein_score
```

Description:

```text
Detailed analytical matrix connecting machine-learning clusters with commodities, countries, risk levels, risk scores and anomaly indicators.
```

---

## Exporting the Kibana Dashboard

The dashboard can be exported from Kibana:

```text
Stack Management → Saved Objects → Export
```

When exporting, select:

```text
Include related objects
```

The exported file should be stored in:

```text
kibana/export.ndjson
```

This file allows the dashboard to be imported into another Kibana instance.

---

## Expected Output

A full successful execution should produce:

```text
[OK] Docker containers are running
[OK] LocalStack bucket exists
[OK] Airflow is accessible
[OK] run_pipeline.py triggers the complete Airflow DAG
[OK] Raw GDELT ZIP file exists
[OK] Raw commodities JSON file exists
[OK] Raw validation succeeds
[OK] GDELT Spark formatting succeeds
[OK] Commodities Spark formatting succeeds
[OK] Formatted GDELT Parquet files are created
[OK] Formatted commodities Parquet files are created
[OK] Usage risk index Parquet files are created
[OK] Machine-learning risk clusters are generated
[OK] Elasticsearch index is created
[OK] Documents are indexed in Elasticsearch
[OK] Kibana Data View is created
[OK] Kibana dashboard displays the final output
```

Example Elasticsearch document:

```json
{
  "event_date": "2014-02-18",
  "market_date": "2026-06-12",
  "country_code": "020",
  "commodity": "Brent_Oil",
  "series_id": "BZ=F",
  "event_count": 1,
  "avg_tone": -2.07253886010363,
  "avg_goldstein_score": 3.0,
  "total_mentions": 4,
  "price_close": 88.11,
  "daily_return_pct": -2.5116,
  "price_anomaly": true,
  "price_anomaly_score": 2.5116,
  "risk_score": 57.05,
  "risk_level": "Medium",
  "ml_risk_cluster": 1,
  "ml_risk_profile": "ML Medium-risk pattern",
  "cluster_avg_risk_score": 63.12,
  "sample_source_url": "https://example.com",
  "commodity_source": "Yahoo Finance"
}
```

---

## Troubleshooting

## Docker is not running

Start Docker Desktop and run:

```powershell
docker compose up -d
```

---

## S3 bucket does not exist

Normally, `run_pipeline.py` initializes the bucket automatically.

If needed, run:

```powershell
python init_datalake.py
```

---

## run_pipeline.py cannot trigger the DAG

If the launcher cannot trigger the DAG, first check that the Airflow container is running:

```powershell
docker ps
```

The expected Airflow container name is:

```text
geopolitical_airflow
```

If Airflow is not ready yet, wait one or two minutes and run again:

```powershell
python run_pipeline.py
```

If the DAG still cannot be triggered, inspect the Airflow logs:

```powershell
docker logs geopolitical_airflow --tail 100
```

You can also trigger the DAG manually from inside the Airflow container:

```powershell
docker exec geopolitical_airflow airflow dags unpause global_geopolitical_risk_pipeline
docker exec geopolitical_airflow airflow dags trigger global_geopolitical_risk_pipeline
```

---

## Airflow is not accessible

Check the container:

```powershell
docker ps
```

Inspect logs:

```powershell
docker logs geopolitical_airflow --tail 100
```

Restart Airflow:

```powershell
docker restart geopolitical_airflow
```

---

## Elasticsearch is not running

Check containers:

```powershell
docker ps
```

If `geopolitical_elasticsearch` is missing:

```powershell
docker ps -a
docker logs geopolitical_elasticsearch --tail 100
docker start geopolitical_elasticsearch
```

If Elasticsearch keeps stopping, increase memory in `docker-compose.yaml`:

```yaml
environment:
  - ES_JAVA_OPTS=-Xms512m -Xmx512m
mem_limit: 1g
```

Then restart:

```powershell
docker compose down
docker compose up -d
```

---

## Kibana shows Code 503

This usually means Kibana cannot reach Elasticsearch or Elasticsearch is temporarily unavailable.

Check Elasticsearch:

```powershell
curl http://localhost:9200
```

Restart both services:

```powershell
docker restart geopolitical_elasticsearch geopolitical_kibana
```

Wait around one minute, then reload Kibana:

```text
http://localhost:5601
```

---

## Kibana table creates too many buckets

If Kibana shows:

```text
Trying to create too many buckets
```

reduce the number of fields used in the table.

Use smaller top values, for example:

```text
commodity: Top 5
country_code: Top 5
risk_level: Top 3
ml_risk_profile.keyword: Top 3
```

Avoid using too many date, float or high-cardinality fields as table rows.

---

## Spark cannot connect to LocalStack

Make sure LocalStack is running:

```powershell
docker ps
```

The Spark scripts are configured to connect to LocalStack through:

```text
http://172.17.0.1:5566
```

This endpoint allows Spark inside Docker to access LocalStack exposed on the host.

---

## GDELT formatted layer is empty

If the formatted GDELT layer only contains:

```text
_SUCCESS
```

but no Parquet files, Spark probably did not parse the ZIP correctly or the filtered DataFrame was empty.

The correct GDELT formatting script must read ZIP files as binary files, extract the internal CSV and then parse the tab-separated rows.

Expected formatted output:

```text
data/formatted/gdelt/events/event_date=YYYY-MM-DD/part-00000-....snappy.parquet
```

---

## Risk index is empty

If `build_risk_index.py` returns:

```text
Risk index is empty. Check that GDELT and commodities have matching dates.
```

the formatted GDELT event dates and commodity market dates probably do not match.

The current project uses a cross-join strategy in the usage layer to combine historical geopolitical events with the latest commodity market snapshot.

---

## Elasticsearch index exists but ML fields are missing

If fields such as the following do not appear in Elasticsearch:

```text
ml_risk_cluster
ml_risk_profile
cluster_avg_risk_score
```

delete the existing Elasticsearch index and run the pipeline again:

```powershell
curl -X DELETE http://localhost:9200/geopolitical-risk-index
python run_pipeline.py
```

This allows Elasticsearch to recreate the index mapping with the new ML fields.

---

## Elasticsearch index exists but IDs contain None

If document IDs look like:

```text
None_010_Natural_Gas
```

the indexing script is probably using an old field name such as `date`.

The corrected document ID should use:

```text
event_date
market_date
country_code
commodity
```

Expected ID:

```text
2014-02-18_2026-06-12_020_Natural_Gas
```

---

## Project Notes

### Why `init_datalake.py` exists

`docker compose up -d` starts the infrastructure, but it does not automatically create the S3 bucket inside LocalStack.

The project stores all Data Lake files under:

```text
s3://geopolitical-data-lake/
```

Therefore, the bucket must exist before the ingestion tasks write data.

The script `init_datalake.py` creates or verifies this bucket. During normal execution, it is called automatically by:

```text
run_pipeline.py
```

This makes the project easier to run while keeping the Data Lake initialization logic separated from the Airflow data-processing DAG.

---

### Why Data Lake folders may not appear locally immediately

The project writes the main Data Lake outputs to LocalStack S3. Therefore, folders such as `data/raw/`, `data/formatted/` and `data/usage/` may not appear directly in the local project directory after running the Airflow pipeline.

To inspect the Data Lake, use:

```powershell
python check_s3.py
```

To download the generated files locally, use:

```powershell
python download_samples.py
```

---

### Why `data/cache/` may appear locally

LocalStack may create internal runtime files under folders such as:

```text
data/cache/
data/lib/
data/logs/
data/tmp/
```

These folders can contain internal LocalStack files, temporary certificates, service metadata or cache files.

They are used by the local infrastructure and are not part of the analytical Data Lake output.

The analytical Data Lake layers are:

```text
data/raw/
data/formatted/
data/usage/
```

---

### Why a cross-join is used in the usage layer

The GDELT event files may contain historical event dates, while the commodity prices are collected from the current market date.

Since the goal of the project is to demonstrate a complete Data Lake pipeline and create a final analytical usage dataset, the usage layer combines aggregated geopolitical indicators with the latest commodity market snapshot using a cross-join.

This allows the project to produce a complete risk index even when both data sources do not share the same exact date.

---

### Why machine learning is used

The project first calculates a rule-based risk score using interpretable business logic.

Then, Spark MLlib KMeans is used to learn data-driven risk patterns from the final analytical dataset.

This combination provides both:

```text
Interpretable risk scoring
Data-driven risk clustering
```

The ML output makes the dashboard more analytical by allowing users to compare countries and commodities across automatically discovered risk patterns.

---

### Why Parquet is used

The raw data arrives as ZIP and JSON files, which are not ideal for analytical processing.

The formatted layer converts them into Parquet because Parquet is columnar, compressed and suitable for Spark-based analytical workloads.

---

### Why Elasticsearch and Kibana are used

Elasticsearch stores the final risk index as searchable analytical documents.

Kibana provides a visual dashboard to explore:

```text
risk_score
risk_level
commodity
country_code
price_anomaly
daily_return_pct
ml_risk_cluster
ml_risk_profile
cluster_avg_risk_score
```

This completes the exposition layer of the project.

---

## Final Project Output

The final output is an indexed and visualized geopolitical risk dataset:

```text
Elasticsearch index:
geopolitical-risk-index
```

Kibana dashboard:

```text
Global Geopolitical Risk Dashboard
```

The dashboard allows users to monitor:

```text
Total indexed risk records
Average risk score
High-risk records
Price anomalies
Risk level distribution
Average risk score by commodity
Average risk score by country
Machine-learning risk pattern distribution
Average price anomaly score by ML pattern
Average risk score by ML pattern
Commodity exposure by ML risk pattern
Price anomalies by commodity, country and ML pattern
ML cluster risk matrix
```

---

## Authors

Project developed by Martina Serafini, Massimo Teofilo and Fabián Robledo.

---
