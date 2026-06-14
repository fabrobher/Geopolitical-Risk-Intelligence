# Global Geopolitical Risk & Commodity Shock Tracker

End-to-end Big Data project that ingests, stores, validates, transforms, combines, enriches, indexes and visualizes geopolitical and financial data.

The project builds a local Data Lake architecture using **Docker**, **Apache Airflow**, **LocalStack S3**, **Apache Spark**, **Spark MLlib**, **Elasticsearch** and **Kibana**.

The final output is a **Global Geopolitical Risk Index** that combines geopolitical event data from **GDELT** with commodity market data from **Yahoo Finance**. The result is enriched with rule-based risk indicators, commodity price anomalies and machine-learning risk patterns.

* [Project Overview](#project-overview)
* [Architecture](#architecture)
* [Repository Structure](#repository-structure)
* [Data Sources](#data-sources)
* [Data Lake Structure](#data-lake-structure)
* [Pipeline Tasks](#pipeline-tasks)
* [Final Risk Index](#final-risk-index)
* [Risk Score Logic](#risk-score-logic)
* [Machine Learning Enrichment](#machine-learning-enrichment)
* [Elasticsearch and Kibana](#elasticsearch-and-kibana)
* [Quick Start](#quick-start)
* [Cloud Execution with GitHub Codespaces](#cloud-execution-with-github-codespaces)
* [Inspecting the Data Lake](#inspecting-the-data-lake)
* [Downloading Data Locally](#downloading-data-locally)
* [Useful Commands](#useful-commands)
* [Troubleshooting](#troubleshooting)
* [Final Output](#final-output)
* [Authors](#authors)

---

## Project Overview

This project implements a complete Big Data pipeline with the following stages:

1. Ingest raw data from external sources.
2. Store raw files in a local S3-compatible Data Lake.
3. Validate the raw data layer.
4. Transform raw data into clean Parquet datasets with Spark.
5. Combine geopolitical and commodity datasets into a final usage layer.
6. Calculate anomaly indicators and risk scores.
7. Apply Spark MLlib KMeans clustering to detect risk patterns.
8. Index the final result into Elasticsearch.
9. Visualize the result through a Kibana dashboard.

The final Elasticsearch index is:

```text
geopolitical-risk-index
```

---

## Architecture

```text
External Data Sources
        ↓
Apache Airflow
        ↓
Raw Data Ingestion
        ↓
LocalStack S3 - Raw Layer
        ↓
Raw Data Validation
        ↓
Apache Spark Formatting
        ↓
Parquet Formatted Layer
        ↓
Spark Usage Layer
        ↓
Spark MLlib Clustering
        ↓
Elasticsearch
        ↓
Kibana Dashboard
```

Main components:

| Component              | Purpose                                  |
| ---------------------- | ---------------------------------------- |
| Apache Airflow         | Pipeline orchestration                   |
| LocalStack S3          | Local S3-compatible Data Lake            |
| Apache Spark / PySpark | Distributed transformation and analytics |
| Spark MLlib            | Machine-learning risk clustering         |
| Elasticsearch          | Final analytical index                   |
| Kibana                 | Dashboard and visualization layer        |
| Docker Compose         | Local infrastructure orchestration       |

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

Generated folders such as `data/raw/`, `data/formatted/`, `data/usage/`, logs and Python cache files are runtime outputs and should not be committed.

---

## Data Sources

### GDELT

GDELT is used as the geopolitical event data source.

The pipeline extracts and transforms fields such as:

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

Target countries used in the project:

```text
UKR, RUS, ISR, PSE, IRN, CHN, TWN, USA
```

### Yahoo Finance Commodities

Commodity market data is collected with `yfinance`.

Tracked commodities:

```text
Brent_Oil
WTI_Oil
Natural_Gas
Wheat
Corn
Copper
```

Main fields:

```text
commodity
series_id
price_close
daily_return_pct
source
price_date
```

---

## Data Lake Structure

The project follows a three-layer Data Lake architecture.

### Raw Layer

```text
data/raw/gdelt/events/date=YYYY-MM-DD/
data/raw/finance/commodities/date=YYYY-MM-DD/
```

### Formatted Layer

```text
data/formatted/gdelt/events/event_date=YYYY-MM-DD/
data/formatted/finance/commodities/price_date=YYYY-MM-DD/
```

### Usage Layer

```text
data/usage/geopolitical_risk_index/market_date=YYYY-MM-DD/
```

The formatted and usage layers are stored as Parquet files.

---

## Pipeline Tasks

The Airflow DAG executes the following workflow:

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

## Final Risk Index

The final usage layer is built in:

```text
scripts/analytics/build_risk_index.py
```

It combines formatted GDELT events with formatted commodity data and produces the final analytical dataset.

Main output fields:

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

The project computes a rule-based risk score using geopolitical intensity, media tone, Goldstein score and commodity volatility.

```text
risk_score =
    event_count * 0.35
  + abs(avg_tone) * 8.0
  + abs(avg_goldstein_score) * 5.0
  + abs(daily_return_pct) * 10.0
```

Risk levels:

```text
High    → risk_score >= 80
Medium  → risk_score >= 50
Low     → risk_score < 50
```

A price anomaly is detected when:

```text
abs(daily_return_pct) >= 2.0
```

---

## Machine Learning Enrichment

The final dataset is enriched with Spark MLlib KMeans clustering.

The model uses:

```text
event_count
avg_tone
avg_goldstein_score
total_mentions
daily_return_pct
price_anomaly_score
risk_score
```

Generated ML fields:

```text
ml_risk_cluster
ml_risk_profile
cluster_avg_risk_score
```

The cluster profiles are interpreted as:

```text
ML Low-risk pattern
ML Medium-risk pattern
ML High-risk pattern
```

---

## Elasticsearch and Kibana

The final usage layer is indexed into Elasticsearch using:

```text
scripts/analytics/index_to_elasticsearch.py
```

Elasticsearch index:

```text
geopolitical-risk-index
```

Kibana dashboard:

```text
Global Geopolitical Risk Dashboard
```

The dashboard includes:

* Global KPIs
* Risk level distribution
* Average risk score by commodity
* Average risk score by country
* ML risk pattern distribution
* Price anomaly analysis
* Commodity exposure by ML risk pattern
* ML cluster risk matrix

The Kibana dashboard export is stored in:

```text
kibana/export.ndjson
```

---

## Quick Start

### 1. Start Docker

Make sure Docker Desktop is running.

```powershell
docker compose up -d
```

Expected containers:

```text
geopolitical_localstack
geopolitical_airflow
geopolitical_elasticsearch
geopolitical_kibana
```

### 2. Install local Python dependencies

On Windows, use:

```powershell
python -m pip install boto3 requests yfinance
```

If `python` is not recognized, use the Windows Python launcher:

```powershell
py -m pip install boto3 requests yfinance
```

On Linux or cloud environments, use:

```bash
python3 -m pip install boto3 requests yfinance
```

### 3. Run the full pipeline

On Windows, run:

```powershell
python run_pipeline.py
```

If `python` is not recognized, use:

```powershell
py run_pipeline.py
```

On Linux or cloud environments, use:

```bash
python3 run_pipeline.py
```

This script:

1. Waits for LocalStack, Elasticsearch and Airflow.
2. Initializes the LocalStack S3 bucket.
3. Unpauses the Airflow DAG.
4. Triggers the full pipeline.

### 4. Monitor Airflow

```text
http://localhost:8888
```

Credentials:

```text
Username: airflow
Password: airflow
```

### 5. Open Kibana

```text
http://localhost:5601
```

### 6. Import the Kibana dashboard

The Kibana dashboard is exported in:

```text
kibana/export.ndjson
```

To import it:

1. Open Kibana.
2. Go to:

```text
Stack Management → Saved Objects
```

3. Click:

```text
Import
```

4. Select:

```text
kibana/export.ndjson
```

5. Enable overwrite if Kibana asks for conflict resolution.
6. Complete the import.

After importing, open:

```text
Dashboard → Global Geopolitical Risk Dashboard
```

If the dashboard does not show data, set the time range to:

```text
Last 15 years
```

---

## Cloud Execution with GitHub Codespaces

The project can also be executed in **GitHub Codespaces**, which provides a cloud-based development environment directly from the GitHub repository.

This allows the project to be launched in the cloud without installing the full environment locally.

### 1. Open the project in Codespaces

From the GitHub repository:

```text
Code → Codespaces → Create codespace on main
```

Wait until the Codespace environment is ready.

### 2. Start the Docker infrastructure

Inside the Codespaces terminal, run:

```bash
docker compose up -d
```

Expected containers:

```text
geopolitical_localstack
geopolitical_airflow
geopolitical_elasticsearch
geopolitical_kibana
```

### 3. Install Python dependencies

```bash
python3 -m pip install boto3 requests yfinance
```

### 4. Run the full pipeline

```bash
python3 run_pipeline.py
```

This initializes the LocalStack S3 bucket, unpauses the Airflow DAG and triggers the full pipeline.

### 5. Open the forwarded ports

In the Codespaces **Ports** tab, the following services can be accessed through forwarded URLs:

```text
8888 → Airflow
5601 → Kibana
9200 → Elasticsearch
5566 → LocalStack
```

The most important service for the final result is Kibana:

```text
Port 5601 → Kibana dashboard
```

If needed, the visibility of the Kibana port can be changed from `Private` to `Public` in the Ports tab.

### 6. Import the Kibana dashboard

Once Kibana is available through the forwarded URL for port `5601`, import the dashboard export file.

The dashboard export is stored in:

```text
kibana/export.ndjson
```

In Kibana:

```text
Stack Management → Saved Objects → Import
```

Select the file:

```text
kibana/export.ndjson
```

If Kibana asks about conflicts, enable overwrite and continue the import.

### 7. Access the dashboard

After the import finishes, open:

```text
Dashboard → Global Geopolitical Risk Dashboard
```

If no data appears, set the Kibana time range to:

```text
Last 15 years
```

> Note: Codespaces is a cloud execution environment. The forwarded URLs are available while the Codespace is running.

---

## Inspecting the Data Lake

To check the objects stored in LocalStack S3:

```powershell
python check_s3.py
```

On Windows, if `python` is not recognized, use:

```powershell
py check_s3.py
```

Expected structure:

```text
data/raw/...
data/formatted/...
data/usage/...
```

---

## Downloading Data Locally

The pipeline stores generated data inside LocalStack S3. Therefore, folders such as `data/raw/`, `data/formatted/` and `data/usage/` may not appear locally immediately.

To download the generated Data Lake files into the local `data/` folder:

```powershell
python download_samples.py
```

On Windows, if `python` is not recognized, use:

```powershell
py download_samples.py
```

This recreates the local structure:

```text
data/
├── raw/
├── formatted/
└── usage/
```

---

## Useful Commands

Check S3 Data Lake:

```powershell
python check_s3.py
```

Check Elasticsearch:

```powershell
curl http://localhost:9200/geopolitical-risk-index/_search?pretty
```

Delete Elasticsearch index if reindexing is needed:

```powershell
curl -X DELETE http://localhost:9200/geopolitical-risk-index
```

Run the risk index manually:

```powershell
docker exec -it geopolitical_airflow python /opt/airflow/scripts/analytics/build_risk_index.py
```

Index to Elasticsearch manually:

```powershell
docker exec -it geopolitical_airflow python /opt/airflow/scripts/analytics/index_to_elasticsearch.py
```

---

## Troubleshooting

### Airflow is not accessible

```powershell
docker ps
docker logs geopolitical_airflow --tail 100
docker restart geopolitical_airflow
```

### Elasticsearch is not running

```powershell
docker ps
docker logs geopolitical_elasticsearch --tail 100
docker restart geopolitical_elasticsearch
```

### Kibana shows 503

Check Elasticsearch first:

```powershell
curl http://localhost:9200
```

Then restart:

```powershell
docker restart geopolitical_elasticsearch geopolitical_kibana
```

### ML fields are missing in Elasticsearch

Delete the existing index and rerun the pipeline:

```powershell
curl -X DELETE http://localhost:9200/geopolitical-risk-index
python run_pipeline.py
```

On Windows, if `python` is not recognized, use:

```powershell
py run_pipeline.py
```

Expected ML fields:

```text
ml_risk_cluster
ml_risk_profile
cluster_avg_risk_score
```

---

## Final Output

The final project output is an indexed and visualized geopolitical risk intelligence dataset.

It combines:

* geopolitical event indicators,
* commodity market movements,
* price anomaly detection,
* rule-based risk scoring,
* Spark MLlib clustering,
* Elasticsearch indexing,
* Kibana dashboarding.

Final index:

```text
geopolitical-risk-index
```

Final dashboard:

```text
Global Geopolitical Risk Dashboard
```

The project can be executed locally with Docker Compose or in a cloud development environment using GitHub Codespaces.

---

## Authors

Project developed by Martina Serafini, Massimo Teofilo and Fabián Robledo.
