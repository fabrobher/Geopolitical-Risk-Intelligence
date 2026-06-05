# Global Geopolitical Risk & Commodity Shock Tracker

An end-to-end Big Data architecture built to ingest, store, transform, combine, and visualize data from multiple external sources. This workspace contains the **Data Ingestion and Pipeline Orchestration layer (Phase 1)**.

## 🏗️ Architecture Overview

The system architecture is entirely containerized using **Docker Compose** to emulate cloud-native components locally without incurring real-world costs.

* **Orchestration:** Apache Airflow (`SequentialExecutor`).
* **Storage Emulation (Data Lake):** LocalStack S3 running on port `4566`.
* **Data Sources:** GDELT Project API (Real-time global news logs) & Yahoo Finance (`yfinance` SDK for commodity asset tracking).

---

## 📁 Repository Structure

```text
├── dags/
│   └── global_geopolitical_risk_pipeline.py  # End-to-end Airflow DAG mapping all pipeline stages
├── scripts/
│   ├── extract/
│   │   ├── extract_gdelt.py                  # Downloads raw global news logs (.zip)
│   │   └── extract_commodities.py            # Pulls commodity close prices and daily returns (.json)
│   └── validation/
│       └── validate_raw_data.py              # Ingestion quality gate (size checks, schema, integrity)
├── docker-compose.yaml                       # Provisions Airflow, LocalStack, and container networking
├── init_datalake.py                          # Automatically creates the S3 bucket via boto3
├── check_s3.py                               # Helper script to inspect ingested raw objects
└── download_samples.py                       # Verification utility script
🚀 Quick Start Guide (Run All at Once)
Follow these exact steps to launch the workspace and trigger the data ingestion pipeline.

1. Prerequisites
Ensure you have Docker and Docker Compose installed and running on your computer.

2. Start the Infrastructure
Open your terminal inside the project root directory and run:


docker compose up -d

This command spins up the LocalStack container (S3) and the complete Apache Airflow environment in background mode.

3. Initialize the S3 Data Lake
Run the local setup script to create the required S3 storage bucket inside LocalStack:


python init_datalake.py

Expected Output: Confirms the successful creation of the geopolitical-data-lake bucket.

4. Run the Pipeline on Airflow
Access the Apache Airflow web interface via your browser at: http://localhost:8080

Locate the DAG named global_geopolitical_risk_pipeline.

Toggle the DAG switch to Active and click the Trigger DAG button.

🔄 Ingestion & Validation Flow
Parallel Extraction: Airflow executes the GDELT extraction and Commodity extraction jobs concurrently to maximize bandwidth optimization.

Data Quality Gate: The downstream validate_raw_data task checks that the ingested objects inside S3 are not empty (size > 0 bytes), have the correct formats (.zip, .json), and include temporal attributes. If validation fails, execution halts to protect the integrity of the data lake.

🎯 Next Steps for Student 2 (Spark Integration)
The pipeline is pre-configured with downstream DummyOperator nodes mapping out the entire project lifecycle.

To start Phase 2 (Data Cleaning & Transformation):

Configure your Spark session to communicate with the LocalStack S3 endpoint at http://localhost:4566.

Read the raw files located at s3a://geopolitical-data-lake/data/raw/.

Your task scripts will replace the placeholders downstream of the validation layer to parse, transform into Parquet format, and compute the regional geopolitical risk indices.
