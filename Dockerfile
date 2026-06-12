FROM apache/airflow:2.7.1-python3.9

# Install system dependencies required by Spark
USER root

RUN apt-get update && \
    apt-get install -y --no-install-recommends openjdk-11-jdk procps && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Configure Java for PySpark
ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# Return to the Airflow user for Python dependencies
USER airflow

# Install Python dependencies for ingestion, Spark processing and Elasticsearch indexing
RUN pip install --no-cache-dir \
    yfinance \
    boto3 \
    requests \
    pyspark==3.5.5 \
    elasticsearch \
    pandas \
    pyarrow