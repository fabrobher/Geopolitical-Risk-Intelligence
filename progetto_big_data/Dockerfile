FROM apache/airflow:2.7.1-python3.9

# Passiamo temporaneamente a root per installare i pacchetti di sistema Linux
USER root

RUN apt-get update && \
    apt-get install -y --no-install-recommends openjdk-11-jdk procps && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# CORREZIONE: Impostiamo la variabile d'ambiente. Ci pensa già ENV a fare l'export interno!
ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64

# Torniamo all'utente sicuro di Airflow per l'installazione dei pacchetti Python
USER airflow

# Installiamo PySpark e i requisiti estrattivi usati da Martina
RUN pip install --no-cache-dir yfinance boto3 requests pyspark==3.5.5
