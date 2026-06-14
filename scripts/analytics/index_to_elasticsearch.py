from datetime import date, datetime
from decimal import Decimal

from pyspark.sql import SparkSession
from elasticsearch import Elasticsearch, helpers

BUCKET = "geopolitical-data-lake"

USAGE_INPUT_PATH = f"s3a://{BUCKET}/data/usage/geopolitical_risk_index"

ES_HOST = "http://elasticsearch:9200"
INDEX_NAME = "geopolitical-risk-index"


def create_spark_session():
    return (
        SparkSession.builder
        .appName("Student3-Elasticsearch-Indexing")
        .master("local[*]")
        .config(
            "spark.jars.packages",
            "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262"
        )
        .config("spark.hadoop.fs.s3a.endpoint", "http://172.17.0.1:5566")
        .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
        .config("spark.hadoop.fs.s3a.access.key", "mock")
        .config("spark.hadoop.fs.s3a.secret.key", "mock")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
        )
        .getOrCreate()
    )


def connect_elasticsearch():
    es = Elasticsearch(ES_HOST)

    if not es.ping():
        raise ConnectionError("Could not connect to Elasticsearch.")

    print("Connected to Elasticsearch.")
    return es


def create_index_if_missing(es):
    mapping = {
        "mappings": {
            "properties": {
                "event_date": {"type": "date"},
                "market_date": {"type": "date"},

                "country_code": {"type": "keyword"},
                "country_name": {"type": "keyword"},
                "country_iso3": {"type": "keyword"},
                "sample_action_geo_fullname": {"type": "text"},
                "avg_action_geo_lat": {"type": "float"},
                "avg_action_geo_long": {"type": "float"},

                "commodity": {"type": "keyword"},
                "series_id": {"type": "keyword"},

                "event_count": {"type": "integer"},
                "avg_tone": {"type": "float"},
                "avg_goldstein_score": {"type": "float"},
                "total_mentions": {"type": "integer"},

                "price_close": {"type": "float"},
                "daily_return_pct": {"type": "float"},
                "price_anomaly": {"type": "boolean"},
                "price_anomaly_score": {"type": "float"},

                "risk_score": {"type": "float"},
                "risk_level": {"type": "keyword"},

                "ml_risk_cluster": {"type": "integer"},
                "ml_risk_profile": {"type": "keyword"},
                "cluster_avg_risk_score": {"type": "float"},

                "sample_source_url": {"type": "text"},
                "commodity_source": {"type": "keyword"}
            }
        }
    }

    if es.indices.exists(index=INDEX_NAME):
        print(f"Index '{INDEX_NAME}' already exists.")
    else:
        es.indices.create(index=INDEX_NAME, body=mapping)
        print(f"Index '{INDEX_NAME}' created successfully.")


def make_json_safe(value):
    if isinstance(value, (datetime, date)):
        return value.isoformat()

    if isinstance(value, Decimal):
        return float(value)

    return value


def clean_record(record):
    return {
        key: make_json_safe(value)
        for key, value in record.items()
    }


def generate_actions(records):
    for record in records:
        record = clean_record(record)

        doc_id = (
            f"{record.get('event_date')}_"
            f"{record.get('market_date')}_"
            f"{record.get('country_code')}_"
            f"{record.get('commodity')}"
        )

        yield {
            "_index": INDEX_NAME,
            "_id": doc_id,
            "_source": record
        }


def index_to_elasticsearch():
    spark = create_spark_session()

    try:
        es = connect_elasticsearch()
        create_index_if_missing(es)

        print("Reading usage layer from S3...")
        df = spark.read.parquet(USAGE_INPUT_PATH)

        records = [row.asDict(recursive=True) for row in df.collect()]

        if not records:
            raise ValueError("Usage risk index is empty. Nothing to index.")

        print(f"Documents to index: {len(records)}")

        success, errors = helpers.bulk(
            es,
            generate_actions(records),
            raise_on_error=False
        )

        print(f"Indexed documents: {success}")

        if errors:
            print(f"Indexing errors: {errors}")
        else:
            print("Elasticsearch indexing completed successfully.")

    except Exception as e:
        print(f"Critical error while indexing to Elasticsearch: {e}")
        raise e

    finally:
        spark.stop()


if __name__ == "__main__":
    index_to_elasticsearch()