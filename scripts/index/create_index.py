from elasticsearch import Elasticsearch

ES_HOST = "http://elasticsearch:9200"
INDEX_NAME = "geopolitical-risk-index"


def create_index():
    es = Elasticsearch(ES_HOST)

    mapping = {
        "mappings": {
            "properties": {
                "date": {"type": "date"},
                "country_code": {"type": "keyword"},
                "country_name": {"type": "keyword"},
                "commodity": {"type": "keyword"},
                "event_count": {"type": "integer"},
                "conflict_event_count": {"type": "integer"},
                "avg_tone": {"type": "float"},
                "avg_goldstein_score": {"type": "float"},
                "total_mentions": {"type": "integer"},
                "price_close": {"type": "float"},
                "daily_return_pct": {"type": "float"},
                "price_anomaly_score": {"type": "float"},
                "price_anomaly": {"type": "boolean"},
                "risk_score": {"type": "float"},
                "risk_level": {"type": "keyword"},
                "source": {"type": "keyword"},
                "source_urls": {"type": "text"}
            }
        }
    }

    if es.indices.exists(index=INDEX_NAME):
        print(f"Index '{INDEX_NAME}' already exists.")
    else:
        es.indices.create(index=INDEX_NAME, body=mapping)
        print(f"Index '{INDEX_NAME}' created successfully.")



if __name__ == "__main__":
    create_index()