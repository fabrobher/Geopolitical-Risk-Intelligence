import requests
import boto3
from datetime import datetime

# Configuration of the connection to LocalStack S3
s3_client = boto3.client(
    "s3",
    endpoint_url="http://localstack:4566",
    aws_access_key_id="mock",
    aws_secret_access_key="mock",
    region_name="us-east-1"
)

BUCKET_NAME = "geopolitical-data-lake"


def get_latest_gdelt_url():
    """
    Get the latest GDELT 2.0 Events file.

    The masterfilelist contains several file types:
    - .export.CSV.zip    -> Events
    - .mentions.CSV.zip  -> Mentions
    - .gkg.csv.zip       -> Global Knowledge Graph

    This project needs .export.CSV.zip.
    """
    url = "http://data.gdeltproject.org/gdeltv2/masterfilelist.txt"

    response = requests.get(url, timeout=60)
    response.raise_for_status()

    lines = [
        line.strip()
        for line in response.text.splitlines()
        if line.strip()
    ]

    event_lines = [
        line
        for line in lines
        if ".export.CSV.zip" in line
    ]

    if not event_lines:
        raise ValueError("No GDELT event export files found in masterfilelist.")

    # Use the latest event export file.
    latest_event_line = event_lines[-1]
    zip_url = latest_event_line.split(" ")[-1]

    if not zip_url.endswith(".export.CSV.zip"):
        raise ValueError(f"Unexpected GDELT event URL found: {zip_url}")

    return zip_url


def upload_to_datalake():
    print("Ask the API of GDELT...")

    zip_url = get_latest_gdelt_url()
    file_name = zip_url.split("/")[-1]

    print(f"Download the latest GDELT EVENTS file: {file_name}")
    print(f"URL: {zip_url}")

    response = requests.get(zip_url, timeout=120)
    response.raise_for_status()

    file_content = response.content

    if not file_content:
        raise ValueError("Downloaded GDELT event file is empty.")

    today_date = datetime.now().strftime("%Y-%m-%d")
    s3_key = f"data/raw/gdelt/events/date={today_date}/{file_name}"

    print(f"Upload of the file on LocalStack S3 with the path:\n   -> {s3_key}")

    s3_client.put_object(
        Bucket=BUCKET_NAME,
        Key=s3_key,
        Body=file_content
    )

    print("GDELT event ingestion completed successfully!")


if __name__ == "__main__":
    upload_to_datalake()