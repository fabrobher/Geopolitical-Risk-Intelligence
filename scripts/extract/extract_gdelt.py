import requests
import boto3
from datetime import datetime

# Configuration of the connection to LocalStack S3
s3_client = boto3.client(
    "s3",
    endpoint_url='http://localstack:4566',
    aws_access_key_id="mock",
    aws_secret_access_key="mock",
    region_name="us-east-1"
)

BUCKET_NAME = "geopolitical-data-lake"

def get_latest_gdelt_url():
    """Ask the API of GDELT to obtained the URL of the last CSV zipped file."""
    url = "http://data.gdeltproject.org/gdeltv2/masterfilelist.txt"
    response = requests.get(url)
    
    # The text file contains a list, the first row is the most recent data (last 15 min)
    latest_line = response.text.split('\n')[0]
    
    # The URL is the last element of the row
    zip_url = latest_line.split(' ')[-1]
    return zip_url

def upload_to_datalake():
    print("Ask the API of GDELT...")
    zip_url = get_latest_gdelt_url()
    file_name = zip_url.split('/')[-1]
    
    print(f"Download the last available file: {file_name}")
    response = requests.get(zip_url)
    file_content = response.content
    
    # Creation of the path with the right Naming Conventionta
    today_date = datetime.now().strftime("%Y-%m-%d")
    s3_key = f"data/raw/gdelt/events/date={today_date}/{file_name}"
    
    print(f"Upload of the file on LocalStack S3 with the path:\n   -> {s3_key}")
    
    # Upload of the file on the bucket
    s3_client.put_object(
        Bucket=BUCKET_NAME,
        Key=s3_key,
        Body=file_content
    )
    print("Success!")

if __name__ == "__main__":
    upload_to_datalake()