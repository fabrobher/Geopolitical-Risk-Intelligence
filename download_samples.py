import boto3
import os
from datetime import datetime

# Connessione a LocalStack
s3_client = boto3.client(
    "s3",
    endpoint_url="http://127.0.0.1:5566",
    aws_access_key_id="mock",
    aws_secret_access_key="mock",
    region_name="us-east-1"
)

BUCKET_NAME = "geopolitical-data-lake"
today_date = datetime.now().strftime("%Y-%m-%d")

# Lista dei file che vogliamo scaricare dal Data Lake simulato
files_to_download = [
    f"data/raw/gdelt/events/date={today_date}/",
    f"data/raw/finance/commodities/date={today_date}/"
]

print("🔄 Looking for objects inside LocalStack S3...")
try:
    response = s3_client.list_objects_v2(Bucket=BUCKET_NAME)
    
    if 'Contents' in response:
        for obj in response['Contents']:
            s3_key = obj['Key']
            # Definiamo dove salvarlo sul tuo PC reale
            local_path = os.path.join(os.getcwd(), s3_key)
            
            # Creiamo le cartelle locali se non esistono
            os.makedirs(os.path.dirname(local_path), exist_ok=True)
            
            print(f"📥 Downloading: {s3_key} -> to local folder")
            s3_client.download_file(BUCKET_NAME, s3_key, local_path)
        print("🎉 Success! Check your local 'data/raw/' folder now, it is filled!")
    else:
        print("❌ No files found in the bucket.")
except Exception as e:
    print(f"❌ Error downloading files: {e}")