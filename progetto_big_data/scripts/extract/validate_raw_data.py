import boto3
from datetime import datetime

# LocalStack S3 connection configuration
s3_client = boto3.client(
    "s3",
    endpoint_url='http://localstack:4566',
    aws_access_key_id="mock",
    aws_secret_access_key="mock",
    region_name="us-east-1"
)

BUCKET_NAME = "geopolitical-data-lake"

def validate_raw_layers():
    today_date = datetime.now().strftime("%Y-%m-%d")
    print(f"Starting Data Quality Validation for date: {today_date}")
    
    # Expected prefix folders in S3 according to Naming Convention
    gdelt_prefix = f"data/raw/gdelt/events/date={today_date}/"
    finance_prefix = f"data/raw/finance/commodities/date={today_date}/"
    
    validation_passed = True
    
    # 1. Validate GDELT Ingestion
    print("Checking GDELT raw files")
    gdelt_objects = s3_client.list_objects_v2(Bucket=BUCKET_NAME, Prefix=gdelt_prefix)
    if 'Contents' in gdelt_objects:
        for obj in gdelt_objects['Contents']:
            file_key = obj['Key']
            file_size = obj['Size']
            print(f"Found file: {file_key.split('/')[-1]} ({file_size} bytes)")
            
            # Check 1: File must not be empty
            if file_size == 0:
                print(f"File {file_key} is empty (0 bytes)!")
                validation_passed = False
            # Check 2: File extension must be .zip
            if not file_key.endswith('.zip'):
                print(f"Unexpected file format for {file_key}")
    else:
        print("NO GDELT data found for today's partition!")
        validation_passed = False

    print("-" * 50)

    # 2. Validate Commodity Ingestion
    print("Checking Commodity raw files")
    finance_objects = s3_client.list_objects_v2(Bucket=BUCKET_NAME, Prefix=finance_prefix)
    if 'Contents' in finance_objects:
        for obj in finance_objects['Contents']:
            file_key = obj['Key']
            file_size = obj['Size']
            print(f" - Found file: {file_key.split('/')[-1]} ({file_size} bytes)")
            
            # Check 1: File must not be empty
            if file_size == 0:
                print(f" File {file_key} is empty (0 bytes)!")
                validation_passed = False
            # Check 2: File extension must be .json
            if not file_key.endswith('.json'):
                print(f"Unexpected file format for {file_key}")
    else:
        print("No Commodity data found for today's partition!")
        validation_passed = False

    print("-" * 50)

    # Final Verdict
    if validation_passed:
        print("Raw datasets are valid and complete!")
        return True
    else:
        print("Errors detected in the raw ingestion layer.")
        raise ValueError("Pipeline stopped due to data validation failure.")

if __name__ == "__main__":
    validate_raw_layers()