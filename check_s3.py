import boto3

# Ci connettiamo da Windows usando l'IP locale e la porta esposta 5566
s3 = boto3.client(
    "s3", 
    endpoint_url="http://127.0.0.1:5566", 
    aws_access_key_id="mock", 
    aws_secret_access_key="mock", 
    region_name="us-east-1"
)

try:
    response = s3.list_objects_v2(Bucket="geopolitical-data-lake")
    print("\n📦 --- CONTENT OF LOCALSTACK S3 DATA LAKE ---")
    
    if 'Contents' in response:
        for obj in response['Contents']:
            print(f" 📂 {obj['Key']} ({obj['Size']} bytes)")
    else:
        print(" 🔍 Bucket is currently empty. Waiting for Airflow DAG execution...")
    print("---------------------------------------------\n")

except Exception as e:
    print(f"❌ Error connecting to LocalStack: {e}")
