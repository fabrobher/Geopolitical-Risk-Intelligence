import boto3

# We connect to the local LocalStack instead of the real AWS
s3_client = boto3.client(
    "s3",
    endpoint_url="http://127.0.0.1:5566",  # Defined port in the docker-compose
    aws_access_key_id="mock",              # Keys for the local environment
    aws_secret_access_key="mock",
    region_name="us-east-1"
)

bucket_name = "geopolitical-data-lake"

try:
    # We create the principal bucket of the project
    s3_client.create_bucket(Bucket=bucket_name)
    print(f"Bucket '{bucket_name}' successfully created on LocalStack S3!")
except Exception as e:
    print(f"Error during the creation of the bucket: {e}")