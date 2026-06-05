import boto3

s3 = boto3.client("s3", endpoint_url='http://localstack:4566', aws_access_key_id="mock", aws_secret_access_key="mock", region_name="us-east-1")
response = s3.list_objects_v2(Bucket="geopolitical-data-lake")

print("S3 Data Lake content:")
for obj in response.get('Contents', []):
    print(f" - {obj['Key']}")