import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, split

def create_spark_session():
    """Inizializza la sessione Spark eliminando le stringhe di host non conformi."""
    return (SparkSession.builder
        .appName("GeopoliticalRisk-GDELT-Formatting")
        .master("local[*]")
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262")
        .config("spark.hadoop.fs.s3a.endpoint", "http://172.17.0.1:5566")
        .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
        .config("spark.hadoop.fs.s3a.access.key", "mock")
        .config("spark.hadoop.fs.s3a.secret.key", "mock")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .getOrCreate())

def format_gdelt_pipeline():
    spark = create_spark_session()
    print("🚀 Spark Engine successfully started inside Docker Linux (IP Bridge Mode)...")
    
    raw_path = "s3a://geopolitical-data-lake/data/raw/gdelt/events/*/*.zip"
    output_path = "s3a://geopolitical-data-lake/data/formatted/gdelt/events"
    target_countries = ["UKR", "RUS", "ISR", "PSE", "IRN", "CHN", "TWN", "USA"]

    try:
        print(f"📖 Spark is pulling raw compressed GDELT data from S3...")
        df_raw = spark.read.text(raw_path)
        
        print("⚡ Splitting raw text lines into schema fields...")
        df_split = df_raw.withColumn("fields", split(col("value"), "\t"))
        
        df_mapped = df_split.select(
            col("fields")[1].alias("event_date_raw"),
            col("fields")[7].alias("actor1_country"),
            col("fields")[17].alias("actor2_country"),
            col("fields")[26].alias("country_code"),
            col("fields")[27].alias("event_code"),
            col("fields")[28].alias("event_root_code"),
            col("fields")[30].cast("double").alias("goldstein_score"),
            col("fields")[34].cast("double").alias("avg_tone"),
            col("fields")[31].cast("integer").alias("num_mentions"),
            col("fields")[57].alias("source_url")
        )
        
        df_normalized = df_mapped.withColumn("event_date", to_date(col("event_date_raw"), "yyyyMMdd")).drop("event_date_raw")
        
        df_filtered = df_normalized.filter(
            col("country_code").isin(target_countries) | 
            col("actor1_country").isin(target_countries) | 
            col("actor2_country").isin(target_countries)
        )
        
        df_clean = df_filtered.filter(col("event_date").isNotNull() & col("country_code").isNotNull())

        print(f"📊 Writing optimized dataset to S3 partitioned by event_date...")
        df_clean.write.mode("overwrite").partitionBy("event_date").parquet(output_path)
        print("✅ GDELT Spark Processing Layer completed with success!")

    except Exception as e:
        print(f"❌ Critical error during GDELT Spark processing: {e}")
    finally:
        spark.stop()

if __name__ == "__main__":
    format_gdelt_pipeline()
