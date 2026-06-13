import os
import sys
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, to_date

def create_spark_session():
    return (SparkSession.builder
        .appName("GeopoliticalRisk-Commodities-Formatting")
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

def format_commodities_pipeline():
    spark = create_spark_session()
    print("🚀 Spark Engine successfully started for Commodities processing...")
    
    raw_path = "s3a://geopolitical-data-lake/data/raw/finance/commodities/*/*.json"
    output_path = "s3a://geopolitical-data-lake/data/formatted/finance/commodities"

    try:
        print(f"📖 Spark is reading raw JSON market payloads from S3...")
        df_raw = spark.read.option("multiline", "true").json(raw_path)
        
        commodities_list = ["Brent_Oil", "WTI_Oil", "Natural_Gas", "Wheat", "Corn", "Copper"]
        df_processed = None
        
        for name in commodities_list:
            if name in df_raw.columns:
                df_temp = df_raw.select(
                    lit(name).alias("commodity"),
                    col(f"{name}.ticker").alias("series_id"),
                    col(f"{name}.price_close").cast("double").alias("price_close"),
                    col(f"{name}.daily_return_pct").cast("double").alias("daily_return_pct"),
                    col(f"{name}.source").alias("source")
                )
                
                if df_processed is None:
                    df_processed = df_temp
                else:
                    df_processed = df_processed.union(df_temp)

        if df_processed is not None:
            current_date = datetime.now().strftime("%Y-%m-%d")
            df_final = df_processed.withColumn("price_date", to_date(lit(current_date), "yyyy-MM-dd"))
            
            df_final = df_final.select(
                "price_date", "commodity", "series_id", "price_close", "daily_return_pct", "source"
            )

            print(f"📊 Writing normalized financial data to S3 in Parquet format...")
            df_final.write.mode("overwrite").partitionBy("price_date").parquet(output_path)
            print("✅ Commodities Spark Processing Layer completed with success!")
        else:
            print("⚠️ No columns matched the target commodities array.")

    except Exception as e:
        print(f"❌ Critical error during Commodities Spark processing: {e}") 
        raise e   # Re-raise the exception so Airflow marks the task as failed instead of considering it successful.
    finally:
        spark.stop()

if __name__ == "__main__":
    format_commodities_pipeline()
