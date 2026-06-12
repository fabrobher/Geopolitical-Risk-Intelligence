from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    avg,
    sum as spark_sum,
    max as spark_max,
    abs as spark_abs,
    when,
    lit,
    round as spark_round,
    to_date
)


BUCKET = "geopolitical-data-lake"

GDELT_INPUT_PATH = f"s3a://{BUCKET}/data/formatted/gdelt/events"
COMMODITIES_INPUT_PATH = f"s3a://{BUCKET}/data/formatted/finance/commodities"
OUTPUT_PATH = f"s3a://{BUCKET}/data/usage/geopolitical_risk_index"


def create_spark_session():
    return (
        SparkSession.builder
        .appName("Student3-Geopolitical-Risk-Index")
        .master("local[*]")
        .config(
            "spark.jars.packages",
            "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262"
        )
        .config("spark.hadoop.fs.s3a.endpoint", "http://172.17.0.1:5566")
        .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
        .config("spark.hadoop.fs.s3a.access.key", "mock")
        .config("spark.hadoop.fs.s3a.secret.key", "mock")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
        )
        .getOrCreate()
    )


def build_risk_index():
    spark = create_spark_session()

    try:
        print("Reading formatted GDELT events...")
        gdelt_df = spark.read.parquet(GDELT_INPUT_PATH)

        print("Reading formatted commodities...")
        commodities_df = spark.read.parquet(COMMODITIES_INPUT_PATH)

        print("GDELT schema:")
        gdelt_df.printSchema()

        print("Commodities schema:")
        commodities_df.printSchema()

        print("Aggregating GDELT events by event date and country...")

        gdelt_agg = (
            gdelt_df
            .withColumn("event_date_clean", to_date(col("event_date")))
            .groupBy(
                col("event_date_clean").alias("event_date"),
                col("country_code")
            )
            .agg(
                count("*").alias("event_count"),
                avg("avg_tone").alias("avg_tone"),
                avg("goldstein_score").alias("avg_goldstein_score"),
                spark_sum("num_mentions").alias("total_mentions"),
                spark_max("source_url").alias("sample_source_url")
            )
        )

        print("Preparing commodities data...")

        commodities_clean = (
            commodities_df
            .withColumn("market_date", to_date(col("price_date")))
            .select(
                col("market_date"),
                col("commodity"),
                col("series_id"),
                col("price_close"),
                col("daily_return_pct"),
                col("source").alias("commodity_source")
            )
        )

        gdelt_count = gdelt_agg.count()
        commodities_count = commodities_clean.count()

        print(f"GDELT aggregated rows: {gdelt_count}")
        print(f"Commodities rows: {commodities_count}")

        if gdelt_count == 0:
            raise ValueError("No aggregated GDELT rows available.")

        if commodities_count == 0:
            raise ValueError("No commodities rows available.")

        print("Combining geopolitical events with commodity market data...")
        print("Using crossJoin because GDELT historical dates and current commodity dates do not match.")

        joined_df = gdelt_agg.crossJoin(commodities_clean)

        print("Calculating anomaly indicators and risk score...")

        risk_df = (
            joined_df
            .withColumn(
                "price_anomaly",
                when(spark_abs(col("daily_return_pct")) >= 2.0, lit(True)).otherwise(lit(False))
            )
            .withColumn(
                "price_anomaly_score",
                spark_abs(col("daily_return_pct"))
            )
            .withColumn(
                "risk_score",
                spark_round(
                    (
                        col("event_count") * lit(0.35)
                        + spark_abs(col("avg_tone")) * lit(8.0)
                        + spark_abs(col("avg_goldstein_score")) * lit(5.0)
                        + col("price_anomaly_score") * lit(10.0)
                    ),
                    2
                )
            )
            .withColumn(
                "risk_level",
                when(col("risk_score") >= 80, lit("High"))
                .when(col("risk_score") >= 50, lit("Medium"))
                .otherwise(lit("Low"))
            )
            .select(
                "event_date",
                "market_date",
                "country_code",
                "commodity",
                "series_id",
                "event_count",
                "avg_tone",
                "avg_goldstein_score",
                "total_mentions",
                "price_close",
                "daily_return_pct",
                "price_anomaly",
                "price_anomaly_score",
                "risk_score",
                "risk_level",
                "sample_source_url",
                "commodity_source"
            )
        )

        result_count = risk_df.count()
        print(f"Risk index rows generated: {result_count}")

        if result_count == 0:
            raise ValueError("Risk index is empty after crossJoin.")

        print("Sample risk index rows:")
        risk_df.show(20, truncate=False)

        print("Writing usage layer to S3 as Parquet...")

        risk_df.write.mode("overwrite").partitionBy("market_date").parquet(OUTPUT_PATH)

        print("Student 3 risk index created successfully.")

    except Exception as e:
        print(f"Critical error while building risk index: {e}")
        raise e

    finally:
        spark.stop()


if __name__ == "__main__":
    build_risk_index()