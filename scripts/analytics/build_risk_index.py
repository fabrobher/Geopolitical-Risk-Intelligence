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
    to_date,
    row_number
)
from pyspark.sql.window import Window
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans


BUCKET = "geopolitical-data-lake"

GDELT_INPUT_PATH = f"s3a://{BUCKET}/data/formatted/gdelt/events"
COMMODITIES_INPUT_PATH = f"s3a://{BUCKET}/data/formatted/finance/commodities"
OUTPUT_PATH = f"s3a://{BUCKET}/data/usage/geopolitical_risk_index"


def create_spark_session():
    return (
        SparkSession.builder
        .appName("Student3-Geopolitical-Risk-Index-With-ML")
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


def add_ml_risk_clusters(risk_df):
    """
    Enrich the final risk index with a Spark MLlib KMeans clustering model.

    The model groups geopolitical-commodity records into data-driven risk patterns.

    Output fields added:
      - ml_risk_cluster
      - ml_risk_profile
      - cluster_avg_risk_score
    """
    print("Preparing features for Spark MLlib KMeans clustering...")

    feature_columns = [
        "event_count",
        "avg_tone",
        "avg_goldstein_score",
        "total_mentions",
        "daily_return_pct",
        "price_anomaly_score",
        "risk_score"
    ]

    ml_input_df = risk_df.fillna(0, subset=feature_columns)

    assembler = VectorAssembler(
        inputCols=feature_columns,
        outputCol="raw_ml_features"
    )

    assembled_df = assembler.transform(ml_input_df)

    scaler = StandardScaler(
        inputCol="raw_ml_features",
        outputCol="ml_features",
        withStd=True,
        withMean=True
    )

    scaler_model = scaler.fit(assembled_df)
    scaled_df = scaler_model.transform(assembled_df)

    row_count = scaled_df.count()
    number_of_clusters = 3

    if row_count < number_of_clusters:
        print("Not enough rows for KMeans clustering. Using fallback ML profile.")

        return (
            risk_df
            .withColumn("ml_risk_cluster", lit(0).cast("integer"))
            .withColumn("cluster_avg_risk_score", spark_round(col("risk_score"), 2))
            .withColumn("ml_risk_profile", lit("ML single-cluster risk pattern"))
        )

    print("Training Spark MLlib KMeans model with 3 clusters...")

    kmeans = KMeans(
        featuresCol="ml_features",
        predictionCol="ml_risk_cluster",
        k=number_of_clusters,
        seed=42
    )

    model = kmeans.fit(scaled_df)

    clustered_df = (
        model.transform(scaled_df)
        .withColumn("ml_risk_cluster", col("ml_risk_cluster").cast("integer"))
    )

    print("Assigning human-readable ML risk profiles based on average cluster risk score...")

    cluster_stats = (
        clustered_df
        .groupBy("ml_risk_cluster")
        .agg(
            avg("risk_score").alias("cluster_avg_risk_score")
        )
    )

    ranking_window = Window.orderBy(col("cluster_avg_risk_score").asc())

    cluster_profiles = (
        cluster_stats
        .withColumn("cluster_rank", row_number().over(ranking_window))
        .withColumn(
            "ml_risk_profile",
            when(col("cluster_rank") == 1, lit("ML Low-risk pattern"))
            .when(col("cluster_rank") == 2, lit("ML Medium-risk pattern"))
            .otherwise(lit("ML High-risk pattern"))
        )
        .withColumn(
            "cluster_avg_risk_score",
            spark_round(col("cluster_avg_risk_score"), 2)
        )
        .select(
            "ml_risk_cluster",
            "cluster_avg_risk_score",
            "ml_risk_profile"
        )
    )

    enriched_df = (
        clustered_df
        .join(cluster_profiles, on="ml_risk_cluster", how="left")
        .drop("raw_ml_features", "ml_features")
    )

    print("ML clustering completed successfully.")
    print("ML cluster distribution:")

    enriched_df.groupBy(
        "ml_risk_cluster",
        "ml_risk_profile"
    ).count().show(truncate=False)

    return enriched_df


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
                col("country_code"),
                col("country_name"),
                col("country_iso3")
            )
            .agg(
                count("*").alias("event_count"),
                avg("avg_tone").alias("avg_tone"),
                avg("goldstein_score").alias("avg_goldstein_score"),
                spark_sum("num_mentions").alias("total_mentions"),
                spark_max("source_url").alias("sample_source_url"),
                spark_max("action_geo_fullname").alias("sample_action_geo_fullname"),
                avg("action_geo_lat").alias("avg_action_geo_lat"),
                avg("action_geo_long").alias("avg_action_geo_long")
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

        print("Calculating anomaly indicators and rule-based risk score...")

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
                "country_name",
                "country_iso3",
                "sample_action_geo_fullname",
                "avg_action_geo_lat",
                "avg_action_geo_long",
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
        print(f"Risk index rows generated before ML enrichment: {result_count}")

        if result_count == 0:
            raise ValueError("Risk index is empty after crossJoin.")

        print("Sample rule-based risk index rows:")
        risk_df.show(20, truncate=False)

        print("Adding machine learning risk clusters...")
        risk_df_with_ml = add_ml_risk_clusters(risk_df)

        final_count = risk_df_with_ml.count()
        print(f"Risk index rows generated after ML enrichment: {final_count}")

        print("Sample ML-enriched risk index rows:")
        risk_df_with_ml.show(20, truncate=False)

        print("Writing ML-enriched usage layer to S3 as Parquet...")

        risk_df_with_ml.write.mode("overwrite").partitionBy("market_date").parquet(OUTPUT_PATH)

        print("Student 3 risk index with ML clustering created successfully.")

    except Exception as e:
        print(f"Critical error while building risk index: {e}")
        raise e

    finally:
        spark.stop()


if __name__ == "__main__":
    build_risk_index()