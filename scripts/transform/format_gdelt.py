import io
import zipfile

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, create_map, lit, element_at
from pyspark.sql.types import StructType, StructField, StringType


def create_spark_session():
    """Initialize Spark session with S3A configuration for LocalStack."""
    return (
        SparkSession.builder
        .appName("GeopoliticalRisk-GDELT-Formatting")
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


GDELT_SCHEMA = StructType([
    StructField("event_date_raw", StringType(), True),
    StructField("actor1_country", StringType(), True),
    StructField("actor2_country", StringType(), True),
    StructField("event_code", StringType(), True),
    StructField("event_base_code", StringType(), True),
    StructField("event_root_code", StringType(), True),
    StructField("goldstein_score", StringType(), True),
    StructField("num_mentions", StringType(), True),
    StructField("avg_tone", StringType(), True),
    StructField("action_geo_fullname", StringType(), True),
    StructField("country_code", StringType(), True),
    StructField("action_geo_lat", StringType(), True),
    StructField("action_geo_long", StringType(), True),
    StructField("source_url", StringType(), True),
])


def extract_lines_from_zip(file_tuple):
    """
    Receives one Spark binaryFiles tuple:
    (path, binary_content)

    Returns CSV lines contained inside the ZIP file.
    """
    path, content = file_tuple
    lines = []

    try:
        with zipfile.ZipFile(io.BytesIO(content), "r") as zip_file:
            for inner_file_name in zip_file.namelist():
                if inner_file_name.endswith(".CSV") or inner_file_name.endswith(".csv"):
                    with zip_file.open(inner_file_name) as csv_file:
                        for raw_line in csv_file:
                            line = raw_line.decode("utf-8", errors="ignore").strip()
                            if line:
                                lines.append(line)

    except Exception as e:
        print(f"Error extracting ZIP file {path}: {e}")

    return lines


def safe_get(fields, index):
    """Safely get a field by position and convert empty strings to None."""
    if len(fields) > index:
        value = fields[index]
        return value if value != "" else None
    return None


def parse_gdelt_line(line):
    """
    Parse one GDELT 2.0 event line.

    Correct positions verified from the raw GDELT CSV:
    - 53: ActionGeo_CountryCode
    - 60: SOURCEURL
    """
    fields = line.split("\t")

    return {
        "event_date_raw": safe_get(fields, 1),

        "actor1_country": safe_get(fields, 7),
        "actor2_country": safe_get(fields, 17),

        "event_code": safe_get(fields, 25),
        "event_base_code": safe_get(fields, 26),
        "event_root_code": safe_get(fields, 27),

        "goldstein_score": safe_get(fields, 29),
        "num_mentions": safe_get(fields, 30),
        "avg_tone": safe_get(fields, 33),

        "action_geo_fullname": safe_get(fields, 52),
        "country_code": safe_get(fields, 53),
        "action_geo_lat": safe_get(fields, 56),
        "action_geo_long": safe_get(fields, 57),

        "source_url": safe_get(fields, 60),
    }


def create_country_maps():
    """
    GDELT ActionGeo_CountryCode uses FIPS-style country codes.
    """
    country_name_mapping = {
        "UP": "Ukraine",
        "RS": "Russia",
        "IS": "Israel",
        "WE": "Palestine",
        "GZ": "Palestine",
        "IR": "Iran",
        "CH": "China",
        "TW": "Taiwan",
        "US": "United States",
    }

    country_iso3_mapping = {
        "UP": "UKR",
        "RS": "RUS",
        "IS": "ISR",
        "WE": "PSE",
        "GZ": "PSE",
        "IR": "IRN",
        "CH": "CHN",
        "TW": "TWN",
        "US": "USA",
    }

    country_name_expr = create_map(
        *[item for pair in country_name_mapping.items() for item in (lit(pair[0]), lit(pair[1]))]
    )

    country_iso3_expr = create_map(
        *[item for pair in country_iso3_mapping.items() for item in (lit(pair[0]), lit(pair[1]))]
    )

    return country_name_mapping, country_name_expr, country_iso3_expr


def format_gdelt_pipeline():
    spark = create_spark_session()
    print("🚀 Spark Engine successfully started inside Docker Linux (IP Bridge Mode)...")

    raw_path = "s3a://geopolitical-data-lake/data/raw/gdelt/events/*/*.zip"
    output_path = "s3a://geopolitical-data-lake/data/formatted/gdelt/events"

    country_name_mapping, country_name_expr, country_iso3_expr = create_country_maps()

    target_geo_countries = list(country_name_mapping.keys())

    try:
        print("📖 Spark is reading raw GDELT ZIP files from S3 as binary files...")
        zip_rdd = spark.sparkContext.binaryFiles(raw_path)

        zip_count = zip_rdd.count()
        print(f"🔎 ZIP files found: {zip_count}")

        if zip_count == 0:
            raise ValueError("No GDELT ZIP files found in S3 raw layer.")

        print("📦 Extracting CSV lines from ZIP files...")
        lines_rdd = zip_rdd.flatMap(extract_lines_from_zip)

        line_count = lines_rdd.count()
        print(f"🔎 CSV lines extracted from GDELT ZIP files: {line_count}")

        if line_count == 0:
            raise ValueError("No CSV lines extracted from GDELT ZIP files.")

        print("⚡ Mapping GDELT lines into structured rows...")
        parsed_rdd = lines_rdd.map(parse_gdelt_line)

        # Important: explicit schema avoids Spark inference errors when columns contain many None values.
        df_mapped = spark.createDataFrame(parsed_rdd, schema=GDELT_SCHEMA)

        print("🔎 Sample mapped rows:")
        df_mapped.show(10, truncate=False)

        df_normalized = (
            df_mapped
            .withColumn("event_date", to_date(col("event_date_raw"), "yyyyMMdd"))
            .withColumn("goldstein_score", col("goldstein_score").cast("double"))
            .withColumn("avg_tone", col("avg_tone").cast("double"))
            .withColumn("num_mentions", col("num_mentions").cast("integer"))
            .withColumn("action_geo_lat", col("action_geo_lat").cast("double"))
            .withColumn("action_geo_long", col("action_geo_long").cast("double"))
            .withColumn("country_name", element_at(country_name_expr, col("country_code")))
            .withColumn("country_iso3", element_at(country_iso3_expr, col("country_code")))
            .drop("event_date_raw")
        )

        print("🔎 Rows before country filter:", df_normalized.count())

        print("🔎 Distinct ActionGeo country_code values:")
        df_normalized.select(
            "country_code",
            "country_name",
            "country_iso3"
        ).distinct().show(100, truncate=False)

        print("🔎 Distinct actor1_country values:")
        df_normalized.select("actor1_country").distinct().show(50, truncate=False)

        print("🔎 Distinct actor2_country values:")
        df_normalized.select("actor2_country").distinct().show(50, truncate=False)

        df_filtered = df_normalized.filter(
            col("country_code").isin(target_geo_countries)
        )

        print("🔎 Rows after ActionGeo country filter:", df_filtered.count())

        df_clean = df_filtered.filter(
            col("event_date").isNotNull()
            & col("country_code").isNotNull()
            & col("country_name").isNotNull()
            & col("country_iso3").isNotNull()
        )

        clean_count = df_clean.count()
        print("🔎 Rows after cleaning:", clean_count)

        if clean_count == 0:
            print("⚠️ No rows matched the target ActionGeo countries.")
            print("⚠️ Target ActionGeo codes:", target_geo_countries)
            raise ValueError(
                "GDELT formatted dataset is empty after filtering and cleaning. "
                "The ZIP was read correctly, but no rows matched the target ActionGeo countries."
            )

        print("🔎 Final clean schema:")
        df_clean.printSchema()

        print("🔎 Sample clean rows:")
        df_clean.show(20, truncate=False)

        print("📊 Writing optimized GDELT dataset to S3 partitioned by event_date...")
        df_clean.write.mode("overwrite").partitionBy("event_date").parquet(output_path)

        print("✅ GDELT Spark Processing Layer completed with success!")

    except Exception as e:
        print(f"❌ Critical error during GDELT Spark processing: {e}")
        raise e

    finally:
        spark.stop()


if __name__ == "__main__":
    format_gdelt_pipeline()