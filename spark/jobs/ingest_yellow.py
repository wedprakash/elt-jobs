from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, expr
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, TimestampType

from google.cloud import storage
import yaml
from google.cloud import secretmanager
import json


def load_metadata(path="gs://etl-pipeline-trip-code/metadata/yellow_tripdata.yml"):
    # Extract bucket and blob names
    if not path.startswith("gs://"):
        raise ValueError("Path must start with gs://")

    path = path.replace("gs://", "")
    bucket_name, blob_name = path.split("/", 1)

    # Initialize client
    client = storage.Client()

    # Read file from GCS
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(blob_name)
    content = blob.download_as_text()  # Download file contents as text

    # Load YAML
    return yaml.safe_load(content)


# def load_metadata(path="gs://etl-pipeline-trip-code/metadata/yellow_tripdata.yml"):
#     with open(path, "r") as f:
#         return yaml.safe_load(f)


def build_schema(col_defs):
    # map YAML types to Spark types
    type_map = {
        "string": StringType(),
        "integer": IntegerType(),
        "double": DoubleType(),
        "timestamp": TimestampType()
    }
    fields = []
    for c in col_defs:
        t = type_map.get(c["type"], StringType())
        fields.append(StructField(c["name"], t, True))
    return StructType(fields)


def main():
    spark = (
        SparkSession.builder
            .appName("ingest_yellow_tripdata")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                    "com.amazonaws.auth.DefaultAWSCredentialsProviderChain")
            .getOrCreate()
    )

    meta = load_metadata()
    table = next(t for t in meta["tables"] if t["name"] == "raw_yellow_tripdata")
    path = table["file"]
    print(f"Reading {path}")

    schema = build_schema(table["columns"])

    df = spark.read.option("header", "true").schema(schema).csv(path)

    # basic cleansing / type fixes
    df = df.withColumn("pickup_datetime", to_timestamp(col("pickup_datetime"))) \
        .withColumn("dropoff_datetime", to_timestamp(col("dropoff_datetime"))) \
        .withColumn("trip_distance_km", col("trip_distance") * expr("1.60934")) \
        .withColumn("duration_minutes",
                    (col("dropoff_datetime").cast("long") - col("pickup_datetime").cast("long")) / 60.0)

    # Simple validation example: drop rows with null pickup/dropoff
    df_clean = df.filter(col("pickup_datetime").isNotNull() & col("dropoff_datetime").isNotNull())
    client = secretmanager.SecretManagerServiceClient()
    secret_name = "projects/tidal-turbine-478616-f3/secrets/snowflake-credentials/versions/latest"
    response = client.access_secret_version(request={"name": secret_name})
    sfOptions = json.loads(response.payload.data.decode("UTF-8"))
    df_clean.repartition(4).write \
        .format("snowflake") \
        .options(**sfOptions) \
        .option("dbtable", "YELLOW_TAXI") \
        .mode("overwrite") \
        .save()
    print(f"Wrote curated parquet to Snowflake table RAW.YELLOW_TAXI")

    spark.stop()


if __name__ == "__main__":
    main()
