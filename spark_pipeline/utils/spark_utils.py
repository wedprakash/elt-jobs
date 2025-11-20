from pyspark.sql import SparkSession


def create_spark_session(cfg) -> SparkSession:
    app_name = cfg.get("app_name", "default_app")
    configs = cfg.get("configs", {})
    spark_builder = SparkSession.builder.appName(app_name)

    for key, value in configs.items():
        spark_builder = spark_builder.config(key, value)

    spark = spark_builder.getOrCreate()
    return spark


def read_data(spark, path, format, options=None, schema=None):
    reader = spark.read
    # Apply reader options
    if options:
        for key, value in options.items():
            reader = reader.option(key, value)

    # Apply schema only for CSV/JSON when provided
    if schema and format in ["csv", "json"]:
        reader = reader.schema(schema)

    # Select format
    if format == "csv":
        return reader.csv(path)
    elif format == "json":
        return reader.json(path)
    elif format == "parquet":
        return reader.parquet(path)
    else:
        raise ValueError(f"Unsupported format: {format}")

