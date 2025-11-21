from pyspark.sql import SparkSession


def create_spark_session(cfg) -> SparkSession:
    """
        Initializes and returns a new or existing SparkSession based on the provided configuration.

        This function sets the application name and applies any custom Spark configuration
        properties defined in the configuration dictionary, allowing for flexible setup
        of the Spark environment.

        Args:
            cfg (dict): A dictionary containing Spark configuration details.
                        Expected keys:
                        - 'app_name' (str, optional): The name of the Spark application.
                                                      Defaults to "default_app".
                        - 'configs' (dict, optional): A dictionary of Spark configuration
                                                      key-value pairs (e.g., {"spark.executor.memory": "2g"}).

        Returns:
            SparkSession: The created or retrieved active SparkSession instance.
        """
    app_name = cfg.get("app_name", "default_app")
    configs = cfg.get("configs", {})
    spark_builder = SparkSession.builder.appName(app_name)

    for key, value in configs.items():
        spark_builder = spark_builder.config(key, value)

    spark = spark_builder.getOrCreate()
    return spark


def read_data(spark, path, format, options=None, schema=None):
    """
        Reads data from a specified path into a PySpark DataFrame using the given format and options.

        This function dynamically constructs the Spark DataFrameReader, applying configuration
        options and an optional schema primarily for text-based formats (CSV and JSON).

        Args:
            spark (SparkSession): The active SparkSession instance.
            path (str): The file system path (e.g., HDFS, GCS, S3) to the input data.
            format (str): The format of the data to be read. Supported formats include
                          'csv', 'json', and 'parquet'.
            options (dict, optional): A dictionary of key-value pairs to pass as reader options
                                      (e.g., {'header': 'true', 'delimiter': ','} for CSV).
                                      Defaults to None.
            schema (StructType, optional): The schema to apply when reading the data.
                                           This is primarily used for 'csv' and 'json' formats
                                           to enforce types and structure early. Defaults to None.

        Returns:
            DataFrame: A PySpark DataFrame containing the loaded data.

        Raises:
            ValueError: If an unsupported data `format` is specified.
            Exception: Propagates exceptions from Spark during the read operation
                       (e.g., file not found, malformed records).
        """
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

