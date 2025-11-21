import argparse

from spark_pipeline.transformation.transformer_factory import TransformerFactory
from spark_pipeline.utils.snoflake_utils import load_snowflake_credentials, write_to_snowflake
from spark_pipeline.utils.spark_utils import create_spark_session, read_data
from spark_pipeline.utils.utils import load_metadata, build_schema
import spark_pipeline.transformation.registry  # Ensure all transformers are registered


def main():
    """
        The main execution entry point for the PySpark data ingestion and transformation job.

        This function performs the following core steps:
        1. Parses command-line arguments to retrieve the GCS path for the metadata file
           and the name of the desired data transformer class.
        2. Loads the comprehensive job configuration metadata (including input paths,
           schemas, and sink details) from the specified GCS location.
        3. Initializes a SparkSession with configurations defined in the metadata.
        4. Reads the input data from GCS, applying the specified schema and format.
        5. Loads Snowflake connection credentials from a secret manager (via the utility function).
        6. **Instantiates the specific transformer class** (e.g., `YellowTripTransformer`)
           using the `TransformerFactory` and applies the transformation logic to the DataFrame.
        7. Writes the resulting transformed DataFrame directly to the target Snowflake table.

        Command Line Arguments:
            --metadata_gs_path (str): Required. The GCS URI to the JSON file containing
                                      all job parameters (Spark configs, input path, sink details).
            --transformer (str): Required. The registered name of the class to be used
                                 for data transformation (e.g., 'YellowTripTransformer').

        Raises:
            ValueError: If required command-line arguments are missing.
            KeyError: If mandatory keys are missing in the loaded metadata dictionary.
            ModuleNotFoundError: If the specified transformer class is not registered
                                 in the `TransformerFactory`.
        """
    parser = argparse.ArgumentParser()
    parser.add_argument("--metadata_gs_path", required=True, help="Input GCS path")
    parser.add_argument("--transformer", required=True, help="Transformer class name")
    args = parser.parse_args()
    metadata_gs_path = args.metadata_gs_path

    table = load_metadata(metadata_gs_path)
    spark = create_spark_session(table["spark"])

    path = table["data"]["input_path"]
    print(f"Reading {path}")
    schema = build_schema(table["data"]["schema"]["fields"])
    df = read_data(spark, path, format=table["data"]["format"], options=table["data"]["options"], schema=schema)

    # basic cleansing / type fixes

    sfOptions = load_snowflake_credentials(table["sink"]["snowflake"]["secret_name"])
    transformer = TransformerFactory.create(args.transformer)
    transformed_data = transformer.transform(df)
    write_to_snowflake(
        transformed_data,
        sfOptions,
        table["sink"]["snowflake"]["output"]
    )
    print(f"Wrote curated parquet to Snowflake table")

    spark.stop()


if __name__ == "__main__":
    main()
