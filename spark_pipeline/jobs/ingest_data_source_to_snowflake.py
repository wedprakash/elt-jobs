import argparse

from spark_pipeline.transformation.transformer_factory import TransformerFactory
from spark_pipeline.utils.snoflake_utils import load_snowflake_credentials, write_to_snowflake
from spark_pipeline.utils.spark_utils import create_spark_session, read_data
from spark_pipeline.utils.utils import load_metadata, build_schema
import spark_pipeline.transformation.registry  # Ensure all transformers are registered


def main():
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
