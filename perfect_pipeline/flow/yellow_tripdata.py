from prefect import flow

from perfect_pipeline.metadata.metadata_reader import read_metadata
from perfect_pipeline.task.dbt import dbt_flow
from perfect_pipeline.task.pyspark import trigger_dataproc_job


@flow(name="elt_flow", log_prints=True)
def main(metadata_file="perfect/metadata/yellow_tripdata.json"):
    """
        The main flow for the Extract, Load, and Transform (ELT) pipeline.

        This flow orchestrates the entire data pipeline process:
        1. Reads configuration metadata from a specified JSON file.
        2. Triggers the main Spark data ingestion job on a Dataproc cluster (E & L stages).
        3. Executes the dbt transformation workflow (T stage) once the data is loaded.

        Args:
            metadata_file (str, optional): The file system path to the JSON file
                                           containing all pipeline configuration metadata.
                                           Defaults to "perfect/metadata/yellow_tripdata.json".

        Returns:
            None: The function orchestrates the flow and does not return a value.

        Raises:
            PrefectException: If any of the downstream tasks or sub-flows fail.
        """
    metadata = read_metadata(metadata_file)
    trigger_dataproc_job(metadata)
    dbt_flow(metadata)


if __name__ == "__main__":
    main()
