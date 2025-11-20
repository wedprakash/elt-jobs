from prefect import flow

from perfect.metadata.metadata_reader import read_metadata
from perfect.task.dbt import dbt_flow
from perfect.task.pyspark import trigger_dataproc_job


@flow(name="elt_flow", log_prints=True)
def main(metadata_file="perfect/metadata/yellow_tripdata.json"):
    metadata = read_metadata(metadata_file)
    trigger_dataproc_job(metadata)
    dbt_flow(metadata)


if __name__ == "__main__":
    main()
