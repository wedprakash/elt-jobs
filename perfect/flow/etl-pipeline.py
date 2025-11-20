import argparse

from prefect import flow

from perfect.metadata.metadata_reader import read_metadata
from perfect.task.dbt import build_dbt_project, run_dbt_commands, create_profiles_file
from perfect.task.pyspark import trigger_dataproc_job


def dbt_flow(metadata) -> None:
    """Run the demo dbt project with Prefect using prefect-dbt integration.

    Steps executed:
    1. Download and setup the dbt project
    2. Create profiles.yml for DuckDB connection
    3. `dbt deps`   – download any package dependencies (none for this tiny demo).
    4. `dbt seed`   – load seed CSVs if they exist (safe to run even when empty).
    5. `dbt run`    – build the model(s) defined under `models/`.
    6. `dbt test`   – execute any tests declared in the project.

    Each step runs as a separate Prefect task with automatic retries and logging.
    Uses the modern prefect-dbt integration for enhanced observability and
    native dbt execution.
    """
    profile_dir = create_profiles_file(metadata)
    project_dir = build_dbt_project()

    # dbt commands – executed sequentially using prefect-dbt integration
    commands = metadata["dbt"]["commands"]
    for command in commands:
        run_dbt_commands([command], project_dir, profile_dir)


@flow(name="elt_flow", log_prints=True)
def main(metadata_file):
    # parser = argparse.ArgumentParser()
    # parser.add_argument("--metadata_file", required=True, help="Input GCS path")
    # args = parser.parse_args()
    # metadata_file = args.metadata_file
    metadata = read_metadata(metadata_file)
    # trigger_dataproc_job(metadata)
    dbt_flow(metadata)


if __name__ == "__main__":
    main()
