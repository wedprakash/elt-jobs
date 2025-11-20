import json

from prefect_dbt import PrefectDbtRunner, PrefectDbtSettings
from pathlib import Path
from prefect import flow, task
from prefect.blocks.system import Secret
import os


@task(retries=2, retry_delay_seconds=5, log_prints=True)
def build_dbt_project() -> Path:
    """
    Locate the dbt project inside the Prefect-cloned GitHub repository.

    Prefect clones the repo automatically when using:
        --from https://github.com/<user>/<repo> --credentials github-cred

    This function simply identifies the dbt project directory without downloading ZIPs.
    """

    # Prefect stores cloned repo under /opt/prefect/<repo-name>-<branch>
    # Example: /opt/prefect/elt-jobs-main/
    # Dynamically detect repo root based on file location.
    repo_root = Path(__file__).resolve().parents[2]  # perfect/flow/... → repo root

    # Your dbt project lives inside the repo, e.g.: repo/dbt/
    project_dir = repo_root / "dbt_project/taxi_project"

    print(f"Detected repo root: {repo_root}")
    print(f"Looking for dbt project at: {project_dir}")

    if not project_dir.exists():
        raise ValueError(
            f"dbt project directory not found at {project_dir}. "
            f"Make sure your repo contains a 'dbt_project/taxi_project' folder."
        )

    print(f"Using dbt project located at: {project_dir}\n")
    return project_dir


@task(retries=2, retry_delay_seconds=5, log_prints=True)
def run_dbt_commands(commands: list[str], project_dir: Path, profile_dir: Path) -> None:
    """Run dbt commands using the modern prefect-dbt integration.

    Uses PrefectDbtRunner which provides enhanced logging, failure handling,
    and automatic Prefect event emission for dbt node status changes.
    This is much more robust than subprocess calls and integrates natively
    with Prefect's observability features.
    """

    print(f"Running dbt commands: {commands}\n")

    # Configure dbt settings to point to our project directory
    settings = PrefectDbtSettings(
        project_dir=str(project_dir),
        profiles_dir=str(profile_dir),
    )

    # Create runner and execute commands
    # Use raise_on_failure=False to handle dbt failures more gracefully
    runner = PrefectDbtRunner(settings=settings, raise_on_failure=False)

    for command in commands:
        print(f"Executing: dbt {command}")
        runner.invoke(command.split())
        print(f"Completed: dbt {command}\n")


@task(retries=2, retry_delay_seconds=5, log_prints=True)
def create_profiles_file(metadata) -> Path:
    root_profile_dir = Path(metadata["dbt"]["profile_directory"])
    os.makedirs(root_profile_dir, exist_ok=True)
    profile_file = "profiles.yml"
    profiles_path = root_profile_dir / profile_file
    snowflake_creds = Secret.load("snowflake-creds").get()

    with open(profiles_path, "w") as f:
        f.write(f"""
            {metadata['pipeline_name']}:
              target: prod
              outputs:
                prod:
                  type: snowflake
                  account: "{snowflake_creds['sfURL']}"
                  user: "{snowflake_creds['sfUser']}"
                  password: "{snowflake_creds['sfPassword']}"
                  role: "{snowflake_creds['sfRole']}"
                  warehouse: "{snowflake_creds['sfWarehouse']}"
                  database: "{snowflake_creds['sfDatabase']}"
                  schema: "{snowflake_creds['sfSchema']}"
            """
                )

    return root_profile_dir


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
