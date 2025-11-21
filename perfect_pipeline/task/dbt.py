import json

from prefect_dbt import PrefectDbtRunner, PrefectDbtSettings
from pathlib import Path
from prefect import flow, task
from prefect.blocks.system import Secret
import os


@task(retries=2, retry_delay_seconds=5, log_prints=True)
def build_dbt_project(metadata) -> Path:
    """
        Dynamically determines the file path to the specific dbt project directory
        within the cloned repository structure.

        This task uses the location of the current file (`__file__`) to locate
        the repository root and constructs the dbt project path based on the
        convention: `repo_root/dbt_project/{pipeline_name}`. It ensures the
        directory exists before returning the path.

        Args:
            metadata (dict): A dictionary containing pipeline configuration metadata.
                             Expected key: 'pipeline_name' (str), which corresponds
                             to the subfolder name of the dbt project.

        Returns:
            Path: The absolute file system path to the dbt project directory
                  (e.g., /opt/prefect/repo-name/dbt_project/my_pipeline_name).

        Raises:
            ValueError: If the calculated dbt project directory does not exist,
                        indicating a misconfigured repository structure or incorrect
                        `pipeline_name` in the metadata.
        """
    # Prefect stores cloned repo under /opt/prefect/<repo-name>-<branch>
    # Example: /opt/prefect/elt-jobs-main/
    # Dynamically detect repo root based on file location.
    repo_root = Path(__file__).resolve().parents[2]  # perfect/flow/... → repo root
    pipeline_name = metadata["pipeline_name"]
    # Your dbt project lives inside the repo, e.g.: repo/dbt/
    project_dir = repo_root / f"dbt_project/{pipeline_name}"

    print(f"Detected repo root: {repo_root}")
    print(f"Looking for dbt project at: {project_dir}")

    if not project_dir.exists():
        raise ValueError(
            f"dbt project directory not found at {project_dir}. "
            f"Make sure your repo contains a 'dbt_project/{pipeline_name}' folder."
        )

    print(f"Using dbt project located at: {project_dir}\n")
    return project_dir


@task(retries=2, retry_delay_seconds=5, log_prints=True)
def run_dbt_commands(commands: list[str], project_dir: Path, profile_dir: Path) -> None:
    """
        Executes a list of dbt (Data Build Tool) commands sequentially using the Prefect dbt integration.

        This task configures a dbt environment dynamically using the provided project
        and profile directories, and then iterates through the list of commands,
        printing the execution status for each. Failures are logged but do not
        stop the Prefect flow immediately due to `raise_on_failure=False`.

        Args:
            commands (list[str]): A list of dbt command strings to execute (e.g., ["deps", "seed", "run"]).
            project_dir (Path): The file system path to the dbt project directory (containing dbt_project.yml).
            profile_dir (Path): The file system path to the directory containing the profiles.yml file.

        Returns:
            None: The function executes commands and does not return a value.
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
    """
        Creates the required dbt `profiles.yml` file for connecting to Snowflake.

        This task uses parameters from the provided job metadata and securely
        retrieves Snowflake connection credentials from Prefect Secrets to
        generate the configuration file necessary for dbt execution.

        Args:
            metadata (dict): A dictionary containing pipeline configuration metadata.
                             Expected keys include:
                             - 'dbt': Must contain 'profile_directory' (str)
                             - 'pipeline_name': (str) used as the dbt profile name

        Returns:
            Path: The absolute path to the generated `profiles.yml` file.

        Raises:
            KeyError: If required keys are missing in the input `metadata` dictionary
                      or the retrieved 'snowflake-creds' Secret.
            OSError: If there is an issue creating the directory or writing the file.
        """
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
    project_dir = build_dbt_project(metadata)

    # dbt commands – executed sequentially using prefect-dbt integration
    commands = metadata["dbt"]["commands"]
    for command in commands:
        run_dbt_commands([command], project_dir, profile_dir)
