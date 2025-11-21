import time
from prefect import task
from prefect_gcp import GcpCredentials
from google.cloud import dataproc_v1


@task(retries=2, retry_delay_seconds=10, log_prints=True)
def trigger_dataproc_job(metadata):
    """
        Triggers a PySpark job on a managed Google Cloud Dataproc cluster and monitors
        its execution until completion or failure.

        This task constructs a Dataproc job request using configuration metadata and
        securely loaded GCP credentials. It submits the job and then polls the Dataproc
        API every 10 seconds to check the job status.

        Args:
            metadata (dict): A dictionary containing configuration metadata for the job.
                             Expected keys under 'spark_job':
                             - 'dataproc': Contains Dataproc connection details (e.g.,
                               'cluster_name', 'project_id', 'region', 'api_endpoint',
                               and 'gcp_credentials' secret name).
                             - 'main_job_path': (str) GCS URI for the main Python file.
                             - 'python_file_uris': (list[str]) GCS URIs for supporting
                               Python archives/files (`--py-files`).
                             - 'metadata_gs_path': (str) GCS URI for job configuration metadata.
                             - 'transformer': (str) The name of the transformer class to use.
                             - 'properties': (dict, optional) Additional Spark properties.

        Returns:
            str: The ID of the successfully completed Dataproc job.

        Raises:
            Exception: If the Dataproc job fails (enters ERROR or CANCELLED state).
            KeyError: If required keys are missing in the input `metadata`.
            google.api_core.exceptions.GoogleAPICallError: For API-related submission or polling errors.
        """
    dataproc = metadata["spark_job"]["dataproc"]
    spark_job_config = metadata["spark_job"]
    gcp_credentials = GcpCredentials.load(dataproc["gcp_credentials"])
    creds = gcp_credentials.get_credentials_from_service_account()
    client = dataproc_v1.JobControllerClient(
        credentials=creds,
        client_options={"api_endpoint": dataproc["api_endpoint"]}
    )
    job = {
        "placement": {
            "cluster_name": dataproc["cluster_name"],
        },
        "pyspark_job": {
            "main_python_file_uri": spark_job_config["main_job_path"],
            "python_file_uris": spark_job_config["python_file_uris"],
            "properties": spark_job_config.get("properties", {}),
            "args": [
                "--metadata_gs_path", spark_job_config["metadata_gs_path"],
                "--transformer", spark_job_config["transformer"]
            ]
        }
    }
    submitted = client.submit_job(
        request={
            "project_id": dataproc["project_id"],
            "region": dataproc["region"],
            "job": job,
        }
    )
    job_id = submitted.reference.job_id
    print(f"Dataproc job submitted: {job_id}")

    while True:
        current = client.get_job(
            project_id=dataproc["project_id"],
            region=dataproc["region"],
            job_id=job_id,
        )
        state = current.status.state
        print(f"Current state: {state.name}")
        if state in (
            dataproc_v1.types.JobStatus.State.ERROR,
            dataproc_v1.types.JobStatus.State.CANCELLED,
        ):
            raise Exception(f"❌ Dataproc job failed")
        if state == dataproc_v1.types.JobStatus.State.DONE:
            print("✅ Dataproc job completed successfully!")
            break
        time.sleep(10)  # Wait 10 seconds before polling again

    return job_id
