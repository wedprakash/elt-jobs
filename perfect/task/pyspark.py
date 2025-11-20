import time
from prefect import task
from prefect_gcp import GcpCredentials
from google.cloud import dataproc_v1


@task(retries=2, retry_delay_seconds=10, log_prints=True)
def trigger_dataproc_job(metadata):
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
        },
        "initialization_actions": [
            {"executable_file": dataproc["init_action_script"]}
        ]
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
