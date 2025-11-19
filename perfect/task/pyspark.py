import time
from prefect import task
from prefect_gcp import GcpCredentials
from google.cloud import dataproc_v1


@task
def trigger_dataproc_job():

    gcp_credentials = GcpCredentials.load("gcp-creds-dataproc")
    creds = gcp_credentials.get_credentials_from_service_account()

    client = dataproc_v1.JobControllerClient(
        credentials=creds,
        client_options={"api_endpoint": "us-central1-dataproc.googleapis.com:443"},
    )

    job = {
        "placement": {
            "cluster_name": "cluster-a3a1"
        },
        "pyspark_job": {
            "main_python_file_uri": "gs://etl-pipeline-trip-code/pyspark/ingest_yellow.py",
            "properties": {
                "spark.jars.packages": (
                    "net.snowflake:spark-snowflake_2.12:3.1.5,"
                    "net.snowflake:snowflake-jdbc:3.26.0"
                )
            },
        },
    }

    # Submit job
    submitted = client.submit_job(
        request={
            "project_id": "tidal-turbine-478616-f3",
            "region": "us-central1",
            "job": job,
        }
    )

    job_id = submitted.reference.job_id
    print(f"Dataproc job submitted: {job_id}")

    # --------------------------
    # WAIT LOOP (polling)
    # --------------------------
    while True:
        current = client.get_job(
            project_id="tidal-turbine-478616-f3",
            region="us-central1",
            job_id=job_id,
        )

        state = current.status.state
        state_msg = current.status.state_message

        print(f"Current state: {state.name} - {state_msg}")

        if state in (
            dataproc_v1.types.JobStatus.State.ERROR,
            dataproc_v1.types.JobStatus.State.CANCELLED,
        ):
            raise Exception(f"❌ Dataproc job failed: {state_msg}")

        if state == dataproc_v1.types.JobStatus.State.DONE:
            print("✅ Dataproc job completed successfully!")
            break

        time.sleep(10)  # Wait 10 seconds before polling again

    return job_id
