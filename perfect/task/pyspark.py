from prefect import task
from prefect_gcp import GcpCredentials
from google.cloud import dataproc_v1

@task
def trigger_dataproc_job():

    # Load Prefect stored creds
    gcp_credentials = GcpCredentials.load("gcp-creds-dataproc")
    creds = gcp_credentials.get_credentials_from_service_account()

    # Dataproc client
    client = dataproc_v1.JobControllerClient(
        credentials=creds,
        client_options={"api_endpoint": "us-central1-dataproc.googleapis.com:443"}
    )

    # Job configuration
    job = {
        "projectId": "tidal-turbine-478616-f3",
        "job": {
            "placement": {
                "clusterName": "cluster-a3a1"
            },
            "statusHistory": [],
            "reference": {
                "jobId": "job-b994e497",
                "projectId": "tidal-turbine-478616-f3"
            },
            "pysparkJob": {
                "mainPythonFileUri": "gs://etl-pipeline-trip-code/pyspark/ingest_yellow.py",
                "properties": {
                    "spark.jars.packages": "net.snowflake:spark-snowflake_2.12:3.1.5,net.snowflake:snowflake-jdbc:3.26.0"
                }
            }
        }
    }

    # Submit job
    result = client.submit_job(
        request={
            "project_id": "YOUR_PROJECT_ID",
            "region": "us-central1",
            "job": job
        }
    )

    print("Job submitted. ID:", result.reference.job_id)

    # Optionally wait for job to finish
    finished_job = client.get_job(
        project_id="YOUR_PROJECT_ID",
        region="us-central1",
        job_id=result.reference.job_id
    )

    print(f"Job status: {finished_job.status.state.name}")
