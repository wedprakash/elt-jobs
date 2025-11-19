from prefect import flow

from perfect.task.pyspark import trigger_dataproc_job


@flow
def main():
    trigger_dataproc_job()


if __name__ == "__main__":
    main()
