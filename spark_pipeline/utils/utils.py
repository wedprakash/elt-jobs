from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, TimestampType

import json
from google.cloud import storage


def load_metadata(path):
    """
        Downloads and reads a JSON configuration metadata file from a Google Cloud Storage (GCS) path.

        This function is critical for Dataproc jobs, as it allows the job to load
        its configuration parameters (e.g., input paths, schemas, sink details)
        from a central location in GCS.

        Args:
            path (str): The full GCS URI path to the JSON file (must start with 'gs://').

        Returns:
            dict: The configuration metadata loaded as a Python dictionary.

        Raises:
            ValueError: If the provided path does not start with 'gs://'.
            google.cloud.exceptions.NotFound: If the specified bucket or blob does not exist.
            google.cloud.exceptions.GoogleAPICallError: If the service account running the job
                                                        lacks the necessary 'storage.objects.get' permission.
            json.JSONDecodeError: If the downloaded file content is not valid JSON.
        """
    # Validate path
    if not path.startswith("gs://"):
        raise ValueError("Path must start with gs://")

    # Extract bucket and blob names
    path = path.replace("gs://", "")
    bucket_name, blob_name = path.split("/", 1)

    # Initialize GCS client
    client = storage.Client()
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(blob_name)

    # Download file contents as text
    content = blob.download_as_text()

    # Load JSON
    return json.loads(content)


def build_schema(col_defs):
    """
        Constructs a PySpark StructType schema from a list of column definitions provided in a dictionary format.

        This function dynamically maps simple string types (e.g., 'string', 'integer')
        from a configuration dictionary to their corresponding PySpark SQL data types,
        creating a schema required for reading structured data.

        Args:
            col_defs (list[dict]): A list where each element is a dictionary defining a column.
                                   Each dictionary is expected to have:
                                   - 'name' (str): The name of the column.
                                   - 'type' (str): The logical type of the column (e.g., 'string', 'integer').
                                   (Other keys may exist but are ignored for schema construction.)

        Returns:
            StructType: The generated PySpark schema, consisting of StructField objects.

        Notes:
            - If a type is not found in the internal `type_map`, it defaults to `StringType()`.
            - All fields are set to be nullable (`True`).
        """
    type_map = {
        "string": StringType(),
        "integer": IntegerType(),
        "double": DoubleType(),
        "timestamp": TimestampType()
    }
    fields = []
    for c in col_defs:
        t = type_map.get(c["type"], StringType())
        fields.append(StructField(c["name"], t, True))
    return StructType(fields)
