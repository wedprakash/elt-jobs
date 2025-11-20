from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, TimestampType

import json
from google.cloud import storage


def load_metadata(path):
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
