import json


def read_metadata(metadata_file):
    # Load metadata from a JSON file
    with open('./' + metadata_file, "r") as f:
        metadata = json.load(f)

    return metadata
