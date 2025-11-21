import json


def read_metadata(metadata_file):
    """
        Reads configuration and pipeline metadata from a specified JSON file.

        This function is a utility to load the necessary parameters and settings
        required for pipeline execution from an external source.

        Args:
            metadata_file (str): The file system path to the JSON file containing the metadata.

        Returns:
            dict: A dictionary containing the loaded configuration metadata.

        Raises:
            FileNotFoundError: If the specified `metadata_file` does not exist.
            json.JSONDecodeError: If the file exists but contains invalid JSON syntax.
        """
    with open(metadata_file, "r") as f:
        metadata = json.load(f)

    return metadata
