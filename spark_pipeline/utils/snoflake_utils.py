from google.cloud import secretmanager
import json


def load_snowflake_credentials(secret_name):
    """
        Retrieves Snowflake connection credentials securely from Google Cloud Secret Manager.

        This function uses the specified secret name (which must be a fully qualified
        Secret Manager resource path) to access the latest version of the secret.
        It expects the secret payload to be a JSON string containing the Snowflake
        connection parameters (e.g., URL, user, password, role).

        Args:
            secret_name (str): The full resource name of the secret version to access.
                               Format must be:
                               'projects/{project_id}/secrets/{secret_id}/versions/{version_number}'
                               (use 'latest' for the most recent version).

        Returns:
            dict: A dictionary of Snowflake connection parameters (sfOptions) loaded from the secret's JSON payload.

        Raises:
            google.api_core.exceptions.NotFound: If the secret or version does not exist.
            google.api_core.exceptions.PermissionDenied: If the service account running the code
                                                        lacks the necessary permissions (e.g., 'secretmanager.secretVersions.access').
            json.JSONDecodeError: If the secret payload is not valid JSON.
        """
    client = secretmanager.SecretManagerServiceClient()
    response = client.access_secret_version(request={"name": secret_name})
    sfOptions = json.loads(response.payload.data.decode("UTF-8"))
    return sfOptions


def write_to_snowflake(df, sf_options, output_config):
    """
        Writes a PySpark DataFrame to a Snowflake table using the Spark-Snowflake Connector.

        This function dynamically configures the Spark writer based on provided output
        settings and Snowflake connection credentials. It handles repartitioning,
        format specification, and application of specific write options and save mode.

        Args:
            df (pyspark.sql.DataFrame): The DataFrame containing the transformed data
                                        to be written to Snowflake.
            sf_options (dict): A dictionary of Snowflake connection options, typically
                               retrieved from a secret (e.g., 'sfURL', 'sfUser',
                               'sfPassword', 'sfRole', 'sfWarehouse').
            output_config (dict): A dictionary specifying how the data should be written.
                                  Expected keys include:
                                  - 'partition_count' (int): The number of partitions
                                                             to repartition the DataFrame into.
                                  - 'format' (str): The Spark format driver to use (e.g., 'net.snowflake.spark.snowflake').
                                  - 'options' (dict): A dictionary of Snowflake-specific writer options
                                                      (e.g., 'dbtable', 'truncate').
                                  - 'mode' (str): The save mode (e.g., 'append', 'overwrite').

        Returns:
            None: The function executes the write operation and does not return a value.

        Raises:
            pyspark.sql.AnalysisException: If the DataFrame or connection options are invalid.
            Exception: Errors related to the Snowflake connector during the write process.
        """
    writer = (
        df.repartition(output_config["partition_count"])
            .write
            .format(output_config["format"])
            .options(**sf_options)
    )

    # Dynamically apply all output options (dbtable, etc.)
    for key, value in output_config["options"].items():
        writer = writer.option(key, value)

    writer.mode(output_config["mode"]).save()
