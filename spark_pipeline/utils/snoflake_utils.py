from google.cloud import secretmanager
import json


def load_snowflake_credentials(secret_name):
    client = secretmanager.SecretManagerServiceClient()
    response = client.access_secret_version(request={"name": secret_name})
    sfOptions = json.loads(response.payload.data.decode("UTF-8"))
    return sfOptions


def write_to_snowflake(df, sf_options, output_config):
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
