from pyspark.sql.functions import to_timestamp, col, expr
from spark_pipeline.transformation.base_transformer import BaseTransformer


class YellowTripTransformer(BaseTransformer):

    def transform(self, df):
        df = (
            df.withColumn("pickup_datetime", to_timestamp(col("pickup_datetime")))
                .withColumn("dropoff_datetime", to_timestamp(col("dropoff_datetime")))
                .withColumn("trip_distance_km", col("trip_distance") * expr("1.60934"))
                .withColumn(
                "duration_minutes",
                (col("dropoff_datetime").cast("long") - col("pickup_datetime").cast("long")) / 60.0
            )
        )

        df_clean = df.filter(
            col("pickup_datetime").isNotNull() &
            col("dropoff_datetime").isNotNull()
        )

        return df_clean
