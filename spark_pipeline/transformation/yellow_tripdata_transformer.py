from pyspark.sql.functions import to_timestamp, col, expr
from spark_pipeline.transformation.base_transformer import BaseTransformer
from pyspark.sql import DataFrame

class YellowTripTransformer(BaseTransformer):
    """
    A concrete implementation of the BaseTransformer specifically designed for
    processing the Yellow Taxi Trip Data (NYC TLC).

    This transformer performs essential data quality and feature engineering steps:
    1. **Type Casting:** Converts raw string columns 'pickup_datetime' and
       'dropoff_datetime' into proper PySpark TimestampType.
    2. **Feature Engineering:** - Calculates 'trip_distance_km' by converting miles to kilometers (1 mile = 1.60934 km).
        - Calculates 'duration_minutes' based on the difference between dropoff and pickup timestamps.
    3. **Data Quality:** Filters out records where either the pickup or dropoff
       timestamp is null after the casting operation.
    """

    def transform(self, df: DataFrame) -> DataFrame:
        """
        Applies the Yellow Trip data cleaning and feature engineering transformations.

        Args:
            df (DataFrame): The input DataFrame containing raw yellow trip records.
                            Expected columns include 'pickup_datetime', 'dropoff_datetime',
                            and 'trip_distance'.

        Returns:
            DataFrame: A cleaned DataFrame with new calculated columns
                       ('trip_distance_km', 'duration_minutes').
        """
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
