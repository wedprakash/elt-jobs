from spark_pipeline.transformation.transformer_factory import TransformerFactory
from spark_pipeline.transformation.yellow_tripdata_transformer import YellowTripTransformer

# Register all transformers here
"""
Transformer Registry Configuration Module.

This module initializes the application's TransformerFactory by registering all 
concrete data transformer classes available for use within the ETL/Spark pipeline.

The registration ensures that the main Spark application can dynamically instantiate 
the correct transformation logic (e.g., 'YellowTripTransformer') at runtime based 
on job configuration metadata, following the Factory design pattern.

Registered Transformers:
    - "YellowTripTransformer": Maps to the YellowTripTransformer class for 
      processing specific taxi trip datasets.
"""
TransformerFactory.register("YellowTripTransformer", YellowTripTransformer)
