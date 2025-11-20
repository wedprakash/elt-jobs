from transformer_factory import TransformerFactory
from yellow_tripdata_transformer import YellowTripTransformer

# Register all transformers here
TransformerFactory.register("YellowTripTransformer", YellowTripTransformer)
