class TransformerFactory:
    """
    Implements the Factory design pattern to dynamically create and return
    concrete Transformer objects based on a registered name.

    This factory serves as a central registry for all available data transformation
    classes, ensuring decoupled and extensible pipeline design. It prevents the
    calling code from needing explicit knowledge of which concrete class to instantiate.


[Image of Factory design pattern diagram]

    """

    _registry = {}
    """
    (dict): A class-level dictionary that serves as the internal mapping 
            (registry) of transformer names (str) to their corresponding 
            Transformer classes (type).
    """

    @classmethod
    def register(cls, name: str, transformer_cls: type) -> None:
        """
        Registers a new Transformer class with the factory.

        The class must inherit from the BaseTransformer abstract class.

        Args:
            name (str): The unique string identifier (key) for the transformer (e.g., "YellowTripTransformer").
            transformer_cls (type): The concrete Transformer class to be registered.

        Returns:
            None
        """
        cls._registry[name] = transformer_cls

    @classmethod
    def create(cls, name: str):
        """
        Instantiates and returns a new instance of the registered Transformer class.

        This method looks up the requested name in the internal registry and
        calls the class constructor (`()`) to create the object.

        Args:
            name (str): The unique string identifier of the transformer to create.

        Returns:
            BaseTransformer: A new instance of the concrete Transformer class.

        Raises:
            ValueError: If the provided `name` is not found in the registry.
        """
        if name not in cls._registry:
            raise ValueError(f"Unknown transformer: {name}. Must be one of: {list(cls._registry.keys())}")
        return cls._registry[name]()
