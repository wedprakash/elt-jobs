class TransformerFactory:
    """
    Returns the correct transformer object based on name
    """

    _registry = {}

    @classmethod
    def register(cls, name, transformer_cls):
        cls._registry[name] = transformer_cls

    @classmethod
    def create(cls, name):
        if name not in cls._registry:
            raise ValueError(f"Unknown transformer: {name}")
        return cls._registry[name]()
