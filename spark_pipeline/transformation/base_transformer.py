from abc import ABC, abstractmethod


class BaseTransformer(ABC):
    """
        Abstract Base Class (ABC) for all data transformation components in the pipeline.

        This class enforces a common interface, requiring all concrete transformer
        implementations to provide a specific `transform` method. This pattern ensures
        that different transformation logic units (e.g., specific data cleansing,
        feature engineering) can be swapped out and managed centrally by a factory
        or orchestrator.

        Any class inheriting from BaseTransformer must implement the `transform` method.
        """

    @abstractmethod
    def transform(self, df):
        pass
