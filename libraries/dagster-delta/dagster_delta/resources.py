from typing import Union

from dagster import ConfigurableResource
from deltalake import DeltaTable
from pydantic import Field

from dagster_delta.config import AzureConfig, ClientConfig, GcsConfig, LocalConfig, S3Config


class DeltaTableResource(ConfigurableResource):
    """Resource that gives direct access to a `deltalake.DeltaTable`.

    Use it for operations the IO managers don't cover, such as reading the table history,
    `optimize`, `vacuum` or altering table properties.

    Examples:
        ```python
        from dagster import Definitions, asset
        from dagster_delta import DeltaTableResource, LocalConfig


        @asset
        def my_table(delta_table: DeltaTableResource):
            df = delta_table.load().to_pandas()


        defs = Definitions(
            assets=[my_table],
            resources={
                "delta_table": DeltaTableResource(
                    url="/path/to/table",
                    storage_options=LocalConfig(),
                ),
            },
        )
        ```
    """

    url: str
    """URI of the Delta table."""

    storage_options: Union[AzureConfig, S3Config, LocalConfig, GcsConfig] = Field(  # noqa: UP007
        discriminator="provider",
    )
    """Object store and credentials used to access the table."""

    client_options: ClientConfig | None = Field(
        default=None,
        description="Additional configuration passed to http client.",
    )
    """HTTP client configuration (timeouts, retries, proxy, ...)."""

    version: int | None = Field(default=None, description="Version to load delta table.")
    """Table version to load. Loads the latest version when `None`."""

    def load(self) -> DeltaTable:
        """Loads the table with passed configuration.

        Returns:
            DeltaTable: table
        """
        storage_options = self.storage_options.str_dict()
        client_options = self.client_options.str_dict() if self.client_options else {}
        options = {**storage_options, **client_options}

        table = DeltaTable(
            table_uri=self.url,
            storage_options=options,
            version=self.version,
        )
        return table
