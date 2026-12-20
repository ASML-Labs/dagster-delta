from __future__ import annotations

from collections.abc import Callable

from .unity_catalog_iomanager import DatabricksUnityCatalogInputManager


class DebugDatabricksUnityCatalogInputManager(DatabricksUnityCatalogInputManager):
    """`DatabricksUnityCatalogInputManager` that appends `LIMIT <limit>` to every query.

    Useful in local or development environments to avoid loading full tables.
    """

    def __init__(
        self,
        token_generator: Callable[[], str],
        server_hostname: str,
        endpoint: str,
        limit: int = 10_000,
    ):
        """Initializes the UnityCatalogInputManager.

        Args:
            token_generator (Callable): Returns a valid Databricks access token. Called on every input load,
                so it must not return a stale cached token
            server_hostname (str): The hostname of the databricks environment
            endpoint (str): The Databricks SQL warehouse endpoint to connect
            limit (int): Maximum number of rows to grab
        """
        super().__init__(token_generator, server_hostname, endpoint)
        self.limit = limit

    def form_query(  # type: ignore
        self,
        catalog: str,
        schema: str,
        table: str,
        columns: list[str] | None,
        predicate: str | None,
        partition_predicate: str | None,
    ) -> str:
        """Adds a LIMIT to the original query"""
        return (
            super().form_query(catalog, schema, table, columns, predicate, partition_predicate)
            + f" LIMIT {self.limit}"
        )
