from __future__ import annotations

from collections.abc import Callable
from typing import Union

import polars as pl
from dagster import (
    ConfigurableIOManager,
    InputContext,
    OutputContext,
)
from pydantic import ConfigDict

from .utils import read_uc_table

PolarsTypes = Union[pl.DataFrame, pl.LazyFrame]  # noqa: UP007


def _string_literal(value: str) -> str:
    """Databricks SQL string literal.

    Uses backslash escapes: in Databricks SQL ``'o''neil'`` is two adjacent literals that are
    concatenated to ``'oneil'``, so doubling quotes silently changes the value.
    """
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


class DatabricksUnityCatalogInputManager(ConfigurableIOManager):
    """Read-only IO manager that loads Unity Catalog tables into Polars through a SQL warehouse.

    The table to read comes from the upstream asset's metadata (`catalog`, `schema`, `table`).
    `columns` and `predicate` can be set on the upstream asset or on the input, with input
    metadata taking precedence. Partitioned upstream assets also need `partition_expr`.

    Examples:
        ```python
        import dagster as dg
        import polars as pl
        from dagster_unity_catalog_polars import DatabricksUnityCatalogInputManager

        sales = dg.AssetSpec(
            "sales",
            metadata={"catalog": "main", "schema": "finance", "table": "sales"},
        ).with_io_manager_key("unity_catalog")


        @dg.asset
        def report(sales: pl.LazyFrame) -> None: ...


        defs = dg.Definitions(
            assets=[sales, report],
            resources={
                "unity_catalog": DatabricksUnityCatalogInputManager(
                    token_generator=get_token,
                    server_hostname="adb-123456789.0.azuredatabricks.net",
                    endpoint="/sql/1.0/warehouses/abc123",
                ),
            },
        )
        ```
    """

    model_config = ConfigDict(
        extra="allow",
        frozen=False,
    )

    def __init__(self, token_generator: Callable[[], str], server_hostname: str, endpoint: str):
        """Initializes the UnityCatalogInputManager.

        Args:
            token_generator (Callable): Returns a valid Databricks access token. Called on every input load,
                so it must not return a stale cached token
            server_hostname (str): The hostname of the databricks environment
            endpoint (str): The Databricks SQL warehouse endpoint to connect
        """
        super().__init__()
        self.token_generator = token_generator
        self.server_hostname = server_hostname
        self.endpoint = endpoint

    @staticmethod
    def form_query(
        catalog: str,
        schema: str,
        table: str,
        columns: list[str] | None,
        predicate: str | None,
        partition_predicate: str | None,
    ) -> str:
        """Returns a SQL query that selects the required columns from the table"""
        if columns is None:
            columns = []
        columns_str = ", ".join([f"`{col}`" for col in columns]) if len(columns) else "*"

        if predicate is not None and partition_predicate is not None:
            final_predicate = f"({predicate}) AND ({partition_predicate})"
        elif predicate is not None and partition_predicate is None:
            final_predicate = predicate
        elif predicate is None and partition_predicate is not None:
            final_predicate = partition_predicate
        else:
            final_predicate = None

        if final_predicate is None:
            return f"SELECT {columns_str} FROM `{catalog}`.`{schema}`.`{table}`"
        else:
            return f"SELECT {columns_str} FROM `{catalog}`.`{schema}`.`{table}` WHERE {final_predicate}"

    def load_input(
        self,
        context: InputContext,
    ) -> PolarsTypes:
        """Read data through a sql warehouse and return it as a polars dataframe"""
        if context.upstream_output is not None:
            upstream_metadata = context.upstream_output.metadata or {}
            catalog = upstream_metadata.get("catalog")
            schema = upstream_metadata.get("schema")
            table = upstream_metadata.get("table")
        else:
            raise Exception("upstream_output should not be empty.")

        metadata = context.metadata or {}
        metadata = upstream_metadata | metadata  # type: ignore
        columns = metadata.get("columns")
        predicate = metadata.get("predicate")
        partition_predicate = None
        if context.has_asset_partitions:
            partitions = list(context._asset_partitions_subset.get_partition_keys())  # type: ignore
            if len(partitions) > 1:
                values = ", ".join(_string_literal(p) for p in partitions)
                partition_predicate = f"`{metadata['partition_expr']}` IN ({values})"
            elif len(partitions) == 1:
                partition_predicate = (
                    f"`{metadata['partition_expr']}` = {_string_literal(partitions[0])}"
                )
            else:
                # A partitioned input whose partition mapping resolved to 0 partitions must
                # return 0 rows rather than falling through to an unfiltered full-table scan.
                partition_predicate = "FALSE"
        if table is None:
            raise Exception("table not present in metadata")
        if schema is None:
            raise Exception("schema not present in metadata")
        if catalog is None:
            raise Exception("catalog not present in metadata")

        query = self.form_query(catalog, schema, table, columns, predicate, partition_predicate)

        df = read_uc_table(query, self.token_generator, self.server_hostname, self.endpoint)

        if context.dagster_type.typing_type == pl.LazyFrame:
            return df.lazy()
        else:
            return df

    def handle_output(self, context: OutputContext, obj: PolarsTypes) -> None:  # noqa: ARG002
        """We're not doing anything here as we only want to read data."""
        raise NotImplementedError(
            "Currently this IO Manager only support reading data, handling outputs is not supported",
        )
