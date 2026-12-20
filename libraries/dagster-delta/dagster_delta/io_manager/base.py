import warnings
from abc import abstractmethod
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, TypedDict, Union, cast

from dagster import InputContext, OutputContext
from dagster._config.pythonic_config import ConfigurableIOManagerFactory

try:
    from dagster._core.definitions.partitions.utils import TimeWindow
except ModuleNotFoundError:
    from dagster._core.definitions.time_window_partitions import TimeWindow

from typing import NotRequired

from dagster._core.storage.db_io_manager import (
    DbClient,
    DbTypeHandler,
    TablePartitionDimension,
    TableSlice,
)
from pydantic import Field, model_validator

from dagster_delta._db_io_manager import CustomDbIOManager
from dagster_delta.config import (
    AzureConfig,
    ClientConfig,
    GcsConfig,
    LocalConfig,
    MergeConfig,
    S3Config,
)

DELTA_DATETIME_FORMAT = "%Y-%m-%d %H:%M:%S"
DELTA_DATE_FORMAT = "%Y-%m-%d"


@dataclass(frozen=True)
class TableConnection:  # noqa: D101
    table_uri: str
    storage_options: dict[str, str]
    table_config: dict[str, str] | None


class _StorageOptionsConfig(TypedDict, total=False):
    local: dict[str, str]
    s3: dict[str, str]
    azure: dict[str, str]
    gcs: dict[str, str]


class WriteMode(StrEnum):
    """Deltalake Write mode."""

    error = "error"
    """Fail if the table already exists."""

    append = "append"
    """Append new rows to the existing table."""

    overwrite = "overwrite"
    """Overwrite existing data (or matching partitions when partitioned)."""

    ignore = "ignore"
    """Silently ignore the write if the table already exists."""

    merge = "merge"
    """Execute a Delta Lake MERGE operation using `merge_config`."""

    create_or_replace = "create_or_replace"
    """DDL-only CREATE OR REPLACE: replaces table schema, partitioning, and table configuration, leaving an empty 0-row table without writing any rows."""

    replace_table_with_data = "replace_table_with_data"
    """Replaces table schema, partitioning, and table configuration (like `create_or_replace`), then writes the returned rows into the replaced table."""


class SchemaMode(StrEnum):
    """Deltalake schema mode."""

    overwrite = "overwrite"
    """Replace the table schema with the schema of the written data."""

    merge = "merge"
    """Merge the schema of the written data into the table schema, adding new columns."""


class _DeltaTableIOManagerResourceConfig(TypedDict):
    root_uri: str
    mode: WriteMode
    schema_mode: NotRequired[SchemaMode]
    merge_config: NotRequired[dict[str, Any]]
    storage_options: _StorageOptionsConfig
    client_options: NotRequired[dict[str, str]]
    table_config: NotRequired[dict[str, str]]
    writer_properties: NotRequired[dict[str, str]]
    commit_properties: NotRequired[dict[str, str]]
    parquet_read_options: NotRequired[dict[str, Any]]


class BaseDeltaLakeIOManager(ConfigurableIOManagerFactory):
    """Base class for IO managers that read inputs from and write outputs to Delta Lake.

    Use one of the concrete subclasses, `DeltaLakePolarsIOManager` or
    `DeltaLakePyarrowIOManager`. To support other dataframe types, subclass this one and implement
    `type_handlers`:

    ```python
    from collections.abc import Sequence

    from dagster._core.storage.db_io_manager import DbTypeHandler
    from dagster_delta import BaseDeltaLakeIOManager
    from dagster_delta.io_manager.arrow import _DeltaLakePyArrowTypeHandler


    class MyDeltaLakeIOManager(BaseDeltaLakeIOManager):
        @staticmethod
        def type_handlers() -> Sequence[DbTypeHandler]:
            return [_DeltaLakePyArrowTypeHandler()]
    ```

    Tables are stored at `<root_uri>/<schema>/<table>`. The table is named after the asset, and
    the schema comes from (in order) the `schema` output metadata, the `schema` config of the IO
    manager, the asset key prefix, or `"public"`.

    Most write options can be overridden per asset through definition or runtime metadata; see
    the [Metadata overrides](../guide/metadata.md) guide.
    """

    root_uri: str = Field(description="Storage location where Delta tables are stored.")
    """Storage location where Delta tables are stored, e.g. `s3://bucket/lake`."""

    mode: WriteMode = Field(  # type: ignore
        default=WriteMode.overwrite.value,
        description="The write mode passed to save the output.",
    )
    """Default write mode. Can be overridden with the `mode` metadata key."""

    schema_mode: SchemaMode | None = Field(
        default=None,
        description="If set to 'overwrite', allows replacing the schema of the table. Set to 'merge' to merge with existing schema.",
    )
    """`overwrite` replaces the table schema; `merge` adds new columns to it."""

    merge_config: MergeConfig | None = Field(
        default=None,
        description="Additional configuration for the MERGE operation.",
    )
    """Configuration of the MERGE operation. Required when the write mode is `merge`."""

    storage_options: Union[AzureConfig, S3Config, LocalConfig, GcsConfig] = Field(  # noqa
        discriminator="provider",
        description="Configuration for accessing storage location.",
    )
    """Object store and credentials used to access `root_uri`."""

    client_options: ClientConfig | None = Field(
        default=None,
        description="Additional configuration passed to http client.",
    )
    """HTTP client configuration (timeouts, retries, proxy, ...)."""

    table_config: dict[str, str] | None = Field(
        default=None,
        description="Additional config and metadata added to table on creation.",
    )
    """Delta table properties set when a table is created, e.g. `{"delta.enableChangeDataFeed": "true"}`."""

    schema_: str | None = Field(
        default=None,
        alias="schema",
        description="Name of the schema to use.",
    )  # schema is a reserved word for pydantic
    """Schema (folder) for all tables, overriding the asset key prefix. Set it as `schema=...`."""

    writer_properties: dict[str, str] | None = Field(
        default=None,
        description="Writer properties passed to the rust engine writer.",
    )
    """Parquet writer properties passed to `deltalake.WriterProperties`, e.g. `{"compression": "ZSTD"}`."""

    commit_properties: dict[str, Any] | None = Field(
        default=None,
        description="Commit properties, Controls the behaviour of the commit.",
    )
    """Commit properties passed to `deltalake.CommitProperties`, e.g. `{"custom_metadata": {...}}`."""

    parquet_read_options: dict[str, Any] | None = Field(
        default=None,
        description="Deprecated: ignored since deltalake>=1.0.0 removed PyArrow dataset reads.",
    )
    """Deprecated and ignored since `deltalake>=1.0.0`."""

    @model_validator(mode="after")
    def _warn_deprecated_parquet_read_options(self) -> "BaseDeltaLakeIOManager":
        if self.parquet_read_options is not None:
            warnings.warn(
                "`parquet_read_options` is deprecated and has no effect since deltalake>=1.0.0 "
                "replaced PyArrow dataset reads with DataFusion/Polars. It will be removed in a "
                "future release.",
                DeprecationWarning,
                stacklevel=2,
            )
        return self

    @staticmethod
    @abstractmethod
    def type_handlers() -> Sequence[DbTypeHandler]:  # noqa: D102
        ...

    @staticmethod
    def default_load_type() -> type | None:  # noqa: D102
        return None

    def create_io_manager(self, context) -> CustomDbIOManager:  # noqa: D102, ANN001, ARG002
        return CustomDbIOManager(
            db_client=DeltaLakeDbClient(),
            database="deltalake",
            schema=self.schema_,
            type_handlers=self.type_handlers(),
            default_load_type=self.default_load_type(),
            io_manager_name="DeltaLakeIOManager",
        )


class DeltaLakeDbClient(DbClient):  # noqa: D101
    @staticmethod
    def delete_table_slice(  # noqa: D102
        context: OutputContext,
        table_slice: TableSlice,
        connection: TableConnection,
    ) -> None:
        # deleting the table slice here is a no-op, since we use deltalake's internal mechanism
        # to overwrite table partitions.
        pass

    @staticmethod
    def ensure_schema_exists(  # noqa: D102
        context: OutputContext,
        table_slice: TableSlice,
        connection: TableConnection,
    ) -> None:
        # schemas are just folders and automatically created on write.
        pass

    @staticmethod
    def get_select_statement(table_slice: TableSlice) -> str:  # noqa: D102
        # The select statement here is just for illustrative purposes,
        # and is never actually executed. It does however logically correspond
        # to the operation being executed.
        col_str = ", ".join(table_slice.columns) if table_slice.columns else "*"

        if table_slice.partition_dimensions and len(table_slice.partition_dimensions) > 0:
            query = f"SELECT {col_str} FROM {table_slice.schema}.{table_slice.table} WHERE\n"
            return query + _partition_where_clause(table_slice.partition_dimensions)
        else:
            return f"""SELECT {col_str} FROM {table_slice.schema}.{table_slice.table}"""

    @staticmethod
    @contextmanager
    def connect(  # noqa: D102
        context: OutputContext | InputContext,
        table_slice: TableSlice,
    ) -> Iterator[TableConnection]:
        resource_config = cast(_DeltaTableIOManagerResourceConfig, context.resource_config)
        root_uri = resource_config["root_uri"].rstrip("/")
        storage_options = resource_config["storage_options"]

        # Values of a config are unpacked into a dict[str,Any], we convert it back to the Config
        # so that we can do str_dict()
        if "local" in storage_options:
            storage_options = LocalConfig(**storage_options["local"])  # type: ignore
        elif "s3" in storage_options:
            storage_options = S3Config(**storage_options["s3"])  # type: ignore
        elif "azure" in storage_options:
            storage_options = AzureConfig(**storage_options["azure"])  # type: ignore
        elif "gcs" in storage_options:
            storage_options = GcsConfig(**storage_options["gcs"])  # type: ignore
        else:
            raise NotImplementedError("No valid storage_options config found.")

        client_options = resource_config.get("client_options")
        client_options = (
            ClientConfig(**client_options).str_dict() if client_options is not None else {}  # type: ignore
        )

        options = {**storage_options.str_dict(), **client_options}
        table_config = resource_config.get("table_config")

        # Ignore schema if None or empty string, useful to set schema = "" which overrides the assetkey
        if table_slice.schema:
            table_uri = f"{root_uri}/{table_slice.schema}/{table_slice.table}"
        else:
            table_uri = f"{root_uri}/{table_slice.table}"
        conn = TableConnection(
            table_uri=table_uri,
            storage_options=options or {},
            table_config=table_config,
        )

        yield conn


def _partition_where_clause(
    partition_dimensions: Sequence[TablePartitionDimension],
) -> str:
    return " AND\n".join(
        (
            _time_window_where_clause(partition_dimension)
            if isinstance(partition_dimension.partitions, TimeWindow)
            else _static_where_clause(partition_dimension)
        )
        for partition_dimension in partition_dimensions
    )


def _time_window_where_clause(table_partition: TablePartitionDimension) -> str:
    partition = cast(TimeWindow, table_partition.partitions)
    start_dt, end_dt = partition
    start_dt_str = start_dt.strftime(DELTA_DATETIME_FORMAT)
    end_dt_str = end_dt.strftime(DELTA_DATETIME_FORMAT)
    return f"""{table_partition.partition_expr} >= '{start_dt_str}' AND {table_partition.partition_expr} < '{end_dt_str}'"""


def _static_where_clause(table_partition: TablePartitionDimension) -> str:
    if not table_partition.partitions:
        return "FALSE"
    partitions = ", ".join(f"'{partition}'" for partition in table_partition.partitions)
    return f"""{table_partition.partition_expr} in ({partitions})"""
