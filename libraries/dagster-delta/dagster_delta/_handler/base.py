import logging
import re
from abc import abstractmethod
from typing import Any, Generic, TypeVar, cast
from urllib.parse import quote

from arro3.core import RecordBatchReader, Table
from arro3.core.types import ArrowArrayExportable, ArrowStreamExportable
from dagster import (
    InputContext,
    MetadataValue,
    OutputContext,
    TableColumn,
    TableSchema,
)
from dagster._core.storage.db_io_manager import DbTypeHandler, TableSlice
from deltalake import CommitProperties, DeltaTable, QueryBuilder, WriterProperties, write_deltalake
from deltalake.exceptions import TableNotFoundError
from deltalake.schema import Schema
from deltalake.writer._conversion import _convert_arro3_schema_to_delta

from dagster_delta._handler.merge import merge_execute
from dagster_delta._handler.utils import (
    create_predicate,
    extract_date_format_from_partition_definition,
    partition_dimensions_to_dnf,
)
from dagster_delta.config import MergeConfig
from dagster_delta.io_manager.base import (
    TableConnection,
    _DeltaTableIOManagerResourceConfig,
)

T = TypeVar("T")
logger = logging.getLogger(__name__)
logger.setLevel(logging.DEBUG)

ArrowTypes = RecordBatchReader | Table
try:
    import pyarrow as pa

    ArrowTypes = RecordBatchReader | Table | pa.Table | pa.RecordBatchReader
except ImportError:
    pass


class DeltalakeBaseArrowTypeHandler(DbTypeHandler[T], Generic[T]):  # noqa: UP046
    """Base TypeHandler implementation for arrow supported libraries used to handle deltalake IO."""

    @abstractmethod
    def from_arrow(
        self,
        obj: ArrowStreamExportable | ArrowArrayExportable,
        target_type: type,
    ) -> T:
        """Abstract method to convert arrow to target type"""
        pass

    @abstractmethod
    def to_arrow(self, obj: T, *, maintain_order: bool = False) -> RecordBatchReader:  # type: ignore
        """Abstract method to convert type to arrow"""
        pass

    @abstractmethod
    def get_output_stats(self, obj: T) -> dict[str, MetadataValue]:
        """Abstract method to return output stats"""
        pass

    @staticmethod
    def _find_keys_in_metadata(
        context: OutputContext,
        keys: list[str] = ["merge_predicate", "merge_operations_config"],
    ) -> dict[str, Any]:
        """Finds the keys in the metadata in the following order:

        It will find the merge_predicate or merge_operations_config in this order:
        1. Runtime metadata
        2. Definition metadata
        3. IO Manager config

        E.g., `merge_predicate` and `merge_operations_config`

        Args:
            context (OutputContext): The output context
            keys (list[str], optional): The keys to find in the metadata. Defaults to ["merge_predicate", "merge_operations_config"].

        Returns:
            dict[str, Any]: The metadata with the keys found
        """
        metadata_definition = context.definition_metadata or {}
        metadata_output = context.output_metadata or {}

        # Find each of the key in the definition or output metadata
        result = {}

        for key in keys:
            if key in metadata_output:
                result[key] = metadata_output[key]
            else:
                result[key] = metadata_definition.get(key)

            # If it's a TextMetadataValue, cast it to string
            if isinstance(result[key], MetadataValue):
                result[key] = result[key].value

        return result

    def handle_output(
        self,
        context: OutputContext,
        table_slice: TableSlice,
        obj: T,
        connection: TableConnection,
    ):
        """Stores pyarrow types in Delta table."""
        keys_from_metadata = self._find_keys_in_metadata(
            context,
            [
                "merge_predicate",
                "merge_operations_config",
                "mode",
                "schema_mode",
                "writer_properties",
                "commit_properties",
                "table_configuration",
                "maintain_order",
            ],
        )

        mode_from_metadata = keys_from_metadata.get("mode", None)
        schema_mode_from_metadata = keys_from_metadata.get("schema_mode", None)
        merge_predicate_from_metadata = keys_from_metadata.get("merge_predicate", None)
        merge_operations_config_from_metadata = keys_from_metadata.get(
            "merge_operations_config",
            None,
        )
        writer_properties_from_metadata = keys_from_metadata.get("writer_properties", None)
        commit_properties_from_metadata = keys_from_metadata.get("commit_properties", None)
        maintain_order = bool(keys_from_metadata.get("maintain_order"))

        additional_table_config = keys_from_metadata.get("table_configuration") or {}
        if connection.table_config is not None:
            table_config = connection.table_config | additional_table_config
        else:
            table_config = additional_table_config
        resource_config = context.resource_config or {}
        object_stats = self.get_output_stats(obj)

        data = self.to_arrow(obj=obj, maintain_order=maintain_order)
        delta_schema = Schema.from_arrow(_convert_arro3_schema_to_delta(data.schema))
        resource_config = cast(_DeltaTableIOManagerResourceConfig, context.resource_config)
        main_save_mode = resource_config.get("mode")
        schema_mode = schema_mode_from_metadata or resource_config.get(
            "schema_mode",
        )
        if schema_mode is not None:
            schema_mode = str(schema_mode)

        writer_properties = writer_properties_from_metadata or resource_config.get(
            "writer_properties",
        )
        writer_properties = (
            WriterProperties(**writer_properties) if writer_properties is not None else None  # type: ignore
        )

        commit_properties = commit_properties_from_metadata or resource_config.get(
            "commit_properties",
        )
        commit_properties = (
            CommitProperties(**commit_properties) if commit_properties is not None else None  # type: ignore
        )
        merge_config = resource_config.get("merge_config")

        date_format = extract_date_format_from_partition_definition(context)

        if mode_from_metadata is not None:
            logger.debug(
                "IO manager mode overridden with the asset metadata mode, %s -> %s",
                main_save_mode,
                mode_from_metadata,
            )
            main_save_mode = mode_from_metadata
        logger.debug("Writing with mode: `%s`", main_save_mode)

        merge_stats = None
        partition_columns = None
        partition_filters = None
        predicate = None

        if table_slice.partition_dimensions is not None:
            partition_filters = partition_dimensions_to_dnf(
                partition_dimensions=table_slice.partition_dimensions,
                table_schema=delta_schema,
                date_format=date_format,
            )
            if partition_filters is not None:
                ## Convert partition_filter to predicate
                predicate = create_predicate(partition_filters)

            partition_columns = [dim.partition_expr for dim in table_slice.partition_dimensions]

        if main_save_mode not in ["merge", "create_or_replace", "replace_table_with_data"]:
            if predicate is not None:
                logger.debug("Using explicit partition predicate: \n%s", predicate)
            # Reuse an existing DeltaTable across write_deltalake so its state updates in
            # place without a second _delta_log replay (trades one extra lookup on initial
            # table creation for halving log replays on every subsequent write).
            try:
                dt = DeltaTable(connection.table_uri, storage_options=connection.storage_options)
            except TableNotFoundError:
                write_deltalake(
                    table_or_uri=connection.table_uri,
                    data=data,  # type: ignore[reportArgumentType]
                    storage_options=connection.storage_options,
                    mode=main_save_mode,  # type: ignore[reportArgumentType]
                    predicate=predicate,
                    partition_by=partition_columns,
                    schema_mode=schema_mode,  # type: ignore[reportArgumentType]
                    configuration=table_config,
                    writer_properties=writer_properties,  # type: ignore[reportArgumentType]
                    commit_properties=commit_properties,
                )
                dt = DeltaTable(connection.table_uri, storage_options=connection.storage_options)
            else:
                write_deltalake(
                    table_or_uri=dt,
                    data=data,  # type: ignore[reportArgumentType]
                    mode=main_save_mode,  # type: ignore[reportArgumentType]
                    predicate=predicate,
                    partition_by=partition_columns,
                    schema_mode=schema_mode,  # type: ignore[reportArgumentType]
                    configuration=table_config,
                    writer_properties=writer_properties,  # type: ignore[reportArgumentType]
                    commit_properties=commit_properties,
                )
        elif main_save_mode == "create_or_replace":
            row_count = _get_row_count(obj)
            if row_count is not None and row_count > 0:
                logger.warning(
                    "WriteMode.create_or_replace is DDL-only and does not write row data "
                    "(%s rows discarded). Use WriteMode.replace_table_with_data to replace "
                    "the table definition and write rows.",
                    row_count,
                )
            dt = DeltaTable.create(
                table_uri=connection.table_uri,
                schema=delta_schema,
                mode="overwrite",
                partition_by=partition_columns,
                configuration=table_config,
                storage_options=connection.storage_options,
                commit_properties=commit_properties,
            )
            object_stats = {}
        elif main_save_mode == "replace_table_with_data":
            dt = DeltaTable.create(
                table_uri=connection.table_uri,
                schema=delta_schema,
                mode="overwrite",
                partition_by=partition_columns,
                configuration=table_config,
                storage_options=connection.storage_options,
                commit_properties=commit_properties,
            )
            write_deltalake(
                table_or_uri=dt,
                data=data,  # type: ignore[reportArgumentType]
                mode="append",
                writer_properties=writer_properties,  # type: ignore[reportArgumentType]
                commit_properties=commit_properties,
            )
        else:
            if merge_config is None:
                raise ValueError(
                    "Merge Configuration should be provided when `mode = WriterMode.merge`",
                )
            try:
                dt = DeltaTable(connection.table_uri, storage_options=connection.storage_options)
            except TableNotFoundError:
                logger.debug("Creating a DeltaTable first before merging.")
                dt = DeltaTable.create(
                    table_uri=connection.table_uri,
                    schema=delta_schema,
                    partition_by=partition_columns,
                    configuration=table_config,
                    storage_options=connection.storage_options,
                    commit_properties=commit_properties,
                )
            merge_stats = merge_execute(
                dt,
                data,  # type: ignore[reportArgumentType]
                MergeConfig.model_validate(merge_config),
                writer_properties=writer_properties,
                commit_properties=commit_properties,
                merge_predicate_from_metadata=merge_predicate_from_metadata,
                merge_operations_config=merge_operations_config_from_metadata,
                partition_filters=partition_filters,
            )

        arrow_schema = delta_schema.to_arrow()
        output_metadata: dict[str, MetadataValue] = {
            # "dagster/table_name": table_slice.table,
            "table_uri": MetadataValue.path(connection.table_uri),
            # "dagster/uri": MetadataValue.path(connection.table_uri),
            "dagster/column_schema": MetadataValue.table_schema(
                TableSchema(
                    columns=[
                        TableColumn(name=name, type=str(dtype))
                        for name, dtype in zip(
                            arrow_schema.names,
                            arrow_schema.types,
                        )
                    ],
                ),
            ),
            "table_version": MetadataValue.int(dt.version()),
            # **stats,
            **object_stats,
        }
        if merge_stats is not None:
            output_metadata["num_output_rows"] = MetadataValue.int(
                merge_stats.get("num_output_rows", 0),
            )
            output_metadata["merge_stats"] = MetadataValue.json(merge_stats)

        if connection.table_uri.startswith("lakefs://"):
            # We grab the lakefs endpoint from the object storage options
            for key, value in connection.storage_options.items():
                if key.lower() in ["endpoint", "aws_endpoint", "aws_endpoint_url", "endpoint_url"]:
                    output_metadata["lakefs_link"] = MetadataValue.url(
                        _convert_uri_to_lakefs_link(connection.table_uri, value),
                    )
                    break

        context.add_output_metadata(output_metadata)

    def load_input(
        self,
        context: InputContext,
        table_slice: TableSlice,
        connection: TableConnection,
    ) -> T:
        """Loads the input as a arro3 Table or RecordBatchReader."""
        definition_metadata = (
            context.definition_metadata if context.definition_metadata is not None else {}
        )
        predicate_expr = definition_metadata.get("predicate")
        version = definition_metadata.get("table_version")

        table = DeltaTable(
            table_uri=connection.table_uri,
            storage_options=connection.storage_options,
            version=version,
        )
        logger.debug("Connection timeout duration %s", connection.storage_options.get("timeout"))

        date_format = extract_date_format_from_partition_definition(context)
        predicate = None
        partition_filters = None
        has_empty_partition = bool(table_slice.partition_dimensions) and any(
            not dim.partitions for dim in table_slice.partition_dimensions or ()
        )
        if has_empty_partition:
            # A partitioned input whose partition mapping resolved to 0 partitions must
            # return 0 rows rather than falling through to an unfiltered full-table scan.
            predicate = "FALSE"
        else:
            if table_slice.partition_dimensions is not None:
                partition_filters = partition_dimensions_to_dnf(
                    partition_dimensions=table_slice.partition_dimensions,
                    table_schema=table.schema(),
                    date_format=date_format,
                )

            if partition_filters is not None or predicate_expr is not None:
                ## Convert partition_filter to predicate
                predicate = create_predicate(partition_filters, predicate_expr)

                logger.debug("Dataset input predicate %s", predicate)

        if table_slice.columns is not None:
            cleaned_columns = [f"`{col}`" for col in table_slice.columns]
            col_select = ",".join(cleaned_columns)
        else:
            col_select = "*"
        query = f"SELECT {col_select} FROM tbl"
        if predicate is not None:
            query = f"{query} WHERE {predicate}"

        logger.info(
            "using query: %s",
            re.sub(
                r"\btbl\b",
                context.asset_key.parts[-1] if context.has_asset_key else "tbl",
                query,
            ),
        )
        data = QueryBuilder().register("tbl", table).execute(query)

        return self.from_arrow(data, context.dagster_type.typing_type)


def _convert_uri_to_lakefs_link(uri: str, lakefs_base_url: str) -> str:
    """Convert an S3 uri to a link to lakefs"""
    uri = uri[len("lakefs://") :]
    parts = uri.split("/", 2)
    if len(parts) < 3:
        return "https://error-invalid-s3-uri-format"
    repository = parts[0]
    ref = parts[1]
    path = parts[2]
    encoded_path = quote(path + "/")
    https_url = f"{lakefs_base_url.rstrip('/')}/repositories/{repository}/objects?ref={ref}&path={encoded_path}"
    return https_url


def _get_row_count(obj: Any) -> int | None:  # noqa: ANN401
    """Return row count for materialized tabular objects without consuming lazy streams."""
    if hasattr(obj, "num_rows"):
        return int(obj.num_rows)
    if hasattr(obj, "shape"):
        return int(obj.shape[0])
    return None
