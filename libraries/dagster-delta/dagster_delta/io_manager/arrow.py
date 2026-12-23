from collections.abc import Sequence
from typing import Any

import dagster as dg
from arro3.core import RecordBatchReader, Table
from arro3.core.types import ArrowArrayExportable, ArrowStreamExportable
from dagster._core.storage.db_io_manager import DbTypeHandler

from dagster_delta._handler.base import ArrowTypes, DeltalakeBaseArrowTypeHandler
from dagster_delta.io_manager.base import (
    BaseDeltaLakeIOManager as BaseDeltaLakeIOManager,
)


class DeltaLakePyarrowIOManager(BaseDeltaLakeIOManager):
    """IO manager that reads and writes Delta tables as Arrow data.

    Assets can return `pyarrow.Table`, `pyarrow.RecordBatchReader`, `arro3.core.Table` or
    `arro3.core.RecordBatchReader` (or any object implementing the Arrow PyCapsule stream
    interface). Inputs are loaded as the annotated type; inputs without an annotation are loaded
    as `pyarrow.Table`, or as `arro3.core.Table` when PyArrow isn't installed.

    Examples:
        ```python
        import dagster as dg
        import pyarrow as pa
        from dagster_delta import DeltaLakePyarrowIOManager, LocalConfig


        @dg.asset(key_prefix=["my_schema"])  # stored at <root_uri>/my_schema/my_table
        def my_table() -> pa.Table: ...


        defs = dg.Definitions(
            assets=[my_table],
            resources={
                "io_manager": DeltaLakePyarrowIOManager(
                    root_uri="/data/delta",
                    storage_options=LocalConfig(),
                ),
            },
        )
        ```
    """

    @staticmethod
    def type_handlers() -> Sequence[DbTypeHandler]:
        """Returns the type handlers used by this IO manager."""
        return [_DeltaLakePyArrowTypeHandler()]

    @staticmethod
    def default_load_type() -> type | None:
        """Returns the type used to load inputs that have no type annotation."""
        try:
            import pyarrow as pa

            return pa.Table
        except ImportError:
            return Table


class _DeltaLakePyArrowTypeHandler(DeltalakeBaseArrowTypeHandler[ArrowTypes]):  # noqa: D101
    def from_arrow(
        self,
        obj: ArrowStreamExportable | ArrowArrayExportable,
        target_type: type[ArrowTypes],  # type: ignore
    ) -> ArrowTypes:  # noqa: D102 # type: ignore
        data = RecordBatchReader.from_arrow(obj)

        if target_type == Table:
            return data.read_all()

        if target_type == RecordBatchReader:
            return data

        try:
            import pyarrow as pa

            if target_type in (pa.Table, Any):
                return pa.table(data)
            elif target_type == pa.RecordBatchReader:
                return pa.RecordBatchReader.from_stream(data)
        except ImportError:
            if target_type is Any:
                return data.read_all()
        return data

    def to_arrow(  # noqa: D102
        self,
        obj: ArrowStreamExportable | ArrowArrayExportable,
        *,
        maintain_order: bool = False,  # noqa: ARG002
    ) -> ArrowStreamExportable:
        return RecordBatchReader.from_arrow(obj)

    def get_output_stats(self, obj: ArrowTypes) -> dict[str, dg.MetadataValue]:  # noqa: ARG002 # type: ignore
        """Returns output stats to be attached to the context.

        Args:
            obj (ArrowTypes): Union[pa.Table, pa.RecordBatchReader, ds.Dataset]

        Returns:
            Mapping[str, MetadataValue]: metadata stats
        """
        return {}

    @property
    def supported_types(self) -> Sequence[type[object]]:
        """Returns the supported dtypes for this typeHandler"""
        supported_types = [Table, RecordBatchReader]
        try:
            import pyarrow as pa

            supported_types.extend([pa.Table, pa.RecordBatchReader])
        except ImportError:
            pass

        return supported_types
