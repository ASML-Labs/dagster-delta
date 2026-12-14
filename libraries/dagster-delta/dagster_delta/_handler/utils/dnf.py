from collections.abc import Iterable, Sequence
from datetime import UTC
from typing import cast

try:
    from dagster._core.definitions.partitions.utils import (
        TimeWindow,
    )
except ImportError:
    from dagster._core.definitions.time_window_partitions import (
        TimeWindow,
    )

from dagster._core.storage.db_io_manager import TablePartitionDimension
from deltalake.schema import Field as DeltaField
from deltalake.schema import PrimitiveType, Schema
from deltalake.table import FilterLiteralType

_DATETIME_TYPES = frozenset({"timestamp", "timestamp_ntz", "date"})
_INTEGER_TYPES = frozenset({"byte", "short", "integer", "long"})


def partition_dimensions_to_dnf(
    partition_dimensions: Iterable[TablePartitionDimension],
    table_schema: Schema,
    date_format: dict[str, str] | None = None,
) -> list[FilterLiteralType] | None:
    """Converts partition dimensions to dnf filters"""
    parts = []
    for partition_dimension in partition_dimensions:
        if not partition_dimension.partitions:
            continue
        field = _field_from_schema(partition_dimension.partition_expr, table_schema)
        if field is None:
            raise ValueError(
                f"Field {partition_dimension.partition_expr} is not part of table schema.",
                "Currently only column names are supported as partition expressions",
            )
        if isinstance(field.type, PrimitiveType):
            if field.type.type in _DATETIME_TYPES:
                filter_ = _time_window_partition_dnf(
                    partition_dimension,
                    field.type.type,
                )
                if isinstance(filter_, list):
                    parts.extend(filter_)
                else:
                    parts.append(filter_)
            elif field.type.type == "string" or field.type.type in _INTEGER_TYPES:
                field_date_format = date_format.get(field.name) if date_format is not None else None
                filter_ = _value_dnf(
                    partition_dimension,
                    field_date_format,
                    field.type.type,
                )
                if isinstance(filter_, list):
                    parts.extend(filter_)
                else:
                    parts.append(filter_)
            else:
                raise ValueError(f"Unsupported partition type {field.type.type}")
        else:
            raise ValueError(f"Unsupported partition type {field.type}")

    return parts if len(parts) > 0 else None


def _value_dnf(
    table_partition: TablePartitionDimension,
    date_format: str | None = None,
    field_type: str | None = None,
) -> list[FilterLiteralType] | FilterLiteralType:
    # ", ".join(f"'{partition}'" for partition in table_partition.partitions)  # noqa: ERA001
    if (
        isinstance(table_partition.partitions, list)
        and len(table_partition.partitions) > 0
        and all(isinstance(p, TimeWindow) for p in table_partition.partitions)
    ) or isinstance(table_partition.partitions, TimeWindow):
        if date_format is None:
            raise Exception(
                "Date format not set on time based partition definition, even though field is (str, int). Set date fmt on the partition_def, or change column type to date/datetime.",
            )
        if isinstance(table_partition.partitions, list):
            start_dts = [partition.start for partition in table_partition.partitions]  # type: ignore
            end_dts = [partition.end for partition in table_partition.partitions]  # type: ignore
            start_dt = min(start_dts)
            end_dt = max(end_dts)
        else:
            start_dt = table_partition.partitions.start  # type: ignore[attr-defined]
            end_dt = table_partition.partitions.end  # type: ignore[attr-defined]

        start_dt = start_dt.strftime(date_format)
        end_dt = end_dt.strftime(date_format)

        if field_type in _INTEGER_TYPES:
            start_dt = int(start_dt)
            end_dt = int(end_dt)
        return [
            (table_partition.partition_expr, ">=", start_dt),
            (table_partition.partition_expr, "<", end_dt),
        ]

    else:
        partition = cast(Sequence[str], table_partition.partitions)
        unique_partitions = list(set(partition))
        if not unique_partitions:
            return []
        values: list[int] | list[str] = (
            [int(p) for p in unique_partitions]
            if field_type in _INTEGER_TYPES
            else unique_partitions
        )
        if len(values) > 1:
            return (table_partition.partition_expr, "in", values)
        else:
            return (table_partition.partition_expr, "=", values[0])


def _time_window_partition_dnf(
    table_partition: TablePartitionDimension,
    data_type: str,
) -> FilterLiteralType | list[FilterLiteralType]:
    if isinstance(table_partition.partitions, list):
        raise Exception(
            "For date primitive we shouldn't have received a sequence[str] but a TimeWindow",
        )
    else:
        partition = cast(TimeWindow, table_partition.partitions)
        start_dt, end_dt = partition
        if data_type == "timestamp":
            if start_dt.tzinfo is not None:
                start_dt = start_dt.astimezone(UTC)
            if end_dt.tzinfo is not None:
                end_dt = end_dt.astimezone(UTC)
        start_dt, end_dt = start_dt.replace(tzinfo=None), end_dt.replace(tzinfo=None)

    if data_type == "date":
        start_dt, end_dt = (
            start_dt.date(),
            end_dt.date(),
        )

    if start_dt != end_dt:
        return [
            (table_partition.partition_expr, ">=", start_dt),
            (table_partition.partition_expr, "<", end_dt),
        ]
    else:
        return (table_partition.partition_expr, "=", start_dt)


def _field_from_schema(field_name: str, schema: Schema) -> DeltaField | None:
    for field in schema.fields:
        if field.name == field_name:
            return field
    return None
