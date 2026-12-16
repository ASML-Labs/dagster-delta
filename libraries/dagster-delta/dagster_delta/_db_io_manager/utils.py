from __future__ import annotations

import datetime as dt
from collections.abc import Mapping, Sequence
from typing import cast

from dagster import (
    AssetKey,
    MultiPartitionKey,
    MultiPartitionsDefinition,
    PartitionsDefinition,
    TimeWindowPartitionsDefinition,
)

try:
    from dagster._core.definitions.partitions.utils import TimeWindow
except ModuleNotFoundError:
    from dagster._core.definitions.time_window_partitions import TimeWindow

from dagster._core.storage.db_io_manager import TablePartitionDimension


def generate_multi_partitions_dimension(
    asset_partition_keys: Sequence[str],
    asset_partitions_def: MultiPartitionsDefinition | PartitionsDefinition,
    partition_expr: Mapping[str, str] | TimeWindow | None,
    asset_key: AssetKey,
) -> list[TablePartitionDimension]:
    """Generates multi partition dimensions."""
    partition_dimensions: list[TablePartitionDimension] = []
    multi_partition_key_mappings = [
        cast(MultiPartitionKey, partition_key).keys_by_dimension
        for partition_key in asset_partition_keys
    ]
    for part in asset_partitions_def.partitions_defs:  # type: ignore[attr-defined]
        partitions: list[TimeWindow | str] = []
        for multi_partition_key_mapping in multi_partition_key_mappings:
            partition_key = multi_partition_key_mapping[part.name]
            if isinstance(part.partitions_def, TimeWindowPartitionsDefinition):
                partitions.append(
                    part.partitions_def.time_window_for_partition_key(partition_key),
                )
            else:
                partitions.append(partition_key)

        partition_expr_str = partition_expr.get(part.name)  # type: ignore[attr-defined]
        if partition_expr_str is None:
            raise ValueError(
                f"Asset '{asset_key}' has partition {part.name}, but the"
                f" 'partition_expr' metadata does not contain a {part.name} entry,"
                " so we don't know what column to filter it on. Specify which"
                " column of the database contains data for the"
                f" {part.name} partition.",
            )
        partitions_: TimeWindow | Sequence[str]
        if not partitions:
            partitions_ = []
        elif all(isinstance(partition, TimeWindow) for partition in partitions):
            checker = MultiTimePartitionsChecker(
                partitions=cast(list[TimeWindow], partitions),
            )
            if not checker.is_consecutive():
                raise ValueError("Dates are not consecutive.")
            partitions_ = TimeWindow(
                start=checker.start,
                end=checker.end,
            )
        elif all(isinstance(partition, str) for partition in partitions):
            partitions_ = list(set(cast(list[str], partitions)))
        else:
            raise ValueError("Unknown partition type")
        partition_dimensions.append(
            TablePartitionDimension(
                partition_expr=cast(str, partition_expr_str),
                partitions=partitions_,
            ),
        )
    return partition_dimensions


def generate_single_partition_dimension(
    partition_expr: str,
    asset_partition_keys: Sequence[str],
    asset_partitions_time_window: TimeWindow | None,
) -> TablePartitionDimension:
    """Given a single partition, generate a TablePartitionDimension object that can be used to create a TableSlice object.

    Args:
        partition_expr (str): Partition expression for the asset partition
        asset_partition_keys (Sequence[str]): Partition keys for the asset
        asset_partitions_time_window (TimeWindow | None): TimeWindow object for the asset partition

    Returns:
        TablePartitionDimension: TablePartitionDimension object
    """
    partition_dimension: TablePartitionDimension
    if isinstance(asset_partitions_time_window, TimeWindow):
        partition_dimension = TablePartitionDimension(
            partition_expr=partition_expr,
            partitions=(asset_partitions_time_window if asset_partition_keys else []),  # type: ignore
        )
    else:
        partition_dimension = TablePartitionDimension(
            partition_expr=partition_expr,
            partitions=asset_partition_keys,
        )
    return partition_dimension


def _instant_key(value: dt.datetime) -> dt.datetime:
    """Normalize aware datetimes to UTC so PEP 495 DST folds compare by actual instant."""
    return value.astimezone(dt.UTC) if value.tzinfo is not None else value


class MultiTimePartitionsChecker:
    """Validates and computes bounds for a collection of TimeWindow partitions."""

    def __init__(self, partitions: list[TimeWindow]):
        """Helper class that defines checks on a list of TimeWindow objects
        most importantly, partitions should be consecutive.

        Args:
            partitions (list[TimeWindow]): List of TimeWindow objects
        """
        if not partitions:
            raise ValueError("Partitions list cannot be empty")

        self._partitions = partitions

        start_date = min((w.start for w in self._partitions), key=_instant_key)
        end_date = max((w.end for w in self._partitions), key=_instant_key)

        if not isinstance(start_date, dt.datetime):
            raise ValueError("Start date is not a datetime")
        if not isinstance(end_date, dt.datetime):
            raise ValueError("End date is not a datetime")

        self.start = start_date
        self.end = end_date

    def is_consecutive(self) -> bool:
        """Checks whether the provided partition time windows form a contiguous range."""
        unique_by_instant = {
            (_instant_key(w.start), _instant_key(w.end)): w for w in self._partitions
        }
        unique_sorted = [unique_by_instant[key] for key in sorted(unique_by_instant.keys())]
        if any(_instant_key(w.start) >= _instant_key(w.end) for w in unique_sorted):
            return False
        return all(
            _instant_key(prev.end) == _instant_key(curr.start)
            for prev, curr in zip(unique_sorted, unique_sorted[1:])
        )
