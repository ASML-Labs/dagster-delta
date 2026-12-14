from datetime import datetime, timedelta, timezone

import pytest
from dagster import TimeWindow
from dagster._core.storage.db_io_manager import TablePartitionDimension
from deltalake.schema import Field, PrimitiveType, Schema

from dagster_delta._handler.utils.dnf import _value_dnf, partition_dimensions_to_dnf
from dagster_delta._handler.utils.predicates import create_predicate


def test_create_predicate_string_list_proper_escaping():
    filters = [("country", "IN", ["foo", "bar", "ba'z", "ba''z"])]

    pred = create_predicate(filters)

    assert pred == "`country` IN ('foo', 'bar', 'ba''z', 'ba''''z')"


def test_create_predicate_string_additional_filters():
    filters = [("country", "IN", ["foo", "bar", "ba'z", "ba''z"])]
    add_pred_str = "flag in ('red','white','blue')"
    pred = create_predicate(filters, add_pred_str)

    assert (
        pred
        == "`country` IN ('foo', 'bar', 'ba''z', 'ba''''z') AND (flag in ('red','white','blue'))"
    )


def test_create_predicate_or_precedence():
    filters = [("country", "=", "US")]
    add_pred_str = "a = 1 OR b = 2"
    pred = create_predicate(filters, add_pred_str)

    assert pred == "`country` = 'US' AND (a = 1 OR b = 2)"


def test_create_predicate_string_no_partition():
    filters = None
    add_pred_str = "flag in ('red','white','blue')"
    pred = create_predicate(filters, add_pred_str)

    assert pred == "flag in ('red','white','blue')"


def test_partition_dimensions_to_dnf_empty_partitions():
    schema = Schema(
        [
            Field("country", PrimitiveType("string")),
            Field("dt", PrimitiveType("date")),
        ],
    )
    dims = [
        TablePartitionDimension(partition_expr="country", partitions=[]),
        TablePartitionDimension(partition_expr="dt", partitions=[]),
    ]
    assert partition_dimensions_to_dnf(dims, schema) is None
    assert _value_dnf(TablePartitionDimension(partition_expr="country", partitions=[])) == []
    assert _value_dnf(TablePartitionDimension(partition_expr="country", partitions=())) == []


def test_create_predicate_numeric_list():
    assert create_predicate([("a", "in", [1])]) == "`a` in (1)"
    assert create_predicate([("a", "in", [1, 2])]) == "`a` in (1, 2)"


def test_partition_dimensions_to_dnf_timestamp_ntz():
    schema = Schema([Field("ts", PrimitiveType("timestamp_ntz"))])
    tz_plus_2 = timezone(timedelta(hours=2))
    dims = [
        TablePartitionDimension(
            partition_expr="ts",
            partitions=TimeWindow(
                datetime(2024, 1, 1, 0, 0, tzinfo=tz_plus_2),
                datetime(2024, 1, 2, 0, 0, tzinfo=tz_plus_2),
            ),
        ),
    ]
    dnf = partition_dimensions_to_dnf(dims, schema)
    assert dnf == [
        ("ts", ">=", datetime(2024, 1, 1, 0, 0)),
        ("ts", "<", datetime(2024, 1, 2, 0, 0)),
    ]


def test_partition_dimensions_to_dnf_timestamp_converts_non_utc_to_utc():
    schema = Schema([Field("ts", PrimitiveType("timestamp"))])
    tz_plus_2 = timezone(timedelta(hours=2))
    dims = [
        TablePartitionDimension(
            partition_expr="ts",
            partitions=TimeWindow(
                datetime(2024, 1, 1, 0, 0, tzinfo=tz_plus_2),
                datetime(2024, 1, 2, 0, 0, tzinfo=tz_plus_2),
            ),
        ),
    ]
    dnf = partition_dimensions_to_dnf(dims, schema)
    assert dnf == [
        ("ts", ">=", datetime(2023, 12, 31, 22, 0)),
        ("ts", "<", datetime(2024, 1, 1, 22, 0)),
    ]


@pytest.mark.parametrize("int_type", ["byte", "short", "integer", "long"])
def test_partition_dimensions_to_dnf_integer_types(int_type: str):
    schema = Schema(
        [
            Field("dt_int", PrimitiveType(int_type)),
            Field("part_id", PrimitiveType(int_type)),
        ],
    )
    tw_dims = [
        TablePartitionDimension(
            partition_expr="dt_int",
            partitions=TimeWindow(datetime(2024, 1, 1), datetime(2024, 1, 2)),
        ),
    ]
    tw_dnf = partition_dimensions_to_dnf(tw_dims, schema, date_format={"dt_int": "%Y%m%d"})
    assert tw_dnf == [
        ("dt_int", ">=", 20240101),
        ("dt_int", "<", 20240102),
    ]
    assert create_predicate(tw_dnf) == "`dt_int` >= 20240101 AND `dt_int` < 20240102"

    single_static = [TablePartitionDimension(partition_expr="part_id", partitions=["1"])]
    single_dnf = partition_dimensions_to_dnf(single_static, schema)
    assert single_dnf == [("part_id", "=", 1)]
    assert create_predicate(single_dnf) == "`part_id` = 1"

    multi_static = [TablePartitionDimension(partition_expr="part_id", partitions=["1", "2"])]
    multi_dnf = partition_dimensions_to_dnf(multi_static, schema)
    assert multi_dnf is not None
    assert len(multi_dnf) == 1
    col, op, vals = multi_dnf[0]
    assert (col, op) == ("part_id", "in")
    assert sorted(vals) == [1, 2]
    assert create_predicate([("part_id", "in", sorted(vals))]) == "`part_id` in (1, 2)"
