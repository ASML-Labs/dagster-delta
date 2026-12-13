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
