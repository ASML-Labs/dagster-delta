from __future__ import annotations

import polars as pl
import pytest
from dagster import (
    AssetIn,
    AssetKey,
    AssetSpec,
    DailyPartitionsDefinition,
    InputContext,
    PartitionKeyRange,
    StaticPartitionsDefinition,
    TimeWindowPartitionMapping,
    asset,
    build_input_context,
    build_output_context,
    materialize,
)
from dagster._core.types.dagster_type import resolve_dagster_type
from polars.testing import assert_frame_equal

from dagster_unity_catalog_polars import (
    DatabricksUnityCatalogInputManager,
    DebugDatabricksUnityCatalogInputManager,
)

from .conftest import ENDPOINT, SERVER_HOSTNAME, TOKEN

UPSTREAM_METADATA = {"catalog": "cat", "schema": "sch", "table": "tbl"}
PARTITIONS_DEF = StaticPartitionsDefinition(["a", "b", "c", "o'neil"])


@pytest.fixture
def manager(token_generator) -> DatabricksUnityCatalogInputManager:
    return DatabricksUnityCatalogInputManager(token_generator, SERVER_HOSTNAME, ENDPOINT)


def _input_context(
    upstream_metadata: dict | None = None,
    metadata: dict | None = None,
    typing_type: type = pl.DataFrame,
    **kwargs,
) -> InputContext:
    upstream = build_output_context(
        definition_metadata=UPSTREAM_METADATA if upstream_metadata is None else upstream_metadata,
    )
    return build_input_context(
        upstream_output=upstream,
        definition_metadata=metadata,
        dagster_type=resolve_dagster_type(typing_type),
        **kwargs,
    )


def test_init_stores_attributes(manager) -> None:
    assert manager.server_hostname == SERVER_HOSTNAME
    assert manager.endpoint == ENDPOINT
    assert manager.token_generator() == TOKEN


def test_load_input_returns_dataframe(manager, mock_read, sample_df) -> None:
    result = manager.load_input(_input_context())

    assert isinstance(result, pl.DataFrame)
    assert_frame_equal(result, sample_df)
    assert mock_read.calls == [
        {
            "query": "SELECT * FROM `cat`.`sch`.`tbl`",
            "token": TOKEN,
            "server_hostname": SERVER_HOSTNAME,
            "endpoint": ENDPOINT,
        },
    ]


def test_load_input_returns_lazyframe(manager, mock_read, sample_df) -> None:
    result = manager.load_input(_input_context(typing_type=pl.LazyFrame))

    assert isinstance(result, pl.LazyFrame)
    assert_frame_equal(result.collect(), sample_df)
    assert len(mock_read.calls) == 1


def test_load_input_uses_columns_and_predicate(manager, mock_read) -> None:
    manager.load_input(_input_context(metadata={"columns": ["a", "b"], "predicate": "a > 1"}))
    assert mock_read.last_query == "SELECT `a`, `b` FROM `cat`.`sch`.`tbl` WHERE a > 1"


def test_input_metadata_overrides_upstream_metadata(manager, mock_read) -> None:
    upstream = {**UPSTREAM_METADATA, "columns": ["a"], "predicate": "a > 1"}
    manager.load_input(
        _input_context(upstream_metadata=upstream, metadata={"columns": ["b"], "table": "other"}),
    )
    # table location is always taken from the upstream output
    assert mock_read.last_query == "SELECT `b` FROM `cat`.`sch`.`tbl` WHERE a > 1"


def test_load_input_single_partition(manager, mock_read) -> None:
    context = _input_context(
        upstream_metadata={**UPSTREAM_METADATA, "partition_expr": "part"},
        asset_key=AssetKey("my_asset"),
        # older dagster versions (e.g. 1.8) only populate asset partitions from a key range
        asset_partition_key_range=PartitionKeyRange("b", "b"),
        asset_partitions_def=PARTITIONS_DEF,
    )
    manager.load_input(context)
    assert mock_read.last_query == "SELECT * FROM `cat`.`sch`.`tbl` WHERE `part` = 'b'"


def test_load_input_single_partition_escapes_quotes(manager, mock_read) -> None:
    context = _input_context(
        upstream_metadata={**UPSTREAM_METADATA, "partition_expr": "part"},
        asset_key=AssetKey("my_asset"),
        asset_partition_key_range=PartitionKeyRange("o'neil", "o'neil"),
        asset_partitions_def=PARTITIONS_DEF,
    )
    manager.load_input(context)
    # Backslash escape: Databricks SQL reads 'o''neil' as 'o' 'neil' -> 'oneil'.
    assert mock_read.last_query.endswith("WHERE `part` = 'o\\'neil'")


def test_load_input_multiple_partitions_escapes_quotes_and_backslashes(manager, mock_read) -> None:
    context = _input_context(
        upstream_metadata={**UPSTREAM_METADATA, "partition_expr": "part"},
        asset_key=AssetKey("my_asset"),
        asset_partition_key_range=PartitionKeyRange("c", "back\\slash"),
        asset_partitions_def=StaticPartitionsDefinition(["c", "o'neil", "back\\slash"]),
    )
    manager.load_input(context)

    prefix = "SELECT * FROM `cat`.`sch`.`tbl` WHERE `part` IN ("
    query = mock_read.last_query
    assert query.startswith(prefix)
    values = query[len(prefix) : -1].split(", ")
    assert sorted(values) == sorted(["'c'", "'o\\'neil'", "'back\\\\slash'"])


def test_load_input_multiple_partitions(manager, mock_read) -> None:
    context = _input_context(
        upstream_metadata={**UPSTREAM_METADATA, "partition_expr": "part"},
        metadata={"predicate": "a > 1"},
        asset_key=AssetKey("my_asset"),
        asset_partition_key_range=PartitionKeyRange("a", "c"),
        asset_partitions_def=PARTITIONS_DEF,
    )
    manager.load_input(context)

    query = mock_read.last_query
    prefix = "SELECT * FROM `cat`.`sch`.`tbl` WHERE (a > 1) AND (`part` IN ("
    assert query.startswith(prefix)
    assert query.endswith("))")
    # partition key order is not guaranteed
    values = query[len(prefix) : -2].split(", ")
    assert sorted(values) == ["'a'", "'b'", "'c'"]


@pytest.mark.parametrize(
    ("metadata", "where"),
    [(None, "FALSE"), ({"predicate": "a > 1 OR b = 2"}, "(a > 1 OR b = 2) AND (FALSE)")],
)
def test_load_input_empty_partition_mapping(manager, mock_read, metadata, where) -> None:
    partitions_def = DailyPartitionsDefinition(start_date="2024-01-01")
    upstream = AssetSpec(
        "upstream",
        partitions_def=partitions_def,
        metadata={**UPSTREAM_METADATA, "partition_expr": "day"},
    ).with_io_manager_key("uc")
    previous_day = TimeWindowPartitionMapping(
        start_offset=-1,
        end_offset=-1,
        allow_nonexistent_upstream_partitions=True,
    )

    @asset(
        partitions_def=partitions_def,
        ins={"upstream": AssetIn(partition_mapping=previous_day, metadata=metadata)},
    )
    def downstream(upstream: pl.DataFrame) -> None: ...

    # The first partition has no previous day, so no upstream partitions are selected.
    result = materialize(
        [upstream, downstream],
        selection=[downstream],
        partition_key="2024-01-01",
        resources={"uc": manager},
    )
    assert result.success
    assert mock_read.last_query == f"SELECT * FROM `cat`.`sch`.`tbl` WHERE {where}"


@pytest.mark.parametrize("missing", ["catalog", "schema", "table"])
def test_load_input_raises_when_location_missing(manager, mock_read, missing) -> None:
    upstream = {k: v for k, v in UPSTREAM_METADATA.items() if k != missing}
    with pytest.raises(Exception, match=f"{missing} not present in metadata"):
        manager.load_input(_input_context(upstream_metadata=upstream))
    assert mock_read.calls == []


def test_load_input_raises_without_upstream_output(manager, mock_read) -> None:
    with pytest.raises(Exception, match="upstream_output should not be empty"):
        manager.load_input(build_input_context())
    assert mock_read.calls == []


def test_handle_output_not_supported(manager, sample_df) -> None:
    with pytest.raises(NotImplementedError):
        manager.handle_output(build_output_context(), sample_df)


def test_debug_manager_load_input_applies_limit(token_generator, mock_read) -> None:
    manager = DebugDatabricksUnityCatalogInputManager(
        token_generator,
        SERVER_HOSTNAME,
        ENDPOINT,
        limit=42,
    )
    manager.load_input(_input_context(metadata={"columns": ["a"]}))
    assert mock_read.last_query == "SELECT `a` FROM `cat`.`sch`.`tbl` LIMIT 42"
