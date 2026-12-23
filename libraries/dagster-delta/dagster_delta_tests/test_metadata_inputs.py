import os

import polars as pl
import pyarrow as pa
import pytest
from dagster import (
    AssetIn,
    DailyPartitionsDefinition,
    Out,
    OutputContext,
    StaticPartitionsDefinition,
    asset,
    build_input_context,
    build_output_context,
    graph,
    materialize,
    op,
)
from dagster._core.storage.db_io_manager import TableSlice
from deltalake import DeltaTable, write_deltalake

import dagster_delta._handler.base as handler_base
from dagster_delta import DeltaLakePyarrowIOManager, LocalConfig
from dagster_delta._handler.utils.date_format import (
    extract_date_format_from_partition_definition,
)
from dagster_delta.io_manager.base import TableConnection
from dagster_delta.io_manager.polars import _convert_uri_to_lakefs_link, _DeltaLakePolarsTypeHandler
from dagster_delta_tests._compat import TO_PYARROW_KWARGS


@pytest.fixture
def io_manager(tmp_path) -> DeltaLakePyarrowIOManager:
    return DeltaLakePyarrowIOManager(
        root_uri=str(tmp_path),
        storage_options=LocalConfig(),
    )


@op(
    out=Out(
        metadata={
            "schema": "a_df",
            "mode": "append",
            "commit_properties": {"custom_metadata": {"userName": "John Doe"}},
        },
    ),
)
def a_df() -> pa.Table:
    return pa.Table.from_pydict({"a": [1, 2, 3], "b": [4, 5, 6]})


@graph
def to_one_df():
    a_df()


def test_deltalake_io_manager_with_ops_rust_writer(tmp_path, io_manager):
    resource_defs = {"io_manager": io_manager}

    job = to_one_df.to_job(resource_defs=resource_defs)

    result = [1, 2, 3]
    for _ in range(1, 4):
        res = job.execute_in_process()

        assert res.success

        dt = DeltaTable(os.path.join(tmp_path, "a_df/result"))
        last_action = next(iter(dt.history(1)))
        assert last_action["userName"] == "John Doe"
        out_df = dt.to_pyarrow_table(**TO_PYARROW_KWARGS)
        assert out_df["a"].to_pylist() == result

        result.extend([1, 2, 3])


@op(
    out=Out(
        metadata={
            "schema": "a_df",
            "writer_properties": {"compression": "ZSTD"},
        },
    ),
)
def a_df_with_writer_props() -> pa.Table:
    return pa.Table.from_pydict({"a": [1, 2, 3], "b": [4, 5, 6]})


@graph
def to_one_df_writer_props():
    a_df_with_writer_props()


def test_deltalake_io_manager_with_writer_properties_in_metadata(tmp_path, io_manager):
    resource_defs = {"io_manager": io_manager}

    job = to_one_df_writer_props.to_job(resource_defs=resource_defs)
    res = job.execute_in_process()

    assert res.success

    dt = DeltaTable(os.path.join(tmp_path, "a_df/result"))

    file = dt.get_add_actions()["path"].to_pylist()[0]
    assert os.path.splitext(os.path.splitext(file)[0])[1] == ".zstd"

    out_df = dt.to_pyarrow_table(**TO_PYARROW_KWARGS)
    assert out_df["a"].to_pylist() == [1, 2, 3]


@pytest.fixture
def io_manager_with_writer_metadata(tmp_path) -> DeltaLakePyarrowIOManager:
    return DeltaLakePyarrowIOManager(
        root_uri=str(tmp_path),
        storage_options=LocalConfig(),
        commit_properties={"custom_metadata": {"userName": "John Doe"}},
        writer_properties={"compression": "ZSTD"},
    )


@op(out=Out(metadata={"schema": "a_df"}))
def a_df2() -> pa.Table:
    return pa.Table.from_pydict({"a": [1, 2, 3], "b": [4, 5, 6]})


@graph
def to_one_df2():
    a_df2()


def test_deltalake_io_manager_with_additional_configs(tmp_path, io_manager_with_writer_metadata):
    resource_defs = {"io_manager": io_manager_with_writer_metadata}

    job = to_one_df2.to_job(resource_defs=resource_defs)
    res = job.execute_in_process()

    assert res.success

    dt = DeltaTable(os.path.join(tmp_path, "a_df/result"))

    last_action = next(iter(dt.history(1)))
    assert last_action["userName"] == "John Doe"

    file = dt.get_add_actions()["path"].to_pylist()[0]
    assert os.path.splitext(os.path.splitext(file)[0])[1] == ".zstd"

    out_df = dt.to_pyarrow_table(**TO_PYARROW_KWARGS)
    assert out_df["a"].to_pylist() == [1, 2, 3]


def test_deltalake_pyarrow_io_manager_with_columns_metadata(io_manager):
    @asset
    def upstream_table() -> pa.Table:
        return pa.Table.from_pydict({"a": [1, 2, 3], "b": [4, 5, 6]})

    @asset(ins={"upstream_table": AssetIn(metadata={"columns": ["a"]})})
    def downstream_table(upstream_table: pa.Table) -> pa.Table:
        assert upstream_table.column_names == ["a"]
        assert upstream_table["a"].to_pylist() == [1, 2, 3]
        return upstream_table

    res = materialize(
        [upstream_table, downstream_table],
        resources={"io_manager": io_manager},
    )
    assert res.success


def test_table_configuration_metadata_overrides_io_manager_config(tmp_path):
    io_manager = DeltaLakePyarrowIOManager(
        root_uri=str(tmp_path),
        storage_options=LocalConfig(),
        table_config={
            "delta.enableChangeDataFeed": "false",
            "delta.deletedFileRetentionDuration": "interval 7 days",
        },
    )

    @asset(metadata={"table_configuration": {"delta.enableChangeDataFeed": "true"}})
    def table_with_override() -> pa.Table:
        return pa.Table.from_pydict({"a": [1, 2, 3]})

    res = materialize([table_with_override], resources={"io_manager": io_manager})
    assert res.success

    dt = DeltaTable(os.path.join(tmp_path, "public/table_with_override"))
    cfg = dt.metadata().configuration
    assert cfg["delta.enableChangeDataFeed"] == "true"
    assert cfg["delta.deletedFileRetentionDuration"] == "interval 7 days"


def test_extract_date_format_input_context_missing_partition_expr():
    partitions_def = DailyPartitionsDefinition(start_date="2024-01-01")
    upstream_output = build_output_context(
        asset_key="upstream",
        partition_key="2024-01-01",
        definition_metadata={},
    )
    input_ctx = build_input_context(
        asset_key="upstream",
        partition_key="2024-01-01",
        upstream_output=upstream_output,
        asset_partitions_def=partitions_def,
    )
    with pytest.raises(ValueError, match="partition_expr"):
        extract_date_format_from_partition_definition(input_ctx)


def test_convert_uri_to_lakefs_link():
    assert (
        _convert_uri_to_lakefs_link("lakefs://my-repo/main/schema/table", "https://lakefs.example/")
        == "https://lakefs.example/repositories/my-repo/objects?ref=main&path=schema/table/"
    )
    assert (
        _convert_uri_to_lakefs_link("lakefs://my-repo/main", "https://lakefs.example")
        == "https://error-invalid-s3-uri-format"
    )


def test_polars_handle_output_does_not_call_consume_logged_metadata(tmp_path, monkeypatch):
    def fail_consume(*_args, **_kwargs):
        raise AssertionError("consume_logged_metadata should not be called by handler")

    monkeypatch.setattr(OutputContext, "consume_logged_metadata", fail_consume)

    add_calls = 0
    real_add = OutputContext.add_output_metadata

    def spy_add(self, metadata) -> None:  # noqa: ANN001
        nonlocal add_calls
        add_calls += 1
        return real_add(self, metadata)

    monkeypatch.setattr(OutputContext, "add_output_metadata", spy_add)

    handler = _DeltaLakePolarsTypeHandler()
    ctx = build_output_context(
        asset_key="polars_asset",
        resource_config={"mode": "overwrite"},
    )
    conn = TableConnection(
        table_uri=os.path.join(tmp_path, "public/polars_asset"),
        storage_options={},
        table_config=None,
    )
    handler.handle_output(
        ctx,
        TableSlice(table="polars_asset", schema="public", database="deltalake"),
        pl.DataFrame({"a": [1, 2, 3]}),
        conn,
    )
    assert add_calls == 1


def test_lakefs_link_emitted_in_base_handle_output(monkeypatch):
    class FakeDeltaTable:
        def __init__(self, *_args, **_kwargs):
            pass

        def version(self) -> int:
            return 0

    monkeypatch.setattr(handler_base, "write_deltalake", lambda **_kwargs: None)
    monkeypatch.setattr(handler_base, "DeltaTable", FakeDeltaTable)

    handler = _DeltaLakePolarsTypeHandler()
    ctx = build_output_context(
        asset_key="my_table",
        resource_config={"mode": "overwrite"},
    )
    conn = TableConnection(
        table_uri="lakefs://repo/main/public/my_table",
        storage_options={"aws_endpoint": "https://lakefs.example.com"},
        table_config=None,
    )
    handler.handle_output(
        ctx,
        TableSlice(table="my_table", schema="public", database="deltalake"),
        pl.DataFrame({"a": [1, 2]}),
        conn,
    )
    logged = ctx.consume_logged_metadata()
    assert logged["lakefs_link"].value == (
        "https://lakefs.example.com/repositories/repo/objects?ref=main&path=public/my_table/"
    )


def test_pyarrow_io_manager_predicate_unpartitioned_and_partitioned(io_manager):
    @asset
    def upstream_unpartitioned() -> pa.Table:
        return pa.Table.from_pydict({"id": [1, 2, 3], "flag": ["red", "white", "blue"]})

    @asset(
        ins={"upstream_unpartitioned": AssetIn(metadata={"predicate": "flag in ('red', 'blue')"})}
    )
    def downstream_unpartitioned(upstream_unpartitioned: pa.Table) -> pa.Table:
        return upstream_unpartitioned

    res = materialize(
        [upstream_unpartitioned, downstream_unpartitioned],
        resources={"io_manager": io_manager},
    )
    assert res.success
    assert sorted(res.asset_value("downstream_unpartitioned")["id"].to_pylist()) == [1, 3]

    @asset(
        partitions_def=StaticPartitionsDefinition(["p1", "p2"]),
        metadata={"partition_expr": "part"},
    )
    def upstream_partitioned(context) -> pa.Table:
        return pa.Table.from_pydict(
            {
                "part": [context.partition_key, context.partition_key],
                "flag": ["red", "blue"],
            },
        )

    @asset(
        partitions_def=StaticPartitionsDefinition(["p1", "p2"]),
        metadata={"partition_expr": "part"},
        ins={"upstream_partitioned": AssetIn(metadata={"predicate": "flag = 'red'"})},
    )
    def downstream_partitioned(upstream_partitioned: pa.Table) -> pa.Table:
        return upstream_partitioned

    assert materialize(
        [upstream_partitioned],
        partition_key="p1",
        resources={"io_manager": io_manager},
    ).success
    res_p2 = materialize(
        [upstream_partitioned, downstream_partitioned],
        partition_key="p2",
        resources={"io_manager": io_manager},
    )
    assert res_p2.success
    loaded = res_p2.asset_value("downstream_partitioned")
    assert loaded.to_pydict() == {"part": ["p2"], "flag": ["red"]}


def test_pyarrow_io_manager_table_version_input(io_manager):
    @asset(config_schema={"val": int})
    def versioned_upstream(context) -> pa.Table:
        val = context.op_execution_context.op_config["val"]
        return pa.Table.from_pydict({"v": [val]})

    @asset(ins={"versioned_upstream": AssetIn(metadata={"table_version": 0})})
    def downstream_v0(versioned_upstream: pa.Table) -> pa.Table:
        return versioned_upstream

    assert materialize(
        [versioned_upstream],
        resources={"io_manager": io_manager},
        run_config={"ops": {"versioned_upstream": {"config": {"val": 10}}}},
    ).success
    assert materialize(
        [versioned_upstream],
        resources={"io_manager": io_manager},
        run_config={"ops": {"versioned_upstream": {"config": {"val": 20}}}},
    ).success

    res = materialize(
        [versioned_upstream.to_source_assets()[0], downstream_v0],
        resources={"io_manager": io_manager},
    )
    assert res.success
    assert res.asset_value("downstream_v0")["v"].to_pylist() == [10]


def test_write_deltalake_reuses_existing_deltatable(tmp_path, monkeypatch):
    table_path = os.path.join(tmp_path, "public/reused_table")
    write_deltalake(table_path, pa.Table.from_pydict({"a": [1, 2]}))

    opened_tables: list[DeltaTable] = []
    dt_storage_options: list[object] = []
    write_calls: list[dict[str, object]] = []
    real_delta_table = DeltaTable
    real_write_deltalake = write_deltalake

    def spy_delta_table(table_uri: str, *args, **kwargs) -> DeltaTable:
        dt_storage_options.append(kwargs.get("storage_options"))
        dt = real_delta_table(table_uri, *args, **kwargs)
        opened_tables.append(dt)
        return dt

    def spy_write_deltalake(*args, **kwargs) -> None:
        write_calls.append(kwargs)
        real_write_deltalake(*args, **kwargs)

    monkeypatch.setattr(handler_base, "DeltaTable", spy_delta_table)
    monkeypatch.setattr(handler_base, "write_deltalake", spy_write_deltalake)

    @asset
    def reused_table() -> pa.Table:
        return pa.Table.from_pydict({"a": [3, 4]})

    @asset
    def new_table() -> pa.Table:
        return pa.Table.from_pydict({"a": [10, 20]})

    io_manager = DeltaLakePyarrowIOManager(
        root_uri=str(tmp_path),
        storage_options=LocalConfig(),
    )

    # Existing table: opens DeltaTable once, passes that instance without storage_options
    res = materialize([reused_table], resources={"io_manager": io_manager})
    assert res.success
    assert len(opened_tables) == 1
    assert dt_storage_options == [{}]
    assert len(write_calls) == 1
    assert write_calls[0]["table_or_uri"] is opened_tables[0]
    assert "storage_options" not in write_calls[0]

    mat_events = res.asset_materializations_for_node("reused_table")
    assert len(mat_events) == 1
    assert mat_events[0].metadata["table_version"].value == 1
    assert sorted(
        DeltaTable(table_path).to_pyarrow_table(**TO_PYARROW_KWARGS)["a"].to_pylist()
    ) == [
        3,
        4,
    ]

    # First write (TableNotFoundError fallback): writes to URI with storage_options, then loads v0
    opened_tables.clear()
    write_calls.clear()
    res_new = materialize([new_table], resources={"io_manager": io_manager})
    assert res_new.success
    assert len(write_calls) == 1
    assert isinstance(write_calls[0]["table_or_uri"], str)
    assert "storage_options" in write_calls[0]
    assert len(opened_tables) == 1
    new_mat_events = res_new.asset_materializations_for_node("new_table")
    assert new_mat_events[0].metadata["table_version"].value == 0
