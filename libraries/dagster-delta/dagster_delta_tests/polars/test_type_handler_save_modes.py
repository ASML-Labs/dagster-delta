import logging
import os

import polars as pl
import pytest
from dagster import (
    Out,
    StaticPartitionsDefinition,
    asset,
    graph,
    materialize,
    op,
)
from deltalake import DeltaTable, write_deltalake

from dagster_delta import DeltaLakePolarsIOManager, LocalConfig, WriteMode
from dagster_delta_tests._compat import TO_PYARROW_KWARGS


@pytest.fixture
def io_manager(tmp_path) -> DeltaLakePolarsIOManager:
    return DeltaLakePolarsIOManager(
        root_uri=str(tmp_path),
        storage_options=LocalConfig(),
        mode=WriteMode.overwrite,
    )


@pytest.fixture
def io_manager_append(tmp_path) -> DeltaLakePolarsIOManager:
    return DeltaLakePolarsIOManager(
        root_uri=str(tmp_path),
        storage_options=LocalConfig(),
        mode=WriteMode.append,
    )


@pytest.fixture
def io_manager_ignore(tmp_path) -> DeltaLakePolarsIOManager:
    return DeltaLakePolarsIOManager(
        root_uri=str(tmp_path),
        storage_options=LocalConfig(),
        mode=WriteMode.ignore,
    )


@op(out=Out(metadata={"schema": "a_df"}))
def a_df() -> pl.DataFrame:
    return pl.DataFrame({"a": [1, 2, 3], "b": [4, 5, 6]})


@op(out=Out(metadata={"schema": "add_one"}))
def add_one(df: pl.DataFrame):  # noqa: ANN201
    return df + 1


@graph
def add_one_to_dataframe():
    add_one(a_df())


@graph
def just_a_df():
    a_df()


def test_deltalake_io_manager_with_ops_appended(tmp_path, io_manager_append):
    resource_defs = {"io_manager": io_manager_append}

    job = just_a_df.to_job(resource_defs=resource_defs)

    # run the job twice to ensure tables get appended
    expected_result1 = [1, 2, 3]

    for _ in range(2):
        res = job.execute_in_process()

        assert res.success

        dt = DeltaTable(os.path.join(tmp_path, "a_df/result"))
        out_df = dt.to_pyarrow_table(**TO_PYARROW_KWARGS)
        assert sorted(out_df["a"].to_pylist()) == sorted(expected_result1)

        expected_result1.extend(expected_result1)


def test_deltalake_io_manager_with_ops_ignored(tmp_path, io_manager_ignore):
    resource_defs = {"io_manager": io_manager_ignore}

    job = just_a_df.to_job(resource_defs=resource_defs)

    # run the job 5 times to ensure tables gets ignored on each write
    for _ in range(5):
        res = job.execute_in_process()

        assert res.success

        dt = DeltaTable(os.path.join(tmp_path, "a_df/result"))
        out_df = dt.to_pyarrow_table(**TO_PYARROW_KWARGS)
        assert sorted(out_df["a"].to_pylist()) == [1, 2, 3]

    dt = DeltaTable(os.path.join(tmp_path, "a_df/result"))
    assert dt.version() == 0


@op(out=Out(metadata={"schema": "a_df", "mode": "append"}))
def a_df_custom() -> pl.DataFrame:
    return pl.DataFrame({"a": [1, 2, 3], "b": [4, 5, 6]})


@graph
def add_one_to_dataframe_custom():
    add_one(a_df_custom())


def test_deltalake_io_manager_with_ops_mode_overridden(tmp_path, io_manager):
    resource_defs = {"io_manager": io_manager}

    job = add_one_to_dataframe_custom.to_job(resource_defs=resource_defs)

    # run the job twice to ensure that tables get properly deleted

    a_df_result = pl.DataFrame({"a": [1, 2, 3], "b": [4, 5, 6]})
    add_one_result = pl.DataFrame({"a": [2, 3, 4], "b": [5, 6, 7]})
    from polars.testing import assert_frame_equal

    for _ in range(2):
        res = job.execute_in_process()

        assert res.success

        dt = DeltaTable(os.path.join(tmp_path, "a_df/result"))
        out_df = pl.DataFrame(dt.to_pyarrow_table(**TO_PYARROW_KWARGS))
        assert_frame_equal(out_df, a_df_result, check_row_order=False)

        dt = DeltaTable(os.path.join(tmp_path, "add_one/result"))
        out_df = pl.DataFrame(dt.to_pyarrow_table(**TO_PYARROW_KWARGS))
        assert_frame_equal(out_df, add_one_result, check_row_order=False)

        a_df_result = pl.concat([a_df_result, a_df_result])
        add_one_result = pl.concat([add_one_result, add_one_result])


def test_create_or_replace_is_ddl_only_and_warns_on_non_empty_data(tmp_path, caplog):
    table_path = os.path.join(tmp_path, "public/migrated_table")
    write_deltalake(
        table_path,
        pl.DataFrame({"a": [1, 2], "p1": ["x", "y"]}).to_arrow(),
        partition_by=["p1"],
    )

    @asset(
        metadata={
            "table_configuration": {"delta.enableChangeDataFeed": "true"},
            "commit_properties": {"custom_metadata": {"userName": "migrator"}},
        },
    )
    def migrated_table() -> pl.DataFrame:
        return pl.DataFrame({"a": [10, 20], "c": ["m", "n"]})

    io_manager = DeltaLakePolarsIOManager(
        root_uri=str(tmp_path),
        storage_options=LocalConfig(),
        mode=WriteMode.create_or_replace,
    )

    with caplog.at_level(logging.WARNING, logger="dagster_delta._handler.base"):
        res = materialize([migrated_table], resources={"io_manager": io_manager})

    assert res.success
    dt = DeltaTable(table_path)
    assert dt.count() == 0
    assert [f.name for f in dt.schema().fields] == ["a", "c"]
    assert dt.metadata().partition_columns == []
    assert dt.metadata().configuration["delta.enableChangeDataFeed"] == "true"
    assert next(iter(dt.history(1)))["userName"] == "migrator"

    mat_events = res.asset_materializations_for_node("migrated_table")
    assert len(mat_events) == 1
    assert "num_rows_in_source" not in mat_events[0].metadata
    assert any(
        "replace_table_with_data" in record.message and "2 rows discarded" in record.message
        for record in caplog.records
    )


@pytest.mark.parametrize("use_lazy", [False, True])
def test_replace_table_with_data_replaces_schema_partitions_and_writes_rows(
    tmp_path,
    use_lazy: bool,
):
    table_path = os.path.join(tmp_path, "public/replaced_table")
    write_deltalake(
        table_path,
        pl.DataFrame({"a": [1, 2], "p1": ["x", "y"]}).to_arrow(),
        partition_by=["p1"],
    )

    if use_lazy:

        @asset(
            partitions_def=StaticPartitionsDefinition(["m"]),
            metadata={
                "partition_expr": "p2",
                "table_configuration": {"delta.enableChangeDataFeed": "true"},
                "commit_properties": {"custom_metadata": {"userName": "replacer"}},
                "writer_properties": {"compression": "ZSTD"},
            },
        )
        def replaced_table() -> pl.LazyFrame:
            return pl.LazyFrame({"a": [10, 20], "p2": ["m", "m"]})
    else:

        @asset(
            partitions_def=StaticPartitionsDefinition(["m"]),
            metadata={
                "partition_expr": "p2",
                "table_configuration": {"delta.enableChangeDataFeed": "true"},
                "commit_properties": {"custom_metadata": {"userName": "replacer"}},
                "writer_properties": {"compression": "ZSTD"},
            },
        )
        def replaced_table() -> pl.DataFrame:
            return pl.DataFrame({"a": [10, 20], "p2": ["m", "m"]})

    io_manager = DeltaLakePolarsIOManager(
        root_uri=str(tmp_path),
        storage_options=LocalConfig(),
        mode=WriteMode.replace_table_with_data,
    )

    res = materialize([replaced_table], partition_key="m", resources={"io_manager": io_manager})
    assert res.success

    dt = DeltaTable(table_path)
    assert dt.metadata().partition_columns == ["p2"]
    assert dt.metadata().configuration["delta.enableChangeDataFeed"] == "true"
    assert next(iter(dt.history(1)))["userName"] == "replacer"
    file_path = dt.get_add_actions()["path"].to_pylist()[0]
    assert os.path.splitext(os.path.splitext(file_path)[0])[1] == ".zstd"

    out_df = dt.to_pyarrow_table(**TO_PYARROW_KWARGS)
    assert sorted(out_df["a"].to_pylist()) == [10, 20]
    assert out_df["p2"].to_pylist() == ["m", "m"]


def test_replace_table_with_data_handles_empty_dataframe(tmp_path):
    table_path = os.path.join(tmp_path, "public/empty_replaced_table")
    write_deltalake(table_path, pl.DataFrame({"a": [1, 2]}).to_arrow())

    @asset
    def empty_replaced_table() -> pl.DataFrame:
        return pl.DataFrame({"x": pl.Series([], dtype=pl.Int64)})

    io_manager = DeltaLakePolarsIOManager(
        root_uri=str(tmp_path),
        storage_options=LocalConfig(),
        mode=WriteMode.replace_table_with_data,
    )

    res = materialize([empty_replaced_table], resources={"io_manager": io_manager})
    assert res.success

    dt = DeltaTable(table_path)
    assert dt.count() == 0
    assert [f.name for f in dt.schema().fields] == ["x"]
