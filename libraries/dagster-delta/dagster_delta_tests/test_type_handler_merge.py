import os

import pyarrow as pa
import pytest
from dagster import (
    AssetExecutionContext,
    OpExecutionContext,
    Out,
    StaticPartitionsDefinition,
    asset,
    graph,
    materialize,
    op,
)
from deltalake import DeltaTable, write_deltalake

import dagster_delta._handler.base as handler_base
from dagster_delta import (
    DeltaLakePyarrowIOManager,
    LocalConfig,
    MergeConfig,
    MergeOperationsConfig,
    MergeType,
    WriteMode,
)
from dagster_delta._handler.merge import merge_execute
from dagster_delta.config import (
    WhenMatchedDelete,
    WhenMatchedUpdate,
    WhenMatchedUpdateAll,
    WhenNotMatchedBySourceDelete,
    WhenNotMatchedBySourceUpdate,
    WhenNotMatchedInsertAll,
)
from dagster_delta_tests._compat import TO_PYARROW_KWARGS


@op(out=Out(metadata={"schema": "a_df2"}))
def a_df2(context: OpExecutionContext) -> pa.Table:
    context.add_output_metadata(
        {
            "merge_predicate": "s.a = t.a",
            "merge_operations_config": MergeOperationsConfig(
                when_not_matched_insert_all=[WhenNotMatchedInsertAll()],
                when_matched_update_all=[WhenMatchedUpdateAll()],
            ).model_dump(),
        },
    )

    return pa.Table.from_pydict({"a": [1, 2, 3], "b": [4, 5, 6]})


@op(out=Out(metadata={"schema": "add_one2"}))
def add_one2(context: OpExecutionContext, df: pa.RecordBatchReader):  # noqa: ANN201
    context.add_output_metadata(
        {
            "merge_predicate": "s.a = t.a",
            "merge_operations_config": MergeOperationsConfig(
                when_not_matched_insert_all=[WhenNotMatchedInsertAll()],
                when_matched_update_all=[WhenMatchedUpdateAll()],
            ).model_dump(),
        },
    )

    return df.read_all().set_column(0, "a", pa.array([2, 3, 4]))


@graph
def add_one_to_dataframe_2():
    add_one2(a_df2())


@op(out=Out(metadata={"schema": "a_df"}))
def a_df() -> pa.Table:
    return pa.Table.from_pydict({"a": [1, 2, 3], "b": [4, 5, 6]})


@op(out=Out(metadata={"schema": "add_one"}))
def add_one(df: pa.Table):  # noqa: ANN201
    return df.set_column(0, "a", pa.array([2, 3, 4]))


@graph
def add_one_to_dataframe():
    add_one(a_df())


@pytest.mark.parametrize("merge_type", [MergeType.deduplicate_insert, MergeType.upsert])
def test_deltalake_io_manager_with_ops_rust_writer(tmp_path, merge_type: MergeType):
    resource_defs = {
        "io_manager": DeltaLakePyarrowIOManager(
            root_uri=str(tmp_path),
            storage_options=LocalConfig(),
            mode=WriteMode.merge,
            merge_config=MergeConfig(
                merge_type=merge_type,
                predicate="s.a = t.a",
                source_alias="s",
                target_alias="t",
            ),
        ),
    }

    job = add_one_to_dataframe.to_job(resource_defs=resource_defs)

    # run the job twice to ensure that tables get properly deleted
    for _ in range(2):
        res = job.execute_in_process()

        assert res.success

        dt = DeltaTable(os.path.join(tmp_path, "a_df/result"))
        out_df = dt.to_pyarrow_table(**TO_PYARROW_KWARGS)
        assert sorted(out_df["a"].to_pylist()) == [1, 2, 3]

        dt = DeltaTable(os.path.join(tmp_path, "add_one/result"))
        out_df = dt.to_pyarrow_table(**TO_PYARROW_KWARGS)
        assert sorted(out_df["a"].to_pylist()) == [2, 3, 4]


def test_deltalake_io_manager_custom_merge(tmp_path):
    resource_defs = {
        "io_manager": DeltaLakePyarrowIOManager(
            root_uri=str(tmp_path),
            storage_options=LocalConfig(),
            mode=WriteMode.merge,
            merge_config=MergeConfig(
                merge_type=MergeType.custom,
                predicate="s.a = t.a",
                source_alias="s",
                target_alias="t",
                merge_operations_config=MergeOperationsConfig(
                    when_not_matched_insert_all=[WhenNotMatchedInsertAll()],
                    when_matched_update_all=[WhenMatchedUpdateAll()],
                ),
            ),
        ),
    }

    job = add_one_to_dataframe.to_job(resource_defs=resource_defs)

    # run the job twice to ensure that tables get properly deleted
    for _ in range(2):
        res = job.execute_in_process()

        assert res.success

        dt = DeltaTable(os.path.join(tmp_path, "a_df/result"))
        out_df = dt.to_pyarrow_table(**TO_PYARROW_KWARGS)
        assert sorted(out_df["a"].to_pylist()) == [1, 2, 3]

        dt = DeltaTable(os.path.join(tmp_path, "add_one/result"))
        out_df = dt.to_pyarrow_table(**TO_PYARROW_KWARGS)
        assert sorted(out_df["a"].to_pylist()) == [2, 3, 4]


def test_deltalake_io_manager_runtime_metadata_merge_configuration(tmp_path):
    """Whether runtime metadata 'merge_predicate' and 'merge_operations_config' gets picked up."""
    resource_defs = {
        "io_manager": DeltaLakePyarrowIOManager(
            root_uri=str(tmp_path),
            storage_options=LocalConfig(),
            mode=WriteMode.merge,
            merge_config=MergeConfig(
                merge_type=MergeType.custom,
                source_alias="s",
                target_alias="t",
            ),
        ),
    }

    job = add_one_to_dataframe_2.to_job(resource_defs=resource_defs)

    # run the job twice to ensure that tables get properly deleted
    for _ in range(2):
        res = job.execute_in_process()

        assert res.success

        dt = DeltaTable(os.path.join(tmp_path, "a_df2/result"))
        out_df = dt.to_pyarrow_table(**TO_PYARROW_KWARGS)
        assert sorted(out_df["a"].to_pylist()) == [1, 2, 3]

        dt = DeltaTable(os.path.join(tmp_path, "add_one2/result"))
        out_df = dt.to_pyarrow_table(**TO_PYARROW_KWARGS)
        assert sorted(out_df["a"].to_pylist()) == [2, 3, 4]


def test_merge_does_not_reload_deltatable(tmp_path, monkeypatch):
    table_path = os.path.join(tmp_path, "public/merged_asset")
    write_deltalake(table_path, pa.Table.from_pydict({"a": [1, 2], "b": [10, 20]}))

    calls: list[str] = []
    real_delta_table = DeltaTable

    def spy_delta_table(table_uri: str, *args, **kwargs) -> DeltaTable:
        calls.append(table_uri)
        return real_delta_table(table_uri, *args, **kwargs)

    monkeypatch.setattr(handler_base, "DeltaTable", spy_delta_table)

    @asset
    def merged_asset() -> pa.Table:
        return pa.Table.from_pydict({"a": [2, 3], "b": [200, 300]})

    io_manager = DeltaLakePyarrowIOManager(
        root_uri=str(tmp_path),
        storage_options=LocalConfig(),
        mode=WriteMode.merge,
        merge_config=MergeConfig(
            merge_type=MergeType.upsert,
            predicate="s.a = t.a",
            source_alias="s",
            target_alias="t",
        ),
    )

    res = materialize([merged_asset], resources={"io_manager": io_manager})
    assert res.success
    assert len(calls) == 1

    mat_events = res.asset_materializations_for_node("merged_asset")
    assert len(mat_events) == 1
    assert mat_events[0].metadata["table_version"].value == 1


def _make_partitioned_merge_asset():  # noqa: ANN202
    @asset(
        partitions_def=StaticPartitionsDefinition(["p1", "p2"]),
        metadata={"partition_expr": "part"},
        config_schema={"ids": [int], "vals": [int]},
    )
    def partitioned_merge_table(context: AssetExecutionContext) -> pa.Table:
        cfg = context.op_execution_context.op_config
        part = context.partition_key
        return pa.Table.from_pydict(
            {
                "id": cfg["ids"],
                "part": [part] * len(cfg["ids"]),
                "val": cfg["vals"],
            },
        )

    return partitioned_merge_table


def _read_rows(table_path: str) -> list[tuple[int, str, int]]:
    dt = DeltaTable(table_path)
    data = dt.to_pyarrow_table(**TO_PYARROW_KWARGS).to_pydict()
    return sorted(zip(data["id"], data["part"], data["val"]))


def test_partitioned_merge_replace_delete_unmatched_preserves_other_partitions(tmp_path):
    partitioned_asset = _make_partitioned_merge_asset()
    seed_io_manager = DeltaLakePyarrowIOManager(
        root_uri=str(tmp_path),
        storage_options=LocalConfig(),
        mode=WriteMode.overwrite,
    )
    merge_io_manager = DeltaLakePyarrowIOManager(
        root_uri=str(tmp_path),
        storage_options=LocalConfig(),
        mode=WriteMode.merge,
        merge_config=MergeConfig(
            merge_type=MergeType.replace_delete_unmatched,
            predicate="s.id = t.id",
            source_alias="s",
            target_alias="t",
        ),
    )

    assert materialize(
        [partitioned_asset],
        partition_key="p1",
        resources={"io_manager": seed_io_manager},
        run_config={
            "ops": {"partitioned_merge_table": {"config": {"ids": [1, 2], "vals": [10, 20]}}}
        },
    ).success
    assert materialize(
        [partitioned_asset],
        partition_key="p2",
        resources={"io_manager": seed_io_manager},
        run_config={
            "ops": {"partitioned_merge_table": {"config": {"ids": [3, 4], "vals": [30, 40]}}}
        },
    ).success
    assert materialize(
        [partitioned_asset],
        partition_key="p1",
        resources={"io_manager": merge_io_manager},
        run_config={"ops": {"partitioned_merge_table": {"config": {"ids": [1], "vals": [99]}}}},
    ).success

    assert _read_rows(os.path.join(tmp_path, "public/partitioned_merge_table")) == [
        (1, "p1", 99),
        (3, "p2", 30),
        (4, "p2", 40),
    ]


def test_partitioned_merge_upsert_preserves_other_partitions(tmp_path):
    partitioned_asset = _make_partitioned_merge_asset()
    io_manager = DeltaLakePyarrowIOManager(
        root_uri=str(tmp_path),
        storage_options=LocalConfig(),
        mode=WriteMode.merge,
        merge_config=MergeConfig(
            merge_type=MergeType.upsert,
            predicate="s.id = t.id",
            source_alias="s",
            target_alias="t",
        ),
    )
    resources = {"io_manager": io_manager}

    assert materialize(
        [partitioned_asset],
        partition_key="p1",
        resources=resources,
        run_config={"ops": {"partitioned_merge_table": {"config": {"ids": [1], "vals": [10]}}}},
    ).success
    assert materialize(
        [partitioned_asset],
        partition_key="p2",
        resources=resources,
        run_config={"ops": {"partitioned_merge_table": {"config": {"ids": [3], "vals": [30]}}}},
    ).success
    assert materialize(
        [partitioned_asset],
        partition_key="p1",
        resources=resources,
        run_config={
            "ops": {"partitioned_merge_table": {"config": {"ids": [1, 2], "vals": [99, 20]}}}
        },
    ).success

    assert _read_rows(os.path.join(tmp_path, "public/partitioned_merge_table")) == [
        (1, "p1", 99),
        (2, "p1", 20),
        (3, "p2", 30),
    ]


@pytest.mark.parametrize("delete_predicate", [None, "t.val < 100"])
def test_partitioned_custom_merge_scopes_not_matched_by_source(
    tmp_path,
    delete_predicate: str | None,
):
    partitioned_asset = _make_partitioned_merge_asset()
    io_manager = DeltaLakePyarrowIOManager(
        root_uri=str(tmp_path),
        storage_options=LocalConfig(),
        mode=WriteMode.merge,
        merge_config=MergeConfig(
            merge_type=MergeType.custom,
            predicate="s.id = t.id",
            source_alias="s",
            target_alias="t",
            merge_operations_config=MergeOperationsConfig(
                when_matched_update_all=[WhenMatchedUpdateAll()],
                when_not_matched_insert_all=[WhenNotMatchedInsertAll()],
                when_not_matched_by_source_delete=[
                    WhenNotMatchedBySourceDelete(predicate=delete_predicate),
                ],
            ),
        ),
    )
    resources = {"io_manager": io_manager}

    assert materialize(
        [partitioned_asset],
        partition_key="p1",
        resources=resources,
        run_config={
            "ops": {
                "partitioned_merge_table": {"config": {"ids": [1, 2, 5], "vals": [10, 20, 200]}},
            },
        },
    ).success
    assert materialize(
        [partitioned_asset],
        partition_key="p2",
        resources=resources,
        run_config={
            "ops": {"partitioned_merge_table": {"config": {"ids": [3, 4], "vals": [30, 40]}}}
        },
    ).success
    assert materialize(
        [partitioned_asset],
        partition_key="p1",
        resources=resources,
        run_config={"ops": {"partitioned_merge_table": {"config": {"ids": [1], "vals": [99]}}}},
    ).success

    expected = [(1, "p1", 99), (3, "p2", 30), (4, "p2", 40)]
    if delete_predicate is not None:
        expected.append((5, "p1", 200))
    assert _read_rows(os.path.join(tmp_path, "public/partitioned_merge_table")) == sorted(expected)


def test_partitioned_custom_merge_scopes_not_matched_by_source_update(tmp_path):
    partitioned_asset = _make_partitioned_merge_asset()
    io_manager = DeltaLakePyarrowIOManager(
        root_uri=str(tmp_path),
        storage_options=LocalConfig(),
        mode=WriteMode.merge,
        merge_config=MergeConfig(
            merge_type=MergeType.custom,
            predicate="s.id = t.id",
            source_alias="s",
            target_alias="t",
            merge_operations_config=MergeOperationsConfig(
                when_matched_update_all=[WhenMatchedUpdateAll()],
                when_not_matched_insert_all=[WhenNotMatchedInsertAll()],
                when_not_matched_by_source_update=[
                    WhenNotMatchedBySourceUpdate(updates={"val": "0"}),
                ],
            ),
        ),
    )
    resources = {"io_manager": io_manager}

    assert materialize(
        [partitioned_asset],
        partition_key="p1",
        resources=resources,
        run_config={
            "ops": {"partitioned_merge_table": {"config": {"ids": [1, 2], "vals": [10, 20]}}}
        },
    ).success
    assert materialize(
        [partitioned_asset],
        partition_key="p2",
        resources=resources,
        run_config={"ops": {"partitioned_merge_table": {"config": {"ids": [3], "vals": [30]}}}},
    ).success
    assert materialize(
        [partitioned_asset],
        partition_key="p1",
        resources=resources,
        run_config={"ops": {"partitioned_merge_table": {"config": {"ids": [1], "vals": [99]}}}},
    ).success

    assert _read_rows(os.path.join(tmp_path, "public/partitioned_merge_table")) == [
        (1, "p1", 99),
        (2, "p1", 0),
        (3, "p2", 30),
    ]


def test_partitioned_merge_requires_target_alias(tmp_path):
    partitioned_asset = _make_partitioned_merge_asset()
    io_manager = DeltaLakePyarrowIOManager(
        root_uri=str(tmp_path),
        storage_options=LocalConfig(),
        mode=WriteMode.merge,
        merge_config=MergeConfig(
            merge_type=MergeType.upsert,
            predicate="s.id = id",
            source_alias="s",
            target_alias=None,
        ),
    )

    with pytest.raises(Exception, match="target_alias"):
        materialize(
            [partitioned_asset],
            partition_key="p1",
            resources={"io_manager": io_manager},
            run_config={"ops": {"partitioned_merge_table": {"config": {"ids": [1], "vals": [10]}}}},
        )

    dt = DeltaTable(os.path.join(tmp_path, "public/partitioned_merge_table"))
    with pytest.raises(ValueError, match="target_alias"):
        merge_execute(
            dt,
            pa.Table.from_pydict({"id": [1], "part": ["p1"], "val": [10]}),
            MergeConfig(
                merge_type=MergeType.upsert,
                predicate="s.id = id",
                source_alias="s",
                target_alias=None,
            ),
            writer_properties=None,
            commit_properties=None,
            merge_predicate_from_metadata=None,
            merge_operations_config=None,
            partition_filters=[("part", "=", "p1")],
        )


def test_custom_merge_predicated_delete_not_shadowed_by_update_all(tmp_path):
    table_path = os.path.join(tmp_path, "public/cdc_table")
    write_deltalake(
        table_path,
        pa.Table.from_pydict({"id": [1, 2], "val": [10, 20], "is_deleted": [False, False]}),
    )

    @asset
    def cdc_table() -> pa.Table:
        return pa.Table.from_pydict(
            {"id": [1, 2, 3], "val": [100, 200, 300], "is_deleted": [True, False, False]},
        )

    io_manager = DeltaLakePyarrowIOManager(
        root_uri=str(tmp_path),
        storage_options=LocalConfig(),
        mode=WriteMode.merge,
        merge_config=MergeConfig(
            merge_type=MergeType.custom,
            predicate="s.id = t.id",
            source_alias="s",
            target_alias="t",
            merge_operations_config=MergeOperationsConfig(
                when_matched_update_all=[WhenMatchedUpdateAll()],
                when_matched_delete=[WhenMatchedDelete(predicate="s.is_deleted = true")],
                when_not_matched_insert_all=[
                    WhenNotMatchedInsertAll(predicate="s.is_deleted = false"),
                ],
            ),
        ),
    )

    res = materialize([cdc_table], resources={"io_manager": io_manager})
    assert res.success

    dt = DeltaTable(table_path)
    data = dt.to_pyarrow_table(engine="datafusion").to_pydict()
    assert sorted(zip(data["id"], data["val"])) == [(2, 200), (3, 300)]


def test_custom_merge_predicated_update_not_shadowed_by_unconditional_delete(tmp_path):
    table_path = os.path.join(tmp_path, "public/update_or_delete_table")
    write_deltalake(
        table_path,
        pa.Table.from_pydict({"id": [1, 2], "val": [10, 20]}),
    )

    @asset
    def update_or_delete_table() -> pa.Table:
        return pa.Table.from_pydict({"id": [1, 2], "val": [100, 5]})

    io_manager = DeltaLakePyarrowIOManager(
        root_uri=str(tmp_path),
        storage_options=LocalConfig(),
        mode=WriteMode.merge,
        merge_config=MergeConfig(
            merge_type=MergeType.custom,
            predicate="s.id = t.id",
            source_alias="s",
            target_alias="t",
            merge_operations_config=MergeOperationsConfig(
                when_matched_update=[
                    WhenMatchedUpdate(predicate="s.val > 50", updates={"val": "s.val"}),
                ],
                when_matched_delete=[WhenMatchedDelete()],
            ),
        ),
    )

    res = materialize([update_or_delete_table], resources={"io_manager": io_manager})
    assert res.success

    dt = DeltaTable(table_path)
    data = dt.to_pyarrow_table(engine="datafusion").to_pydict()
    assert sorted(zip(data["id"], data["val"])) == [(1, 100)]


def test_custom_merge_predicated_delete_precedes_predicated_update(tmp_path):
    table_path = os.path.join(tmp_path, "public/cdc_predicated_table")
    write_deltalake(
        table_path,
        pa.Table.from_pydict({"id": [1, 2], "val": [10, 20], "is_deleted": [False, False]}),
    )

    @asset
    def cdc_predicated_table() -> pa.Table:
        return pa.Table.from_pydict(
            {"id": [1, 2], "val": [100, 200], "is_deleted": [True, False]},
        )

    io_manager = DeltaLakePyarrowIOManager(
        root_uri=str(tmp_path),
        storage_options=LocalConfig(),
        mode=WriteMode.merge,
        merge_config=MergeConfig(
            merge_type=MergeType.custom,
            predicate="s.id = t.id",
            source_alias="s",
            target_alias="t",
            merge_operations_config=MergeOperationsConfig(
                when_matched_update=[
                    WhenMatchedUpdate(predicate="s.val > t.val", updates={"val": "s.val"}),
                ],
                when_matched_delete=[WhenMatchedDelete(predicate="s.is_deleted = true")],
            ),
        ),
    )

    res = materialize([cdc_predicated_table], resources={"io_manager": io_manager})
    assert res.success

    dt = DeltaTable(table_path)
    data = dt.to_pyarrow_table(engine="datafusion").to_pydict()
    assert sorted(zip(data["id"], data["val"])) == [(2, 200)]
