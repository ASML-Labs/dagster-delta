import datetime as dt
from zoneinfo import ZoneInfo

import polars as pl
import pyarrow as pa
import pytest
from dagster import (
    AssetExecutionContext,
    AssetIn,
    AssetKey,
    DailyPartitionsDefinition,
    MultiPartitionKey,
    MultiPartitionsDefinition,
    TimeWindow,
    TimeWindowPartitionMapping,
    asset,
    build_input_context,
    build_output_context,
    materialize,
)
from dagster._core.storage.db_io_manager import TablePartitionDimension

from dagster_delta import DeltaLakePolarsIOManager, DeltaLakePyarrowIOManager, LocalConfig
from dagster_delta._db_io_manager import CustomDbIOManager, utils
from dagster_delta.io_manager.base import DeltaLakeDbClient


# NB: dagster uses dt.datetime even for dates
@pytest.fixture
def daily_partitions_time_window_consecutive() -> list[TimeWindow]:
    return [
        TimeWindow(
            start=dt.datetime(2022, 1, 1, 0),
            end=dt.datetime(2022, 1, 2, 0),
        ),
        TimeWindow(
            start=dt.datetime(2022, 1, 2, 0),
            end=dt.datetime(2022, 1, 3, 0),
        ),
        TimeWindow(
            start=dt.datetime(2022, 1, 3, 0),
            end=dt.datetime(2022, 1, 4, 0),
        ),
    ]


@pytest.fixture
def daily_partitions_time_window_not_consecutive() -> list[TimeWindow]:
    return [
        TimeWindow(
            start=dt.datetime(2022, 1, 1, 0),
            end=dt.datetime(2022, 1, 2, 0),
        ),
        TimeWindow(
            start=dt.datetime(2022, 1, 2, 0),
            end=dt.datetime(2022, 1, 3, 0),
        ),
        TimeWindow(
            start=dt.datetime(2022, 1, 4, 0),
            end=dt.datetime(2022, 1, 5, 0),
        ),
    ]


@pytest.fixture
def hourly_partitions_time_window_consecutive() -> list[TimeWindow]:
    return [
        TimeWindow(
            start=dt.datetime(2022, 1, 1, 1),
            end=dt.datetime(2022, 1, 1, 2),
        ),
        TimeWindow(
            start=dt.datetime(2022, 1, 1, 2),
            end=dt.datetime(2022, 1, 1, 3),
        ),
        TimeWindow(
            start=dt.datetime(2022, 1, 1, 3),
            end=dt.datetime(2022, 1, 1, 4),
        ),
    ]


@pytest.fixture
def hourly_partitions_time_window_not_consecutive() -> list[TimeWindow]:
    return [
        TimeWindow(
            start=dt.datetime(2022, 1, 1, 1),
            end=dt.datetime(2022, 1, 1, 2),
        ),
        TimeWindow(
            start=dt.datetime(2022, 1, 1, 2),
            end=dt.datetime(2022, 1, 1, 3),
        ),
        TimeWindow(
            start=dt.datetime(2022, 1, 1, 4),
            end=dt.datetime(2022, 1, 1, 5),
        ),
    ]


# NB: The MonthlyPartitionDefinition in dagster will orchestrate the partitions into separate jobs to avoid issues with different month duration in hours so we only need to check a single month at a time. We need to check a single month doesn't collide with the code like in the case of PR #20
@pytest.fixture
def monthly_partitions_time_window() -> list[TimeWindow]:
    return [
        TimeWindow(
            start=dt.datetime(2022, 1, 1, 0),
            end=dt.datetime(2022, 2, 1, 0),
        ),
    ]


def test_multi_time_partitions_monthly_checker(
    monthly_partitions_time_window: list[TimeWindow],
):
    checker = utils.MultiTimePartitionsChecker(
        partitions=monthly_partitions_time_window,
    )

    assert checker.start == dt.datetime(2022, 1, 1, 0)
    assert checker.end == dt.datetime(2022, 2, 1, 0)
    assert checker.is_consecutive()


def test_multi_time_partitions_daily_checker_consecutive(
    daily_partitions_time_window_consecutive: list[TimeWindow],
):
    checker = utils.MultiTimePartitionsChecker(
        partitions=daily_partitions_time_window_consecutive,
    )

    assert checker.start == dt.datetime(2022, 1, 1, 0)
    assert checker.end == dt.datetime(2022, 1, 4, 0)
    assert checker.is_consecutive()


def test_multi_time_partitions_daily_checker_non_consecutive(
    daily_partitions_time_window_not_consecutive: list[TimeWindow],
):
    checker = utils.MultiTimePartitionsChecker(
        partitions=daily_partitions_time_window_not_consecutive,
    )

    assert checker.start == dt.datetime(2022, 1, 1, 0)
    assert checker.end == dt.datetime(2022, 1, 5, 0)
    assert not checker.is_consecutive()


def test_multi_time_partitions_hourly_checker_consecutive(
    hourly_partitions_time_window_consecutive: list[TimeWindow],
):
    checker = utils.MultiTimePartitionsChecker(
        partitions=hourly_partitions_time_window_consecutive,
    )

    assert checker.start == dt.datetime(2022, 1, 1, 1)
    assert checker.end == dt.datetime(2022, 1, 1, 4)
    assert checker.is_consecutive()


def test_multi_time_partitions_hourly_checker_non_consecutive(
    hourly_partitions_time_window_not_consecutive: list[TimeWindow],
):
    checker = utils.MultiTimePartitionsChecker(
        partitions=hourly_partitions_time_window_not_consecutive,
    )

    assert checker.start == dt.datetime(2022, 1, 1, 1)
    assert checker.end == dt.datetime(2022, 1, 1, 5)
    assert not checker.is_consecutive()


def test_generate_single_partition_dimension_static():
    partition_dimension = utils.generate_single_partition_dimension(
        partition_expr="color_column",
        asset_partition_keys=["red"],
        asset_partitions_time_window=None,
    )
    assert isinstance(partition_dimension, TablePartitionDimension)
    assert partition_dimension.partition_expr == "color_column"
    assert partition_dimension.partitions == ["red"]


def test_generate_single_partition_dimension_time_window():
    partition_dimension = utils.generate_single_partition_dimension(
        partition_expr="date_column",
        asset_partition_keys=["2022-01-01"],
        asset_partitions_time_window=TimeWindow(
            start=dt.datetime(2022, 1, 1, 0),
            end=dt.datetime(2022, 1, 2, 0),
        ),
    )
    assert isinstance(partition_dimension, TablePartitionDimension)
    assert isinstance(partition_dimension.partitions, TimeWindow)
    assert partition_dimension.partition_expr == "date_column"
    assert partition_dimension.partitions.start == dt.datetime(2022, 1, 1, 0)
    assert partition_dimension.partitions.end == dt.datetime(2022, 1, 2, 0)


def test_generate_partition_dimensions_color_varying(
    multi_partition_with_color: MultiPartitionsDefinition,
):
    partition_dimensions = utils.generate_multi_partitions_dimension(
        asset_key=AssetKey("my_asset"),
        # NB: these must be multi partition keys
        asset_partition_keys=[
            MultiPartitionKey(keys_by_dimension={"color": "red", "date": "2022-01-01"}),
            MultiPartitionKey(
                keys_by_dimension={"color": "blue", "date": "2022-01-01"},
            ),
            MultiPartitionKey(
                keys_by_dimension={"color": "yellow", "date": "2022-01-01"},
            ),
        ],
        asset_partitions_def=multi_partition_with_color,
        partition_expr={
            "date": "date_column",
            "color": "color_column",
        },
    )
    assert len(partition_dimensions) == 2
    assert partition_dimensions[0].partition_expr == "color_column"
    assert partition_dimensions[1].partition_expr == "date_column"
    assert partition_dimensions[1].partitions.start == dt.datetime(  # type: ignore
        2022,
        1,
        1,
        0,
        tzinfo=dt.UTC,
    )
    assert partition_dimensions[1].partitions.end == dt.datetime(  # type: ignore
        2022,
        1,
        2,
        0,
        tzinfo=dt.UTC,
    )
    assert sorted(partition_dimensions[0].partitions) == ["blue", "red", "yellow"]


def test_generate_partition_dimensions_date_varying(
    multi_partition_with_color: MultiPartitionsDefinition,
):
    partition_dimensions = utils.generate_multi_partitions_dimension(
        asset_key=AssetKey("my_asset"),
        # NB: these must be multi partition keys
        asset_partition_keys=[
            MultiPartitionKey(keys_by_dimension={"color": "red", "date": "2022-01-01"}),
            MultiPartitionKey(keys_by_dimension={"color": "red", "date": "2022-01-02"}),
            MultiPartitionKey(keys_by_dimension={"color": "red", "date": "2022-01-03"}),
        ],
        asset_partitions_def=multi_partition_with_color,
        partition_expr={
            "date": "date_column",
            "color": "color_column",
        },
    )
    assert len(partition_dimensions) == 2
    assert partition_dimensions[0].partition_expr == "color_column"
    assert partition_dimensions[1].partition_expr == "date_column"
    assert partition_dimensions[1].partitions.start == dt.datetime(  # type: ignore
        2022,
        1,
        1,
        0,
        tzinfo=dt.UTC,
    )
    assert partition_dimensions[1].partitions.end == dt.datetime(  # type: ignore
        2022,
        1,
        4,
        0,
        tzinfo=dt.UTC,
    )
    assert partition_dimensions[0].partitions == ["red"]


def test_multi_time_partitions_monthly_out_of_order():
    jan = TimeWindow(start=dt.datetime(2024, 1, 1), end=dt.datetime(2024, 2, 1))
    feb = TimeWindow(start=dt.datetime(2024, 2, 1), end=dt.datetime(2024, 3, 1))
    mar = TimeWindow(start=dt.datetime(2024, 3, 1), end=dt.datetime(2024, 4, 1))

    consecutive = utils.MultiTimePartitionsChecker(partitions=[mar, jan, feb])
    assert consecutive.start == dt.datetime(2024, 1, 1)
    assert consecutive.end == dt.datetime(2024, 4, 1)
    assert consecutive.is_consecutive()

    non_consecutive = utils.MultiTimePartitionsChecker(partitions=[mar, jan])
    assert not non_consecutive.is_consecutive()


def test_multi_time_partitions_dst_transition():
    tz = ZoneInfo("Europe/Amsterdam")
    # 2024-03-31 is a 23-hour spring-forward day in Europe/Amsterdam
    windows = [
        TimeWindow(
            start=dt.datetime(2024, 3, 30, 0, tzinfo=tz),
            end=dt.datetime(2024, 3, 31, 0, tzinfo=tz),
        ),
        TimeWindow(
            start=dt.datetime(2024, 3, 31, 0, tzinfo=tz),
            end=dt.datetime(2024, 4, 1, 0, tzinfo=tz),
        ),
        TimeWindow(
            start=dt.datetime(2024, 4, 1, 0, tzinfo=tz),
            end=dt.datetime(2024, 4, 2, 0, tzinfo=tz),
        ),
    ]
    checker = utils.MultiTimePartitionsChecker(partitions=list(reversed(windows)))
    assert checker.is_consecutive()


def test_multi_time_partitions_dst_fallback_fold():
    tz = ZoneInfo("America/New_York")
    # 2023-11-05 01:00 occurs twice: fold=0 (EDT, UTC-4) and fold=1 (EST, UTC-5)
    t0 = dt.datetime(2023, 11, 5, 0, 0, tzinfo=tz, fold=0)
    t1_edt = dt.datetime(2023, 11, 5, 1, 0, tzinfo=tz, fold=0)
    t1_est = dt.datetime(2023, 11, 5, 1, 0, tzinfo=tz, fold=1)
    t2 = dt.datetime(2023, 11, 5, 2, 0, tzinfo=tz, fold=1)

    w1 = TimeWindow(start=t0, end=t1_edt)
    w2 = TimeWindow(start=t1_edt, end=t1_est)
    w3 = TimeWindow(start=t1_est, end=t2)

    contiguous = utils.MultiTimePartitionsChecker(partitions=[w3, w1, w2])
    assert contiguous.is_consecutive()
    assert contiguous.start == t0
    assert contiguous.end == t2

    # Missing the repeated hour w2 must NOT be treated as consecutive
    gapped = utils.MultiTimePartitionsChecker(partitions=[w1, w3])
    assert not gapped.is_consecutive()


def test_multi_time_partitions_checker_empty_raises():
    with pytest.raises(ValueError, match="cannot be empty"):
        utils.MultiTimePartitionsChecker(partitions=[])


def test_generate_multi_partitions_dimension_empty_keys(
    multi_partition_with_color: MultiPartitionsDefinition,
):
    partition_dimensions = utils.generate_multi_partitions_dimension(
        asset_key=AssetKey("my_asset"),
        asset_partition_keys=[],
        asset_partitions_def=multi_partition_with_color,
        partition_expr={
            "date": "date_column",
            "color": "color_column",
        },
    )
    assert len(partition_dimensions) == 2
    assert all(dim.partitions == [] for dim in partition_dimensions)


def test_custom_db_io_manager_empty_time_window_partitions():
    partitions_def = DailyPartitionsDefinition(start_date="2024-01-01")
    output_ctx = build_output_context(
        asset_key="upstream",
        definition_metadata={"partition_expr": "date_col"},
    )
    input_ctx = build_input_context(
        asset_key="upstream",
        upstream_output=output_ctx,
        asset_partitions_def=partitions_def,
        asset_partition_key_range=None,
    )
    # Simulate a partition mapping resolving to 0 upstream partitions
    input_ctx._asset_partitions_subset = partitions_def.empty_subset()  # noqa: SLF001

    io_manager = CustomDbIOManager(
        db_client=DeltaLakeDbClient(),
        database="deltalake",
        type_handlers=[],
    )
    table_slice = io_manager._get_table_slice(input_ctx, output_ctx)  # noqa: SLF001
    assert table_slice.partition_dimensions == [
        TablePartitionDimension(partition_expr="date_col", partitions=[]),
    ]
    assert DeltaLakeDbClient.get_select_statement(table_slice) == (
        "SELECT * FROM public.upstream WHERE\nFALSE"
    )


def test_multi_time_partitions_zero_width_window_rejected():
    zero_width = TimeWindow(start=dt.datetime(2024, 1, 1), end=dt.datetime(2024, 1, 1))
    day_one = TimeWindow(start=dt.datetime(2024, 1, 1), end=dt.datetime(2024, 1, 2))
    assert not utils.MultiTimePartitionsChecker(partitions=[zero_width, day_one]).is_consecutive()


def test_empty_partition_subset_load_input_returns_zero_rows_pyarrow(tmp_path):
    daily = DailyPartitionsDefinition(start_date="2024-01-01")

    @asset(partitions_def=daily, metadata={"partition_expr": "dt"})
    def upstream_daily_pa(context: AssetExecutionContext) -> pa.Table:
        return pa.Table.from_pydict({"dt": [context.partition_key], "v": [1]})

    @asset(
        partitions_def=daily,
        metadata={"partition_expr": "dt"},
        ins={
            "upstream_daily_pa": AssetIn(
                partition_mapping=TimeWindowPartitionMapping(start_offset=-1, end_offset=-1),
            ),
        },
    )
    def downstream_lag1_pa(
        context: AssetExecutionContext,
        upstream_daily_pa: pa.Table,
    ) -> pa.Table:
        assert upstream_daily_pa.num_rows == 0
        assert upstream_daily_pa.column_names == ["dt", "v"]
        return pa.Table.from_pydict({"dt": [context.partition_key], "v": [0]})

    io_manager = DeltaLakePyarrowIOManager(root_uri=str(tmp_path), storage_options=LocalConfig())
    assert materialize(
        [upstream_daily_pa],
        partition_key="2024-01-02",
        resources={"io_manager": io_manager},
    ).success
    res = materialize(
        [upstream_daily_pa, downstream_lag1_pa],
        selection=[downstream_lag1_pa],
        partition_key="2024-01-01",
        resources={"io_manager": io_manager},
    )
    assert res.success


def test_empty_partition_subset_load_input_returns_zero_rows_polars(tmp_path):
    daily = DailyPartitionsDefinition(start_date="2024-01-01")

    @asset(partitions_def=daily, metadata={"partition_expr": "dt"})
    def upstream_daily_pl(context: AssetExecutionContext) -> pl.DataFrame:
        return pl.DataFrame({"dt": [context.partition_key], "v": [1]})

    @asset(
        partitions_def=daily,
        metadata={"partition_expr": "dt"},
        ins={
            "upstream_daily_pl": AssetIn(
                partition_mapping=TimeWindowPartitionMapping(start_offset=-1, end_offset=-1),
            ),
        },
    )
    def downstream_lag1_pl(
        context: AssetExecutionContext,
        upstream_daily_pl: pl.DataFrame,
    ) -> pl.DataFrame:
        assert upstream_daily_pl.height == 0
        assert upstream_daily_pl.columns == ["dt", "v"]
        return pl.DataFrame({"dt": [context.partition_key], "v": [0]})

    io_manager = DeltaLakePolarsIOManager(root_uri=str(tmp_path), storage_options=LocalConfig())
    assert materialize(
        [upstream_daily_pl],
        partition_key="2024-01-02",
        resources={"io_manager": io_manager},
    ).success
    res = materialize(
        [upstream_daily_pl, downstream_lag1_pl],
        selection=[downstream_lag1_pl],
        partition_key="2024-01-01",
        resources={"io_manager": io_manager},
    )
    assert res.success
