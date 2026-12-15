import os

import pyarrow as pa
import pytest
from dagster import (
    Out,
    graph,
    op,
)
from deltalake import DeltaTable

from dagster_delta import (
    AzureConfig,
    BackoffConfig,
    ClientConfig,
    DeltaLakePyarrowIOManager,
    GcsConfig,
    LocalConfig,
    S3Config,
)
from dagster_delta_tests._compat import TO_PYARROW_KWARGS


@pytest.fixture
def io_manager(tmp_path) -> DeltaLakePyarrowIOManager:
    return DeltaLakePyarrowIOManager(
        root_uri=str(tmp_path),
        storage_options=LocalConfig(),
        client_options=ClientConfig(
            max_retries=10,
            retry_timeout="10s",
            backoff_config=BackoffConfig(init_backoff="10s", base=1.2),
        ),
    )


@op(out=Out(metadata={"schema": "a_df"}))
def a_df() -> pa.Table:
    return pa.Table.from_pydict({"a": [1, 2, 3], "b": [4, 5, 6]})


@op(out=Out(metadata={"schema": "add_one"}))
def add_one(df: pa.Table):  # noqa: ANN201
    return df.set_column(0, "a", pa.array([2, 3, 4]))


@graph
def add_one_to_dataframe():
    add_one(a_df())


def test_deltalake_io_manager_with_client_config(tmp_path, io_manager):
    resource_defs = {"io_manager": io_manager}

    job = add_one_to_dataframe.to_job(resource_defs=resource_defs)

    # run the job twice to ensure that tables get properly deleted
    for _ in range(2):
        res = job.execute_in_process()

        assert res.success

        dt = DeltaTable(os.path.join(tmp_path, "a_df/result"))
        out_df = dt.to_pyarrow_table(**TO_PYARROW_KWARGS)
        assert out_df["a"].to_pylist() == [1, 2, 3]

        dt = DeltaTable(os.path.join(tmp_path, "add_one/result"))
        out_df = dt.to_pyarrow_table(**TO_PYARROW_KWARGS)
        assert out_df["a"].to_pylist() == [2, 3, 4]


def test_client_config_backoff_str_dict():
    config = ClientConfig(
        timeout="10s",
        backoff_config=BackoffConfig(init_backoff="10s", max_backoff="60s", base=1.2),
    )
    assert config.str_dict() == {
        "timeout": "10s",
        "backoff_config.init_backoff": "10s",
        "backoff_config.max_backoff": "60s",
        "backoff_config.base": "1.2",
    }


def test_client_config_http2_keep_alive_options():
    config = ClientConfig(
        http2_keep_alive_interval=10,
        http2_keep_alive_timeout=20,
        http2_keep_alive_while_idle=True,
    )
    assert config.str_dict() == {
        "http2_keep_alive_interval": "10s",
        "http2_keep_alive_timeout": "20s",
        "http2_keep_alive_while_idle": "True",
    }


def test_storage_configs_exclude_provider_and_unset_defaults():
    assert LocalConfig().str_dict() == {}
    assert S3Config().str_dict() == {}
    assert AzureConfig().str_dict() == {}
    assert GcsConfig().str_dict() == {}

    s3 = S3Config(
        region="us-east-1",
        imdsv1_fallback=True,
        virtual_hosted_style_request=True,
    )
    assert s3.str_dict() == {
        "region": "us-east-1",
        "imdsv1_fallback": "True",
        "virtual_hosted_style_request": "True",
    }
