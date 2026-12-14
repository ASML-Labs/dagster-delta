from __future__ import annotations

from unittest.mock import MagicMock

import polars as pl
import pyarrow as pa
from polars.testing import assert_frame_equal

from dagster_unity_catalog_polars import utils
from dagster_unity_catalog_polars.utils import read_uc_table

from .conftest import ENDPOINT, SERVER_HOSTNAME, TOKEN


def test_read_uc_table(monkeypatch) -> None:
    # the SQL warehouse returns results as a pyarrow table via `fetchall_arrow`
    table = pa.table(
        {
            "a": pa.array([1, 2], type=pa.int64()),
            "b": pa.array(["x", "y"], type=pa.string()),
            "c": pa.array([1.5, None], type=pa.float64()),
        },
    )

    cursor = MagicMock()
    cursor.__enter__.return_value = cursor
    cursor.fetchall_arrow.return_value = table

    conn = MagicMock()
    conn.__enter__.return_value = conn
    conn.cursor.return_value = cursor

    connect = MagicMock(return_value=conn)
    monkeypatch.setattr(utils.sql, "connect", connect)

    token_calls = []

    def token_generator() -> str:
        token_calls.append(1)
        return TOKEN

    query = "SELECT * FROM `cat`.`sch`.`tbl`"
    df = read_uc_table(query, token_generator, SERVER_HOSTNAME, ENDPOINT)

    assert isinstance(df, pl.DataFrame)
    assert_frame_equal(
        df,
        pl.DataFrame(
            {"a": [1, 2], "b": ["x", "y"], "c": [1.5, None]},
            schema={"a": pl.Int64, "b": pl.String, "c": pl.Float64},
        ),
    )
    connect.assert_called_once_with(
        server_hostname=SERVER_HOSTNAME,
        http_path=ENDPOINT,
        access_token=TOKEN,
        use_cloud_fetch=True,
    )
    cursor.execute.assert_called_once_with(query)
    # the token generator should be invoked on every read (non-cached)
    assert len(token_calls) == 1
    # connection and cursor are closed via their context managers
    conn.__exit__.assert_called_once()
    cursor.__exit__.assert_called_once()
