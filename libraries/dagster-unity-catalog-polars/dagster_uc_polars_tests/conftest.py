from __future__ import annotations

from collections.abc import Callable
from typing import Any

import polars as pl
import pytest

from dagster_unity_catalog_polars import unity_catalog_iomanager

SERVER_HOSTNAME = "adb-123.azuredatabricks.net"
ENDPOINT = "/sql/1.0/warehouses/abc"
TOKEN = "dapi-token"


class ReadRecorder:
    """Records calls made to `read_uc_table` and returns a fixed dataframe."""

    def __init__(self, df: pl.DataFrame) -> None:
        self.df = df
        self.calls: list[dict[str, Any]] = []

    def __call__(self, query, token_generator, server_hostname, endpoint) -> pl.DataFrame:  # noqa: D102
        self.calls.append(
            {
                "query": query,
                "token": token_generator(),
                "server_hostname": server_hostname,
                "endpoint": endpoint,
            },
        )
        return self.df

    @property
    def last_query(self) -> str:
        """The query passed to the most recent call."""
        return self.calls[-1]["query"]


@pytest.fixture
def sample_df() -> pl.DataFrame:
    return pl.DataFrame({"a": [1, 2, 3], "b": ["x", "y", "z"]})


@pytest.fixture
def token_generator() -> Callable[[], str]:
    return lambda: TOKEN


@pytest.fixture
def mock_read(monkeypatch, sample_df) -> ReadRecorder:
    """Replaces the SQL warehouse call so no Databricks connection is needed."""
    recorder = ReadRecorder(sample_df)
    monkeypatch.setattr(unity_catalog_iomanager, "read_uc_table", recorder)
    return recorder
