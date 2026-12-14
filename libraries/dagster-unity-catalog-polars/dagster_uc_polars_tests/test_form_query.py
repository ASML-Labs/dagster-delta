import pytest

from dagster_unity_catalog_polars import (
    DatabricksUnityCatalogInputManager,
    DebugDatabricksUnityCatalogInputManager,
)

from .conftest import ENDPOINT, SERVER_HOSTNAME

form_query = DatabricksUnityCatalogInputManager.form_query
BASE = "FROM `cat`.`sch`.`tbl`"


@pytest.mark.parametrize("columns", [None, []])
def test_select_all_when_no_columns(columns) -> None:
    assert form_query("cat", "sch", "tbl", columns, None, None) == f"SELECT * {BASE}"


def test_selected_columns_are_backtick_quoted() -> None:
    query = form_query("cat", "sch", "tbl", ["a", "my col"], None, None)
    assert query == f"SELECT `a`, `my col` {BASE}"


def test_predicate_only() -> None:
    query = form_query("cat", "sch", "tbl", None, "a > 1", None)
    assert query == f"SELECT * {BASE} WHERE a > 1"


def test_partition_predicate_only() -> None:
    query = form_query("cat", "sch", "tbl", None, None, "`p` = 'x'")
    assert query == f"SELECT * {BASE} WHERE `p` = 'x'"


def test_predicate_and_partition_predicate_are_combined() -> None:
    query = form_query("cat", "sch", "tbl", ["a"], "a > 1 OR a < 0", "`p` = 'x'")
    assert query == f"SELECT `a` {BASE} WHERE (a > 1 OR a < 0) AND (`p` = 'x')"


def test_debug_manager_appends_default_limit(token_generator) -> None:
    manager = DebugDatabricksUnityCatalogInputManager(token_generator, SERVER_HOSTNAME, ENDPOINT)
    query = manager.form_query("cat", "sch", "tbl", None, "a > 1", None)
    assert query == f"SELECT * {BASE} WHERE a > 1 LIMIT 10000"


def test_debug_manager_appends_custom_limit(token_generator) -> None:
    manager = DebugDatabricksUnityCatalogInputManager(
        token_generator,
        SERVER_HOSTNAME,
        ENDPOINT,
        limit=5,
    )
    assert manager.limit == 5
    assert manager.form_query("cat", "sch", "tbl", ["a"], None, None) == (
        f"SELECT `a` {BASE} LIMIT 5"
    )
