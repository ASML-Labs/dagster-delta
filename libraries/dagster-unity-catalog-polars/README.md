# dagster-unity-catalog-polars

[![PyPI](https://img.shields.io/pypi/v/dagster-unity-catalog-polars)](https://pypi.org/project/dagster-unity-catalog-polars/)
[![Docs](https://img.shields.io/badge/docs-asml--labs.github.io-blue)](https://asml-labs.github.io/dagster-delta/latest/unity-catalog/)

A read-only Dagster IO manager that loads Databricks Unity Catalog tables into Polars through a
SQL warehouse.

**📖 Documentation: https://asml-labs.github.io/dagster-delta/latest/unity-catalog/**

## Installation

```bash
pip install dagster-unity-catalog-polars
```

## Quick example

```python
import dagster as dg
import polars as pl
from dagster_unity_catalog_polars import DatabricksUnityCatalogInputManager

sales = dg.AssetSpec(
    "sales",
    metadata={"catalog": "main", "schema": "finance", "table": "sales"},
).with_io_manager_key("unity_catalog")


@dg.asset(ins={"sales": dg.AssetIn(metadata={"columns": ["region", "amount"]})})
def revenue_by_region(sales: pl.DataFrame) -> pl.DataFrame:
    return sales.group_by("region").agg(pl.col("amount").sum())


defs = dg.Definitions(
    assets=[sales, revenue_by_region],
    resources={
        "unity_catalog": DatabricksUnityCatalogInputManager(
            token_generator=get_token,  # returns a fresh Databricks access token; called on every load
            server_hostname="adb-123456789.0.azuredatabricks.net",
            endpoint="/sql/1.0/warehouses/abc123",
        ),
    },
)
```
