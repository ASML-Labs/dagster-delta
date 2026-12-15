# dagster-delta

Delta Lake IO managers for [Dagster](https://dagster.io/), with support for
[Polars](https://pola.rs/) and [PyArrow](https://arrow.apache.org/docs/python/).

Return a DataFrame or Arrow table from an asset and `dagster-delta` writes it to a Delta table.
When a downstream asset needs that data, it loads the table back, reading only the partitions,
columns and rows it needs. The library is built on
[delta-rs](https://delta-io.github.io/delta-rs/) and doesn't need Spark or a JVM.

`dagster-delta` started as a fork of `dagster-deltalake` and adds:

- **More write modes**: `merge`, `create_or_replace` and `replace_table_with_data`, alongside
  the standard `error`, `append`, `overwrite` and `ignore`.
- **Delta Lake MERGE**: predefined merge types (upsert, deduplicating insert and others) and
  fully custom `WHEN MATCHED` / `WHEN NOT MATCHED` clauses.
- **Partition mapping**: works with static, time-window and multi-dimensional partitions,
  including mappings between assets that are partitioned differently.
- **Per-asset overrides**: change the write mode, schema mode, writer and commit properties,
  merge predicate and more through asset metadata, either at definition time or at runtime.
- **Selective reads**: column selection, row predicates and time travel (`table_version`)
  on inputs.
- **Lazy, streaming writes**: Polars `LazyFrame`s are streamed into the Delta writer without
  being collected into memory first.

## Packages

This repository publishes two libraries:

| Package | Description |
| --- | --- |
| [`dagster-delta`](https://pypi.org/project/dagster-delta/) | Delta Lake IO managers (Polars and PyArrow) and a `DeltaTableResource`. |
| [`dagster-unity-catalog-polars`](https://pypi.org/project/dagster-unity-catalog-polars/) | A read-only input manager that loads Databricks Unity Catalog tables into Polars through a SQL warehouse. |

## Quick example

```python
import dagster as dg
import polars as pl
from dagster_delta import DeltaLakePolarsIOManager, LocalConfig


@dg.asset(key_prefix=["sales"])  # stored at <root_uri>/sales/orders
def orders() -> pl.DataFrame:
    return pl.DataFrame({"order_id": [1, 2, 3], "amount": [10.0, 25.5, 7.25]})


@dg.asset(key_prefix=["sales"])  # stored at <root_uri>/sales/order_total
def order_total(orders: pl.DataFrame) -> pl.DataFrame:
    return orders.select(pl.col("amount").sum())


defs = dg.Definitions(
    assets=[orders, order_total],
    resources={
        "io_manager": DeltaLakePolarsIOManager(
            root_uri="/tmp/delta",
            storage_options=LocalConfig(),
        ),
    },
)
```

Head to [Getting started](getting-started.md) for installation and the full setup.
