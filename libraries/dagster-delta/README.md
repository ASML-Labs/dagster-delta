# dagster-delta

[![PyPI](https://img.shields.io/pypi/v/dagster-delta)](https://pypi.org/project/dagster-delta/)
[![Docs](https://img.shields.io/badge/docs-asml--labs.github.io-blue)](https://asml-labs.github.io/dagster-delta/)

Delta Lake IO managers for [Dagster](https://dagster.io/), with support for Polars and PyArrow.
Built on [delta-rs](https://delta-io.github.io/delta-rs/), so no Spark or JVM is needed.
Originally forked from `dagster-deltalake`.

**📖 Documentation: https://asml-labs.github.io/dagster-delta/**

- Write modes: `error`, `append`, `overwrite` (partition-aware), `ignore`, `merge`,
  `create_or_replace` and `replace_table_with_data`
- Delta Lake MERGE with predefined types (upsert, deduplicate insert, ...) or fully custom clauses
- Static, time-window and multi-dimensional partitions, including partition mappings
- Per-asset overrides through definition or runtime metadata
- Column selection, row predicates and time travel on inputs
- Streaming writes from Polars `LazyFrame`s

## Installation

```bash
pip install "dagster-delta[polars]"   # Polars + PyArrow IO managers
pip install dagster-delta             # PyArrow IO manager only
```

## Quick example

```python
import dagster as dg
import polars as pl
from dagster_delta import DeltaLakePolarsIOManager, S3Config


@dg.asset(key_prefix=["sales"])  # stored at s3://bucket/lake/sales/orders
def orders() -> pl.DataFrame:
    return pl.DataFrame({"order_id": [1, 2, 3], "amount": [10.0, 25.5, 7.25]})


defs = dg.Definitions(
    assets=[orders],
    resources={
        "io_manager": DeltaLakePolarsIOManager(
            root_uri="s3://bucket/lake",
            storage_options=S3Config(region="eu-west-1"),
        ),
    },
)
```

See the [documentation](https://asml-labs.github.io/dagster-delta/) for storage configuration,
write modes, merges, partitioning and metadata overrides.

## Packages in this repository

| Package | Description |
| --- | --- |
| [`dagster-delta`](https://pypi.org/project/dagster-delta/) | Delta Lake IO managers (Polars and PyArrow) and a `DeltaTableResource`. |
| [`dagster-unity-catalog-polars`](https://pypi.org/project/dagster-unity-catalog-polars/) | Read-only input manager that loads Databricks Unity Catalog tables into Polars. |

## Contributing

See [CONTRIBUTING.MD](https://github.com/ASML-Labs/dagster-delta/blob/main/CONTRIBUTING.MD).
