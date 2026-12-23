# Getting started

## Installation

=== "uv"

    ```bash
    # Polars IO manager (recommended)
    uv add "dagster-delta[polars]"

    # PyArrow IO manager only
    uv add dagster-delta
    ```

=== "pip"

    ```bash
    # Polars IO manager (recommended)
    pip install "dagster-delta[polars]"

    # PyArrow IO manager only
    pip install dagster-delta
    ```

`dagster-delta` requires Python 3.11+, `dagster>=1.13,<2` and `deltalake>=1.3`.
`DeltaLakePolarsIOManager` is only importable when Polars is installed (the `polars` extra).

## Choosing an IO manager

| IO manager | Output types you can return | Input types you can load |
| --- | --- | --- |
| `DeltaLakePolarsIOManager` | `pl.DataFrame`, `pl.LazyFrame`, plus every Arrow type below | Same as output. Defaults to `pl.DataFrame` when the input has no type annotation |
| `DeltaLakePyarrowIOManager` | `pyarrow.Table`, `pyarrow.RecordBatchReader`, `arro3.core.Table`, `arro3.core.RecordBatchReader` | Same as output. Defaults to `pyarrow.Table` when the input has no type annotation (`arro3.core.Table` if PyArrow isn't installed) |

The type annotation on an asset's input decides what gets loaded. With the Polars IO manager,
annotating an input as `pl.LazyFrame` gives you a lazy scan of the Delta table.

!!! tip "Lazy, streaming writes"
    When an asset returns a `pl.LazyFrame`, the Polars IO manager runs it with Polars'
    streaming engine (`maintain_order=False` by default) and sends the record batches straight to
    the Delta writer. Data larger than memory can be written this way without ever being
    collected. Because parallel streaming morsels are written as they complete, row order is not
    guaranteed unless you set `metadata={"maintain_order": True}` on the asset (or return a
    collected `pl.DataFrame`).

## A first pipeline

```python
import dagster as dg
import polars as pl
from dagster_delta import DeltaLakePolarsIOManager, LocalConfig, WriteMode


@dg.asset(key_prefix=["raw"])
def customers() -> pl.DataFrame:
    return pl.DataFrame({"id": [1, 2], "name": ["Ada", "Grace"]})


@dg.asset(key_prefix=["clean"])
def customer_names(customers: pl.LazyFrame) -> pl.LazyFrame:
    return customers.select(pl.col("name").str.to_uppercase())


defs = dg.Definitions(
    assets=[customers, customer_names],
    resources={
        "io_manager": DeltaLakePolarsIOManager(
            root_uri="/tmp/delta",  # or s3://bucket/path, abfss://..., gs://...
            storage_options=LocalConfig(),
            mode=WriteMode.overwrite,  # default
        ),
    },
)
```

Materializing both assets creates two Delta tables:

```text
/tmp/delta/raw/customers
/tmp/delta/clean/customer_names
```

By default an asset's key prefix becomes the *schema* (a folder) and the last part of its key
becomes the table name. See [Table locations and naming](guide/table-locations.md) for how to
change this.

## IO manager configuration

All options of the IO manager:

| Option | Default | Description |
| --- | --- | --- |
| `root_uri` | *required* | Base location where Delta tables are stored. |
| `storage_options` | *required* | One of `LocalConfig`, `S3Config`, `AzureConfig`, `GcsConfig`. See [Storage configuration](guide/storage.md). |
| `client_options` | `None` | HTTP client settings (`ClientConfig`): timeouts, retries, proxy and so on. |
| `mode` | `overwrite` | Default [write mode](guide/write-modes.md). |
| `schema_mode` | `None` | `"merge"` to add new columns to the table schema, `"overwrite"` to replace it. |
| `merge_config` | `None` | Required when `mode="merge"`. See [Merge](guide/merge.md). |
| `table_config` | `None` | Delta table properties (for example `delta.enableChangeDataFeed`) set when the table is created. |
| `schema` | `None` | Force every table into this schema (folder) instead of using the asset key prefix. |
| `writer_properties` | `None` | Parquet writer properties passed to delta-rs, for example `{"compression": "ZSTD"}`. |
| `commit_properties` | `None` | Commit properties passed to delta-rs, for example `{"custom_metadata": {...}}`. |
| `parquet_read_options` | `None` | **Deprecated** and ignored since `deltalake>=1.0`. |

Most of these can also be set per asset. See [Metadata overrides](guide/metadata.md).

## Output metadata

Every materialization records the following metadata in Dagster:

- `table_uri`: full path of the Delta table
- `table_version`: Delta table version after the write
- `dagster/column_schema`: column names and types
- `num_rows_in_source`: row count (Polars `DataFrame` outputs only)
- `num_output_rows` and `merge_stats`: for `merge` writes
- `lakefs_link`: a link to the table in the lakeFS UI, for `lakefs://` URIs that have an `endpoint` storage option

## Working with a table directly

To use the `deltalake.DeltaTable` API directly (history, vacuum, optimize, ...), use
`DeltaTableResource`:

```python
import dagster as dg
from dagster_delta import DeltaTableResource, S3Config


@dg.asset
def compact_orders(orders_table: DeltaTableResource) -> None:
    orders_table.load().optimize.compact()


defs = dg.Definitions(
    assets=[compact_orders],
    resources={
        "orders_table": DeltaTableResource(
            url="s3://bucket/sales/orders",
            storage_options=S3Config(region="eu-west-1"),
        ),
    },
)
```
