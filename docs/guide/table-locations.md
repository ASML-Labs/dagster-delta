# Table locations and naming

Each output is stored at:

```text
<root_uri>/<schema>/<table>
```

## Table name

By default the table is named after the last part of the asset key (for ops, the output name).
Set `root_name` in the definition metadata to use a different name.

## Schema

The schema is the first of the following that is set:

1. The asset's `schema` definition metadata
2. The IO manager's `schema` config
3. The asset key prefix (the second-to-last part of the key)
4. `public`

```python
@dg.asset(key_prefix=["bronze"])  # <root_uri>/bronze/orders
def orders() -> pl.DataFrame: ...


@dg.asset(key_prefix=["bronze"], metadata={"schema": "archive"})  # <root_uri>/archive/old_orders
def old_orders() -> pl.DataFrame: ...


@dg.asset  # <root_uri>/public/lookup
def lookup() -> pl.DataFrame: ...


@dg.op(out={"result": dg.Out(metadata={"schema": "ops"})})  # <root_uri>/ops/result
def make_result() -> pl.DataFrame: ...
```

## Sharing a table between assets (`root_name`)

Sometimes a single table is best produced by several assets, each covering a different subset of
partitions. Their logic or upstream dependencies may differ too much to fit in one asset. Give
the assets the same `root_name` and they all write to one Delta table:

```python
import dagster as dg
import polars as pl


@dg.asset(
    partitions_def=dg.StaticPartitionsDefinition(["a", "b"]),
    metadata={"partition_expr": "foo", "root_name": "asset_partitioned"},
)
def asset_partitioned_1(upstream_1: pl.DataFrame, upstream_2: pl.DataFrame) -> pl.DataFrame: ...


@dg.asset(
    partitions_def=dg.StaticPartitionsDefinition(["c", "d"]),
    metadata={"partition_expr": "foo", "root_name": "asset_partitioned"},
)
def asset_partitioned_2(upstream_3: pl.DataFrame, upstream_4: pl.DataFrame) -> pl.DataFrame: ...
```

```text
                 {static_partition_def: [a,b]}
┌───────────┐
│upstream 1 ├─┐ ┌────────────────────────┐
└───────────┘ │ │                        │            write to storage on partition (a,b)
┌───────────┐ └─►   asset_partitioned_1  ├──────────────────────┐
│upstream 2 ├───►                        │                      │
└───────────┘   └────────────────────────┘       ┌──────────────▼──────────────────┐
                                                 │                     partitions  │
                                                 │  asset_partitioned:             │
                                                 │                     [a,b,c,d]   │
┌───────────┐   ┌────────────────────────┐       └──────────────▲──────────────────┘
│upstream 3 ├──┐│                        │                      │
└───────────┘  └►   asset_partitioned_2  │                      │
┌───────────┐ ┌─►                        ├──────────────────────┘
│upstream 4 ├─┘ └────────────────────────┘            write to storage on partition (c,d)
└───────────┘
                 {static_partition_def: [c,d]}
```

Because `overwrite` only replaces the partitions being materialized, the two assets don't
overwrite each other's data.
