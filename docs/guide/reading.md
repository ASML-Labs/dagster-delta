# Reading inputs

When an asset or op takes an upstream asset as input, the IO manager runs a SQL query against
the Delta table:

```sql
SELECT <columns> FROM <table> WHERE <partition filter> AND (<predicate>)
```

The query is logged at `INFO` level so you can check what was read. Use the input's metadata
to control it, on `dg.AssetIn` for assets or `dg.In` for ops. These options work with both the
Polars and the PyArrow IO manager.

## Selecting columns

```python
@dg.asset(ins={"orders": dg.AssetIn(metadata={"columns": ["order_id", "amount"]})})
def revenue(orders: pl.DataFrame) -> pl.DataFrame: ...
```

## Filtering rows

`predicate` is a SQL expression that is pushed down to the scan. On partitioned assets it is
combined with the partition filter using `AND`, and wrapped in parentheses so an `OR` in your
predicate can't escape the partition filter.

```python
@dg.asset(
    ins={
        "orders": dg.AssetIn(metadata={"predicate": "status IN ('paid', 'shipped') AND amount > 0"})
    },
)
def paid_orders(orders: pl.DataFrame) -> pl.DataFrame: ...
```

## Time travel

Use `table_version` to load a specific version of the Delta table:

```python
@dg.asset(ins={"orders": dg.AssetIn(metadata={"table_version": 12})})
def orders_snapshot(orders: pl.DataFrame) -> pl.DataFrame: ...
```

Each materialization records the table version it produced in the `table_version` output
metadata.

## Lazy loading

With the Polars IO manager, annotating an input as `pl.LazyFrame` returns a lazy scan. The
column selection, predicate and partition filters are applied as part of the lazy query, and
nothing is read until you collect:

```python
@dg.asset
def big_aggregate(events: pl.LazyFrame) -> pl.LazyFrame:
    return events.group_by("region").agg(pl.len())
```

Returning the `LazyFrame` streams the result into the output table. See
[Getting started](../getting-started.md#choosing-an-io-manager).
