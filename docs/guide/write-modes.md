# Write modes

The write mode controls what happens when an asset's output is written to its Delta table.
Set a default on the IO manager with `mode=` and override it per asset through
[metadata](metadata.md).

| Mode | Behaviour |
| --- | --- |
| `error` | Fail if the table already exists. |
| `append` | Append the rows to the table. |
| `overwrite` | Replace the table's data. **For partitioned assets only the partitions being materialized are replaced** (see below). This is the default. |
| `ignore` | Do nothing if the table already exists. |
| `merge` | Run a Delta Lake `MERGE` using `merge_config`. See [Merge](merge.md). |
| `create_or_replace` | DDL only: replace the table's schema, partitioning and table configuration, leaving an **empty** table. Any rows returned by the asset are discarded and a warning is logged. |
| `replace_table_with_data` | Like `create_or_replace`, then write the returned rows into the new table. |

```python
from dagster_delta import DeltaLakePolarsIOManager, LocalConfig, WriteMode

DeltaLakePolarsIOManager(
    root_uri="/data/delta",
    storage_options=LocalConfig(),
    mode=WriteMode.append,  # or the string "append"
)
```

## Overwrite and partitions

When a partitioned asset is materialized with `overwrite`, `dagster-delta` passes delta-rs a
predicate that matches only the partitions in the run (for example
`region = 'eu'` or `date >= '2024-01-01' AND date < '2024-01-02'`). Other partitions are left
untouched. This makes backfills and reruns idempotent.

## Schema evolution

Use `schema_mode` alongside `append` or `overwrite` to allow schema changes:

- `schema_mode="merge"`: new columns are added to the table schema.
- `schema_mode="overwrite"`: the table schema is replaced (use with `overwrite`).

```python
@dg.asset(metadata={"mode": "append", "schema_mode": "merge"})
def events() -> pl.DataFrame: ...
```

## Changing a table's definition

Partitioning, for example, can't be changed through a normal write. To migrate a table:

- **`replace_table_with_data`**: replaces the table definition and writes the new data in a single
  run. Use it when one materialization produces the complete table.
- **`create_or_replace`**: only resets the table definition. Use it as a one-off step before
  backfilling partitions with your normal write mode.

Both modes create a new table version. Older versions remain available through
[time travel](reading.md#time-travel) until they are vacuumed.

!!! warning
    `create_or_replace` never writes data, even if your asset returns rows. Use
    `replace_table_with_data` if you want the rows written.

!!! warning "Partitioned assets"
    Both modes replace the **whole** table, not just the partition being materialized.
    Running `replace_table_with_data` for a single partition leaves a table that contains only
    that partition.
