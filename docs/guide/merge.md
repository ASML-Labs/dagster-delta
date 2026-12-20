# Merge

With `mode="merge"`, outputs are written with a Delta Lake
[`MERGE`](https://delta-io.github.io/delta-rs/usage/merging-tables/): the asset's output is
the **source** and the existing Delta table is the **target**. If the target table doesn't exist
yet, it is created first.

A merge needs a `MergeConfig`:

| Field | Description |
| --- | --- |
| `merge_type` | One of the predefined `MergeType`s, or `custom`. |
| `predicate` | SQL condition that matches source rows to target rows, for example `s.id = t.id`. Can be overridden per asset with the `merge_predicate` metadata key. |
| `source_alias` / `target_alias` | Aliases used in the predicate. **`target_alias` is required for partitioned assets.** |
| `error_on_type_mismatch` | Raise if source and target column types differ (default `True`). |
| `merge_operations_config` | The clauses to run, for `merge_type="custom"` only. |

## Predefined merge types

| `MergeType` | Clauses executed |
| --- | --- |
| `deduplicate_insert` | `WHEN NOT MATCHED THEN INSERT *`: inserts only rows that don't exist yet. |
| `update_only` | `WHEN MATCHED THEN UPDATE *`: updates existing rows and never inserts. |
| `upsert` | `WHEN MATCHED THEN UPDATE *` + `WHEN NOT MATCHED THEN INSERT *` |
| `replace_and_delete_unmatched` | `WHEN MATCHED THEN UPDATE *` + `WHEN NOT MATCHED BY SOURCE THEN DELETE`: target rows missing from the source are deleted. |
| `custom` | Whatever is defined in `MergeOperationsConfig`. |

```python
import dagster as dg
import polars as pl
from dagster_delta import DeltaLakePolarsIOManager, MergeConfig, MergeType, S3Config, WriteMode


@dg.asset(key_prefix=["crm"])
def customers() -> pl.DataFrame: ...


defs = dg.Definitions(
    assets=[customers],
    resources={
        "io_manager": DeltaLakePolarsIOManager(
            root_uri="s3://bucket/lake",
            storage_options=S3Config(),
            mode=WriteMode.merge,
            merge_config=MergeConfig(
                merge_type=MergeType.upsert,
                predicate="s.id = t.id",
                source_alias="s",
                target_alias="t",
            ),
        ),
    },
)
```

Usually only some assets need a merge. In that case, give the merging IO manager its own
resource key and point those assets at it with `io_manager_key="..."`. Alternatively, keep a
single IO manager that has a `merge_config` and switch individual assets with
`metadata={"mode": "merge"}`. The `merge_config` is only used when the resolved mode is `merge`.

## Per-asset merge predicates

The merge predicate is usually specific to a table. Set it on the asset instead of the IO
manager:

```python
@dg.asset(metadata={"merge_predicate": "s.order_id = t.order_id AND s.line = t.line"})
def order_lines() -> pl.DataFrame: ...
```

## Custom merges

`merge_type=MergeType.custom` gives full control over the clauses through
`MergeOperationsConfig`. Each field takes a list of clauses:

| Field | Clause | Clause fields |
| --- | --- | --- |
| `when_matched_update` | `WHEN MATCHED [AND predicate] THEN UPDATE SET ...` | `updates`, `predicate` |
| `when_matched_update_all` | `WHEN MATCHED [AND predicate] THEN UPDATE *` | `predicate`, `except_cols` |
| `when_matched_delete` | `WHEN MATCHED [AND predicate] THEN DELETE` | `predicate` |
| `when_not_matched_insert` | `WHEN NOT MATCHED [AND predicate] THEN INSERT (...)` | `updates`, `predicate` |
| `when_not_matched_insert_all` | `WHEN NOT MATCHED [AND predicate] THEN INSERT *` | `predicate`, `except_cols` |
| `when_not_matched_by_source_update` | `WHEN NOT MATCHED BY SOURCE [AND predicate] THEN UPDATE SET ...` | `updates`, `predicate` |
| `when_not_matched_by_source_delete` | `WHEN NOT MATCHED BY SOURCE [AND predicate] THEN DELETE` | `predicate` |

`updates` maps target columns to SQL expressions, for example
`{"price": "s.price", "updated_at": "current_timestamp()"}`.

```python
from dagster_delta import (
    MergeConfig,
    MergeOperationsConfig,
    MergeType,
    WhenMatchedDelete,
    WhenMatchedUpdateAll,
    WhenNotMatchedInsertAll,
)

MergeConfig(
    merge_type=MergeType.custom,
    predicate="s.id = t.id",
    source_alias="s",
    target_alias="t",
    merge_operations_config=MergeOperationsConfig(
        when_matched_delete=[WhenMatchedDelete(predicate="s.is_deleted")],
        when_matched_update_all=[WhenMatchedUpdateAll(except_cols=["created_at"])],
        when_not_matched_insert_all=[WhenNotMatchedInsertAll(predicate="NOT s.is_deleted")],
    ),
)
```

### Clause evaluation order

Delta Lake evaluates the clauses of each category (`WHEN MATCHED`, `WHEN NOT MATCHED` and
`WHEN NOT MATCHED BY SOURCE`) in order, and the first matching clause wins. To stop a catch-all
clause from hiding a more specific one, `dagster-delta` registers them in this order:

1. Clauses **with** a `predicate` before clauses without one.
2. Within `WHEN MATCHED`, deletes before updates (`when_matched_delete`, then
   `when_matched_update`, then `when_matched_update_all`). The same applies to
   `WHEN NOT MATCHED BY SOURCE`.
3. Clauses within a single list keep the order you gave them.

### Per-asset operations

`merge_operations_config` can also be set as asset metadata (pass a plain dict):

```python
@dg.asset(
    metadata={
        "merge_operations_config": MergeOperationsConfig(
            when_not_matched_insert_all=[WhenNotMatchedInsertAll()],
            when_matched_update_all=[WhenMatchedUpdateAll()],
        ).model_dump(),
    },
)
def prices() -> pl.DataFrame: ...
```

## Merging partitioned assets

When a partitioned asset is merged, `dagster-delta` adds the partition filter to the merge
predicate, using the target alias (for example `(s.id = t.id) AND (t.region = 'eu')`).
This is why `target_alias` is required for partitioned assets. It has two effects:

- Only the target partitions being materialized are scanned, which keeps large merges fast.
- `WHEN NOT MATCHED BY SOURCE` clauses (including `replace_and_delete_unmatched`) are limited
  to the materialized partitions. Rows in other partitions are never deleted or updated.

## Merge metadata

After a merge, the output metadata includes `num_output_rows` and the full `merge_stats` returned
by delta-rs (rows inserted, updated, deleted, and so on).
