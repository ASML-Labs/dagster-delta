# Partitioning

Partitioned Dagster assets are written to partitioned Delta tables. Each Dagster partition
corresponds to a value (or a time range) in a column of the table.

## `partition_expr`

Every partitioned asset needs a `partition_expr` in its definition metadata. It names the
column (or columns) that hold the partition values:

=== "Single dimension"

    ```python
    @dg.asset(
        partitions_def=dg.StaticPartitionsDefinition(["eu", "us"]),
        metadata={"partition_expr": "region"},
    )
    def sales(context: dg.AssetExecutionContext) -> pl.DataFrame: ...
    ```

=== "Multiple dimensions"

    ```python
    @dg.asset(
        partitions_def=dg.MultiPartitionsDefinition(
            {
                "date": dg.DailyPartitionsDefinition(start_date="2024-01-01"),
                "region": dg.StaticPartitionsDefinition(["eu", "us"]),
            },
        ),
        # Maps each partition dimension name to a column
        metadata={"partition_expr": {"date": "event_date", "region": "region"}},
    )
    def events(context: dg.AssetExecutionContext) -> pl.DataFrame: ...
    ```

The partition columns are also used as the Delta table's physical partition columns
(`partition_by`), and the asset's output must contain them.

## Supported column types

| Partitions definition | Column type | How partitions are matched |
| --- | --- | --- |
| Time window (daily, hourly, ...) | `date`, `timestamp`, `timestamp_ntz` | `col >= start AND col < end`. Timezone-aware windows are converted to UTC for `timestamp` columns. |
| Time window | `string` or integer | The window bounds are formatted with the partitions definition's `fmt` (for example `"%Y-%m-%d"`, or `"%Y%m%d"` for an integer column) and compared as a range. |
| Static / dynamic | `string` or integer | `col = 'value'` or `col IN (...)`. Values are cast to `int` for integer columns. |

Other column types (for example `boolean` or `double`) aren't supported as partition columns.

## Writing

With `overwrite` mode, only the partitions in the current run are replaced (see
[Write modes](write-modes.md#overwrite-and-partitions)). With `merge` mode, the merge is limited
to the target partitions (see [Merge](merge.md#merging-partitioned-assets)).

## Reading and partition mappings

When a downstream asset loads a partitioned upstream asset, only the upstream partitions that
Dagster maps to the downstream partition are read. Filters are pushed down to the Delta scan,
so other partitions are skipped. This works with
[partition mappings](https://docs.dagster.io/guides/build/partitions-and-backfills/partition-dependencies)
between assets that are partitioned differently. For example:

- A daily asset reading a `date × region` multi-partitioned asset receives every region for
  that day.
- A weekly asset reading a daily asset receives the seven days of the week, as a single range
  filter.
- An unpartitioned asset reading a partitioned asset receives the whole table.
- If a partition mapping resolves to no upstream partitions, the input is empty (0 rows). It
  never falls back to reading the whole table.

```python
@dg.asset(
    partitions_def=dg.DailyPartitionsDefinition(start_date="2024-01-01"),
    metadata={"partition_expr": "day"},
)
def daily_summary(events: pl.DataFrame) -> pl.DataFrame:
    # `events` contains the rows of every region for this day
    ...
```

!!! note "Multi-dimensional reads are per dimension"
    When several multi-dimensional partitions are loaded at once, one filter is built per
    dimension and the filters are combined with `AND`. Loading `(2024-01-01, eu)` and
    `(2024-01-02, us)` therefore reads both regions for both days. Time-window keys loaded
    together must be consecutive.

## Several assets writing to one table

Two assets can write different partitions of the same Delta table by sharing a `root_name`. See
[Table locations and naming](table-locations.md#sharing-a-table-between-assets-root_name).
