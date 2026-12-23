# Metadata overrides

The IO manager config sets defaults for every asset. Individual assets can override them through
**definition metadata** (in `@dg.asset(metadata=...)`) or **runtime metadata** (by calling
`context.add_output_metadata(...)` while the asset runs).

## Resolution order

For each write option, the first value found wins:

1. Runtime metadata (`context.add_output_metadata`)
2. Definition metadata (`@dg.asset(metadata=...)`)
3. IO manager configuration

```python
@dg.asset(io_manager_key="delta", metadata={"mode": "append"})
def my_asset(context: dg.AssetExecutionContext) -> pl.DataFrame:
    if context.run.tags.get("full_refresh") == "true":
        # Overrides the definition metadata for this run only
        context.add_output_metadata({"mode": "overwrite", "schema_mode": "overwrite"})
    ...
```

## Output (write) keys

| Key | Overrides | Example value |
| --- | --- | --- |
| `mode` | `mode` | `"append"` |
| `schema_mode` | `schema_mode` | `"merge"` |
| `writer_properties` | `writer_properties` | `{"compression": "ZSTD"}` |
| `commit_properties` | `commit_properties` | `{"custom_metadata": {"owner": "data-team"}}` |
| `merge_predicate` | `merge_config.predicate` | `"s.id = t.id"` |
| `merge_operations_config` | `merge_config.merge_operations_config` | `MergeOperationsConfig(...).model_dump()` |
| `table_configuration` | Merged into `table_config` (metadata wins on conflicts) | `{"delta.enableChangeDataFeed": "true"}` |
| `maintain_order` | Preserves row order when streaming a Polars `LazyFrame` (`False` by default; `DeltaLakePolarsIOManager` only) | `True` |

The following keys are read from definition metadata only:

| Key | Purpose |
| --- | --- |
| `partition_expr` | Partition column(s). See [Partitioning](partitioning.md). |
| `schema` | Schema (folder) of the table. See [Table locations](table-locations.md). |
| `root_name` | Table name, instead of the asset name. See [Table locations](table-locations.md#sharing-a-table-between-assets-root_name). |

### Examples

```python
# Enable change data feed on this table only
@dg.asset(metadata={"table_configuration": {"delta.enableChangeDataFeed": "true"}})
def customers() -> pl.DataFrame: ...


# Tag the commit with custom metadata
@dg.asset(metadata={"commit_properties": {"custom_metadata": {"owner": "John Doe"}}})
def invoices() -> pl.DataFrame: ...


# Use a different compression for this table
@dg.asset(metadata={"writer_properties": {"compression": "SNAPPY"}})
def clicks() -> pl.DataFrame: ...


# Add new columns to the table schema as they appear
@dg.asset(metadata={"mode": "append", "schema_mode": "merge"})
def raw_events() -> pl.DataFrame: ...
```

!!! note
    Delta table properties (`table_config` / `table_configuration`) are applied when the table
    is created. To change them on an existing table, recreate it with
    [`create_or_replace` or `replace_table_with_data`](write-modes.md#changing-a-tables-definition),
    or use `DeltaTableResource` and the delta-rs `alter` API.

## Input (read) keys

Set these on `dg.AssetIn(metadata=...)` / `dg.In(metadata=...)`:

| Key | Purpose |
| --- | --- |
| `columns` | Load only these columns. |
| `predicate` | SQL row filter pushed down to the scan. |
| `table_version` | Load a specific table version (time travel). |

See [Reading inputs](reading.md).
