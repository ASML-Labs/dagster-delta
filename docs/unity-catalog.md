# Unity Catalog (Polars)

`dagster-unity-catalog-polars` provides `DatabricksUnityCatalogInputManager`, a **read-only**
IO manager. It loads Databricks Unity Catalog tables into Polars by running a query on a
Databricks SQL warehouse. Use it to bring tables managed in Databricks into Dagster pipelines as
upstream inputs.

## Installation

```bash
uv add dagster-unity-catalog-polars
# or: pip install dagster-unity-catalog-polars
```

## Configuration

The IO manager takes three arguments:

| Argument | Description |
| --- | --- |
| `token_generator` | A callable that returns a Databricks access token. It is called **every time an input is loaded**, so it should return a fresh (non-cached) or still-valid token, for example by wrapping the Databricks SDK or your OAuth client. |
| `server_hostname` | Hostname of your Databricks workspace, for example `adb-123456789.0.azuredatabricks.net`. |
| `endpoint` | HTTP path of the SQL warehouse, for example `/sql/1.0/warehouses/abc123`. |

## Usage

Declare each Unity Catalog table as an external asset (`dg.AssetSpec`) whose metadata contains
`catalog`, `schema` and `table`, and set its IO manager to the Unity Catalog input manager.
Downstream assets then receive the table as a Polars `DataFrame` or `LazyFrame`:

```python
import dagster as dg
import polars as pl
from databricks.sdk import WorkspaceClient
from dagster_unity_catalog_polars import DatabricksUnityCatalogInputManager

workspace = WorkspaceClient()  # picks up auth from the environment / .databrickscfg


def get_token() -> str:
    return workspace.config.authenticate()["Authorization"].removeprefix("Bearer ")


sales = dg.AssetSpec(
    "sales",
    metadata={"catalog": "main", "schema": "finance", "table": "sales"},
).with_io_manager_key("unity_catalog")


@dg.asset(
    ins={"sales": dg.AssetIn(metadata={"columns": ["region", "amount"], "predicate": "amount > 0"})}
)
def revenue_by_region(sales: pl.DataFrame) -> pl.DataFrame:
    return sales.group_by("region").agg(pl.col("amount").sum())


defs = dg.Definitions(
    assets=[sales, revenue_by_region],
    resources={
        "unity_catalog": DatabricksUnityCatalogInputManager(
            token_generator=get_token,
            server_hostname="adb-123456789.0.azuredatabricks.net",
            endpoint="/sql/1.0/warehouses/abc123",
        ),
    },
)
```

This loads `sales` with:

```sql
SELECT `region`, `amount` FROM `main`.`finance`.`sales` WHERE amount > 0
```

## Metadata

Upstream asset metadata (on the `AssetSpec`):

| Key | Required | Description |
| --- | --- | --- |
| `catalog` | yes | Unity Catalog catalog name. |
| `schema` | yes | Schema name. |
| `table` | yes | Table name. |
| `partition_expr` | for partitioned assets | Column that holds the partition key. |
| `columns`, `predicate` | no | Defaults for every consumer of this table. |

Input metadata (on `dg.AssetIn`) is merged over the upstream metadata:

| Key | Description |
| --- | --- |
| `columns` | Select only these columns. |
| `predicate` | SQL `WHERE` condition. |

## Partitions

Give the `AssetSpec` a `partitions_def` and a `partition_expr`. Partitioned consumers then read
only the rows of their partition keys:

```python
sales = dg.AssetSpec(
    "sales",
    partitions_def=dg.StaticPartitionsDefinition(["eu", "us"]),
    metadata={"catalog": "main", "schema": "finance", "table": "sales", "partition_expr": "region"},
).with_io_manager_key("unity_catalog")
```

Partition keys are compared as **string literals**: `` `region` = 'eu' `` or
`` `region` IN ('eu', 'us') ``, combined with any `predicate` using `AND`.
If the partition mapping gives no upstream partitions, the filter is `FALSE` and the input has no rows.

## Debugging with a row limit

`DebugDatabricksUnityCatalogInputManager` takes the same arguments plus `limit`
(default `10_000`) and appends `LIMIT <limit>` to every query. Use it in local or development
environments to avoid pulling full tables:

```python
from dagster_unity_catalog_polars import DebugDatabricksUnityCatalogInputManager

DebugDatabricksUnityCatalogInputManager(
    token_generator=get_token,
    server_hostname="adb-123456789.0.azuredatabricks.net",
    endpoint="/sql/1.0/warehouses/abc123",
    limit=1_000,
)
```

!!! note
    This IO manager only reads. If you assign it to an asset that produces output, materializing
    that asset raises `NotImplementedError`. To write Delta tables, use the `dagster-delta`
    IO managers.
