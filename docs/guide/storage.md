# Storage configuration

The IO managers and `DeltaTableResource` take a `storage_options` object that says which object
store to use and how to authenticate. Its fields map onto the
[delta-rs / object_store storage options](https://delta-io.github.io/delta-rs/integrations/object-storage/).
Fields left as `None` aren't sent, so delta-rs uses its own defaults and reads the provider's
standard environment variables (for example `AWS_ACCESS_KEY_ID` or `AZURE_STORAGE_ACCOUNT_NAME`).

## Local filesystem

```python
from dagster_delta import DeltaLakePolarsIOManager, LocalConfig

DeltaLakePolarsIOManager(root_uri="/data/delta", storage_options=LocalConfig())
```

## Amazon S3 (and S3-compatible stores)

```python
from dagster_delta import ClientConfig, DeltaLakePolarsIOManager, S3Config

DeltaLakePolarsIOManager(
    root_uri="s3://my-bucket/lake",
    storage_options=S3Config(
        region="eu-west-1",
        # access_key_id / secret_access_key / token can be omitted to use the AWS credential chain
    ),
)

# MinIO, lakeFS or any other S3-compatible endpoint
DeltaLakePolarsIOManager(
    root_uri="s3://my-bucket/lake",
    storage_options=S3Config(
        endpoint="http://localhost:9000",
        access_key_id="minio",
        secret_access_key="minio123",
        region="us-east-1",
    ),
    client_options=ClientConfig(allow_http=True),
)
```

!!! note "Concurrent writers on S3"
    Writing to the same Delta table from several processes on S3 can require a locking provider
    or extra settings, depending on your delta-rs version. Options that `S3Config` doesn't expose
    can be set as environment variables, which delta-rs reads directly. See the
    [delta-rs S3 documentation](https://delta-io.github.io/delta-rs/integrations/object-storage/s3/).

## Azure Blob Storage / ADLS Gen2

```python
from dagster_delta import AzureConfig, DeltaLakePolarsIOManager

DeltaLakePolarsIOManager(
    root_uri="abfss://container@account.dfs.core.windows.net/lake",
    storage_options=AzureConfig(
        account_name="account",
        # One of: account_key, sas_key, client_id/client_secret/tenant_id,
        # use_azure_cli=True, msi_* (managed identity), federated_token_file, token
        use_azure_cli=True,
    ),
)
```

## Google Cloud Storage

```python
from dagster_delta import DeltaLakePolarsIOManager, GcsConfig

DeltaLakePolarsIOManager(
    root_uri="gs://my-bucket/lake",
    storage_options=GcsConfig(service_account="/secrets/sa.json"),
)
```

## HTTP client options

`client_options` accepts a `ClientConfig` and applies to every provider. It covers timeouts,
retries, proxies, TLS behaviour and HTTP/2 settings:

```python
from dagster_delta import BackoffConfig, ClientConfig

ClientConfig(
    timeout="120s",
    connect_timeout="10s",
    max_retries=5,
    retry_timeout="5m",
    backoff_config=BackoffConfig(init_backoff="100ms", max_backoff="15s", base=2.0),
    proxy_url="http://proxy.internal:3128",
    http2_keep_alive_interval=10,  # seconds; serialized as "10s"
)
```

## Using secrets from the environment

Storage configs are Dagster `Config` classes, so you can use `dg.EnvVar` to keep secrets out of
your code and out of the Dagster UI:

```python
import dagster as dg
from dagster_delta import AzureConfig

AzureConfig(
    account_name="account",
    client_id=dg.EnvVar("AZURE_CLIENT_ID"),
    client_secret=dg.EnvVar("AZURE_CLIENT_SECRET"),
    tenant_id=dg.EnvVar("AZURE_TENANT_ID"),
)
```

The [API reference](../reference/dagster-delta.md#storage-configuration) lists every field of
each config class.
