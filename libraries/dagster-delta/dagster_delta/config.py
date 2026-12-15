from enum import StrEnum
from typing import Literal

from dagster import Config


def _to_str_dict(dictionary: dict) -> dict[str, str]:
    """Filters dict of None values and casts other values to str."""
    return {key: str(value) for key, value in dictionary.items() if value is not None}


class LocalConfig(Config):
    """Storage configuration for local object store."""

    provider: Literal["local"] = "local"

    def str_dict(self) -> dict[str, str]:
        """Storage options as str dict."""
        # Exclude `provider`, which is only used as a Dagster/Pydantic union discriminator
        # and is not a valid object_store storage option.
        return _to_str_dict(self.model_dump(exclude={"provider"}))


class AzureConfig(Config):
    """Storage configuration for Microsoft Azure Blob or ADLS Gen 2 object store."""

    provider: Literal["azure"] = "azure"

    account_name: str | None = None
    """Storage account name"""

    client_id: str | None = None
    """Client ID for ID / secret based authentication."""

    client_secret: str | None = None
    """Client secret for ID / secret based authentication."""

    tenant_id: str | None = None
    """Tenant ID for ID / secret based authentication."""

    federated_token_file: str | None = None
    """File containing federated credential token"""

    account_key: str | None = None
    """Storage account master key"""

    sas_key: str | None = None
    """Shared access signature"""

    token: str | None = None
    """Hard-coded bearer token"""

    use_azure_cli: bool | None = None
    """Use azure cli for acquiring access token"""

    use_fabric_endpoint: bool | None = None
    """Use object store with url scheme account.dfs.fabric.microsoft.com"""

    msi_resource_id: str | None = None
    """Msi resource id for use with managed identity authentication."""

    msi_endpoint: str | None = None
    """Endpoint to request a imds managed identity token."""

    container_name: str | None = None
    """Storage container name"""

    def str_dict(self) -> dict[str, str]:
        """Storage options as str dict."""
        # Exclude `provider`, which is only used as a Dagster/Pydantic union discriminator
        # and is not a valid object_store storage option.
        return _to_str_dict(self.model_dump(exclude={"provider"}))


class S3Config(Config):
    """Storage configuration for Amazon Web Services (AWS) S3 object store."""

    provider: Literal["s3"] = "s3"

    access_key_id: str | None = None
    """AWS access key ID"""

    secret_access_key: str | None = None
    """AWS access key secret"""

    region: str | None = None
    """AWS region"""

    bucket: str | None = None
    """Storage bucket name"""

    endpoint: str | None = None
    """Sets custom endpoint for communicating with S3."""

    token: str | None = None
    """Token to use for requests (passed to underlying provider)"""

    imdsv1_fallback: bool | None = None
    """Allow fall back to ImdsV1"""

    virtual_hosted_style_request: bool | None = None
    """Bucket is hosted under virtual-hosted-style URL"""

    unsigned_payload: bool | None = None
    """Avoid computing payload checksum when calculating signature."""

    checksum: str | None = None
    """Set the checksum algorithm for this client."""

    metadata_endpoint: str | None = None
    """Instance metadata endpoint URL for fetching credentials"""

    container_credentials_relative_uri: str | None = None
    """Set the container credentials relative URI

    https://docs.aws.amazon.com/AmazonECS/latest/developerguide/task-iam-roles.html
    """

    def str_dict(self) -> dict[str, str]:
        """Storage options as str dict."""
        # Exclude `provider`, which is only used as a Dagster/Pydantic union discriminator
        # and is not a valid object_store storage option.
        return _to_str_dict(self.model_dump(exclude={"provider"}))


class GcsConfig(Config):
    """Storage configuration for Google Cloud Storage object store."""

    provider: Literal["gcs"] = "gcs"

    service_account: str | None = None
    """Path to the service account file"""

    service_account_key: str | None = None
    """The serialized service account key."""

    bucket: str | None = None
    """Bucket name"""

    application_credentials: str | None = None
    """Application credentials path"""

    def str_dict(self) -> dict[str, str]:
        """Storage options as str dict."""
        # Exclude `provider`, which is only used as a Dagster/Pydantic union discriminator
        # and is not a valid object_store storage option.
        return _to_str_dict(self.model_dump(exclude={"provider"}))


class BackoffConfig(Config):
    """Configuration for exponential back off https://docs.rs/object_store/latest/object_store/struct.BackoffConfig.html"""

    init_backoff: str | None = None
    """The initial backoff duration"""

    max_backoff: str | None = None
    """The maximum backoff duration"""

    base: float | None = None
    """The multiplier to use for the next backoff duration"""


class ClientConfig(Config):
    """Configuration for http client interacting with storage APIs."""

    allow_http: bool | None = None
    """Allow non-TLS, i.e. non-HTTPS connections"""

    allow_invalid_certificates: bool | None = None
    """Skip certificate validation on https connections.

    ## Warning

    You should think very carefully before using this method.
    If invalid certificates are trusted, any certificate for any site will be trusted for use.
    This includes expired certificates. This introduces significant vulnerabilities,
    and should only be used as a last resort or for testing
    """

    connect_timeout: str | None = None
    """Timeout for only the connect phase of a Client"""

    default_content_type: str | None = None
    """default CONTENT_TYPE for uploads"""

    http1_only: bool | None = None
    """Only use http1 connections"""

    http2_keep_alive_interval: int | None = None
    """Interval in seconds for HTTP2 Ping frames sent to keep a connection alive.

    Serialized with an `s` suffix (e.g. `10` -> `"10s"`) because Rust `object_store` expects a duration string.
    """

    http2_keep_alive_timeout: int | None = None
    """Timeout in seconds for receiving an acknowledgement of the keep-alive ping.

    Serialized with an `s` suffix (e.g. `20` -> `"20s"`) because Rust `object_store` expects a duration string.
    """

    http2_keep_alive_while_idle: bool | None = None
    """Enable HTTP2 keep alive pings for idle connections"""

    http2_only: bool | None = None
    """Only use http2 connections"""

    pool_idle_timeout: str | None = None
    """The pool max idle timeout

    This is the length of time an idle connection will be kept alive
    """

    pool_max_idle_per_host: int | None = None
    """maximum number of idle connections per host"""

    proxy_url: str | None = None
    """HTTP proxy to use for requests"""

    timeout: str | None = None
    """Request timeout, e.g. 10s, 60s

    The timeout is applied from when the request starts connecting until the response body has finished
    """

    user_agent: str | None = None
    """User-Agent header to be used by this client"""

    OBJECT_STORE_CONCURRENCY_LIMIT: str | None = None
    """The number of concurrent connections the underlying object store can create"""

    MOUNT_ALLOW_UNSAFE_RENAME: str | None = None
    """If set it will allow unsafe renames on mounted storage"""

    max_retries: int | None = None
    """The maximum number of times to retry a request. Set to 0 to disable retries"""

    retry_timeout: str | None = None
    """The maximum duration of time from the initial request after which no further retries will be attempted. e.g. 10s, 60s"""

    backoff_config: BackoffConfig | None = None
    """Configuration for exponential back off """

    def str_dict(self) -> dict[str, str]:
        """Storage options as str dict."""
        model_dump = self.model_dump()
        str_dict: dict[str, str] = {}
        for key, value in model_dump.items():
            if value is not None:
                if key == "backoff_config" and self.backoff_config is not None:
                    ## delta-rs uses custom config keys for the BackOffConfig
                    ## https://delta-io.github.io/delta-rs/integrations/object-storage/special_configuration/
                    if self.backoff_config.base is not None:
                        str_dict["backoff_config.base"] = str(self.backoff_config.base)
                    if self.backoff_config.max_backoff is not None:
                        str_dict["backoff_config.max_backoff"] = str(
                            self.backoff_config.max_backoff,
                        )
                    if self.backoff_config.init_backoff is not None:
                        str_dict["backoff_config.init_backoff"] = str(
                            self.backoff_config.init_backoff,
                        )
                elif key in ("http2_keep_alive_interval", "http2_keep_alive_timeout"):
                    # Rust object_store parses these as Duration strings requiring a unit suffix (e.g. "10s").
                    str_dict[key] = f"{value}s"
                else:
                    str_dict[key] = str(value)
        return str_dict


class MergeType(StrEnum):
    """Enum of the possible IO Manager merge types
    - "deduplicate_insert"  <- Deduplicates on write
    - "update_only"  <- updates only the matches records
    - "upsert"  <- updates existing matches and inserts non matched records
    - "replace_and_delete_unmatched" <- updates existing matches and deletes unmatched
    - "custom" <- requires MergeOperationsConfig to be provided
    """

    deduplicate_insert = "deduplicate_insert"  # Deduplicates on write
    update_only = "update_only"  # updates only the records
    upsert = "upsert"  # updates and inserts
    replace_delete_unmatched = "replace_and_delete_unmatched"
    custom = "custom"


class OperationConfig(Config):
    """Basic operation config"""

    predicate: str | None = None


class OperationAllConfig(Config):
    """Configuration for `_all` operations"""

    predicate: str | None = None
    except_cols: list[str] | None = None


class OperationWithUpdatesConfig(Config):
    """Configuration for operations that allow specific column updates"""

    updates: dict[str, str]
    predicate: str | None = None


class WhenNotMatchedInsert(OperationWithUpdatesConfig):
    """When not matched statement"""

    pass


class WhenNotMatchedInsertAll(OperationAllConfig):
    """When not matched insert all statement"""

    pass


class WhenMatchedUpdate(OperationWithUpdatesConfig):
    """When matched update statement"""

    pass


class WhenMatchedUpdateAll(OperationAllConfig):
    """When matched update all statement"""

    pass


class WhenMatchedDelete(OperationConfig):
    """When matched delete statement"""

    pass


class WhenNotMatchedBySourceDelete(OperationConfig):
    """When not matched by source delete statement"""

    pass


class WhenNotMatchedBySourceUpdate(OperationWithUpdatesConfig):
    """When not matched by source update statement"""

    pass


class MergeOperationsConfig(Config):
    """Configuration for each merge operation. Only used with merge_type 'custom'.

    Within each Delta MERGE category (`WHEN NOT MATCHED`, `WHEN MATCHED`, and
    `WHEN NOT MATCHED BY SOURCE`), clauses with a `predicate` are evaluated before
    unpredicated catch-all clauses so catch-alls do not shadow more specific rules
    (and predicated `when_matched_delete` runs before `when_matched_update*`).
    Multiple clauses within a single list preserve their given order.
    """

    when_not_matched_insert: list[WhenNotMatchedInsert] | None = None
    when_not_matched_insert_all: list[WhenNotMatchedInsertAll] | None = None
    when_matched_update: list[WhenMatchedUpdate] | None = None
    when_matched_update_all: list[WhenMatchedUpdateAll] | None = None
    when_matched_delete: list[WhenMatchedDelete] | None = None
    when_not_matched_by_source_delete: list[WhenNotMatchedBySourceDelete] | None = None
    when_not_matched_by_source_update: list[WhenNotMatchedBySourceUpdate] | None = None


class MergeConfig(Config):
    """Configuration for the MERGE operation."""

    merge_type: MergeType
    """The type of MERGE to execute."""

    predicate: str | None = None
    """SQL like predicate on how to merge, passed into DeltaTable.merge()

    This can also be set on the asset definition metadata using the `merge_predicate` key"""

    source_alias: str | None = None
    """Alias for the source table"""

    target_alias: str | None = None
    """Alias for the target table"""

    error_on_type_mismatch: bool = True
    """specify if merge will return error if data types are mismatching"""

    merge_operations_config: MergeOperationsConfig | None = None
    """Full configuration of each merge operation, only use with merge_type='custom'"""
