import logging
from typing import Any, Protocol, TypeVar

from arro3.core.types import ArrowArrayExportable, ArrowStreamExportable
from deltalake import CommitProperties, DeltaTable, WriterProperties
from deltalake.table import FilterLiteralType, TableMerger

from dagster_delta._handler.utils import create_predicate
from dagster_delta.config import MergeConfig, MergeOperationsConfig, MergeType

T = TypeVar("T")
logger = logging.getLogger(__name__)
logger.setLevel(logging.DEBUG)


def merge_execute(
    dt: DeltaTable,
    data: ArrowStreamExportable | ArrowArrayExportable,
    merge_config: MergeConfig,
    writer_properties: WriterProperties | None,
    commit_properties: CommitProperties | None,
    merge_predicate_from_metadata: str | None,
    merge_operations_config: MergeOperationsConfig | None,
    partition_filters: list[FilterLiteralType] | None = None,
) -> dict[str, Any]:
    merge_type = merge_config.merge_type
    error_on_type_mismatch = merge_config.error_on_type_mismatch

    if merge_predicate_from_metadata is not None:
        predicate = merge_predicate_from_metadata
    elif merge_config.predicate is not None:
        predicate = merge_config.predicate
    else:
        raise Exception("merge predicate was not provided")

    target_alias = merge_config.target_alias
    partition_predicate: str | None = None

    if partition_filters is not None:
        if target_alias is None:
            raise ValueError(
                "`target_alias` must be set on `MergeConfig` when merging a partitioned asset.",
            )
        partition_predicate = create_predicate(partition_filters, target_alias=target_alias)

        predicate = f"({predicate}) AND ({partition_predicate})"
        logger.debug("Using explicit MERGE partition predicate: \n%s", predicate)

    merger = dt.merge(
        source=data,
        predicate=predicate,
        source_alias=merge_config.source_alias,
        target_alias=target_alias,
        error_on_type_mismatch=error_on_type_mismatch,
        writer_properties=writer_properties,
        commit_properties=commit_properties,
    )

    if merge_type == MergeType.update_only:
        return merger.when_matched_update_all().execute()
    elif merge_type == MergeType.deduplicate_insert:
        return merger.when_not_matched_insert_all().execute()
    elif merge_type == MergeType.upsert:
        return merger.when_matched_update_all().when_not_matched_insert_all().execute()
    elif merge_type == MergeType.replace_delete_unmatched:
        return (
            merger.when_matched_update_all()
            .when_not_matched_by_source_delete(predicate=partition_predicate)
            .execute()
        )
    elif merge_type == MergeType.custom:
        if merge_operations_config is not None:
            operations_config = merge_operations_config
        elif merge_config.merge_operations_config is not None:
            operations_config = merge_config.merge_operations_config
        else:
            raise Exception("merge operations config was not provided")
        operations_config = MergeOperationsConfig.model_validate(operations_config)
        return apply_merge_operations(
            merger,
            operations_config,
            partition_predicate=partition_predicate,
        ).execute()
    else:
        raise NotImplementedError


def _scope_predicate(
    user_predicate: str | None,
    partition_predicate: str | None,
) -> str | None:
    if partition_predicate is None:
        return user_predicate
    if user_predicate is None:
        return partition_predicate
    return f"({user_predicate}) AND ({partition_predicate})"


class _HasPredicate(Protocol):
    predicate: str | None


P = TypeVar("P", bound=_HasPredicate)


def _split_by_predicate(ops: list[P] | None) -> tuple[list[P], list[P]]:
    """Split merge clauses into (predicated, unpredicated) while preserving list order."""
    if not ops:
        return [], []
    predicated = [op for op in ops if op.predicate is not None]
    unpredicated = [op for op in ops if op.predicate is None]
    return predicated, unpredicated


def apply_merge_operations(
    merger: TableMerger,
    operations_config: MergeOperationsConfig,
    partition_predicate: str | None = None,
) -> TableMerger:
    # Delta Lake evaluates MERGE clauses within each category (WHEN NOT MATCHED,
    # WHEN MATCHED, WHEN NOT MATCHED BY SOURCE) in registration order — first match wins.
    # Register predicated clauses before unpredicated catch-alls so catch-alls cannot
    # shadow more specific clauses, and evaluate predicated deletes before updates.
    insert_pred, insert_unpred = _split_by_predicate(operations_config.when_not_matched_insert)
    insert_all_pred, insert_all_unpred = _split_by_predicate(
        operations_config.when_not_matched_insert_all,
    )
    for match in insert_pred:
        merger = merger.when_not_matched_insert(predicate=match.predicate, updates=match.updates)
    for match in insert_all_pred:
        merger = merger.when_not_matched_insert_all(
            predicate=match.predicate,
            except_cols=match.except_cols,
        )
    for match in insert_unpred:
        merger = merger.when_not_matched_insert(predicate=match.predicate, updates=match.updates)
    for match in insert_all_unpred:
        merger = merger.when_not_matched_insert_all(
            predicate=match.predicate,
            except_cols=match.except_cols,
        )

    matched_delete_pred, matched_delete_unpred = _split_by_predicate(
        operations_config.when_matched_delete,
    )
    matched_update_pred, matched_update_unpred = _split_by_predicate(
        operations_config.when_matched_update,
    )
    matched_update_all_pred, matched_update_all_unpred = _split_by_predicate(
        operations_config.when_matched_update_all,
    )
    for match in matched_delete_pred:
        merger = merger.when_matched_delete(predicate=match.predicate)
    for match in matched_update_pred:
        merger = merger.when_matched_update(predicate=match.predicate, updates=match.updates)
    for match in matched_update_all_pred:
        merger = merger.when_matched_update_all(
            predicate=match.predicate,
            except_cols=match.except_cols,
        )
    for match in matched_delete_unpred:
        merger = merger.when_matched_delete(predicate=match.predicate)
    for match in matched_update_unpred:
        merger = merger.when_matched_update(predicate=match.predicate, updates=match.updates)
    for match in matched_update_all_unpred:
        merger = merger.when_matched_update_all(
            predicate=match.predicate,
            except_cols=match.except_cols,
        )

    source_delete_pred, source_delete_unpred = _split_by_predicate(
        operations_config.when_not_matched_by_source_delete,
    )
    source_update_pred, source_update_unpred = _split_by_predicate(
        operations_config.when_not_matched_by_source_update,
    )
    for match in source_delete_pred:
        merger = merger.when_not_matched_by_source_delete(
            predicate=_scope_predicate(match.predicate, partition_predicate),
        )
    for match in source_update_pred:
        merger = merger.when_not_matched_by_source_update(
            updates=match.updates,
            predicate=_scope_predicate(match.predicate, partition_predicate),
        )
    for match in source_delete_unpred:
        merger = merger.when_not_matched_by_source_delete(
            predicate=_scope_predicate(match.predicate, partition_predicate),
        )
    for match in source_update_unpred:
        merger = merger.when_not_matched_by_source_update(
            updates=match.updates,
            predicate=_scope_predicate(match.predicate, partition_predicate),
        )

    return merger
