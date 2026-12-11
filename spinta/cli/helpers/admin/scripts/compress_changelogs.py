import pathlib
from collections.abc import Iterator
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timezone
from time import perf_counter
from typing import Any

import sqlalchemy as sa
from multipledispatch import Dispatcher, dispatch
from sqlalchemy.engine import Connection
from tqdm import tqdm

from spinta import commands
from spinta.backends import Backend
from spinta.backends.constants import TableType
from spinta.backends.postgresql.components import PostgreSQL
from spinta.cli.helpers.message import cli_message
from spinta.cli.helpers.script.helpers import ensure_store_is_loaded
from spinta.components import Context, Model, Property
from spinta.core.enums import Action
from spinta.types.datatype import JSON, DataType, Denorm, File, Object, Ref
from spinta.types.text.components import Text

UPDATE_OPS = (Action.PATCH.value, Action.UPDATE.value, Action.UPSERT.value)
TERMINAL_OPS = (Action.DELETE.value, Action.MOVE.value)
ANCHOR_OPS = (Action.INSERT.value, Action.UPSERT.value)

_merge_compression_value = Dispatcher("_merge_compression_value")


@dataclass
class CompressionRow:
    cid: int
    op: str
    data: Any
    compressed: bool


@dataclass
class CompressionGroup:
    id: Any
    lifecycle: int
    target_cid: int
    rows: list[CompressionRow]


def check_if_need_to_compress_changelogs(context: Context, **kwargs) -> bool:
    ensure_store_is_loaded(context)
    store = context.get("store")
    manifest = store.manifest
    for model in commands.get_models(context, manifest).values():
        if _requires_changelog_compression(model, model.backend, verbose=False):
            return True
    return False


def compress_changelogs(
    context: Context,
    output_path: pathlib.Path | None = None,
    *,
    cutoff: datetime | None = None,
    compressed_at: datetime | None = None,
    **kwargs,
):
    ensure_store_is_loaded(context)
    store = context.get("store")
    manifest = store.manifest

    models = [
        model
        for model in commands.get_models(context, manifest).values()
        if _requires_changelog_compression(model, model.backend)
    ]
    if not models:
        return

    batch_size = context.get("config").changelog_compression_batch_size
    with tqdm(total=len(models), desc="Compressing changelogs", unit="model", ascii=True) as progress_bar:
        for model in models:
            progress_bar.set_postfix_str(model.model_type())
            _compress_model_changelog(
                model,
                model.backend,
                cutoff=cutoff,
                compressed_at=compressed_at,
                batch_size=batch_size,
                progress_bar=progress_bar,
            )
            progress_bar.update(1)


@dispatch(Model, PostgreSQL)
def _compress_model_changelog(
    model: Model,
    backend: PostgreSQL,
    *,
    batch_size: int,
    cutoff: datetime | None = None,
    compressed_at: datetime | None = None,
    progress_bar: tqdm | None = None,
):
    with backend.begin() as conn:
        # Eligible models always have a retention period.
        if cutoff is None:
            cutoff = datetime.now(timezone.utc).replace(tzinfo=None) - model.external.dataset.retention_periodicity
        changelog_table = backend.get_table(model, TableType.CHANGELOG)

        cli_message(f"{model.model_type()}: preprocessing started", progress_bar=progress_bar)
        preprocessing_started_at = perf_counter()
        removed_count = prepare_changelog_for_compression(conn, changelog_table, cutoff=cutoff)
        preprocessing_elapsed = perf_counter() - preprocessing_started_at
        cli_message(
            f"{model.model_type()}: preprocessing completed ({removed_count} rows removed, {preprocessing_elapsed:.2f}s)",
            progress_bar=progress_bar,
        )

        cli_message(f"{model.model_type()}: compression started", progress_bar=progress_bar)
        compression_started_at = perf_counter()
        with tqdm(
            desc="Processing changelog rows",
            unit="row",
            position=1 if progress_bar is not None else 0,
            leave=False,
            ascii=True,
        ) as row_progress_bar:
            processed_count = compress_lifecycles(
                conn,
                changelog_table,
                properties=model.properties,
                cutoff=cutoff,
                compressed_at=compressed_at,
                batch_size=batch_size,
                progress_bar=row_progress_bar,
            )

    compression_elapsed = perf_counter() - compression_started_at
    cli_message(
        f"{model.model_type()}: compression completed ({processed_count} rows processed, {compression_elapsed:.2f}s)",
        progress_bar=progress_bar,
    )


def prepare_changelog_for_compression(
    conn: Connection,
    table: sa.Table,
    *,
    cutoff: datetime,
) -> int:
    return delete_expired_lifecycles(
        conn,
        table,
        cutoff=cutoff,
    )


def delete_expired_lifecycles(
    conn: Connection,
    table: sa.Table,
    *,
    cutoff: datetime,
) -> int:
    """Delete expired lifecycles before the first one with recent activity, keeping at least the latest."""
    rows = lifecycle_rows(
        table,
        name="expired_lifecycle_rows",
    )

    protected_lifecycle = sa.func.coalesce(
        sa.func.min(rows.c.lifecycle)
        .filter(rows.c.datetime > cutoff)
        .over(
            partition_by=rows.c._rid,
        ),
        sa.func.max(rows.c.lifecycle).over(
            partition_by=rows.c._rid,
        ),
    ).label("protected_lifecycle")

    retention_rows = (
        sa.select(
            rows.c._id,
            rows.c._rid,
            rows.c.lifecycle,
            protected_lifecycle,
        )
        .where(rows.c.lifecycle > 0)
        .cte("retention_rows")
    )

    removable = sa.select(retention_rows.c._id).where(retention_rows.c.lifecycle < retention_rows.c.protected_lifecycle)

    stmt = sa.delete(table).where(table.c._id.in_(removable))

    result = conn.execute(stmt)
    return result.rowcount


def compress_lifecycles(
    conn: Connection,
    table: sa.Table,
    *,
    properties: dict[str, Property],
    cutoff: datetime,
    batch_size: int,
    compressed_at: datetime | None = None,
    progress_bar: tqdm | None = None,
) -> int:
    if compressed_at is None:
        compressed_at = datetime.now(timezone.utc).replace(tzinfo=None)

    batch: list[CompressionGroup] = []
    processed_count = 0

    for group in iter_compression_groups(
        conn,
        table,
        cutoff=cutoff,
    ):
        batch.append(group)

        if len(batch) >= batch_size:
            processed_count += compress_groups(
                conn,
                table,
                batch,
                properties=properties,
                compressed_at=compressed_at,
                progress_bar=progress_bar,
            )
            batch.clear()

    if batch:
        processed_count += compress_groups(
            conn,
            table,
            batch,
            properties=properties,
            compressed_at=compressed_at,
            progress_bar=progress_bar,
        )

    return processed_count


def compress_groups(
    conn: Connection,
    table: sa.Table,
    groups: list[CompressionGroup],
    *,
    properties: dict[str, Property],
    compressed_at: datetime,
    progress_bar: tqdm | None = None,
) -> int:
    mark_updates = []
    data_updates = []
    delete_cids = []
    processed_count = 0

    for group in groups:
        rows = group.rows

        if not rows:
            continue

        target = rows[-1]

        if target.cid != group.target_cid:
            raise RuntimeError(f"Expected target {group.target_cid}, got {target.cid}.")

        result_data = merge_compression_rows(rows, properties)
        processed_count += len(rows)
        if progress_bar is not None:
            progress_bar.update(len(rows))

        if len(rows) == 1 and isinstance(target.data, dict):
            mark_updates.append({"cid": target.cid, "compressed_at": compressed_at})
            continue

        data_updates.append(
            {
                "cid": target.cid,
                "data": result_data,
                "compressed_at": compressed_at,
            }
        )
        delete_cids.extend(row.cid for row in rows[:-1])

    # A single row with an object payload only needs a timestamp.
    if mark_updates:
        stmt = (
            sa.update(table)
            .where(table.c._id == sa.bindparam("cid"))
            .values(
                _compressed=sa.bindparam("compressed_at"),
            )
        )

        conn.execute(
            stmt,
            mark_updates,
        )

    # Write merged patches and normalize non-object payloads.
    if data_updates:
        stmt = (
            sa.update(table)
            .where(table.c._id == sa.bindparam("cid"))
            .values(
                data=sa.bindparam("data"),
                _compressed=sa.bindparam("compressed_at"),
            )
        )

        conn.execute(
            stmt,
            data_updates,
        )

    # All obsolete rows from this batch can be deleted together.
    if delete_cids:
        stmt = sa.delete(table).where(table.c._id.in_(delete_cids))

        conn.execute(stmt)

    return processed_count


def merge_compression_rows(
    rows: list[CompressionRow],
    properties: dict[str, Property],
) -> dict[str, Any]:
    """Combine deltas, treating payloads without named fields as empty patches."""
    if not rows:
        raise ValueError("Cannot compress an empty group.")

    data: dict[str, Any] = {}
    for row in rows:
        if row.op not in UPDATE_OPS:
            raise ValueError(f"Unexpected compression operation: {row.op!r}")
        if isinstance(row.data, dict):
            _merge_compression_patch(data, row.data, properties)
    return data


def _merge_compression_patch(
    target: dict[str, Any],
    patch: dict[str, Any],
    properties: dict[str, Property],
) -> None:
    for key, value in patch.items():
        prop = properties.get(key)
        dtype = prop.dtype if prop is not None else None
        _merge_compression_value(dtype, value=value, target=target, key=key)


@_merge_compression_value.register(object)
def _merge_default_value(dtype: DataType | None, *, value: Any, target: dict[str, Any], key: str) -> None:
    # Apply the original merge rule when the current schema cannot describe the value.
    previous = target.get(key)
    if isinstance(previous, dict) and isinstance(value, dict):
        _merge_compression_patch(previous, value, {})
    else:
        target[key] = deepcopy(value)


@_merge_compression_value.register(JSON)
def _merge_json_value(dtype: JSON, *, value: Any, target: dict[str, Any], key: str) -> None:
    target[key] = deepcopy(value)


@_merge_compression_value.register(Denorm)
def _merge_denorm_value(dtype: Denorm, *, value: Any, target: dict[str, Any], key: str) -> None:
    _merge_compression_value(dtype.rel_prop.dtype, value=value, target=target, key=key)


@_merge_compression_value.register(Text)
def _merge_text_value(dtype: Text, *, value: Any, target: dict[str, Any], key: str) -> None:
    if _matches_text_shape(dtype, value) and _matches_text_shape(dtype, target.get(key)):
        target[key] = deepcopy(value)
    else:
        _merge_default_value(dtype, value=value, target=target, key=key)


def _matches_text_shape(dtype: Text, value: Any) -> bool:
    return value is None or (
        isinstance(value, dict) and all(lang in dtype.langs or (lang == "" and "C" in dtype.langs) for lang in value)
    )


@_merge_compression_value.register(Object)
def _merge_object_value(dtype: Object, *, value: Any, target: dict[str, Any], key: str) -> None:
    _merge_compression_children(target, key, value, dtype.properties)


@_merge_compression_value.register(Ref)
def _merge_ref_value(dtype: Ref, *, value: Any, target: dict[str, Any], key: str) -> None:
    children = {prop.name: prop for prop in dtype.refprops} | dtype.properties
    _merge_compression_children(target, key, value, children)


@_merge_compression_value.register(File)
def _merge_file_value(dtype: File, *, value: Any, target: dict[str, Any], key: str) -> None:
    _merge_compression_children(target, key, value, {})


def _merge_compression_children(
    target: dict[str, Any],
    key: str,
    value: Any,
    properties: dict[str, Property],
) -> None:
    if not isinstance(value, dict):
        target[key] = deepcopy(value)
        return
    if not isinstance(target.get(key), dict):
        target[key] = {}
    _merge_compression_patch(target[key], value, properties)


def iter_compression_groups(
    conn: Connection,
    table: sa.Table,
    *,
    cutoff: datetime,
) -> Iterator[CompressionGroup]:
    stmt = compression_query(
        table,
        cutoff=cutoff,
    )

    result = conn.execution_options(
        stream_results=True,
        yield_per=5000,
    ).execute(stmt)

    current_key = None
    current_rows = []
    target_cid = None

    for row in result:
        key = (row._rid, row.lifecycle)

        if current_key is not None and key != current_key:
            yield CompressionGroup(
                id=current_key[0],
                lifecycle=current_key[1],
                target_cid=target_cid,
                rows=current_rows,
            )

            current_rows = []

        current_key = key
        target_cid = row.target_cid

        current_rows.append(
            CompressionRow(
                cid=row._id,
                op=row.action,
                data=row.data,
                compressed=row._compressed is not None,
            )
        )

    if current_key is not None:
        yield CompressionGroup(
            id=current_key[0],
            lifecycle=current_key[1],
            target_cid=target_cid,
            rows=current_rows,
        )


def compression_query(
    table: sa.Table,
    *,
    cutoff: datetime,
):
    rows = lifecycle_rows(
        table,
        name="compression_lifecycle_rows",
    )

    target_cid = (
        sa.func.max(rows.c._id)
        .filter(
            sa.and_(
                rows.c.lifecycle > 0,
                rows.c.is_anchor == 0,
                rows.c.action.in_(UPDATE_OPS),
                rows.c.datetime <= cutoff,
            )
        )
        .over(
            partition_by=(
                rows.c._rid,
                rows.c.lifecycle,
            )
        )
        .label("target_cid")
    )

    compression_rows = sa.select(
        rows.c._id,
        rows.c._rid,
        rows.c.lifecycle,
        rows.c.is_anchor,
        rows.c.action,
        target_cid,
    ).cte("compression_rows")

    target_row = table.alias("compression_target_row")
    data_row = table.alias("compression_data_row")

    return (
        sa.select(
            compression_rows.c._id,
            compression_rows.c.lifecycle,
            compression_rows.c.target_cid,
            compression_rows.c._rid,
            compression_rows.c.action,
            data_row.c.data,
            data_row.c._compressed,
        )
        .join(
            target_row,
            target_row.c._id == compression_rows.c.target_cid,
        )
        .join(
            data_row,
            data_row.c._id == compression_rows.c._id,
        )
        .where(
            compression_rows.c.target_cid.is_not(None),
            target_row.c._compressed.is_(None),
            compression_rows.c.is_anchor == 0,
            compression_rows.c.action.in_(UPDATE_OPS),
            compression_rows.c._id <= compression_rows.c.target_cid,
        )
        .order_by(
            compression_rows.c._rid,
            compression_rows.c.lifecycle,
            compression_rows.c._id,
        )
    )


def lifecycle_rows(
    table: sa.Table,
    *,
    name: str = "lifecycle_rows",
):
    window = {
        "partition_by": table.c._rid,
        "order_by": table.c._id,
        "rows": (None, -1),
    }

    previous_terminal_cid = (
        sa.func.max(
            sa.case(
                (table.c.action.in_(TERMINAL_OPS), table.c._id),
                else_=None,
            )
        )
        .over(**window)
        .label("previous_terminal_cid")
    )

    previous_creator_cid = (
        sa.func.max(
            sa.case(
                (table.c.action.in_(ANCHOR_OPS), table.c._id),
                else_=None,
            )
        )
        .over(**window)
        .label("previous_creator_cid")
    )

    state = sa.select(
        table.c._id,
        table.c._rid,
        table.c.action,
        table.c.datetime,
        previous_terminal_cid,
        previous_creator_cid,
    ).cte(f"{name}_state")

    # INSERT always starts a lifecycle. UPSERT starts one before any creator
    # or when the previous lifecycle has ended.
    is_anchor = sa.case(
        (
            state.c.action == Action.INSERT.value,
            1,
        ),
        (
            sa.and_(
                state.c.action == Action.UPSERT.value,
                sa.or_(
                    state.c.previous_creator_cid.is_(None),
                    sa.and_(
                        state.c.previous_terminal_cid.is_not(None),
                        state.c.previous_terminal_cid > state.c.previous_creator_cid,
                    ),
                ),
            ),
            1,
        ),
        else_=0,
    ).label("is_anchor")

    anchors = sa.select(
        state,
        is_anchor,
    ).cte(f"{name}_anchors")

    lifecycle = (
        sa.func.sum(anchors.c.is_anchor)
        .over(
            partition_by=anchors.c._rid,
            order_by=anchors.c._id,
            rows=(None, 0),
        )
        .label("lifecycle")
    )

    return sa.select(
        anchors,
        lifecycle,
    ).cte(name)


@dispatch(Model, Backend)
def _compress_model_changelog(
    model: Model,
    backend: Backend,
    *,
    batch_size: int,
    cutoff: datetime | None = None,
    compressed_at: datetime | None = None,
    progress_bar: tqdm | None = None,
):
    raise NotImplementedError()


@dispatch(Model, PostgreSQL)
def _requires_changelog_compression(model: Model, backend: PostgreSQL, verbose: bool = True) -> bool:
    if model.name.startswith("_"):
        return False

    if not model.external or not model.external.dataset:
        if verbose:
            cli_message(f"Skipped {model.name} changelog compression, model does not have dataset")
        return False

    if not model.external.dataset.enable_retention_policy:
        if verbose:
            cli_message(f"Skipped {model.name} changelog compression, model's dataset has disabled retention policy")
        return False

    return True


@dispatch(Model, Backend)
def _requires_changelog_compression(model: Model, backend: Backend, verbose: bool = True) -> bool:
    return False
