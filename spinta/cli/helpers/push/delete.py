import sqlalchemy as sa
import tqdm

from spinta import commands
from spinta.cli.helpers.push.components import PUSH_SESSION_ID, PushRows
from spinta.cli.helpers.push.utils import construct_where_condition_from_page, extract_state_page_keys
from spinta.cli.helpers.push.write import prepare_rows_for_deletion
from spinta.commands.read import PaginationMetaData, get_paginated_values
from spinta.components import Context, Model, get_page_size, pagination_enabled


def get_deleted_rows(
    models: list[Model],
    context: Context,
    metadata: sa.MetaData,
    no_progress_bar: bool = False,
) -> PushRows:
    session_id = context.get(PUSH_SESSION_ID)
    conditions = {model.name: _deletion_condition(model, metadata.tables[model.name], session_id) for model in models}
    counts = _get_deleted_row_counts(context, metadata, conditions)
    total_count = sum(counts.values())
    if total_count > 0:
        rows = _iter_deleted_rows(
            models,
            context,
            metadata,
            counts,
            conditions,
            no_progress_bar,
        )
        if not no_progress_bar:
            rows = tqdm.tqdm(rows, "PUSH DELETED", ascii=True, total=total_count)
        yield from rows


def _deletion_condition(model: Model, table: sa.Table, session_id: str) -> sa.sql.elements.ColumnElement:
    marked_for_deletion = sa.and_(table.c.pushed.is_(None), table.c.error.is_(False))
    if pagination_enabled(model):
        return marked_for_deletion

    return sa.or_(marked_for_deletion, table.c.session_id.is_distinct_from(session_id))


def _get_deleted_row_counts(
    context: Context,
    metadata: sa.MetaData,
    conditions: dict[str, sa.sql.elements.ColumnElement],
) -> dict:
    counts = {}
    conn = context.get("push.state.conn")
    for model_name, condition in conditions.items():
        table = metadata.tables[model_name]

        row_count = conn.execute(sa.select(sa.func.count(table.c.id)).where(condition))
        counts[model_name] = row_count.scalar()
    return counts


def _iter_deleted_rows(
    models: list[Model],
    context: Context,
    metadata: sa.MetaData,
    counts: dict[str, int],
    conditions: dict[str, sa.sql.elements.ColumnElement],
    no_progress_bar: bool = False,
) -> PushRows:
    models = reversed(models)
    config = context.get("config")
    conn = context.get("push.state.conn")
    for model in models:
        size = get_page_size(config, model)
        table = metadata.tables[model.name]
        total = counts.get(model.name)
        condition = conditions[model.name]
        if pagination_enabled(model):
            rows = _get_deleted_rows_with_page(
                context,
                model,
                table,
                size,
                condition,
            )
        else:
            rows = conn.execute(sa.select([table.c.id]).where(condition))
        if not no_progress_bar:
            rows = tqdm.tqdm(rows, model.name, ascii=True, total=total, leave=False)

        for row in rows:
            yield prepare_rows_for_deletion(model, row[table.c.id])


def _get_deleted_rows_with_page(
    context: Context,
    model: Model,
    table: sa.Table,
    size: int,
    required_where_cond: sa.sql.elements.ColumnElement,
) -> sa.engine.LegacyCursorResult:
    conn = context.get("push.state.conn")

    order_by = []
    page = commands.create_page(model.page)
    page.size = size + 1

    for by, page_by in page.by.items():
        column = table.c[f"page.{page_by.prop.name}"]
        if by.startswith("-"):
            order_by.append(sa.nullsfirst(column.desc()))
        else:
            order_by.append(sa.nullslast(column.asc()))

    page_meta = PaginationMetaData(page_size=size)

    while not page_meta.is_finished:
        page_meta.is_finished = True

        cond = construct_where_condition_from_page(page, table)
        where_cond = None

        if cond is not None:
            where_cond = cond

        if where_cond is not None:
            where_cond = sa.and_(required_where_cond, where_cond)
        else:
            where_cond = required_where_cond

        rows = conn.execute(sa.select([table]).where(where_cond).order_by(*order_by).limit(page.size))

        yield from get_paginated_values(page, page_meta, rows, extract_state_page_keys)
