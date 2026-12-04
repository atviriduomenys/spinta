from __future__ import annotations

from typing import TYPE_CHECKING

import sqlalchemy as sa

from spinta.backends.constants import TableType
from spinta.backends.helpers import get_table_identifier
from spinta.backends.postgresql.helpers.name import get_pg_column_name
from spinta.backends.postgresql.helpers.type import get_model_id_column_type
from spinta.components import Context, Model

if TYPE_CHECKING:
    from spinta.backends.postgresql.components import PostgreSQL


def get_redirect_table(context: Context, backend: PostgreSQL, model: Model):
    table_identifier = get_table_identifier(model, TableType.REDIRECT)
    id_type = get_model_id_column_type(context, backend, model)
    table = sa.Table(
        table_identifier.pg_table_name,
        backend.schema,
        sa.Column(get_pg_column_name("_id"), id_type, primary_key=True, comment="_id"),
        sa.Column(get_pg_column_name("redirect"), id_type, index=True, comment="redirect"),
        schema=table_identifier.pg_schema_name,
        comment=table_identifier.logical_qualified_name,
    )
    return table


def remove_from_redirect(conn: sa.engine.Connection, table: sa.Table, pk: str):
    conn.execute(table.delete().where(table.columns["_id"] == pk))
