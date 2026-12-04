import sqlalchemy as sa
from sqlalchemy.sql.type_api import TypeEngine

from spinta import commands
from spinta.backends import is_technical_model
from spinta.backends.constants import TableType
from spinta.backends.helpers import TableIdentifier, get_table_identifier
from spinta.backends.postgresql.components import PostgreSQL
from spinta.backends.postgresql.helpers import get_column_name
from spinta.backends.postgresql.helpers.name import get_pg_column_name, get_pg_foreign_key_name
from spinta.backends.postgresql.helpers.type import get_model_id_column_type, validate_type_assignment
from spinta.components import Context, Property
from spinta.types.datatype import Ref


@commands.prepare.register(Context, PostgreSQL, Ref)
def prepare(context: Context, backend: PostgreSQL, dtype: Ref, propagate: bool = True, **kwargs):
    validate_type_assignment(context, backend, dtype)
    columns = []

    if not dtype.inherited:
        table_type = TableType.MAIN
        if dtype.prop.list:
            table_type = TableType.LIST
        table_identifier = get_table_identifier(dtype.prop, table_type)
        referenced_table_identifier = get_table_identifier(dtype.model)
        columns = get_pg_foreign_key(
            dtype.prop,
            table_identifier=table_identifier,
            referenced_table_identifier=referenced_table_identifier,
            # Reference is stored with the type of the referenced `_id`.
            column_type=get_model_id_column_type(context, backend, dtype.model),
            # Only models of technical datasets hold data in this database, the others are only interfaces.
            foreign_key=is_technical_model(dtype.model),
        )
    if not propagate:
        return columns

    for key, value in dtype.properties.items():
        res = commands.prepare(context, backend, value, **kwargs)
        if res is not None:
            if isinstance(res, list):
                columns.extend(res)
            else:
                columns.append(res)
    return columns


def get_pg_foreign_key(
    prop: Property,
    *,
    column_type: TypeEngine,
    table_identifier: TableIdentifier,
    referenced_table_identifier: TableIdentifier,
    foreign_key: bool = True,
) -> list[sa.Column | sa.Constraint]:
    column_name = "_id" if prop.list and prop.place == prop.list.place else get_column_name(prop) + "._id"
    nullable = not prop.dtype.required

    pg_column_name = get_pg_column_name(column_name)
    columns = [
        sa.Column(
            pg_column_name,
            column_type,
            nullable=nullable,
            index=not prop.dtype.unique,
            unique=prop.dtype.unique,
            comment=column_name,
        ),
    ]
    if not foreign_key:
        return columns
    columns.append(
        sa.ForeignKeyConstraint(
            [pg_column_name],
            [f"{referenced_table_identifier.pg_qualified_name}._id"],
            ondelete="CASCADE" if prop.list else None,
            onupdate="CASCADE" if prop.list else None,
            name=get_pg_foreign_key_name(
                table_identifier=table_identifier,
                referred_table_identifier=referenced_table_identifier,
                column_name=pg_column_name,
            ),
        )
    )
    return columns
