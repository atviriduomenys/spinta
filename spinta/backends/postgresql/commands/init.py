from typing import Any, overload

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql
from sqlalchemy.dialects.postgresql import JSONB, UUID

from spinta import commands
from spinta.backends import get_internal_base
from spinta.backends.constants import TableType
from spinta.backends.helpers import get_table_identifier
from spinta.backends.postgresql.components import PostgreSQL
from spinta.backends.postgresql.constants import UNSUPPORTED_TYPES
from spinta.backends.postgresql.helpers import get_column_name
from spinta.backends.postgresql.helpers.changes import get_changes_table
from spinta.backends.postgresql.helpers.name import get_pg_column_name
from spinta.backends.postgresql.helpers.redirect import get_redirect_table
from spinta.backends.postgresql.helpers.type import get_column_type, get_model_id_column_type, has_custom_id
from spinta.components import Context, Model
from spinta.exceptions import ReservedPropertyTypeShouldMatchBaseId
from spinta.manifests.components import Manifest
from spinta.types.datatype import DataType, PrimaryKey, Ref


@overload
@commands.prepare.register(Context, PostgreSQL, Manifest)
def prepare(context: Context, backend: PostgreSQL, manifest: Manifest, **kwargs):
    # Prepare backend for models.
    for model in commands.get_models(context, manifest).values():
        if model.backend and model.backend.name == backend.name:
            commands.prepare(context, backend, model, **kwargs)


@overload
@commands.prepare.register(Context, PostgreSQL, Model)
def prepare(context: Context, backend: PostgreSQL, model: Model, ignore_duplicate: bool = False, **kwargs):
    table_identifier = get_table_identifier(model)
    if table_identifier.logical_qualified_name in backend.tables and ignore_duplicate:
        return

    columns = []
    for prop in model.properties.values():
        # FIXME: _revision should has its own type and on database column type
        #        should bet received from get_primary_key_type() command.
        if prop.name.startswith("_") and prop.name not in ("_id", "_revision"):
            continue

        column: list[Any] | Any | None = commands.prepare(context, backend, prop, **kwargs)

        if prop is model.id_prop and has_custom_id(model) and column is not None:
            # Explicit `_id` is the primary key, with the type given in the manifest.
            columns.extend(_get_id_key_columns(context, backend, model, column.type))
        elif isinstance(column, list):
            columns.extend(column)
        elif column is not None:
            columns.append(column)

    if model.unique:
        for constraint in model.unique:
            prop_list = []
            for prop in constraint:
                name = prop.name
                if isinstance(prop.dtype, Ref):
                    if commands.identifiable(prop):
                        name = f"{name}._id"
                    elif prop.dtype:
                        name = f"{name}.{prop.dtype.refprops[0].name}"
                prop_list.append(get_pg_column_name(name))

            columns.append(sa.UniqueConstraint(*prop_list))

    # Create main table.
    pkey_type = commands.get_primary_key_type(context, backend)
    main_table = sa.Table(
        table_identifier.pg_table_name,
        backend.schema,
        sa.Column(get_pg_column_name("_txn"), pkey_type, index=True, comment="_txn"),
        sa.Column(get_pg_column_name("_created"), sa.DateTime, comment="_created"),
        sa.Column(get_pg_column_name("_updated"), sa.DateTime, comment="_updated"),
        *columns,
        schema=table_identifier.pg_schema_name,
        comment=table_identifier.logical_qualified_name,
    )
    backend.add_table(main_table, model)

    # Reserved models should not have additional generic tables.
    if model.name.startswith("_"):
        return

    # Add additional generic reserved tables
    # Create changes table.
    changelog_table = get_changes_table(context, backend, model)
    backend.add_table(changelog_table, model, TableType.CHANGELOG)

    # Create redirect table.
    redirect_table = get_redirect_table(context, backend, model)
    backend.add_table(redirect_table, model, TableType.REDIRECT)


@overload
@commands.prepare.register(Context, PostgreSQL, DataType)
def prepare(context: Context, backend: PostgreSQL, dtype: DataType, **kwargs):
    if dtype.name in UNSUPPORTED_TYPES:
        return
    prop = dtype.prop
    name = get_column_name(prop)
    types = {
        "string": sa.Text,
        "date": sa.Date,
        "time": sa.Time,
        "datetime": sa.DateTime,
        "temporal": sa.DateTime,
        "integer": sa.Integer,
        "number": sa.Float,
        "boolean": sa.Boolean,
        "binary": sa.LargeBinary,
        "json": JSONB,
        "spatial": sa.Text,  # unsupported
        "image": sa.Text,  # unsupported
        "url": sa.String,
        "uri": sa.String,
        "denorm": sa.String,
        "uuid": UUID(as_uuid=True),
        "unknown": sa.Text,
    }

    if dtype.name not in types:
        raise Exception(f"Unknown type {dtype.name!r} for property {prop.place!r}.")
    column_type = get_column_type(dtype, types[dtype.name])
    nullable = not dtype.required
    return sa.Column(get_pg_column_name(name), column_type, unique=dtype.unique, nullable=nullable, comment=name)


@commands.get_primary_key_type.register()
def get_primary_key_type(context: Context, backend: PostgreSQL):
    return UUID()


def _get_id_key_columns(
    context: Context, backend: PostgreSQL, model: Model, column_type: Any
) -> list[sa.Column | sa.Constraint]:
    column_name = get_pg_column_name("_id")
    base = get_internal_base(model)
    if base is not None:
        # Inherited row has the same `_id` as the base row, so the types must match.
        base_type = get_model_id_column_type(context, backend, base.parent)
        if _compile_type(column_type) != _compile_type(base_type):
            raise ReservedPropertyTypeShouldMatchBaseId(
                model=model.name,
                model_type=_compile_type(column_type),
                base_model=base.parent.name,
                base_type=_compile_type(base_type),
            )
        ref_table_identifier = get_table_identifier(base.parent)
        return [
            sa.Column(column_name, column_type, primary_key=True, comment="_id"),
            sa.ForeignKeyConstraint(
                [column_name],
                [f"{ref_table_identifier.pg_qualified_name}._id"],
            ),
        ]
    return [sa.Column(column_name, column_type, primary_key=True, comment="_id")]


def _compile_type(column_type: Any) -> str:
    return str(column_type.compile(dialect=postgresql.dialect()))


@overload
@commands.prepare.register(Context, PostgreSQL, PrimaryKey)
def prepare(context: Context, backend: PostgreSQL, dtype: PrimaryKey, **kwargs):
    pkey_type = commands.get_primary_key_type(context, backend)
    return _get_id_key_columns(context, backend, dtype.prop.model, pkey_type)
