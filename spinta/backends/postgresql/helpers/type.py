from sqlalchemy.sql.type_api import TypeEngine

from spinta import commands
from spinta.backends.helpers import is_custom_id_prop
from spinta.backends.postgresql.components import PostgreSQL
from spinta.components import Context, Model
from spinta.exceptions import UnsupportedDataTypeConfiguration
from spinta.types.datatype import DataType


def validate_type_assignment(context: Context, backend: PostgreSQL, dtype: DataType):
    if dtype.prop.external and dtype.prop.external.custom_type:
        raise UnsupportedDataTypeConfiguration(dtype, data_type=dtype.name)


def get_column_type(dtype: DataType, default: object):
    return dtype.prop.external and dtype.prop.external.custom_type or default


def has_custom_id(model: Model) -> bool:
    """Whether the model declares `_id` explicitly with its own type, instead of the generated primary key."""
    return model.id_prop is not None and is_custom_id_prop(model.id_prop)


def get_model_id_column_type(context: Context, backend: PostgreSQL, model: Model) -> TypeEngine:
    """SQL type of the `_id` column of `model`, which is also the type of references to it.

    Models without an explicit `_id` use the generated primary key type. Models with an explicit `_id` use the
    declared type of `_id`.
    """
    if not has_custom_id(model):
        return commands.get_primary_key_type(context, backend)
    column = commands.prepare(context, backend, model.id_prop.dtype)
    if column is None:
        raise UnsupportedDataTypeConfiguration(model.id_prop.dtype, data_type=model.id_prop.dtype.name)
    return column.type
