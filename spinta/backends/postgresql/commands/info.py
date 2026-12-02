import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import insert

from spinta import commands
from spinta.backends.helpers import validate_and_return_begin
from spinta.backends.postgresql.components import PostgreSQL
from spinta.backends.postgresql.sqlalchemy import utcnow
from spinta.components import Context, Model


@commands.record_model_update_attempt.register(Context, PostgreSQL, Model, str)
def record_model_update_attempt(context: Context, backend: PostgreSQL, model_info: Model, model_name: str) -> None:
    table = backend.get_table(model_info)
    timestamp = utcnow()
    statement = insert(table).values(
        _id=commands.gen_object_id(context, backend, model_info),
        _revision=commands.gen_object_id(context, backend, model_info),
        _created=timestamp,
        _updated=timestamp,
        model=model_name,
        last_updated_at=timestamp,
    )
    existing_timestamp = table.c.last_updated_at
    new_timestamp = statement.excluded.last_updated_at
    statement = statement.on_conflict_do_update(
        index_elements=[table.c.model],
        set_={
            "_revision": statement.excluded._revision,
            "_updated": new_timestamp,
            "last_updated_at": new_timestamp,
        },
        where=sa.or_(existing_timestamp.is_(None), existing_timestamp < new_timestamp),
    )
    with validate_and_return_begin(context, backend) as connection:
        connection.execute(statement)
