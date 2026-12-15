from abc import ABC, abstractmethod
from collections.abc import Generator
from typing import TYPE_CHECKING

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql
from sqlalchemy.dialects.postgresql import UUID

from spinta.backends.helpers import TableIdentifier
from spinta.backends.postgresql.helpers.name import name_changed

if TYPE_CHECKING:
    from alembic.operations import Operations

pg_identifier_preparer = postgresql.dialect().identifier_preparer


class MigrationAction(ABC):
    @abstractmethod
    def execute(self, op: "Operations") -> None:
        pass


class CreateTableMigrationAction(MigrationAction):
    def __init__(
        self,
        table_identifier: TableIdentifier,
        columns: list[sa.Column],
        comment: str,
        indexes: list[sa.Index] | None = None,
    ) -> None:
        self.table_identifier = table_identifier
        self.columns = columns
        self.comment = comment
        self.indexes = indexes

    def execute(self, op: "Operations") -> None:
        table_identifier = self.table_identifier
        table_name = table_identifier.pg_table_name
        schema = table_identifier.pg_schema_name
        op.create_table(table_name, *self.columns, schema=schema)
        op.create_table_comment(table_name=table_name, comment=self.comment, schema=schema)

        if self.indexes:
            for index in self.indexes:
                op.create_index(
                    index_name=index.name,
                    table_name=table_name,
                    columns=index.columns,
                    unique=index.unique,
                    schema=schema,
                    **index.kwargs,
                )


class DropTableMigrationAction(MigrationAction):
    def __init__(self, table_identifier: TableIdentifier) -> None:
        self.table_identifier = table_identifier

    def execute(self, op: "Operations") -> None:
        op.drop_table(table_name=self.table_identifier.pg_table_name, schema=self.table_identifier.pg_schema_name)


class RenameTableMigrationAction(MigrationAction):
    def __init__(
        self,
        old_table_identifier: TableIdentifier,
        new_table_identifier: TableIdentifier,
        comment: str | bool = False,
    ) -> None:
        self.old_table_identifier = old_table_identifier
        self.new_table_identifier = new_table_identifier
        self.comment = comment
        self.schema_rename_query = f"ALTER TABLE {self.old_table_identifier.pg_escaped_qualified_name} SET SCHEMA {pg_identifier_preparer.quote(new_table_identifier.pg_schema_name)}"

    def execute(self, op: "Operations") -> None:
        if name_changed(self.old_table_identifier.pg_schema_name, self.new_table_identifier.pg_schema_name):
            replaced = self.schema_rename_query.replace(":", "\\:")
            op.execute(replaced)

        if name_changed(self.old_table_identifier.pg_table_name, self.new_table_identifier.pg_table_name):
            op.rename_table(
                old_table_name=self.old_table_identifier.pg_table_name,
                new_table_name=self.new_table_identifier.pg_table_name,
                schema=self.new_table_identifier.pg_schema_name,
            )
        if self.comment is not False:
            op.create_table_comment(
                table_name=self.new_table_identifier.pg_table_name,
                comment=self.comment,
                schema=self.new_table_identifier.pg_schema_name,
            )


class SetTableCommentMigrationAction(MigrationAction):
    def __init__(self, table_identifier: TableIdentifier, comment: str) -> None:
        self.table_identifier = table_identifier
        self.comment = comment

    def execute(self, op: "Operations") -> None:
        op.create_table_comment(
            table_name=self.table_identifier.pg_table_name,
            comment=self.comment,
            schema=self.table_identifier.pg_schema_name,
        )


class UpdateModelInfoMigrationAction(MigrationAction):
    def __init__(self, table: sa.Table, old_name: str, new_name: str | None) -> None:
        self.table = table
        self.old_name = old_name
        self.new_name = new_name

    def execute(self, op: "Operations") -> None:
        if self.new_name is None:
            statement = self.table.delete()
        else:
            statement = self.table.update().values(model=op.inline_literal(self.new_name))
        op.execute(statement.where(self.table.c.model == op.inline_literal(self.old_name)))


class AddColumnMigrationAction(MigrationAction):
    def __init__(self, table_identifier: TableIdentifier, column: sa.Column) -> None:
        self.table_identifier = table_identifier
        self.column = column

    def execute(self, op: "Operations") -> None:
        op.add_column(
            table_name=self.table_identifier.pg_table_name,
            column=self.column,
            schema=self.table_identifier.pg_schema_name,
        )


class DropColumnMigrationAction(MigrationAction):
    def __init__(self, table_identifier: TableIdentifier, column_name: str) -> None:
        self.table_identifier = table_identifier
        self.column_name = column_name

    def execute(self, op: "Operations") -> None:
        op.drop_column(
            table_name=self.table_identifier.pg_table_name,
            column_name=self.column_name,
            schema=self.table_identifier.pg_schema_name,
        )


class AlterColumnMigrationAction(MigrationAction):
    def __init__(
        self,
        table_identifier: TableIdentifier,
        column_name: str,
        nullable: bool = None,
        new_column_name: str = None,
        type_=None,
        using: str = None,
        comment: str = False,
    ) -> None:
        self.table_identifier = table_identifier
        self.column_name = column_name
        self.nullable = nullable
        self.new_column_name = new_column_name
        self.type_ = type_
        self.using = using
        self.comment = comment

    def execute(self, op: "Operations") -> None:
        op.alter_column(
            table_name=self.table_identifier.pg_table_name,
            column_name=self.column_name,
            nullable=self.nullable,
            new_column_name=self.new_column_name,
            type_=self.type_,
            postgresql_using=self.using,
            comment=self.comment,
            schema=self.table_identifier.pg_schema_name,
        )


class SetColumnCommentMigrationAction(MigrationAction):
    def __init__(self, table_identifier: TableIdentifier, column: str, comment: str) -> None:
        self.table_identifier = table_identifier
        self.comment = comment
        self.column = column

    def execute(self, op: "Operations") -> None:
        op.alter_column(
            table_name=self.table_identifier.pg_table_name,
            column_name=self.column,
            comment=self.comment,
            schema=self.table_identifier.pg_schema_name,
        )


class DropConstraintMigrationAction(MigrationAction):
    def __init__(self, table_identifier: TableIdentifier, constraint_name: str) -> None:
        self.table_identifier = table_identifier
        self.constraint_name = constraint_name

    def execute(self, op: "Operations") -> None:
        op.drop_constraint(
            constraint_name=self.constraint_name,
            table_name=self.table_identifier.pg_table_name,
            schema=self.table_identifier.pg_schema_name,
        )


class DropIndexMigrationAction(MigrationAction):
    def __init__(self, table_identifier: TableIdentifier, index_name: str) -> None:
        self.table_identifier = table_identifier
        self.index_name = index_name

    def execute(self, op: "Operations") -> None:
        op.drop_index(
            index_name=self.index_name,
            table_name=self.table_identifier.pg_table_name,
            schema=self.table_identifier.pg_schema_name,
        )


class CreateUniqueConstraintMigrationAction(MigrationAction):
    def __init__(self, table_identifier: TableIdentifier, constraint_name: str, columns: list[str]) -> None:
        self.table_identifier = table_identifier
        self.constraint_name = constraint_name
        self.columns = columns

    def execute(self, op: "Operations") -> None:
        op.create_unique_constraint(
            constraint_name=self.constraint_name,
            table_name=self.table_identifier.pg_table_name,
            columns=self.columns,
            schema=self.table_identifier.pg_schema_name,
        )


class RenameConstraintMigrationAction(MigrationAction):
    def __init__(self, table_identifier: TableIdentifier, old_constraint_name: str, new_constraint_name: str) -> None:
        self.query = (
            f"ALTER TABLE {table_identifier.pg_escaped_qualified_name} RENAME CONSTRAINT "
            f"{pg_identifier_preparer.quote(old_constraint_name)} "
            f"TO {pg_identifier_preparer.quote(new_constraint_name)}"
        )

    def execute(self, op: "Operations") -> None:
        replaced = self.query.replace(":", "\\:")
        op.execute(replaced)


class CreateIndexMigrationAction(MigrationAction):
    def __init__(
        self, table_identifier: TableIdentifier, index_name: str, columns: list[str], using: str | None = None
    ) -> None:
        self.table_identifier = table_identifier
        self.index_name = index_name
        self.columns = columns
        self.using = using

    def execute(self, op: "Operations") -> None:
        op.create_index(
            index_name=self.index_name,
            table_name=self.table_identifier.pg_table_name,
            columns=self.columns,
            postgresql_using=self.using,
            schema=self.table_identifier.pg_schema_name,
        )


class RenameIndexMigrationAction(MigrationAction):
    def __init__(
        self,
        old_index_name: str,
        new_index_name: str,
        table_identifier: TableIdentifier,
        old_table_identifier: TableIdentifier | None = None,
    ) -> None:
        self.table_identifier = table_identifier
        self.old_table_identifier = old_table_identifier

        target_index = (
            f"{pg_identifier_preparer.quote(table_identifier.pg_schema_name)}.{pg_identifier_preparer.quote(old_index_name)}"
            if table_identifier.pg_schema_name
            else pg_identifier_preparer.quote(old_index_name)
        )

        self.query = f"ALTER INDEX {target_index} RENAME TO {pg_identifier_preparer.quote(new_index_name)}"

    def execute(self, op: "Operations") -> None:
        replaced = self.query.replace(":", "\\:")
        op.execute(replaced)


class DowngradeTransferDataMigrationAction(MigrationAction):
    """Migration Action used to convert columns into external ref columns.

    Args:
        table_identifier: Identifier of currently migrating table
        referenced_table_identifier: Identifier of referenced table (ref.model)
        source_column: Original column which is being converted to external ref (currently system only allows conversion from one column)
        columns: Mapping of new ref column names and referenced table's columns.
        target: Name of foreign table's mapping column

    Example:
        Let's say you have two tables called "Country" and "City", where the "Country" table references the "City" table.
        In the current scenario, the reference level is 4, meaning there is foreign key constraint, and it's mapped through "_id" column.

        The "City" table is referenced using these columns: "city._id".
        It's primary key consist of "id" and "code" columns.

        To convert this reference to level 3 or lower, you can use:

            DowngradeTransferDataMigrationAction(
                table_identifier=TableIdentifier("Country"),
                referenced_table_identifier=TableIdentifier("City"),
                ref_column=Column("city._id", "Country"),
                columns={
                    "city.id": Column("id", "City"),
                    "city.code": Column("code", "City")
                },
                target="_id"
            )
    """

    def __init__(
        self,
        table_identifier: TableIdentifier,
        referenced_table_identifier: TableIdentifier,
        source_column: sa.Column,
        columns: dict[str, sa.Column],
        target: str,
    ) -> None:
        original_table = sa.Table(
            table_identifier.pg_table_name,
            sa.MetaData(),
            source_column._copy(),
            *[sa.Column(key, column.type) for key, column in columns.items()],
            schema=table_identifier.pg_schema_name,
        )
        foreign_table = sa.Table(
            referenced_table_identifier.pg_table_name,
            sa.MetaData(),
            sa.Column("_id", UUID),
            *[column._copy() for column in columns.values()],
            schema=referenced_table_identifier.pg_schema_name,
        )
        if table_identifier.pg_qualified_name == referenced_table_identifier.pg_qualified_name:
            foreign_table = foreign_table.alias()
        self.query = (
            original_table.update()
            .values(**{key: foreign_table.columns[column.name] for key, column in columns.items()})
            .where(original_table.columns[source_column.name] == foreign_table.columns[target])
        )

    def execute(self, op: "Operations") -> None:
        op.execute(self.query)


class UpgradeTransferDataMigrationAction(MigrationAction):
    """Migration Action used to convert multiple columns into one internal ref column ("column._id").

    Args:
        table_identifier: Identifier of currently migrating table
        referenced_table_identifier: Identifier of referenced table (ref.model)
        ref_column: Newly created ref column, ending with "_id", ex: "column._id"
        columns: Dictionary of columns used to migrate, key is "referenced_table" column name. Value is migration table's column

    Example:
        Let's say you have two tables called "Country" and "City", where the "Country" table references the "City" table.
        In the current scenario, the reference level is 3, meaning there are no foreign keys and the reference is done using normal columns.

        The "City" table is referenced using these columns: "city.id", "city.code".

        To convert this reference to level 4 or higher, you can use:

            UpgradeTransferDataMigrationAction(
                table_identifier=TableIdentifier("Country"),
                referenced_table_identifier=TableIdentifier("City"),
                ref_column=Column("city._id"),
                columns={
                    "id": Column("city.id"),
                    "code": Column("city.code")
                }
            )
    """

    def __init__(
        self,
        table_identifier: TableIdentifier,
        referenced_table_identifier: TableIdentifier,
        ref_column: sa.Column,
        columns: dict[str, sa.Column],
    ) -> None:
        original_table = sa.Table(
            table_identifier.pg_table_name,
            sa.MetaData(),
            ref_column._copy(),
            *[column._copy() for column in columns.values()],
            schema=table_identifier.pg_schema_name,
        )
        referenced_table = sa.Table(
            referenced_table_identifier.pg_table_name,
            sa.MetaData(),
            sa.Column("_id", UUID),
            *[sa.Column(key, column.type) for key, column in columns.items()],
            schema=referenced_table_identifier.pg_schema_name,
        )
        if table_identifier.pg_qualified_name == referenced_table_identifier.pg_qualified_name:
            referenced_table = referenced_table.alias()
        self.query = (
            original_table.update()
            .values(**{ref_column.name: referenced_table.columns["_id"]})
            .where(
                sa.and_(
                    *[
                        original_table.columns[column.name] == referenced_table.columns[key]
                        for key, column in columns.items()
                    ]
                )
            )
        )

    def execute(self, op: "Operations") -> None:
        op.execute(self.query)


class CreateForeignKeyMigrationAction(MigrationAction):
    def __init__(
        self,
        source_table_identifier: TableIdentifier,
        referent_table_identifier: TableIdentifier,
        constraint_name: str,
        local_cols: list,
        remote_cols: list,
    ) -> None:
        self.constraint_name = constraint_name
        self.source_table_identifier = source_table_identifier
        self.referent_table_identifier = referent_table_identifier
        self.local_cols = local_cols
        self.remote_cols = remote_cols

    def execute(self, op: "Operations") -> None:
        op.create_foreign_key(
            constraint_name=self.constraint_name,
            source_table=self.source_table_identifier.pg_table_name,
            source_schema=self.source_table_identifier.pg_schema_name,
            referent_table=self.referent_table_identifier.pg_table_name,
            referent_schema=self.referent_table_identifier.pg_schema_name,
            local_cols=self.local_cols,
            remote_cols=self.remote_cols,
        )


class RenameSequenceMigrationAction(MigrationAction):
    def __init__(
        self,
        old_name: str,
        new_name: str,
        table_identifier: TableIdentifier,
        old_table_identifier: TableIdentifier | None = None,
    ) -> None:
        self.table_identifier = table_identifier
        self.old_table_identifier = old_table_identifier
        target_sequence = (
            f"{pg_identifier_preparer.quote(table_identifier.pg_schema_name)}.{pg_identifier_preparer.quote(old_name)}"
            if table_identifier.pg_schema_name
            else pg_identifier_preparer.quote(old_name)
        )

        self.query = f"ALTER SEQUENCE {target_sequence} RENAME TO {pg_identifier_preparer.quote(new_name)}"

    def execute(self, op: "Operations") -> None:
        replaced = self.query.replace(":", "\\:")
        op.execute(replaced)


class TransferJSONDataMigrationAction(MigrationAction):
    def __init__(
        self, table_identifier: TableIdentifier, source: sa.Column, columns: list[tuple[str, sa.Column]]
    ) -> None:
        # Hack to transfer data if columns do not exist
        # Create new table with just required columns exist
        # SQLAlchemy does not allow the use table actions when those columns do not exist
        meta = sa.MetaData()
        temp_table = sa.Table(
            table_identifier.pg_table_name,
            meta,
            source._copy(),
            *[column._copy() for _, column in columns],
            schema=table_identifier.pg_schema_name,
        )
        self.query = temp_table.update().values(
            **{temp_table.columns[column.name].name: source[key].astext for key, column in columns}
        )

    def execute(self, op: "Operations") -> None:
        op.execute(self.query)


class TransferColumnDataToJSONMigrationAction(MigrationAction):
    def __init__(
        self, table_identifier: TableIdentifier, source: sa.Column, columns: list[tuple[str, sa.Column]]
    ) -> None:
        # # Hack to transfer data if columns do not exist
        # # Create new table with just required columns exist
        # # SQLAlchemy does not allow the use table actions when those columns do not exist
        temp_table = sa.Table(
            table_identifier.pg_table_name,
            sa.MetaData(),
            source._copy(),
            *[column._copy() for _, column in columns],
            schema=table_identifier.pg_schema_name,
        )
        copied_source = temp_table.columns[source.name]
        results = []
        for key, value in columns:
            results.append(key)
            results.append(temp_table.columns[value.name])
        self.query = temp_table.update().values(
            **{copied_source.name: copied_source + sa.func.jsonb_build_object(*results)}
        )

    def execute(self, op: "Operations") -> None:
        op.execute(self.query)


class AddEmptyAttributeToJSONMigrationAction(MigrationAction):
    def __init__(self, table_identifier: TableIdentifier, source: sa.Column, key: str) -> None:
        temp_table = sa.Table(
            table_identifier.pg_table_name,
            sa.MetaData(),
            source._copy(),
            schema=table_identifier.pg_schema_name,
        )
        copied_source = temp_table.columns[source.name]
        self.query = temp_table.update().values(
            **{copied_source.name: copied_source + sa.func.jsonb_build_object(key, None)}
        )

    def execute(self, op: "Operations") -> None:
        op.execute(self.query)


class RenameJSONAttributeMigrationAction(MigrationAction):
    def __init__(self, table_identifier: TableIdentifier, source: sa.Column, old_key: str, new_key: str) -> None:
        temp_table = sa.Table(
            table_identifier.pg_table_name,
            sa.MetaData(),
            source._copy(),
            schema=table_identifier.pg_schema_name,
        )
        copied_source = temp_table.columns[source.name]
        self.query = (
            temp_table.update()
            .values(
                **{
                    copied_source.name: copied_source
                    - old_key
                    + sa.func.jsonb_build_object(new_key, copied_source[old_key])
                }
            )
            .where(copied_source.has_key(old_key))
        )

    def execute(self, op: "Operations") -> None:
        op.execute(self.query)


class RemoveJSONAttributeMigrationAction(MigrationAction):
    def __init__(self, table_identifier: TableIdentifier, source: sa.Column, key: str) -> None:
        temp_table = sa.Table(
            table_identifier.pg_table_name,
            sa.MetaData(),
            source._copy(),
            schema=table_identifier.pg_schema_name,
        )
        copied_source = temp_table.columns[source.name]
        self.query = (
            temp_table.update().values(**{copied_source.name: copied_source - key}).where(copied_source.has_key(key))
        )

    def execute(self, op: "Operations") -> None:
        op.execute(self.query)


class CreateSchemaMigrationAction(MigrationAction):
    def __init__(self, schema_name: str) -> None:
        self.schema_name = schema_name
        self.query = f"CREATE SCHEMA IF NOT EXISTS {pg_identifier_preparer.quote(schema_name)}"

    def execute(self, op: "Operations") -> None:
        op.execute(self.query)


class DistributeSchema(MigrationAction):
    def __init__(self, schema_name: str) -> None:
        self.schema_name = schema_name
        self.query = f"SELECT citus_schema_distribute('{pg_identifier_preparer.quote(schema_name)}')"

    def execute(self, op: "Operations") -> None:
        op.execute(self.query)


class DistributeReference(MigrationAction):
    def __init__(self, table_identifier: TableIdentifier) -> None:
        self.table_identifier = table_identifier
        self.query = f"SELECT create_reference_table('{table_identifier.pg_escaped_qualified_name}')"

    def execute(self, op: "Operations") -> None:
        op.execute(self.query)


class DistributeTable(MigrationAction):
    def __init__(self, table_identifier: TableIdentifier, column: str) -> None:
        self.table_identifier = table_identifier
        self.column = column
        self.query = f"SELECT create_distributed_table('{table_identifier.pg_escaped_qualified_name}', '{column}')"

    def execute(self, op: "Operations") -> None:
        op.execute(self.query)


class UndistributeSchema(MigrationAction):
    def __init__(self, schema_name: str) -> None:
        self.schema_name = schema_name
        self.query = f"SELECT citus_schema_undistribute('{pg_identifier_preparer.quote(schema_name)}')"

    def execute(self, op: "Operations") -> None:
        op.execute(self.query)


class UndistributeTable(MigrationAction):
    def __init__(self, table_identifier: TableIdentifier) -> None:
        self.table_identifier = table_identifier
        self.query = (
            f"SELECT undistribute_table('{table_identifier.pg_escaped_qualified_name}', cascade_via_foreign_keys=>true)"
        )

    def execute(self, op: "Operations") -> None:
        op.execute(self.query)


class MigrationHandler:
    def __init__(self) -> None:
        self.migrations: list[MigrationAction] = []

    def add_action(self, action: MigrationAction) -> "MigrationHandler":
        self.migrations.append(action)

        return self

    def has_constraint_been_dropped(self, constraint_name: str) -> bool:
        for migration in self.migrations:
            if isinstance(migration, DropConstraintMigrationAction):
                if migration.constraint_name == constraint_name:
                    return True
        return False

    def gather_migrations(self) -> Generator[MigrationAction, None, None]:
        yield from self.migrations

    def run_migrations(self, op: "Operations") -> None:
        for migration in self.gather_migrations():
            migration.execute(op)

    def count(self) -> int:
        return len(list(self.gather_migrations()))
