"""Explicit `_id` property with its own type, in the PostgreSQL backend (internal mode).

Models without an explicit `_id` keep the generated UUID primary key. Models with an explicit `_id`
store it with the declared type, use it as the primary key, and references to them store the same type.
"""

from pathlib import Path

import pytest
import sqlalchemy as sa
from _pytest.fixtures import FixtureRequest
from sqlalchemy.dialects import postgresql as pg

from spinta import commands
from spinta.backends import get_technical_base, is_technical_model
from spinta.backends.constants import TableType
from spinta.core.config import RawConfig
from spinta.exceptions import ReservedPropertySourceOrModelRefShouldBeSet, ReservedPropertyTypeShouldMatchBaseId
from spinta.testing.client import create_test_client
from spinta.testing.data import listdata
from spinta.testing.manifest import bootstrap_manifest, load_manifest_and_context


def _column_types(context, model_name: str) -> tuple[dict[str, sa.types.TypeEngine], sa.Table]:
    manifest = context.get("store").manifest
    model = commands.get_model(context, manifest, model_name)
    table = model.backend.get_table(model)
    return {name: column.type for name, column in table.columns.items()}, table


def _is_pk(table: sa.Table, column: str) -> bool:
    return column in [c.name for c in table.primary_key.columns]


def _insert(app, model: str, data: dict) -> dict:
    # `send` does not send top level `_id`, explicit ids are sent as they are.
    resp = app.post(model, json=data)
    assert resp.status_code == 201, resp.json()
    return resp.json()


def _bootstrap(rc, tmp_path, postgresql, request, manifest_type, manifest: str):
    return bootstrap_manifest(
        rc,
        manifest,
        backend=postgresql,
        tmp_path=tmp_path,
        manifest_type=manifest_type,
        request=request,
        full_load=True,
    )


# Parent has an explicit integer `_id` and is referenced by its `ref` key `code`.
REF_KEY_MANIFEST = """
    d | r | b | m | property | type    | ref  | source | level | access
    datasets/custom          |         |      |        |       |
      |   |   | Parent       |         | code |        |       |
      |   |   |   | _id      | integer |      |        |       | open
      |   |   |   | code     | integer |      |        |       | open
      |   |   |   | name     | string  |      |        |       | open
      |   |   | Child        |         | code |        |       |
      |   |   |   | code     | integer |      |        |       | open
      |   |   |   | parent   | ref     | Parent |      |       | open
"""

# Parent has an explicit integer `_id` which is also its `ref` key.
REF_ID_MANIFEST = """
    d | r | b | m | property | type    | ref    | source | level | access
    datasets/custom          |         |        |        |       |
      |   |   | Parent       |         | _id    |        |       |
      |   |   |   | _id      | integer |        |        |       | open
      |   |   |   | code     | integer |        |        |       | open
      |   |   |   | name     | string  |        |        |       | open
      |   |   | Child        |         | code   |        |       |
      |   |   |   | code     | integer |        |        |       | open
      |   |   |   | parent   | ref     | Parent |        |       | open
"""

# Model with the generated UUID primary key, same shape as above, must not change.
GENERATED_ID_MANIFEST = """
    d | r | b | m | property | type    | ref  | source | level | access
    datasets/custom          |         |      |        |       |
      |   |   | Parent       |         | code |        |       |
      |   |   |   | code     | integer |      |        |       | open
      |   |   |   | name     | string  |      |        |       | open
      |   |   | Child        |         | code |        |       |
      |   |   |   | code     | integer |      |        |       | open
      |   |   |   | parent   | ref     | Parent |      |       | open
"""


@pytest.mark.manifests("internal_sql", "csv")
def test_explicit_integer_id_with_ref_key(
    manifest_type: str,
    tmp_path: Path,
    rc: RawConfig,
    postgresql: str,
    request: FixtureRequest,
):
    context = _bootstrap(rc, tmp_path, postgresql, request, manifest_type, REF_KEY_MANIFEST)

    types, table = _column_types(context, "datasets/custom/Parent")
    assert isinstance(types["_id"], sa.Integer)
    assert _is_pk(table, "_id")

    types, table = _column_types(context, "datasets/custom/Child")
    assert isinstance(types["parent._id"], sa.Integer)
    assert any("Parent._id" in fk.target_fullname for fk in table.foreign_keys)

    app = create_test_client(context)
    app.authorize(["spinta_insert", "spinta_getall", "spinta_patch", "spinta_changes", "spinta_set_meta_fields"])
    parent_model = "datasets/custom/Parent"
    child_model = "datasets/custom/Child"

    _insert(app, parent_model, {"_id": 1, "code": 1, "name": "one"})
    _insert(app, parent_model, {"_id": 2, "code": 2, "name": "two"})
    _insert(app, child_model, {"code": 10, "parent": {"_id": 2, "code": 2}})

    result = app.get(child_model)
    assert listdata(result, "code", "parent") == [(10, {"_id": 2})]

    result = app.get(parent_model)
    assert listdata(result, "_id", "code", "name") == [(1, 1, "one"), (2, 2, "two")]

    # Patch by explicit integer `_id`, the change is recorded with the same type.
    rows = app.get(parent_model).json()["_data"]
    revision = next(row["_revision"] for row in rows if row["_id"] == 1)
    resp = app.patch(f"{parent_model}/1", json={"name": "uno", "_revision": revision})
    assert resp.status_code == 200, resp.json()

    result = app.get(parent_model)
    assert listdata(result, "_id", "name") == [(1, "uno"), (2, "two")]

    changes = app.get(f"{parent_model}/:changes").json()["_data"]
    assert [(change["_op"], change["_id"]) for change in changes] == [("insert", 1), ("insert", 2), ("patch", 1)]

    model = commands.get_model(context, context.get("store").manifest, parent_model)
    changelog = model.backend.get_table(model, TableType.CHANGELOG)
    assert isinstance(changelog.c["_rid"].type, sa.Integer)


@pytest.mark.manifests("internal_sql", "csv")
def test_insert_without_explicit_id_is_rejected(
    manifest_type: str,
    tmp_path: Path,
    rc: RawConfig,
    postgresql: str,
    request: FixtureRequest,
):
    context = _bootstrap(rc, tmp_path, postgresql, request, manifest_type, REF_KEY_MANIFEST)

    app = create_test_client(context)
    app.authorize(["spinta_insert", "spinta_getall", "spinta_set_meta_fields"])
    resp = app.post("datasets/custom/Parent", json={"code": 5, "name": "no id"})
    assert resp.status_code == 400
    assert resp.json()["errors"][0]["code"] == "RequiredProperty"


@pytest.mark.manifests("internal_sql", "csv")
def test_explicit_integer_id_is_the_reference_key(
    manifest_type: str,
    tmp_path: Path,
    rc: RawConfig,
    postgresql: str,
    request: FixtureRequest,
):
    context = _bootstrap(rc, tmp_path, postgresql, request, manifest_type, REF_ID_MANIFEST)

    types, table = _column_types(context, "datasets/custom/Parent")
    assert isinstance(types["_id"], sa.Integer)
    assert _is_pk(table, "_id")

    types, table = _column_types(context, "datasets/custom/Child")
    assert isinstance(types["parent._id"], sa.Integer)

    app = create_test_client(context)
    app.authorize(["spinta_insert", "spinta_getall", "spinta_patch", "spinta_changes", "spinta_set_meta_fields"])
    parent_model = "datasets/custom/Parent"
    child_model = "datasets/custom/Child"

    _insert(app, parent_model, {"_id": 7, "code": 1, "name": "seven"})
    _insert(app, child_model, {"code": 10, "parent": {"_id": 7}})

    result = app.get(child_model)
    assert listdata(result, "code", "parent") == [(10, {"_id": 7})]


@pytest.mark.manifests("internal_sql", "csv")
def test_generated_id_is_unchanged(
    manifest_type: str,
    tmp_path: Path,
    rc: RawConfig,
    postgresql: str,
    request: FixtureRequest,
):
    context = _bootstrap(rc, tmp_path, postgresql, request, manifest_type, GENERATED_ID_MANIFEST)

    types, table = _column_types(context, "datasets/custom/Parent")
    assert isinstance(types["_id"], pg.UUID)
    assert _is_pk(table, "_id")

    types, table = _column_types(context, "datasets/custom/Child")
    assert isinstance(types["parent._id"], pg.UUID)
    assert any("Parent._id" in fk.target_fullname for fk in table.foreign_keys)


def test_explicit_integer_id_without_ref_is_rejected(rc: RawConfig):
    with pytest.raises(ReservedPropertySourceOrModelRefShouldBeSet):
        load_manifest_and_context(
            rc,
            """
    d | r | b | m | property | type    | ref | source | level | access
    datasets/custom          |         |     |        |       |
      |   |   | Parent       |         |     |        |       |
      |   |   |   | _id      | integer |     |        |       | open
      |   |   |   | name     | string  |     |        |       | open
    """,
        )


@pytest.mark.manifests("internal_sql", "csv")
def test_upsert_by_explicit_integer_id(
    manifest_type: str,
    tmp_path: Path,
    rc: RawConfig,
    postgresql: str,
    request: FixtureRequest,
):
    context = _bootstrap(rc, tmp_path, postgresql, request, manifest_type, REF_KEY_MANIFEST)

    app = create_test_client(context)
    app.authorize(["spinta_upsert", "spinta_getall", "spinta_set_meta_fields"])
    parent_model = "datasets/custom/Parent"

    for name in ["three", "three again"]:
        resp = app.post(
            parent_model,
            json={"_data": [{"_op": "upsert", "_where": "eq(_id, 3)", "_id": 3, "code": 3, "name": name}]},
        )
        assert resp.status_code == 200, resp.json()

    result = app.get(parent_model)
    assert listdata(result, "_id", "code", "name") == [(3, 3, "three again")]


# Inherited model `addresses/AdminUnit` shares the `_id` of its base `locn/AdminUnit`.
BASE_ID_INTEGER = """      |   |   |   | _id     | integer |      |        |       | open
"""

INHERITED_MANIFEST = """
    d | r | b | m | property | type    | ref  | source | level | access
    datasets/locn           |         |      |        |       |
      |   |   | AdminUnit   |         | code |        |       |
{base_id}      |   |   |   | code    | integer |      |        |       | open
      |   |   |   | name    | string  |      |        |       | open
    datasets/addresses      |         |      |        |       |
      |   | /datasets/locn/AdminUnit  |        | code |        |       |
      |   |   | AdminUnit   |         | code |        |       |
      |   |   |   | _id     | integer |      |        |       | open
      |   |   |   | code    | integer |      |        |       | open
"""


@pytest.mark.manifests("internal_sql", "csv")
def test_inherited_model_with_the_same_explicit_id_type(
    manifest_type: str,
    tmp_path: Path,
    rc: RawConfig,
    postgresql: str,
    request: FixtureRequest,
):
    context = _bootstrap(
        rc, tmp_path, postgresql, request, manifest_type, INHERITED_MANIFEST.format(base_id=BASE_ID_INTEGER)
    )

    model = commands.get_model(context, context.get("store").manifest, "datasets/addresses/AdminUnit")
    table = model.backend.get_table(model)
    assert isinstance(table.c["_id"].type, sa.Integer)
    assert any("datasets/locn.AdminUnit._id" == fk.target_fullname for fk in table.foreign_keys)

    app = create_test_client(context)
    app.authorize(["spinta_insert", "spinta_getall", "spinta_set_meta_fields"])
    _insert(app, "datasets/locn/AdminUnit", {"_id": 1, "code": 1, "name": "one"})
    _insert(app, "datasets/addresses/AdminUnit", {"_id": 1, "code": 1})

    result = app.get("datasets/addresses/AdminUnit")
    assert listdata(result, "_id", "code") == [(1, 1)]


@pytest.mark.manifests("internal_sql", "csv")
def test_inherited_model_with_different_id_type_is_rejected(
    manifest_type: str,
    tmp_path: Path,
    rc: RawConfig,
    postgresql: str,
    request: FixtureRequest,
):
    with pytest.raises(ReservedPropertyTypeShouldMatchBaseId):
        # The base has generated (UUID) `_id`.
        _bootstrap(rc, tmp_path, postgresql, request, manifest_type, INHERITED_MANIFEST.format(base_id=""))


# `locn` is a vocabulary or a registry: it gives only semantics, its `_id` type is not used for internal storage.
# `addr` is a dataset, its model is based on the vocabulary model. Names are unique per test, the tables of the
# tests in the same database are not recreated by bootstrap.
NON_TECHNICAL_BASE_MANIFEST = """
    d | r | b | m | property | type | ref  | source | level | access
    datasets/{tag}_locn      |   |   |   |   | {kind} |      |        |       |
      |   |   | AdminUnit   |         | code |        |       |
      |   |   |   | _id     | integer |      |        |       | open
      |   |   |   | code    | integer |      |        |       | open
    datasets/{tag}_addr      |         |      |        |       |
      |   | /datasets/{tag}_locn/AdminUnit  |        | code |        |       |
      |   |   | AdminUnit   |         | code |        |       |
{child_id}      |   |   |   | code    | integer |      |        |       | open
"""

CHILD_GENERATED_ID = ""
CHILD_EXPLICIT_ID = """      |   |   |   | _id     | integer |      |        |       | open
"""


@pytest.mark.parametrize("kind", ["vocabulary", "registry"])
@pytest.mark.manifests("internal_sql", "csv")
def test_base_of_vocabulary_or_registry_does_not_define_id_type(
    kind: str,
    manifest_type: str,
    tmp_path: Path,
    rc: RawConfig,
    postgresql: str,
    request: FixtureRequest,
):
    # The base has integer `_id`, but it is not technical, so the child keeps its generated UUID and is not
    # a foreign key to the base table.
    tag = f"nontech_uuid_{kind}"
    context = _bootstrap(
        rc,
        tmp_path,
        postgresql,
        request,
        manifest_type,
        NON_TECHNICAL_BASE_MANIFEST.format(tag=tag, kind=kind, child_id=CHILD_GENERATED_ID),
    )

    model_name = f"datasets/{tag}_addr/AdminUnit"
    types, table = _column_types(context, model_name)
    assert isinstance(types["_id"], pg.UUID)
    assert _is_pk(table, "_id")
    assert not table.foreign_keys

    app = create_test_client(context)
    app.authorize(["spinta_insert", "spinta_getall"])
    _insert(app, model_name, {"code": 1})
    result = app.get(model_name)
    assert listdata(result, "code") == [1]


@pytest.mark.parametrize("kind", ["vocabulary", "registry"])
@pytest.mark.manifests("internal_sql", "csv")
def test_explicit_id_type_is_not_checked_against_vocabulary_or_registry_base(
    kind: str,
    manifest_type: str,
    tmp_path: Path,
    rc: RawConfig,
    postgresql: str,
    request: FixtureRequest,
):
    tag = f"nontech_int_{kind}"
    context = _bootstrap(
        rc,
        tmp_path,
        postgresql,
        request,
        manifest_type,
        NON_TECHNICAL_BASE_MANIFEST.format(tag=tag, kind=kind, child_id=CHILD_EXPLICIT_ID),
    )

    types, table = _column_types(context, f"datasets/{tag}_addr/AdminUnit")
    assert isinstance(types["_id"], sa.Integer)
    assert _is_pk(table, "_id")
    assert not table.foreign_keys


@pytest.mark.parametrize("kind", ["vocabulary", "registry"])
def test_dataset_kind_is_kept_in_internal_manifest(kind: str, rc: RawConfig, tmp_path: Path):
    tag = f"internal_{kind}"
    context, manifest = load_manifest_and_context(
        rc,
        NON_TECHNICAL_BASE_MANIFEST.format(tag=tag, kind=kind, child_id=CHILD_GENERATED_ID),
        manifest_type="internal_sql",
        tmp_path=tmp_path,
        full_load=False,
    )
    # Load the manifest back from the internal store, as the server does.
    with context:
        request_manifest = commands.create_request_manifest(context, manifest)
        context.set("request.manifest", request_manifest)
        commands.load_for_request(context, request_manifest)
        base = commands.get_model(context, request_manifest, f"datasets/{tag}_locn/AdminUnit")
        assert base.external.dataset.dataset_type == kind
        assert not is_technical_model(base)
        child = commands.get_model(context, request_manifest, f"datasets/{tag}_addr/AdminUnit")
        assert get_technical_base(child) is None


BASE_TECHNICAL_MANIFEST = """
    d | r | b | m | property | type | ref  | source | level | access
    datasets/techbase_locn   |   |   |   |   |      |      |        |       |
      |   |   | AdminUnit   |         | code |        |       |
      |   |   |   | _id     | integer |      |        |       | open
      |   |   |   | code    | integer |      |        |       | open
    datasets/techbase_addr  |         |      |        |       |
      |   | /datasets/techbase_locn/AdminUnit  |        | code |        |       |
      |   |   | AdminUnit   |         | code |        |       |
      |   |   |   | code    | integer |      |        |       | open
"""


@pytest.mark.manifests("internal_sql", "csv")
def test_dataset_base_with_explicit_id_requires_the_same_id_in_child(
    manifest_type: str,
    tmp_path: Path,
    rc: RawConfig,
    postgresql: str,
    request: FixtureRequest,
):
    # The base is a `dataset` with integer `_id`, the child has no `_id`, so it would get a UUID which does not fit
    # the table it inherits from.
    with pytest.raises(ReservedPropertyTypeShouldMatchBaseId):
        _bootstrap(rc, tmp_path, postgresql, request, manifest_type, BASE_TECHNICAL_MANIFEST)


# `locn` is a registry or a vocabulary, it has no data, its `AdminUnit` only defines the contract of references.
# `addr` is a dataset, it refers to `AdminUnit` by an integer `_id`, which is not checked against any table.
REFERENCE_TO_NON_TECHNICAL_MANIFEST = """
    d | r | b | m | property   | type    | ref                             | source | level | access
    datasets/{tag}_locn        |   |   |   |   | {kind} |                                 |        |       |
      |   |   | AdminUnit      |         | code                            |        |       |
      |   |   |   | _id        | integer |                                 |        |       | open
      |   |   |   | code       | integer |                                 |        |       | open
    datasets/{tag}_addr        |         |                                 |        |       |
      |   |   | Location       |         | code                            |        |       |
      |   |   |   | code       | integer |                                 |        |       | open
      |   |   |   | admin_unit | ref     | /datasets/{tag}_locn/AdminUnit  |        |       | open
"""


@pytest.mark.parametrize("kind", ["vocabulary", "registry"])
@pytest.mark.manifests("internal_sql", "csv")
def test_reference_to_vocabulary_or_registry_has_no_foreign_key(
    kind: str,
    manifest_type: str,
    tmp_path: Path,
    rc: RawConfig,
    postgresql: str,
    request: FixtureRequest,
):
    tag = f"refnontech_{kind}"
    context = _bootstrap(
        rc,
        tmp_path,
        postgresql,
        request,
        manifest_type,
        REFERENCE_TO_NON_TECHNICAL_MANIFEST.format(tag=tag, kind=kind),
    )
    # The reference has the type of the referenced `_id`, but there is no foreign key to the registry table.
    types, table = _column_types(context, f"datasets/{tag}_addr/Location")
    assert isinstance(types["admin_unit._id"], sa.Integer)
    assert not [fk for fk in table.foreign_keys if "AdminUnit" in fk.target_fullname]

    # The referenced object is not in any table, its `_id` is only stored as an integer.
    app = create_test_client(context)
    app.authorize(["spinta_insert", "spinta_getall"])
    location = f"datasets/{tag}_addr/Location"
    _insert(app, location, {"code": 10, "admin_unit": {"_id": 1, "code": 1}})
    _insert(app, location, {"code": 11, "admin_unit": {"_id": 2, "code": 2}})

    result = app.get(location)
    assert listdata(result, "code", "admin_unit") == [(10, {"_id": 1}), (11, {"_id": 2})]
