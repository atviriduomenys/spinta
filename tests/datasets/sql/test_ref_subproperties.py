import pytest
import sqlalchemy as sa

from spinta.manifests.tabular.helpers import striptable
from spinta.testing.client import create_client
from spinta.testing.datasets import create_sqlite_db
from spinta.testing.tabular import create_tabular_manifest
from spinta.testing.utils import get_error_codes

# `Apskritis.admin_unit` is a ref to `AdminUnit`, which lives in a dataset without
# a resource, so the model has no backend and its `_id` cannot be looked up by
# selecting rows. `admin_unit` has a `prepare` value and sub-properties.
_MANIFEST = """
d | r | b | m | property             | type    | ref                  | source      | prepare     | access
example                              |         |                      |             |             |
  | db                               |         | sql                  |             |             |
  |                                  |         |                      |             |             |
  |   |   | Apskritis                |         | code                 | apskritis   |             |
  |   |   |   | _id                  | integer |                      |             |             | open
  |   |   |   | code                 | integer |                      | adm_kodas   |             | open
  |   |   |   | name@lt              | string  |                      | pavadinimas |             | open
  |   |   |   | admin_unit           | ref     | /addresses/AdminUnit |             | 1           | open
  |   |   |   | admin_unit.code      | integer |                      |             | 1           | open
  |   |   |   | admin_unit.level     | string  |                      | tipas       |             | open
  |   |   |   | admin_unit.name@lt   | string  |                      |             | "Apskritis" | open
  |   |   |   | admin_unit.santrumpa | string  |                      | santrumpa   |             | open
addresses                            |         |                      |             |             |
  |   |   | AdminUnit                |         | code                 |             |             |
  |   |   |   | _id                  | integer |                      |             |             | open
  |   |   |   | code                 | integer |                      |             |             | open
  |   |   |   | level                | string  |                      |             |             | open
  |   |   |   | name@lt              | string  |                      |             |             | open
  |   |   |   | santrumpa            | string  |                      |             |             | open
"""

# Same as `_MANIFEST`, but `admin_unit` has no `prepare` and no `source`, so its
# value is built from the sub-properties only.
_MANIFEST_WITHOUT_REF_PREPARE = """
d | r | b | m | property             | type    | ref                  | source      | prepare     | access
example                              |         |                      |             |             |
  | db                               |         | sql                  |             |             |
  |                                  |         |                      |             |             |
  |   |   | Apskritis                |         | code                 | apskritis   |             |
  |   |   |   | _id                  | integer |                      |             |             | open
  |   |   |   | code                 | integer |                      | adm_kodas   |             | open
  |   |   |   | name@lt              | string  |                      | pavadinimas |             | open
  |   |   |   | admin_unit           | ref     | /addresses/AdminUnit |             |             | open
  |   |   |   | admin_unit.code      | integer |                      |             | 1           | open
  |   |   |   | admin_unit.level     | string  |                      | tipas       |             | open
  |   |   |   | admin_unit.name@lt   | string  |                      |             | "Apskritis" | open
  |   |   |   | admin_unit.santrumpa | string  |                      | santrumpa   |             | open
addresses                            |         |                      |             |             |
  |   |   | AdminUnit                |         | code                 |             |             |
  |   |   |   | _id                  | integer |                      |             |             | open
  |   |   |   | code                 | integer |                      |             |             | open
  |   |   |   | level                | string  |                      |             |             | open
  |   |   |   | name@lt              | string  |                      |             |             | open
  |   |   |   | santrumpa            | string  |                      |             |             | open
"""

# Same as `_MANIFEST`, but `AdminUnit` has no `_id` declared, so its `_id` is the
# default keymap based one. The model has no resource, so the keymap must not be
# used to look it up.
_MANIFEST_DEFAULT_ID = """
d | r | b | m | property             | type    | ref                  | source      | prepare     | access
example                              |         |                      |             |             |
  | db                               |         | sql                  |             |             |
  |                                  |         |                      |             |             |
  |   |   | Apskritis                |         | code                 | apskritis   |             |
  |   |   |   | _id                  | integer |                      |             |             | open
  |   |   |   | code                 | integer |                      | adm_kodas   |             | open
  |   |   |   | name@lt              | string  |                      | pavadinimas |             | open
  |   |   |   | admin_unit           | ref     | /addresses/AdminUnit |             | 1           | open
  |   |   |   | admin_unit.code      | integer |                      |             | 1           | open
  |   |   |   | admin_unit.level     | string  |                      | tipas       |             | open
  |   |   |   | admin_unit.name@lt   | string  |                      |             | "Apskritis" | open
  |   |   |   | admin_unit.santrumpa | string  |                      | santrumpa   |             | open
addresses                            |         |                      |             |             |
  |   |   | AdminUnit                |         | code                 |             |             |
  |   |   |   | code                 | integer |                      |             |             | open
  |   |   |   | level                | string  |                      |             |             | open
  |   |   |   | name@lt              | string  |                      |             |             | open
  |   |   |   | santrumpa            | string  |                      |             |             | open
"""

# `admin_unit` refers to `AdminUnit` by `level`, which is not its primary key, so
# its `_id` cannot be built without looking the row up in `AdminUnit`.
_MANIFEST_REF_NOT_PKEY = """
d | r | b | m | property   | type    | ref                    | source | prepare     | access
example                    |         |                        |        |             |
  | db                     |         | sql                    |        |             |
  |                        |         |                        |        |             |
  |   |   | Apskritis      |         | code                   | apskritis |          |
  |   |   |   | _id        | integer |                        |        |             | open
  |   |   |   | code       | integer |                        | adm_kodas |          | open
  |   |   |   | admin_unit | ref     | /addresses/AdminUnit[level] |   | "apskritis" | open
addresses                  |         |                        |        |             |
  |   |   | AdminUnit      |         | code                   |        |             |
  |   |   |   | _id        | integer |                        |        |             | open
  |   |   |   | code       | integer |                        |        |             | open
  |   |   |   | level      | string  |                        |        |             | open
"""

_EXPECTED_ADMIN_UNIT = {
    "_id": 1,
    "code": 1,
    "level": "apskritis",
    "name": "Apskritis",
    "santrumpa": "apskr.",
}


@pytest.fixture(scope="module")
def geodb_apskritis():
    with create_sqlite_db(
        {
            "apskritis": [
                sa.Column("id", sa.Integer, primary_key=True),
                sa.Column("adm_kodas", sa.Integer),
                sa.Column("tipas", sa.Text),
                sa.Column("santrumpa", sa.Text),
                sa.Column("pavadinimas", sa.Text),
            ]
        }
    ) as db:
        db.write(
            "apskritis",
            [
                {
                    "id": 1,
                    "adm_kodas": 1,
                    "tipas": "apskritis",
                    "santrumpa": "apskr.",
                    "pavadinimas": "Alytaus",
                },
            ],
        )
        yield db


def test_getone_ref_with_prepare_is_built_from_sub_properties(context, rc, tmp_path, geodb_apskritis):
    create_tabular_manifest(context, tmp_path / "manifest.csv", striptable(_MANIFEST))
    app = create_client(rc, tmp_path, geodb_apskritis, mode="external")

    resp = app.get("/example/Apskritis/1")
    assert resp.status_code == 200
    assert resp.json()["admin_unit"] == _EXPECTED_ADMIN_UNIT


def test_getall_ref_with_prepare_is_built_from_sub_properties(context, rc, tmp_path, geodb_apskritis):
    create_tabular_manifest(context, tmp_path / "manifest.csv", striptable(_MANIFEST))
    app = create_client(rc, tmp_path, geodb_apskritis, mode="external")

    resp = app.get("/example/Apskritis")
    assert resp.status_code == 200
    rows = resp.json()["_data"]
    assert [row["admin_unit"] for row in rows] == [_EXPECTED_ADMIN_UNIT]


def test_getall_select_ref_sub_properties(context, rc, tmp_path, geodb_apskritis):
    create_tabular_manifest(context, tmp_path / "manifest.csv", striptable(_MANIFEST))
    app = create_client(rc, tmp_path, geodb_apskritis, mode="external")

    resp = app.get("/example/Apskritis?select(_id,admin_unit.code,admin_unit.level)")
    assert resp.status_code == 200
    assert resp.json()["_data"] == [{"_id": 1, "admin_unit": {"code": 1, "level": "apskritis"}}]


def test_getone_ref_without_prepare_is_built_from_sub_properties(context, rc, tmp_path, geodb_apskritis):
    create_tabular_manifest(context, tmp_path / "manifest.csv", striptable(_MANIFEST_WITHOUT_REF_PREPARE))
    app = create_client(rc, tmp_path, geodb_apskritis, mode="external")

    resp = app.get("/example/Apskritis/1")
    assert resp.status_code == 200
    # No `_id`: a ref without a source has no column to take it from.
    assert resp.json()["admin_unit"] == {k: v for k, v in _EXPECTED_ADMIN_UNIT.items() if k != "_id"}


def test_ref_to_model_without_resource_and_default_id_has_no_keymap_lookup(context, rc, tmp_path, geodb_apskritis):
    create_tabular_manifest(context, tmp_path / "manifest.csv", striptable(_MANIFEST_DEFAULT_ID))
    app = create_client(rc, tmp_path, geodb_apskritis, mode="external")

    resp = app.get("/example/Apskritis/1")
    assert resp.status_code == 200
    # Keymap is not used for models without resource, so `_id` is null.
    assert resp.json()["admin_unit"] == {**_EXPECTED_ADMIN_UNIT, "_id": None}


def test_ref_to_model_without_backend_not_by_primary_key_raises(context, rc, tmp_path, geodb_apskritis):
    create_tabular_manifest(context, tmp_path / "manifest.csv", striptable(_MANIFEST_REF_NOT_PKEY))
    app = create_client(rc, tmp_path, geodb_apskritis, mode="external")

    resp = app.get("/example/Apskritis/1")
    assert resp.status_code == 400
    assert get_error_codes(resp.json()) == ["RefIdNotResolvable"]


# Same shape as the Saugykla manifest: `Apskritis` has its own `name` text without a
# source, and the ref's `name` is only declared as the `admin_unit.name@lt` language
# property. Both are named `name`, but they are different properties.
_MANIFEST_SAME_NAME_AS_REF_SUB_PROPERTY = """
d | r | b | m | property           | type    | ref                  | source      | prepare     | access
example                            |         |                      |             |             |
  | db                             |         | sql                  |             |             |
  |                                |         |                      |             |             |
  |   |   | Apskritis              |         | code                 | apskritis   |             |
  |   |   |   | _id                | integer |                      |             |             | open
  |   |   |   | code               | integer |                      | adm_kodas   |             | open
  |   |   |   | name               | text    |                      |             |             | open
  |   |   |   | name@lt            | string  |                      | pavadinimas |             | open
  |   |   |   | admin_unit         | ref     | /addresses/AdminUnit |             | 1           | open
  |   |   |   | admin_unit.code    | integer |                      |             | 1           | open
  |   |   |   | admin_unit.name@lt | string  |                      |             | "Apskritis" | open
addresses                          |         |                      |             |             |
  |   |   | AdminUnit              |         | code                 |             |             |
  |   |   |   | _id                | integer |                      |             |             | open
  |   |   |   | code               | integer |                      |             |             | open
  |   |   |   | name               | text    |                      |             |             | open
  |   |   |   | name@lt            | string  |                      |             |             | open
"""


def test_getall_text_and_ref_sub_property_with_same_name(context, rc, tmp_path, geodb_apskritis):
    create_tabular_manifest(context, tmp_path / "manifest.csv", striptable(_MANIFEST_SAME_NAME_AS_REF_SUB_PROPERTY))
    app = create_client(rc, tmp_path, geodb_apskritis, mode="external")

    resp = app.get("/example/Apskritis")
    assert resp.status_code == 200
    assert resp.json()["_data"][0]["name"] == "Alytaus"
    assert resp.json()["_data"][0]["admin_unit"]["name"] == "Apskritis"


def test_getall_filter_by_ref_sub_property(context, rc, tmp_path, geodb_apskritis):
    create_tabular_manifest(context, tmp_path / "manifest.csv", striptable(_MANIFEST))
    app = create_client(rc, tmp_path, geodb_apskritis, mode="external")

    resp = app.get('/example/Apskritis?admin_unit.level="apskritis"')
    assert resp.status_code == 200
    assert [row["admin_unit"]["level"] for row in resp.json()["_data"]] == ["apskritis"]

    resp = app.get('/example/Apskritis?admin_unit.level="savivaldybe"')
    assert resp.status_code == 200
    assert resp.json()["_data"] == []


def test_getall_filter_by_ref_sub_property_list(context, rc, tmp_path, geodb_apskritis):
    create_tabular_manifest(context, tmp_path / "manifest.csv", striptable(_MANIFEST))
    app = create_client(rc, tmp_path, geodb_apskritis, mode="external")

    resp = app.get('/example/Apskritis?admin_unit.level=["apskritis","savivaldybe"]')
    assert resp.status_code == 200
    assert [row["admin_unit"]["level"] for row in resp.json()["_data"]] == ["apskritis"]


def test_getall_filter_by_ref_sub_property_with_constant_prepare(context, rc, tmp_path, geodb_apskritis):
    # `admin_unit.code` has only a literal `prepare` (1), it has no `source` column.
    create_tabular_manifest(context, tmp_path / "manifest.csv", striptable(_MANIFEST))
    app = create_client(rc, tmp_path, geodb_apskritis, mode="external")

    resp = app.get("/example/Apskritis?admin_unit.code=1")
    assert resp.status_code == 200
    assert [row["admin_unit"]["code"] for row in resp.json()["_data"]] == [1]

    resp = app.get("/example/Apskritis?admin_unit.code=10")
    assert resp.status_code == 200
    assert resp.json()["_data"] == []


def test_getall_filter_by_ref_sub_property_with_constant_prepare_list(context, rc, tmp_path, geodb_apskritis):
    create_tabular_manifest(context, tmp_path / "manifest.csv", striptable(_MANIFEST))
    app = create_client(rc, tmp_path, geodb_apskritis, mode="external")

    resp = app.get("/example/Apskritis?admin_unit.code=[1,2]")
    assert resp.status_code == 200
    assert [row["admin_unit"]["code"] for row in resp.json()["_data"]] == [1]

    resp = app.get("/example/Apskritis?admin_unit.code=[10,20]")
    assert resp.status_code == 200
    assert resp.json()["_data"] == []


# `kind` is a top level text property with only a literal `prepare`, it has no `source`.
_MANIFEST_CONSTANT_TEXT = """
d | r | b | m | property | type    | ref | source      | prepare     | access
example                    |         |     |             |             |
  | db                     |         | sql |             |             |
  |                        |         |     |             |             |
  |   |   | Apskritis      |         | code | apskritis  |             |
  |   |   |   | _id        | integer |     |             |             | open
  |   |   |   | code       | integer |     | adm_kodas   |             | open
  |   |   |   | kind       | string  |     |             | "Apskritis" | open
"""


def test_getall_filter_by_constant_text_prepare(context, rc, tmp_path, geodb_apskritis):
    create_tabular_manifest(context, tmp_path / "manifest.csv", striptable(_MANIFEST_CONSTANT_TEXT))
    app = create_client(rc, tmp_path, geodb_apskritis, mode="external")

    resp = app.get('/example/Apskritis?kind="Apskritis"')
    assert resp.status_code == 200, resp.json()
    assert len(resp.json()["_data"]) == 1

    resp = app.get('/example/Apskritis?kind="Savivaldybė"')
    assert resp.status_code == 200, resp.json()
    assert resp.json()["_data"] == []


# Same as `_MANIFEST`, with a scope that filters by a constant ref sub-property.
_MANIFEST_SCOPE_CONSTANT_REF_SUB_PROPERTY = """
d | r | b | m | property             | type    | ref                  | source      | prepare           | access
example                              |         |                      |             |                   |
  | db                               |         | sql                  |             |                   |
  |                                  |         |                      |             |                   |
  |   |   | Apskritis                |         | code                 | apskritis   |                   |
  |                                  | scope   | vilnius              |             | admin_unit.code=1 |
  |   |   |   | _id                  | integer |                      |             |                   | open
  |   |   |   | code                 | integer |                      | adm_kodas   |                   | open
  |   |   |   | name@lt              | string  |                      | pavadinimas |                   | open
  |   |   |   | admin_unit           | ref     | /addresses/AdminUnit |             | 1                 | open
  |   |   |   | admin_unit.code      | integer |                      |             | 1                 | open
  |   |   |   | admin_unit.level     | string  |                      | tipas       |                   | open
  |   |   |   | admin_unit.name@lt   | string  |                      |             | "Apskritis"       | open
  |   |   |   | admin_unit.santrumpa | string  |                      | santrumpa   |                   | open
addresses                            |         |                      |             |                   |
  |   |   | AdminUnit                |         | code                 |             |                   |
  |   |   |   | _id                  | integer |                      |             |                   | open
  |   |   |   | code                 | integer |                      |             |                   | open
  |   |   |   | level                | string  |                      |             |                   | open
  |   |   |   | name@lt              | string  |                      |             |                   | open
  |   |   |   | santrumpa            | string  |                      |             |                   | open
"""


def test_getall_scope_with_constant_ref_sub_property(context, rc, tmp_path, geodb_apskritis):
    create_tabular_manifest(context, tmp_path / "manifest.csv", striptable(_MANIFEST_SCOPE_CONSTANT_REF_SUB_PROPERTY))
    app = create_client(rc, tmp_path, geodb_apskritis, mode="external")

    resp = app.get("/example/Apskritis/@vilnius")
    assert resp.status_code == 200, resp.json()
    assert len(resp.json()["_data"]) == 1

    resp = app.get("/example/Apskritis?admin_unit.code=10")
    assert resp.status_code == 200, resp.json()
    assert resp.json()["_data"] == []


# Same shape as the `Savivaldybe.apskritis` ref in the cpva-final demo: the ref has
# its own `source` column, which holds the referenced `Apskritis.code`, and `_id`
# of the ref is that stored value.
_MANIFEST_REF_ID_FILTER = """
d | r | b | m | property   | type    | ref        | source      | prepare       | access
example                    |         |            |             |               |
  | db                     |         | sql        |             |               |
  |                        |         |            |             |               |
  |   |   | Apskritis      |         | code       | apskritis   |               |
  |   |   |   | _id        | integer |            |             |               | open
  |   |   |   | code       | integer |            | adm_kodas   |               | open
  |   |   | Savivaldybe    |         | code       | savivaldybe |               |
  |                        | scope   | vilnius    |             | apskritis._id=10 |
  |   |   |   | _id        | integer |            |             |               | open
  |   |   |   | code       | integer |            | sav_kodas   |               | open
  |   |   |   | name       | string  |            | pavadinimas |               | open
  |   |   |   | apskritis  | ref     | Apskritis  | adm_kodas   |               | open
"""


@pytest.fixture(scope="module")
def geodb_savivaldybe():
    with create_sqlite_db(
        {
            "apskritis": [
                sa.Column("id", sa.Integer, primary_key=True),
                sa.Column("adm_kodas", sa.Integer),
                sa.Column("pavadinimas", sa.Text),
            ],
            "savivaldybe": [
                sa.Column("id", sa.Integer, primary_key=True),
                sa.Column("sav_kodas", sa.Integer),
                sa.Column("adm_kodas", sa.Integer),
                sa.Column("pavadinimas", sa.Text),
            ],
        }
    ) as db:
        db.write(
            "apskritis",
            [
                {"id": 1, "adm_kodas": 1, "pavadinimas": "Alytaus"},
                {"id": 2, "adm_kodas": 10, "pavadinimas": "Vilniaus"},
            ],
        )
        db.write(
            "savivaldybe",
            [
                {"id": 1, "sav_kodas": 11, "adm_kodas": 1, "pavadinimas": "Alytaus miesto"},
                {"id": 2, "sav_kodas": 13, "adm_kodas": 10, "pavadinimas": "Vilniaus miesto"},
                {"id": 3, "sav_kodas": 14, "adm_kodas": 10, "pavadinimas": "Trakų"},
            ],
        )
        yield db


def test_getall_filter_by_ref_id_compares_ref_source_column(context, rc, tmp_path, geodb_savivaldybe):
    create_tabular_manifest(context, tmp_path / "manifest.csv", striptable(_MANIFEST_REF_ID_FILTER))
    app = create_client(rc, tmp_path, geodb_savivaldybe, mode="external")

    resp = app.get("/example/Savivaldybe?apskritis._id=10")
    assert resp.status_code == 200, resp.json()
    assert sorted(row["name"] for row in resp.json()["_data"]) == ["Trakų", "Vilniaus miesto"]

    resp = app.get("/example/Savivaldybe?apskritis._id=[1,10]")
    assert resp.status_code == 200, resp.json()
    assert len(resp.json()["_data"]) == 3

    resp = app.get("/example/Savivaldybe?apskritis._id=99")
    assert resp.status_code == 200, resp.json()
    assert resp.json()["_data"] == []


def test_getall_scope_with_ref_id_filter(context, rc, tmp_path, geodb_savivaldybe):
    create_tabular_manifest(context, tmp_path / "manifest.csv", striptable(_MANIFEST_REF_ID_FILTER))
    app = create_client(rc, tmp_path, geodb_savivaldybe, mode="external")

    resp = app.get("/example/Savivaldybe/@vilnius")
    assert resp.status_code == 200, resp.json()
    assert sorted(row["name"] for row in resp.json()["_data"]) == ["Trakų", "Vilniaus miesto"]


def test_getall_filter_by_ref_id_without_source_is_not_implemented(context, rc, tmp_path, geodb_apskritis):
    # `admin_unit` has only a literal `prepare`, its `_id` is not stored in a column.
    create_tabular_manifest(context, tmp_path / "manifest.csv", striptable(_MANIFEST))
    app = create_client(rc, tmp_path, geodb_apskritis, mode="external")

    resp = app.get("/example/Apskritis?admin_unit._id=1")
    assert resp.status_code == 500
    assert get_error_codes(resp.json()) == ["NotImplementedFeature"]
