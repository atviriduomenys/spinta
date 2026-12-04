import pytest
import sqlalchemy as sa

from spinta.manifests.tabular.helpers import striptable
from spinta.testing.client import create_client
from spinta.testing.datasets import create_sqlite_db
from spinta.testing.tabular import create_tabular_manifest

# `Gyvenviete.seniunija` refers to `Seniunija` by `sen_kodas`. Source has an empty string for
# villages without `Seniunija`, which is a missing reference, not an invalid `_id`.
_MANIFEST = """
d | r | b | m | property  | type    | ref       | source    | prepare | access
example                   |         |           |           |         |
  | db                    |         | sql       |           |         |
  |                       |         |           |           |         |
  |   |   | Gyvenviete    |         | code      | gyvenviete |        |
  |   |   |   | _id       | integer |           |           |         | open
  |   |   |   | code      | integer |           | gyv_kodas |         | open
  |   |   |   | seniunija | ref     | Seniunija | sen_kodas |         | open
  |   |   | Seniunija     |         | code      | seniunija |         |
  |   |   |   | _id       | integer |           |           |         | open
  |   |   |   | code      | integer |           | sen_kodas |         | open
"""


@pytest.fixture(scope="module")
def geodb_empty_ref():
    with create_sqlite_db(
        {
            "gyvenviete": [
                sa.Column("id", sa.Integer, primary_key=True),
                sa.Column("gyv_kodas", sa.Integer),
                sa.Column("sen_kodas", sa.Text),
            ],
            "seniunija": [
                sa.Column("id", sa.Integer, primary_key=True),
                sa.Column("sen_kodas", sa.Integer),
            ],
        }
    ) as db:
        db.write(
            "gyvenviete",
            [
                {"id": 1, "gyv_kodas": 10, "sen_kodas": ""},
                {"id": 2, "gyv_kodas": 11, "sen_kodas": "5"},
            ],
        )
        db.write("seniunija", [{"id": 1, "sen_kodas": 5}])
        yield db


def test_getall_empty_ref_value_is_no_reference(context, rc, tmp_path, geodb_empty_ref):
    create_tabular_manifest(context, tmp_path / "manifest.csv", striptable(_MANIFEST))
    app = create_client(rc, tmp_path, geodb_empty_ref, mode="external")

    resp = app.get("/example/Gyvenviete?select(_id,seniunija)")
    assert resp.status_code == 200
    assert resp.json()["_data"] == [
        {"_id": 10, "seniunija": None},
        {"_id": 11, "seniunija": {"_id": 5}},
    ]
