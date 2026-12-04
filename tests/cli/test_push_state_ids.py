"""Push state must match rows whose `_id` is an int against text ids stored in the state DB.

The state tables store `id` as text (SQLite coerces integers to text), while `_id` taken from
local data is an int. See saugykla/issues/02-push-state-integer-id.md.
"""

import sqlalchemy as sa

from spinta.cli.helpers.push.components import PushRow
from spinta.cli.helpers.push.read import _compare_data_with_state_rows
from spinta.cli.helpers.push.state import check_push_state
from spinta.cli.helpers.push.utils import get_data_checksum

MODEL_TYPE = "datasets/gov/rc/ar/uapi/addr/Apskritis"


class _FakeContext:
    def __init__(self, conn):
        self._conn = conn

    def get(self, key):
        assert key == "push.state.conn"
        return self._conn


def _state_metadata():
    metadata = sa.MetaData()
    sa.Table(
        MODEL_TYPE,
        metadata,
        sa.Column("id", sa.Unicode, primary_key=True),
        sa.Column("checksum", sa.Unicode),
        sa.Column("revision", sa.Unicode),
        sa.Column("pushed", sa.DateTime),
        sa.Column("error", sa.Boolean),
        sa.Column("data", sa.Unicode),
    )
    return metadata


def _push_row(_id: int, extra: dict | None = None) -> PushRow:
    data = {"_type": MODEL_TYPE, "_id": _id, "kodas": "x"}
    data.update(extra or {})
    return PushRow(None, data, checksum=None)


def _engine_with_state_row(state_id: str, checksum: str, revision: str):
    engine = sa.create_engine("sqlite://")
    metadata = _state_metadata()
    metadata.create_all(engine)
    conn = engine.connect()
    conn.execute(
        metadata.tables[MODEL_TYPE]
        .insert()
        .values(
            id=state_id,
            checksum=checksum,
            revision=revision,
            error=False,
        )
    )
    return conn, metadata


def test_check_push_state_matches_int_id_against_text_state_row():
    # Different checksum, so the row must be sent as a patch with the stored revision.
    conn, metadata = _engine_with_state_row("1", checksum="stale", revision="rev-1")
    row = _push_row(1)

    rows = list(check_push_state(_FakeContext(conn), [row], metadata))

    assert len(rows) == 1
    assert rows[0].op == "patch"
    assert rows[0].saved is True
    assert rows[0].data["_revision"] == "rev-1"


def test_check_push_state_skips_unchanged_int_id_row():
    data = {"_type": MODEL_TYPE, "_id": 1, "kodas": "x"}
    checksum = get_data_checksum(data, None)
    conn, metadata = _engine_with_state_row("1", checksum=checksum, revision="rev-1")
    row = PushRow(None, data, checksum=None)

    rows = list(check_push_state(_FakeContext(conn), [row], metadata))

    # Unchanged rows are skipped, not yielded again.
    assert rows == []


def test_check_push_state_unknown_int_id_is_insert():
    conn, metadata = _engine_with_state_row("1", checksum="x", revision="rev-1")
    row = _push_row(2)

    rows = list(check_push_state(_FakeContext(conn), [row], metadata))

    assert len(rows) == 1
    assert rows[0].op == "insert"
    assert rows[0].saved is False


def test_compare_data_with_state_rows_int_matches_text():
    metadata = _state_metadata()
    table = metadata.tables[MODEL_TYPE]

    assert _compare_data_with_state_rows({"_id": 1}, {table.c.id: "1"}, table) is True
    assert _compare_data_with_state_rows({"_id": 2}, {table.c.id: "1"}, table) is False


def test_compare_data_with_state_rows_uuid_unchanged():
    metadata = _state_metadata()
    table = metadata.tables[MODEL_TYPE]
    uuid = "7b1f2a4e-0c3d-4e5f-8a9b-1c2d3e4f5a6b"

    assert _compare_data_with_state_rows({"_id": uuid}, {table.c.id: uuid}, table) is True
    assert _compare_data_with_state_rows({"_id": uuid}, {table.c.id: "other"}, table) is False
