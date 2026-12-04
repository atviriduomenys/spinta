import datetime
import hashlib
import json
import logging
import textwrap
from collections.abc import Callable
from typing import Any
from unittest.mock import Mock

import pytest
import requests
import sqlalchemy as sa
from pprintpp import pformat
from requests import PreparedRequest
from responses import GET, POST, RequestsMock

from spinta import commands
from spinta.backends.components import Backend
from spinta import commands, spyna
from spinta.auth import AdminToken
from spinta.cli.helpers.data import read_model_data
from spinta.cli.helpers.errors import ErrorCounter
from spinta.cli.helpers.push.components import PushRow, State
from spinta.cli.helpers.push.state import init_push_state, reset_pushed
from spinta.cli.helpers.push.sync import _build_push_state_sync_url, _fetch_all_model_data
from spinta.cli.helpers.push.write import (
    _map_sent_and_recv,
    _send_and_receive,
    get_row_for_error,
    prepare_rows_with_errors,
    push,
    send_request,
)
from spinta.components import Config, Model
from spinta.cli.helpers.push.components import PUSH_SESSION_ID, PushOperation, PushRow, State
from spinta.cli.helpers.push.error import get_rows_with_errors, get_rows_with_errors_counts
from spinta.cli.helpers.push.read import read_rows
from spinta.cli.helpers.push.state import consume_unchanged_rows, init_push_state, reset_pushed
from spinta.cli.helpers.push.utils import get_data_checksum
from spinta.cli.helpers.push.write import (
    _map_sent_and_recv,
    get_row_for_error,
    prepare_rows_for_deletion,
    push_rows,
    send_request,
)
from spinta.cli.helpers.store import attach_backends, attach_keymaps
from spinta.components import PageInfo
from spinta.core.config import RawConfig
from spinta.core.context import load_commands
from spinta.core.enums import Mode
from spinta.manifests.tabular.helpers import striptable
from spinta.testing.cli import SpintaCliRunner
from spinta.testing.client import configure_remote_server, create_rc
from spinta.testing.data import listdata
from spinta.testing.datasets import Sqlite, create_sqlite_db
from spinta.testing.manifest import load_manifest_and_context
from spinta.testing.tabular import create_tabular_manifest

CHUNK_SIZE = 1000


@pytest.fixture(scope="module")
def geodb():
    with create_sqlite_db(
        {
            "salis": [
                sa.Column("id", sa.Integer, primary_key=True),
                sa.Column("kodas", sa.Text),
                sa.Column("pavadinimas", sa.Text),
            ],
            "miestas": [
                sa.Column("id", sa.Integer, primary_key=True),
                sa.Column("pavadinimas", sa.Text),
                sa.Column("salis", sa.Integer, sa.ForeignKey("salis.kodas"), nullable=False),
            ],
        }
    ) as db:
        db.write(
            "salis",
            [
                {"id": 0, "kodas": "lt", "pavadinimas": "Lietuva"},
                {"id": 1, "kodas": "lv", "pavadinimas": "Latvija"},
                {"id": 2, "kodas": "ee", "pavadinimas": "Estija"},
            ],
        )
        db.write(
            "miestas",
            [
                {"id": 0, "salis": "lt", "pavadinimas": "Vilnius"},
                {"id": 1, "salis": "lv", "pavadinimas": "Ryga"},
                {"id": 2, "salis": "ee", "pavadinimas": "Talinas"},
            ],
        )
        yield db


@pytest.mark.skip("datasets")
@pytest.mark.models(
    "backends/postgres/report/:dataset/test",
)
def test_push_same_model(model, app):
    app.authmodel(model, ["insert"])
    data = [
        {"_op": "insert", "_type": model, "status": "ok"},
        {"_op": "insert", "_type": model, "status": "warning"},
        {"_op": "insert", "_type": model, "status": "critical"},
        {"_op": "insert", "_type": model, "status": "blocker"},
    ]
    headers = {"content-type": "application/x-ndjson"}
    payload = (json.dumps(x) + "\n" for x in data)
    resp = app.post("/", headers=headers, content=payload)
    resp = resp.json()
    data = resp.pop("_data")
    assert resp == {
        "_transaction": resp["_transaction"],
        "_status": "ok",
    }
    assert len(data) == 4
    assert data[0] == {
        "_id": data[0]["_id"],
        "_revision": data[0]["_revision"],
        "_type": "backends/postgres/report/:dataset/test",
        "count": None,
        "notes": [],
        "operating_licenses": [],
        "report_type": None,
        "revision": None,
        "status": "ok",
        "update_time": None,
        "valid_from_date": None,
    }


def sha1(s):
    return hashlib.sha1(s.encode()).hexdigest()


@pytest.mark.skip("datasets")
@pytest.mark.parametrize("scopes", [["spinta_set_meta_fields"], ["uapi:/:set_meta_fields"]])
def test_push_different_models(
    app,
    scopes: list,
):
    app.authorize(scopes)
    app.authmodel("country/:dataset/csv/:resource/countries", ["insert"])
    app.authmodel("backends/postgres/report/:dataset/test", ["insert"])
    data = [
        {"_op": "insert", "_type": "country/:dataset/csv", "_id": sha1("lt"), "code": "lt"},
        {"_op": "insert", "_type": "backends/postgres/report/:dataset/test", "status": "ok"},
    ]
    headers = {"content-type": "application/x-ndjson"}
    payload = (json.dumps(x) + "\n" for x in data)
    resp = app.post("/", headers=headers, data=payload)
    resp = resp.json()
    assert "_data" in resp, resp
    data = resp.pop("_data")
    assert resp == {
        "_transaction": resp.get("_transaction"),
        "_status": "ok",
    }
    assert len(data) == 2

    d = data[0]
    assert d == {
        "_id": d["_id"],
        "_revision": d["_revision"],
        "_type": "country/:dataset/csv/:resource/countries",
        "code": "lt",
        "title": None,
    }

    d = data[1]
    assert d == {
        "_id": d["_id"],
        "_revision": d["_revision"],
        "_type": "backends/postgres/report/:dataset/test",
        "count": None,
        "notes": [],
        "operating_licenses": [],
        "report_type": None,
        "revision": None,
        "status": "ok",
        "update_time": None,
        "valid_from_date": None,
    }


def test__map_sent_and_recv__no_recv(rc: RawConfig):
    context, manifest = load_manifest_and_context(
        rc,
        """
    d | r | b | m | property | type   | access
    datasets/gov/example     |        |
      |   |   | Country      |        |
      |   |   |   | name     | string | open
    """,
    )

    model = commands.get_model(context, manifest, "datasets/gov/example/Country")
    sent = [
        PushRow(model, {"name": "Vilnius"}),
    ]
    recv = None
    assert list(_map_sent_and_recv(sent, recv)) == sent


def test__get_row_for_error__errors(rc: RawConfig):
    context, manifest = load_manifest_and_context(
        rc,
        """
    d | r | b | m | property | type   | access
    datasets/gov/example     |        |
      |   |   | Country      |        |
      |   |   |   | name     | string | open
    """,
    )

    model = commands.get_model(context, manifest, "datasets/gov/example/Country")
    rows = [
        PushRow(
            model,
            {
                "_id": "4d741843-4e94-4890-81d9-5af7c5b5989a",
                "name": "Vilnius",
            },
        ),
    ]
    errors = [
        {
            "context": {
                "id": "4d741843-4e94-4890-81d9-5af7c5b5989a",
            }
        }
    ]
    assert get_row_for_error(rows, errors).splitlines() == [
        " Model datasets/gov/example/Country, data:",
        " {'_id': '4d741843-4e94-4890-81d9-5af7c5b5989a', 'name': 'Vilnius'}",
    ]


def test__send_data__json_error(responses: RequestsMock):
    model = Model()
    model.name = "example/City"
    url = f"https://example.com/{model.name}"
    responses.add(POST, url, status=500, body="{INVALID JSON}")
    rows = [
        PushRow(model, {"name": "Vilnius"}),
    ]
    data = '{"name": "Vilnius"}'
    session = requests.Session()
    result = send_request(session, url, "POST", rows, data, timeout=(5, 300))
    assert result.status_code == 500
    assert result.data is None
    assert not result.ok
    assert isinstance(result.exception, requests.JSONDecodeError)


def test_send_request_logs_before_raising_http_error(responses: RequestsMock, caplog: pytest.LogCaptureFixture):
    server = "https://example.com"
    responses.add(POST, server, json={"errors": []}, status=400)
    _assert_send_request_logs_before_raising(server, caplog, requests.HTTPError)


def test_send_request_logs_before_raising_json_decode_error(responses: RequestsMock, caplog: pytest.LogCaptureFixture):
    server = "https://example.com"
    responses.add(POST, server, body="INVALID JSON", status=200)
    _assert_send_request_logs_before_raising(server, caplog, requests.JSONDecodeError)


def test_send_request_logs_before_raising_read_timeout(responses: RequestsMock, caplog: pytest.LogCaptureFixture):
    server = "https://example.com"
    responses.add(POST, server, body=requests.ReadTimeout())
    _assert_send_request_logs_before_raising(server, caplog, requests.ReadTimeout)


def test_send_request_logs_before_raising_connect_timeout(responses: RequestsMock, caplog: pytest.LogCaptureFixture):
    server = "https://example.com"
    responses.add(POST, server, body=requests.ConnectTimeout())
    _assert_send_request_logs_before_raising(server, caplog, requests.ConnectTimeout)


def _assert_send_request_logs_before_raising(
    server: str, caplog: pytest.LogCaptureFixture, expected_exception: type[Exception]
):
    model = Model()
    model.name = "example/City"
    rows = [PushRow(model, {"name": "Vilnius"})]
    error_counter = ErrorCounter(max_count=10)

    with caplog.at_level(logging.ERROR), pytest.raises(expected_exception):
        send_request(
            requests.Session(),
            server,
            "POST",
            rows,
            "{}",
            (5, 300),
            stop_on_error=True,
            error_counter=error_counter,
        )

    assert "Error when sending and receiving data." in caplog.text
    assert "Model example/City" in caplog.text
    assert error_counter.count == 1


@pytest.mark.parametrize("status", [200, 201, 400])
def test_send_and_receive_only_maps_successful_payloads(responses: RequestsMock, status: int):
    server = "https://example.com"
    responses.add(POST, server, json={"_data": [{"_id": "id", "_revision": "rev"}]}, status=status)
    model = Model()
    model.name = "example/City"
    row = PushRow(model, {"_id": "id", "name": "Vilnius"})
    error_counter = ErrorCounter(max_count=10)

    assert list(_send_and_receive(requests.Session(), server, [row], "{}", (5, 300), error_counter=error_counter)) == [
        row
    ]

    assert row.error is (status == 400)
    assert row.data.get("_revision") == (None if status == 400 else "rev")
    assert error_counter.count == (1 if status == 400 else 0)


@pytest.mark.parametrize("body", ["INVALID JSON", '{"errors": []}'])
def test_send_request_ignored_404_is_silent(responses: RequestsMock, caplog: pytest.LogCaptureFixture, body: str):
    server = "https://example.com"
    responses.add(GET, server, body=body, status=404)
    error_counter = ErrorCounter(max_count=10)

    with caplog.at_level(logging.ERROR):
        result = send_request(
            requests.Session(),
            server,
            "GET",
            [],
            "",
            (5, 300),
            ignore_statuses=[404],
            stop_on_error=True,
            error_counter=error_counter,
        )

    assert result.status_code == 404
    assert result.ok
    assert result.ignored
    assert error_counter.count == 0
    assert caplog.text == ""


def test_send_and_receive_null_response_marks_rows_failed(responses: RequestsMock):
    server = "https://example.com"
    responses.add(POST, server, body="null", status=200)
    model = Model()
    model.name = "example/City"
    row = PushRow(model, {"_id": "id", "name": "Vilnius"})

    assert list(_send_and_receive(requests.Session(), server, [row], "{}", (5, 300))) == [row]
    assert row.error


def test_prepare_rows_with_errors_handles_ignored_404(responses: RequestsMock):
    model = Model()
    model.name = "example/City"
    server = "https://example.com"
    responses.add(GET, f"{server}/{model.name}/id", body="Not found", status=404)
    table = sa.Table(
        "City", sa.MetaData(), sa.Column("id", sa.Text), sa.Column("checksum", sa.Text), sa.Column("data", sa.Text)
    )
    saved = {table.c.id: "id", table.c.checksum: "checksum", table.c.data: '{"_id": "id", "name": "Vilnius"}'}
    error_counter = ErrorCounter(max_count=10)

    rows = list(
        prepare_rows_with_errors(
            requests.Session(), server, Mock(), [saved], model, table, (5, 300), error_counter=error_counter
        )
    )

    assert len(rows) == 1
    assert rows[0].op == "insert"
    assert rows[0].error
    assert error_counter.count == 0


@pytest.mark.parametrize("status", [200, 201])
def test_fetch_all_model_data_non_json_response(responses: RequestsMock, capsys: pytest.CaptureFixture, status: int):
    load_commands(["spinta.types.model"])
    server = "https://example.com"
    model = Model()
    model.name = "example/City"
    model.backend = Backend()
    config = Config()
    config.sync_page_size = 10
    url = _build_push_state_sync_url(server, model.name, "", [], 10)
    responses.add(GET, url, body="INVALID JSON", status=status)
    error_counter = ErrorCounter(max_count=10)

    rows = list(
        _fetch_all_model_data(
            config,
            model,
            requests.Session(),
            server,
            error_counter=error_counter,
            timeout=(5, 300),
            retries=2,
            delay_range=(0,),
        )
    )

    assert rows == []
    assert len(responses.calls) == 3
    assert error_counter.count == 1
    assert "ERROR: Failed to fetch data for model example/City." in capsys.readouterr().err


def test_fetch_all_model_data_successful_201(responses: RequestsMock):
    load_commands(["spinta.types.model"])
    server = "https://example.com"
    model = Model()
    model.name = "example/City"
    model.backend = Backend()
    config = Config()
    config.sync_page_size = 10
    url = _build_push_state_sync_url(server, model.name, "", [], 10)
    responses.add(GET, url, json={"_data": [{"_id": "id"}]}, status=201)
    responses.add(GET, url, json={"_data": []}, status=201)
    error_counter = ErrorCounter(max_count=10)

    rows = list(
        _fetch_all_model_data(
            config,
            model,
            requests.Session(),
            server,
            error_counter=error_counter,
            timeout=(5, 300),
            retries=0,
            delay_range=(0,),
        )
    )

    assert rows == [{"_id": "id"}]
    assert len(responses.calls) == 2
    assert error_counter.count == 0


def _match_dict(d: dict[str, Any], m: dict[str, Any]) -> bool:
    for k, v in m.items():
        if k not in d or d[k] != v:
            return False
    return True


def _matcher(match: dict[str, Any]) -> Callable[..., Any]:
    def _match(request: PreparedRequest) -> tuple[bool, str]:
        reason = ""
        body = request.body
        try:
            if isinstance(body, bytes):
                body = body.decode("utf-8")
            data = json.loads(body) if body else {}
            if "_data" in data:
                valid = all(_match_dict(d, match) for d in data["_data"])
            else:
                valid = False
            if not valid:
                expected = textwrap.indent(pformat(match), "    ")
                received = textwrap.indent(pformat(data), "    ")
                reason = f"request.body:\n{received}\n  doesn't match\n{expected}"
        except json.JSONDecodeError:
            valid = False
            reason = "request.body doesn't match: JSONDecodeError: Cannot parse request.body"
        return valid, reason

    return _match


@pytest.fixture
def push_source(rc: RawConfig, sqlite: Sqlite):
    sqlite.init({"cities": [sa.Column("id", sa.Integer, primary_key=True), sa.Column("name", sa.Text)]})
    sqlite.write("cities", [{"id": number, "name": f"City {number}"} for number in (1, 2, 3)])
    context, manifest = load_manifest_and_context(
        rc,
        f"""
    d | r | b | m | property | type    | ref | source | prepare          | access
    example                  |         |     |        |                  |
      | db                   | sql     |     | {sqlite.dsn} |           |
      |   |   | City         |         | id  | cities | page(id, size:2) |
      |   |   |   | id       | integer |     | id     |                  | open
      |   |   |   | name     | string  |     | name   |                  | open
        """,
        mode=Mode.external,
    )
    model = commands.get_model(context, manifest, "example/City")
    with context:
        context.set("auth.token", AdminToken())
        store = context.get("store")
        commands.prepare(context, model.keymap)
        attach_backends(context, store, manifest)
        attach_keymaps(context, store)
        yield context, model, sqlite


@pytest.mark.parametrize(
    "paginated,limit,start,expected_deleted",
    [
        pytest.param(False, None, {}, [1], id="non-paginated"),
        pytest.param(True, None, {}, [1], id="paginated"),
        pytest.param(True, 2, {}, [1], id="ends-before-limit"),
        pytest.param(True, 1, {}, [], id="reaches-limit"),
        pytest.param(True, 2, {"example/City": {"id": 1}}, [], id="resumes-from-cursor"),
    ],
)
def test_push_sweeps_missing_rows_with_null_session(push_source, paginated, limit, start, expected_deleted):
    context, model, source = push_source
    model.page.enabled = paginated
    source_rows = list(read_model_data(context, model, stop_on_error=True))
    ids = {row["id"]: row["_id"] for row in source_rows}
    source_conn = context.get(f"transaction.{model.backend.name}")
    source_conn.execute(source.tables["cities"].delete().where(source.tables["cities"].c.id != 2))
    state = State(*init_push_state("sqlite://", [model]))
    table = state.metadata.tables[model.name]
    with state.engine.begin() as conn, requests.Session() as client:
        context.set("push.state.conn", conn)
        context.set(PUSH_SESSION_ID, "current")
        for row in source_rows[:2]:
            page = {"page.id": row["id"]} if paginated else {}
            conn.execute(
                table.insert().values(
                    id=row["_id"],
                    pushed=datetime.datetime.now(),
                    error=False,
                    checksum=get_data_checksum(row, model),
                    **page,
                )
            )
        rows = read_rows(
            context,
            client,
            "https://example.com",
            [model],
            state,
            (5, 5),
            limit=limit,
            retry_count=0,
            no_progress_bar=True,
            initial_page_data=start,
        )
        deleted = [
            spyna.parse(row.data["_where"])["args"][1]
            for row in consume_unchanged_rows(context, rows, state.metadata)
            if row.op is PushOperation.DELETE
        ]
        assert conn.execute(sa.select(table.c.session_id).where(table.c.id == ids[2])).scalar() == "current"
    assert deleted == [ids[number] for number in expected_deleted]


def test_push_pagination_keeps_pending_source_row(push_source):
    context, model, source = push_source
    source_rows = list(read_model_data(context, model, stop_on_error=True))
    ids = {row["id"]: row["_id"] for row in source_rows}
    source_conn = context.get(f"transaction.{model.backend.name}")
    source_conn.execute(source.tables["cities"].delete().where(source.tables["cities"].c.id < 3))
    state = State(*init_push_state("sqlite://", [model]))
    table = state.metadata.tables[model.name]
    with state.engine.begin() as conn, requests.Session() as client:
        context.set("push.state.conn", conn)
        context.set(PUSH_SESSION_ID, "current")
        conn.execute(
            table.insert(),
            [
                {
                    "id": row["_id"],
                    "page.id": row["id"],
                    "session_id": "previous",
                    "checksum": get_data_checksum(row, model),
                }
                for row in source_rows
            ],
        )
        rows = read_rows(
            context, client, "https://example.com", [model], state, (5, 5), retry_count=0, no_progress_bar=True
        )
        deleted = [
            spyna.parse(row.data["_where"])["args"][1]
            for row in consume_unchanged_rows(context, rows, state.metadata)
            if row.op is PushOperation.DELETE
        ]
        assert conn.execute(sa.select(table.c.session_id).where(table.c.id == ids[3])).scalar() == "current"
    assert deleted == [ids[1], ids[2]]


def test_push_state__create(rc: RawConfig, responses: RequestsMock):
    context, manifest = load_manifest_and_context(
        rc,
        """
    m | property | type   | access
    City         |        |
      | name     | string | open
    """,
    )

    model = commands.get_model(context, manifest, "City")
    models = [model]

    state = State(*init_push_state("sqlite://", models))
    conn = state.engine.connect()
    context.set("push.state.conn", conn)

    rows = [
        PushRow(
            model,
            {
                "_type": model.name,
                "_id": "4d741843-4e94-4890-81d9-5af7c5b5989a",
                "name": "Vilnius",
            },
            op=PushOperation.INSERT,
        ),
    ]

    client = requests.Session()
    server = "https://example.com/"
    responses.add(
        POST,
        server,
        json={
            "_data": [
                {
                    "_type": model.name,
                    "_id": "4d741843-4e94-4890-81d9-5af7c5b5989a",
                    "_revision": "f91adeea-3bb8-41b0-8049-ce47c7530bdc",
                    "name": "Vilnius",
                }
            ],
        },
        match=[
            _matcher(
                {
                    "_op": "insert",
                    "_type": model.name,
                    "_id": "4d741843-4e94-4890-81d9-5af7c5b5989a",
                }
            )
        ],
    )
    context.set(PUSH_SESSION_ID, "76e2ac7f-384b-4e24-bbc0-8494f7822cbc")
    push_rows(
        context=context,
        client=client,
        server=server,
        rows=rows,
        state=state,
        chunk_size=CHUNK_SIZE,
        timeout=(5, 300),
    )

    table = state.metadata.tables[model.name]
    query = sa.select([table.c.id, table.c.revision, table.c.error, table.c.session_id])
    assert list(conn.execute(query)) == [
        (
            "4d741843-4e94-4890-81d9-5af7c5b5989a",
            "f91adeea-3bb8-41b0-8049-ce47c7530bdc",
            False,
            "76e2ac7f-384b-4e24-bbc0-8494f7822cbc",
        )
    ]


def test_push_state__create_error(rc: RawConfig, responses: RequestsMock):
    context, manifest = load_manifest_and_context(
        rc,
        """
    m | property | type   | access
    City         |        |
      | name     | string | open
    """,
    )

    model = commands.get_model(context, manifest, "City")
    models = [model]

    state = State(*init_push_state("sqlite://", models))
    conn = state.engine.connect()
    context.set("push.state.conn", conn)

    rows = [
        PushRow(
            model,
            {
                "_type": model.name,
                "_id": "4d741843-4e94-4890-81d9-5af7c5b5989a",
                "name": "Vilnius",
            },
            op=PushOperation.INSERT,
        )
    ]

    client = requests.Session()
    server = "https://example.com/"
    responses.add(POST, server, status=500, body="ERROR!")

    context.set(PUSH_SESSION_ID, "76e2ac7f-384b-4e24-bbc0-8494f7822cbc")
    push_rows(
        context=context,
        client=client,
        server=server,
        rows=rows,
        state=state,
        chunk_size=CHUNK_SIZE,
        timeout=(5, 300),
    )

    table = state.metadata.tables[model.name]
    query = sa.select([table.c.id, table.c.error, table.c.session_id])
    assert list(conn.execute(query)) == [
        ("4d741843-4e94-4890-81d9-5af7c5b5989a", True, "76e2ac7f-384b-4e24-bbc0-8494f7822cbc"),
    ]


def test_push_state__update(rc: RawConfig, responses: RequestsMock):
    context, manifest = load_manifest_and_context(
        rc,
        """
    m | property | type   | access
    City         |        |
      | name     | string | open
    """,
    )

    model = commands.get_model(context, manifest, "City")
    models = [model]

    state = State(*init_push_state("sqlite://", models))
    conn = state.engine.connect()
    context.set("push.state.conn", conn)

    rev_before = "f91adeea-3bb8-41b0-8049-ce47c7530bdc"
    rev_after = "45e8d4d6-bb6c-42cd-8ad8-09049bbed6bd"

    table = state.metadata.tables[model.name]
    conn.execute(
        table.insert().values(
            id="4d741843-4e94-4890-81d9-5af7c5b5989a",
            revision=rev_before,
            checksum="CHANGED",
            pushed=datetime.datetime.now(),
            error=False,
        )
    )

    rows = [
        PushRow(
            model,
            {
                "_type": model.name,
                "_revision": rev_before,
                "_id": "4d741843-4e94-4890-81d9-5af7c5b5989a",
                "name": "Vilnius",
            },
            op=PushOperation.PATCH,
            saved=True,
        ),
    ]

    client = requests.Session()
    server = "https://example.com/"
    responses.add(
        POST,
        server,
        json={
            "_data": [
                {
                    "_type": model.name,
                    "_id": "4d741843-4e94-4890-81d9-5af7c5b5989a",
                    "_revision": rev_after,
                    "name": "Vilnius",
                }
            ],
        },
        match=[
            _matcher(
                {
                    "_op": "patch",
                    "_type": model.name,
                    "_where": "eq(_id, '4d741843-4e94-4890-81d9-5af7c5b5989a')",
                    "_revision": rev_before,
                }
            )
        ],
    )

    context.set(PUSH_SESSION_ID, "76e2ac7f-384b-4e24-bbc0-8494f7822cbc")
    push_rows(
        context=context,
        client=client,
        server=server,
        rows=rows,
        state=state,
        chunk_size=CHUNK_SIZE,
        timeout=(5, 300),
    )

    query = sa.select([table.c.id, table.c.revision, table.c.error, table.c.session_id])
    assert list(conn.execute(query)) == [
        ("4d741843-4e94-4890-81d9-5af7c5b5989a", rev_after, False, "76e2ac7f-384b-4e24-bbc0-8494f7822cbc")
    ]


def test_push_state__update_error(rc: RawConfig, responses: RequestsMock):
    context, manifest = load_manifest_and_context(
        rc,
        """
    m | property | type   | access
    City         |        |
      | name     | string | open
    """,
    )

    model = commands.get_model(context, manifest, "City")
    models = [model]

    state = State(*init_push_state("sqlite://", models))
    conn = state.engine.connect()
    context.set("push.state.conn", conn)

    rev_before = "f91adeea-3bb8-41b0-8049-ce47c7530bdc"

    table = state.metadata.tables[model.name]
    conn.execute(
        table.insert().values(
            id="4d741843-4e94-4890-81d9-5af7c5b5989a",
            revision=rev_before,
            checksum="CHANGED",
            pushed=datetime.datetime.now(),
            error=False,
        )
    )

    rows = [
        PushRow(
            model,
            {
                "_type": model.name,
                "_revision": rev_before,
                "_id": "4d741843-4e94-4890-81d9-5af7c5b5989a",
                "name": "Vilnius",
            },
            op=PushOperation.PATCH,
            saved=True,
        ),
    ]

    client = requests.Session()
    server = "https://example.com/"
    responses.add(POST, server, status=500, body="ERROR!")

    context.set(PUSH_SESSION_ID, "76e2ac7f-384b-4e24-bbc0-8494f7822cbc")
    push_rows(
        context=context,
        client=client,
        server=server,
        rows=rows,
        state=state,
        chunk_size=CHUNK_SIZE,
        timeout=(5, 300),
    )

    query = sa.select([table.c.id, table.c.revision, table.c.error, table.c.session_id])
    assert list(conn.execute(query)) == [
        (
            "4d741843-4e94-4890-81d9-5af7c5b5989a",
            rev_before,
            True,
            "76e2ac7f-384b-4e24-bbc0-8494f7822cbc",
        )
    ]


def test_push_delete_with_dependent_objects(
    context, postgresql, rc, cli: SpintaCliRunner, responses, tmp_path, geodb, request
):
    table = """
     d | r | b | m  | property         | type   | ref                     | source     | access
     datasets/gov/delete_test          |        |                         |            |
       | data                          | sql    |                         |            |
       |   |                           |        |                         |            |
       |   |   | Country               |        | code                    | salis      | open
       |   |   |    | name             | string |                         | pavadinimas|
       |   |   |    | code             | string |                         | kodas      |
       |   |   |    |                  |        |                         |            |
       |   |   | City                  |        | name                    | miestas    | open
       |   |   |    | name             | string |                         | pavadinimas|
       |   |   |    | country          | ref    | Country                 | salis      |
    """
    create_tabular_manifest(context, tmp_path / "manifest.csv", striptable(table))

    localrc = create_rc(rc, tmp_path, geodb)

    remote = configure_remote_server(cli, localrc, rc, tmp_path, responses, remove_source=False)
    request.addfinalizer(remote.app.context.wipe_all)

    assert remote.url == "https://example.com/"
    result = cli.invoke(
        localrc,
        [
            "push",
            "-d",
            "datasets/gov/delete_test",
            "-o",
            remote.url,
            "--credentials",
            remote.credsfile,
            "--no-progress-bar",
        ],
    )
    assert result.exit_code == 0

    remote.app.authmodel("datasets/gov/delete_test/Country", ["getall"])
    resp = remote.app.get("/datasets/gov/delete_test/Country")
    assert len(listdata(resp)) == 3

    remote.app.authmodel("datasets/gov/delete_test/City", ["getall"])
    resp = remote.app.get("/datasets/gov/delete_test/City")
    assert len(listdata(resp)) == 3

    conn = geodb.engine.connect()

    conn.execute(geodb.tables["salis"].delete().where(geodb.tables["salis"].c.id == 2))
    conn.execute(geodb.tables["miestas"].delete().where(geodb.tables["miestas"].c.id == 2))
    conn.execute(geodb.tables["miestas"].delete().where(geodb.tables["miestas"].c.id == 1))
    result = cli.invoke(
        localrc,
        [
            "push",
            "-d",
            "datasets/gov/delete_test",
            "-o",
            remote.url,
            "--credentials",
            remote.credsfile,
            "--no-progress-bar",
            "--stop-on-error",
        ],
    )
    assert result.exit_code == 0

    remote.app.authmodel("datasets/gov/delete_test/Country", ["getall"])
    resp = remote.app.get("/datasets/gov/delete_test/Country")
    assert len(listdata(resp)) == 2

    remote.app.authmodel("datasets/gov/delete_test/City", ["getall"])
    resp = remote.app.get("/datasets/gov/delete_test/City")
    assert len(listdata(resp)) == 1


def test_push_state__delete(rc: RawConfig, responses: RequestsMock):
    context, manifest = load_manifest_and_context(
        rc,
        """
    m | property | type   | access
    City         |        |
      | name     | string | open
    """,
    )

    model = commands.get_model(context, manifest, "City")
    models = [model]

    state = State(*init_push_state("sqlite://", models))
    conn = state.engine.connect()
    context.set("push.state.conn", conn)

    rev_before = "f91adeea-3bb8-41b0-8049-ce47c7530bdc"
    rev_after = "45e8d4d6-bb6c-42cd-8ad8-09049bbed6bd"

    table = state.metadata.tables[model.name]
    conn.execute(
        table.insert().values(
            id="4d741843-4e94-4890-81d9-5af7c5b5989a",
            revision=rev_before,
            checksum="DELETED",
            pushed=datetime.datetime.now(),
            error=False,
        )
    )

    client = requests.Session()
    server = "https://example.com/"
    responses.add(
        POST,
        server,
        json={
            "_data": [
                {
                    "_type": model.name,
                    "_id": "4d741843-4e94-4890-81d9-5af7c5b5989a",
                    "_revision": rev_after,
                }
            ],
        },
        match=[
            _matcher(
                {"_op": "delete", "_type": model.name, "_where": "eq(_id, '4d741843-4e94-4890-81d9-5af7c5b5989a')"}
            )
        ],
    )

    query = sa.select([table.c.id, table.c.revision, table.c.error])
    assert list(conn.execute(query)) == [
        (
            "4d741843-4e94-4890-81d9-5af7c5b5989a",
            rev_before,
            False,
        )
    ]

    reset_pushed(context, models, state.metadata)

    rows = [
        PushRow(
            model,
            {
                "_op": "delete",
                "_type": "City",
                "_where": "eq(_id, '4d741843-4e94-4890-81d9-5af7c5b5989a')",
            },
            op=PushOperation.DELETE,
            saved=True,
        ),
    ]

    context.set(PUSH_SESSION_ID, "76e2ac7f-384b-4e24-bbc0-8494f7822cbc")
    push_rows(
        context=context,
        client=client,
        server=server,
        rows=rows,
        state=state,
        chunk_size=CHUNK_SIZE,
        timeout=(5, 300),
    )

    query = sa.select([table.c.id, table.c.revision, table.c.error])
    assert list(conn.execute(query)) == []


@pytest.mark.parametrize("target_status", [200, 404])
@pytest.mark.parametrize("serialized_delete", [False, True])
@pytest.mark.parametrize("paginated", [False, True])
def test_push_state__retry_delete(
    rc: RawConfig, responses: RequestsMock, target_status: int, serialized_delete: bool, paginated: bool
):
    context, manifest = load_manifest_and_context(
        rc,
        """
       m | property | type   | access
       City         |        |
         | name     | string | open
       """,
    )
    model = commands.get_model(context, manifest, "City")
    model.page = PageInfo(model, enabled=paginated, size=10, keys={"_id": model.properties["_id"]})
    models = [model]
    state = State(*init_push_state("sqlite://", models))
    table = state.metadata.tables[model.name]
    row_id = "4d741843-4e94-4890-81d9-5af7c5b5989a"
    revision = "f91adeea-3bb8-41b0-8049-ce47c7530bdc"
    server = "https://example.com"
    timeout = (5, 5)
    target_row = {"_type": model.name, "_id": row_id, "_revision": revision}
    delete_row = prepare_rows_for_deletion(model, row_id)
    payload = {**delete_row.data, "_op": "delete"}

    with state.engine.begin() as conn, requests.Session() as client:
        context.set("push.state.conn", conn)
        context.set(PUSH_SESSION_ID, "current")
        page = {"page._id": row_id} if paginated else {}
        conn.execute(table.insert().values(id=row_id, revision=revision, error=False, **page))
        if serialized_delete:
            conn.execute(table.update().values(error=True, data=json.dumps(payload), session_id="current"))
        else:
            responses.add(POST, server, status=500, body="DELETE failed", match=[_matcher(payload)])
            push_rows(
                context=context,
                client=client,
                server=server,
                rows=iter([delete_row]),
                state=state,
                chunk_size=CHUNK_SIZE,
                timeout=timeout,
            )
            pending = conn.execute(table.select()).one()
            assert pending.error is True

        old_page = {"page._id": "unread"} if paginated else {}
        conn.execute(table.insert().values(id="unread", error=True, session_id="previous", **old_page))
        counts = get_rows_with_errors_counts(models, context, state.metadata)
        assert counts == {model.name: 1}

        target_url = f"{server}/{model.name}/{row_id}"
        responses.add(GET, target_url, status=target_status, json=target_row)
        if target_status == 200:
            responses.add(POST, server, json={"_data": [target_row]}, match=[_matcher(payload)])

        rows = get_rows_with_errors(
            client, server, models, context, state.metadata, counts, 1, timeout, no_progress_bar=True
        )
        push_rows(
            context=context,
            client=client,
            server=server,
            rows=rows,
            state=state,
            chunk_size=CHUNK_SIZE,
            timeout=timeout,
            stop_on_error=True,
        )

        assert [call.request.url for call in responses.calls if call.request.method == GET] == [target_url]
        assert conn.execute(sa.select(table.c.id)).scalars().all() == ["unread"]
        if not serialized_delete:
            assert pending.data is None


@pytest.mark.parametrize("scan_fails", [False, True])
def test_push_incomplete_scan_retries_only_rows_seen_this_run(push_source, responses: RequestsMock, scan_fails: bool):
    context, model, source = push_source
    model.page.size = 1
    source_rows = list(read_model_data(context, model, stop_on_error=True))
    city = source_rows[0]
    unread = source_rows[2]["_id"]
    source_conn = context.get(f"transaction.{model.backend.name}")
    cities = source.tables["cities"]
    state = State(*init_push_state("sqlite://", [model]))
    table = state.metadata.tables[model.name]
    server = "https://example.com"
    timeout = (5, 5)
    remote_city = {**city, "_revision": "new"}
    responses.add(POST, server, status=500, body="INSERT failed", match=[_matcher({**city, "_op": "insert"})])
    responses.add(GET, f"{server}/{model.name}/{city['_id']}", status=404)
    responses.add(POST, server, json={"_data": [remote_city]}, match=[_matcher({**city, "_op": "insert"})])

    def disconnect_source_after_first_row(rows):
        first = next(rows)
        yield first
        source_conn.close()
        yield from rows

    with state.engine.begin() as conn, requests.Session() as client:
        context.set("push.state.conn", conn)
        context.set(PUSH_SESSION_ID, "current")
        conn.execute(table.insert().values(id=unread, session_id="previous", error=True, **{"page.id": 3}))
        errors = ErrorCounter(5)
        rows = read_rows(
            context,
            client,
            server,
            [model],
            state,
            timeout,
            limit=None if scan_fails else 1,
            retry_count=1,
            no_progress_bar=True,
            error_counter=errors,
        )
        if scan_fails:
            rows = disconnect_source_after_first_row(rows)
        push_rows(
            context=context,
            client=client,
            server=server,
            rows=rows,
            state=state,
            chunk_size=CHUNK_SIZE,
            timeout=timeout,
        )
        assert errors.has_errors() is scan_fails
        assert conn.execute(sa.select(table.c.error).where(table.c.id == city["_id"])).scalar() is False
        assert conn.execute(sa.select(table.c.error).where(table.c.id == unread)).scalar() is True

        full_context = context.fork("full push")
        full_context.set(PUSH_SESSION_ID, "full")
        full_context.set(f"keymap.{model.keymap.name}", context.get(f"keymap.{model.keymap.name}"))
        with model.backend.engine.begin() as recovery_conn:
            recovery_conn.execute(cities.delete().where(cities.c.id != 1))
            full_context.set(f"transaction.{model.backend.name}", recovery_conn)
            delete = {**prepare_rows_for_deletion(model, unread).data, "_op": "delete"}
            remote_unread = {"_type": model.name, "_id": unread, "_revision": "new"}
            responses.add(POST, server, status=500, body="DELETE failed", match=[_matcher(delete)])
            responses.add(GET, f"{server}/{model.name}/{unread}", status=200, json=remote_unread)
            responses.add(POST, server, json={"_data": [remote_unread]}, match=[_matcher(delete)])
            rows = read_rows(full_context, client, server, [model], state, timeout, retry_count=1, no_progress_bar=True)
            push_rows(
                context=full_context,
                client=client,
                server=server,
                rows=rows,
                state=state,
                chunk_size=CHUNK_SIZE,
                timeout=timeout,
            )
            assert conn.execute(sa.select(table.c.id, table.c.error, table.c.session_id)).all() == [
                (city["_id"], False, "full")
            ]


def test_push_state__retry(rc: RawConfig, responses: RequestsMock):
    context, manifest = load_manifest_and_context(
        rc,
        """
       m | property | type   | access
       City         |        |
         | name     | string | open
       """,
    )

    model = commands.get_model(context, manifest, "City")
    models = [model]

    state = State(*init_push_state("sqlite://", models))
    conn = state.engine.connect()
    context.set("push.state.conn", conn)

    rev = "f91adeea-3bb8-41b0-8049-ce47c7530bdc"
    _id = "4d741843-4e94-4890-81d9-5af7c5b5989a"

    table = state.metadata.tables[model.name]
    conn.execute(
        table.insert().values(
            id=_id,
            revision=None,
            checksum="CREATED",
            pushed=datetime.datetime.now(),
            error=True,
        )
    )

    rows = [
        PushRow(
            model,
            {
                "_type": model.name,
                "_id": _id,
                "name": "Vilnius",
            },
            op=PushOperation.INSERT,
            error=True,
            saved=True,
        ),
    ]

    client = requests.Session()
    server = "https://example.com/"
    responses.add(
        POST,
        server,
        json={
            "_data": [
                {
                    "_type": model.name,
                    "_id": _id,
                    "_revision": rev,
                    "name": "Vilnius",
                }
            ],
        },
        match=[
            _matcher(
                {
                    "_op": "insert",
                    "_type": model.name,
                    "_id": _id,
                    "name": "Vilnius",
                }
            )
        ],
    )

    context.set(PUSH_SESSION_ID, "76e2ac7f-384b-4e24-bbc0-8494f7822cbc")
    push_rows(
        context=context,
        client=client,
        server=server,
        rows=rows,
        state=state,
        chunk_size=CHUNK_SIZE,
        timeout=(5, 300),
    )

    query = sa.select([table.c.id, table.c.revision, table.c.error, table.c.session_id])
    assert list(conn.execute(query)) == [(_id, rev, False, "76e2ac7f-384b-4e24-bbc0-8494f7822cbc")]


def test_push_state__max_errors(rc: RawConfig, responses: RequestsMock):
    context, manifest = load_manifest_and_context(
        rc,
        """
       m | property | type   | access
       City         |        |
         | name     | string | open
       """,
    )

    model = commands.get_model(context, manifest, "City")
    models = [model]

    state = State(*init_push_state("sqlite://", models))
    conn = state.engine.connect()
    context.set("push.state.conn", conn)

    rev = "f91adeea-3bb8-41b0-8049-ce47c7530bdc"
    conflicting_rev = "f91adeea-3bb8-41b0-8049-ce47c7530bdc"
    _id1 = "4d741843-4e94-4890-81d9-5af7c5b5989a"
    _id2 = "21ef6792-0315-4e86-9c39-b1b8f04b1f53"

    table = state.metadata.tables[model.name]
    conn.execute(
        table.insert().values(
            id=_id1,
            revision=rev,
            checksum="CREATED",
            pushed=datetime.datetime.now(),
            error=False,
        )
    )

    rows = [
        PushRow(
            model,
            {
                "_type": model.name,
                "_id": _id1,
                "_revision": conflicting_rev,
                "name": "Vilnius",
            },
            op=PushOperation.PATCH,
            saved=True,
        ),
        PushRow(
            model,
            {
                "_type": model.name,
                "_id": _id2,
                "name": "Vilnius",
            },
            op=PushOperation.INSERT,
        ),
    ]

    client = requests.Session()
    server = "https://example.com/"
    responses.add(POST, server, status=409, body="Conflicting value")

    error_counter = ErrorCounter(1)
    context.set(PUSH_SESSION_ID, "76e2ac7f-384b-4e24-bbc0-8494f7822cbc")
    push_rows(
        context=context,
        client=client,
        server=server,
        rows=rows,
        state=state,
        chunk_size=1,
        timeout=(5, 300),
        error_counter=error_counter,
    )

    query = sa.select([table.c.id, table.c.revision, table.c.error, table.c.session_id])
    assert list(conn.execute(query)) == [(_id1, rev, True, "76e2ac7f-384b-4e24-bbc0-8494f7822cbc")]

    error_counter = ErrorCounter(2)

    different_session_context = context.fork("different_session")
    different_session_context.set(PUSH_SESSION_ID, "861624d9-a70a-40f9-ab7a-b2e8d5e3dc86")
    push_rows(
        context=different_session_context,
        client=client,
        server=server,
        rows=rows,
        state=state,
        chunk_size=1,
        timeout=(5, 300),
        error_counter=error_counter,
    )

    query = sa.select([table.c.id, table.c.revision, table.c.error, table.c.session_id])
    assert list(conn.execute(query)) == [
        (_id1, rev, True, "861624d9-a70a-40f9-ab7a-b2e8d5e3dc86"),
        (_id2, None, True, "861624d9-a70a-40f9-ab7a-b2e8d5e3dc86"),
    ]


def test_push_init_state(rc: RawConfig, sqlite: Sqlite):
    context, manifest = load_manifest_and_context(
        rc,
        """
           m | property | type   | access
           City         |        |
             | name     | string | open
           """,
    )

    model = commands.get_model(context, manifest, "City")
    models = [model]

    sqlite.init(
        {
            "City": [
                sa.Column("id", sa.Unicode, primary_key=True),
                sa.Column("rev", sa.Unicode),
                sa.Column("pushed", sa.DateTime),
            ],
        }
    )

    table = sqlite.tables[model.name]
    conn = sqlite.engine.connect()

    _id = "4d741843-4e94-4890-81d9-5af7c5b5989a"
    rev = "f91adeea-3bb8-41b0-8049-ce47c7530bdc"
    pushed = datetime.datetime.now()
    conn.execute(table.insert().values(id=_id, rev=rev, pushed=pushed))

    state = State(*init_push_state(sqlite.dsn, models))
    conn = state.engine.connect()
    table = state.metadata.tables[model.name]

    query = sa.select(
        [
            table.c.id,
            table.c.checksum,
            table.c.pushed,
            table.c.revision,
            table.c.error,
            table.c.data,
        ]
    )
    assert list(conn.execute(query)) == [
        (_id, rev, pushed, None, None, None),
    ]


def test_push_state__paginate(rc: RawConfig, responses: RequestsMock):
    context, manifest = load_manifest_and_context(
        rc,
        """
       m | property | type   | access
       City         |        |
         | name     | string | open
       """,
    )

    model = commands.get_model(context, manifest, "City")
    models = [model]

    state = State(*init_push_state("sqlite://", models))
    conn = state.engine.connect()
    context.set("push.state.conn", conn)

    rev = "f91adeea-3bb8-41b0-8049-ce47c7530bdc"
    _id = "4d741843-4e94-4890-81d9-5af7c5b5989a"

    table = state.metadata.tables[model.name]
    page_table = state.metadata.tables["_page"]

    rows = [
        PushRow(
            model,
            {
                "_type": model.name,
                "_page": [_id],
                "_id": _id,
                "name": "Vilnius",
            },
            op=PushOperation.INSERT,
        ),
    ]
    client = requests.Session()
    server = "https://example.com/"
    responses.add(
        POST,
        server,
        json={
            "_data": [
                {
                    "_type": model.name,
                    "_id": _id,
                    "_revision": rev,
                    "name": "Vilnius",
                }
            ],
        },
        match=[
            _matcher(
                {
                    "_op": "insert",
                    "_type": model.name,
                    "_id": _id,
                    "name": "Vilnius",
                },
            )
        ],
    )

    context.set(PUSH_SESSION_ID, "76e2ac7f-384b-4e24-bbc0-8494f7822cbc")
    push_rows(
        context=context,
        client=client,
        server=server,
        rows=rows,
        state=state,
        chunk_size=CHUNK_SIZE,
        timeout=(5, 300),
    )

    query = sa.select([table.c.id, table.c.revision, table.c.error, table.c["page._id"], table.c.session_id])
    assert list(conn.execute(query)) == [(_id, rev, False, _id, "76e2ac7f-384b-4e24-bbc0-8494f7822cbc")]

    query = sa.select([page_table.c.model, page_table.c.property, page_table.c.value])
    assert list(conn.execute(query)) == [(model.name, "_id", '{"_id": "' + _id + '"}')]
