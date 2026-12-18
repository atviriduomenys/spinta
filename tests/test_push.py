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
from spinta.cli.helpers.errors import ErrorCounter
from spinta.cli.helpers.push.components import PushRow, State
from spinta.cli.helpers.push.read import read_rows
from spinta.cli.helpers.push.state import init_push_state, reset_pushed
from spinta.cli.helpers.push.sync import (
    PushStateFetchError,
    _fetch_all_model_data,
    sync_push_state,
)
from spinta.cli.helpers.push.utils import get_data_checksum
from spinta.cli.helpers.push.write import (
    _map_sent_and_recv,
    _send_and_receive,
    get_row_for_error,
    prepare_rows_with_errors,
    push,
    send_request,
)
from spinta.components import Model
from spinta.core.config import RawConfig
from spinta.manifests.tabular.helpers import striptable
from spinta.testing.cli import SpintaCliRunner
from spinta.testing.client import configure_remote_server, create_rc
from spinta.testing.data import listdata
from spinta.testing.datasets import Sqlite, create_sqlite_db
from spinta.testing.manifest import load_manifest_and_context
from spinta.testing.tabular import create_tabular_manifest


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


def _load_city_model(rc: RawConfig):
    context, manifest = load_manifest_and_context(
        rc.fork({"sync_page_size": 1}),
        """
        d | m | property | type   | ref  | access
        example          |        |      |
          | City         |        | code |
          |   | code     | string |      | open
        """,
    )
    model = commands.get_model(context, manifest, "example/City")
    return context, model


@pytest.mark.parametrize("status", [200, 201])
def test_fetch_all_model_data_non_json_response(rc: RawConfig, responses: RequestsMock, status: int):
    context, model = _load_city_model(rc)
    responses.add(GET, "https://example.com/example/City", body="INVALID JSON", status=status)
    errors = ErrorCounter(max_count=10)

    rows = _fetch_all_model_data(
        context.get("config"),
        model,
        requests.Session(),
        "https://example.com",
        error_counter=errors,
        timeout=(5, 300),
        retries=2,
        delay_range=(0,),
    )
    with pytest.raises(PushStateFetchError, match="Failed to fetch data for model example/City"):
        list(rows)

    assert len(responses.calls) == 3
    assert errors.count == 1


def test_fetch_all_model_data_successful_201(rc: RawConfig, responses: RequestsMock):
    context, model = _load_city_model(rc)
    url = "https://example.com/example/City"
    responses.add(GET, url, json={"_data": [{"_id": "id"}], "_page": {"next": "next"}}, status=201)
    responses.add(GET, url, json={"_data": []}, status=201)
    errors = ErrorCounter(max_count=10)

    rows = _fetch_all_model_data(
        context.get("config"),
        model,
        requests.Session(),
        "https://example.com",
        error_counter=errors,
        timeout=(5, 300),
        retries=0,
        delay_range=(0,),
    )

    assert list(rows) == [{"_id": "id"}]
    assert len(responses.calls) == 2
    assert "page('next')" in responses.calls[1].request.url
    assert errors.count == 0


def _sync_city_push_state(rc: RawConfig):
    context, model = _load_city_model(rc)
    engine, metadata = init_push_state("sqlite://", [model])
    table = metadata.tables[model.name]
    with engine.begin() as conn:
        conn.execute(table.insert(), [{"id": key, "revision": "old"} for key in ["1", "2", "3"]])

    errors = ErrorCounter(max_count=10)
    with context.transaction():
        context.attach("push.state.conn", engine.begin)
        failed_models = sync_push_state(
            context,
            requests.Session(),
            "https://example.com",
            [model],
            errors,
            no_progress_bar=True,
            metadata=metadata,
            timeout=(5, 300),
            max_retries=1,
            delay_range=(0,),
        )

    with engine.connect() as conn:
        rows = conn.execute(sa.select(table.c.id, table.c.revision).order_by(table.c.id)).all()
    return rows, [model.name for model in failed_models], errors.count


def test_sync_push_state_preserves_rows_on_first_page_failure(rc: RawConfig, responses: RequestsMock):
    responses.add(GET, "https://example.com/example/City", status=502, json={})

    rows, failed_models, errors = _sync_city_push_state(rc)

    assert rows == [("1", "old"), ("2", "old"), ("3", "old")]
    assert failed_models == ["example/City"]
    assert errors == 1


def _add_city_first_page(responses: RequestsMock):
    # This page deletes ID 1 and updates ID 2 before the next fetch.
    responses.add(
        GET,
        "https://example.com/example/City",
        json={"_data": [{"_id": "2", "_revision": "new"}], "_page": {"next": "next"}},
    )


@pytest.mark.parametrize("status", [502, 200], ids=["bad-gateway", "missing-data"])
def test_sync_push_state_rolls_back_on_second_page_failure(rc: RawConfig, responses: RequestsMock, status: int):
    _add_city_first_page(responses)
    responses.add(GET, "https://example.com/example/City", status=status, json={})

    rows, failed_models, errors = _sync_city_push_state(rc)

    assert rows == [("1", "old"), ("2", "old"), ("3", "old")]
    assert failed_models == ["example/City"]
    assert errors == 1


def test_sync_push_state_commits_on_empty_final_page(rc: RawConfig, responses: RequestsMock):
    _add_city_first_page(responses)
    responses.add(GET, "https://example.com/example/City", json={"_data": []})

    rows, failed_models, errors = _sync_city_push_state(rc)

    assert rows == [("2", "new")]
    assert failed_models == []
    assert errors == 0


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
            op="insert",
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

    push(
        context,
        client,
        server,
        models,
        rows,
        timeout=(5, 300),
        state=state,
    )

    table = state.metadata.tables[model.name]
    query = sa.select([table.c.id, table.c.revision, table.c.error])
    assert list(conn.execute(query)) == [
        (
            "4d741843-4e94-4890-81d9-5af7c5b5989a",
            "f91adeea-3bb8-41b0-8049-ce47c7530bdc",
            False,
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
            op="insert",
        )
    ]

    client = requests.Session()
    server = "https://example.com/"
    responses.add(POST, server, status=500, body="ERROR!")

    push(
        context,
        client,
        server,
        models,
        rows,
        timeout=(5, 300),
        state=state,
    )

    table = state.metadata.tables[model.name]
    query = sa.select([table.c.id, table.c.error])
    assert list(conn.execute(query)) == [
        ("4d741843-4e94-4890-81d9-5af7c5b5989a", True),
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
            op="patch",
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

    push(
        context,
        client,
        server,
        models,
        rows,
        timeout=(5, 300),
        state=state,
    )

    query = sa.select([table.c.id, table.c.revision, table.c.error])
    assert list(conn.execute(query)) == [
        (
            "4d741843-4e94-4890-81d9-5af7c5b5989a",
            rev_after,
            False,
        )
    ]


@pytest.mark.skip(reason="not implemented yet")
def test_push_state__update_without_sync(rc: RawConfig, responses: RequestsMock):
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

    syncronize_time = datetime.datetime.now()

    table = state.metadata.tables[model.name]
    conn.execute(
        table.insert().values(
            id="4d741843-4e94-4890-81d9-5af7c5b5989a",
            checksum="CHANGED",
            pushed=datetime.datetime.now(),
            error=False,
            synchronize=syncronize_time,
        )
    )

    rows = [
        PushRow(
            model,
            {
                "_type": model.name,
                "_id": "4d741843-4e94-4890-81d9-5af7c5b5989a",
                "name": "Vilnius",
            },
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
                }
            )
        ],
    )

    push(context, client, server, models, rows, timeout=(5, 300), state=state, syncronize=False)

    query = sa.select([table.c.id, table.c.synchronize])
    res = list(conn.execute(query))

    assert res[0][1] == syncronize_time


@pytest.mark.skip(reason="not implemented yet")
def test_push_state__update_sync_first_time(rc: RawConfig, responses: RequestsMock):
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

    table = state.metadata.tables[model.name]
    conn.execute(
        table.insert().values(
            id="4d741843-4e94-4890-81d9-5af7c5b5989a", checksum="CHANGED", pushed=datetime.datetime.now(), error=False
        )
    )

    rows = [
        PushRow(
            model,
            {
                "_type": model.name,
                "_id": "4d741843-4e94-4890-81d9-5af7c5b5989a",
                "name": "Vilnius",
            },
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
                }
            )
        ],
    )

    push(context, client, server, models, rows, state=state, timeout=(5, 300), syncronize=False)

    query = sa.select([table.c.id, table.c.checksum, table.c.synchronize])
    res = list(conn.execute(query))

    assert res[0][1] != "CHANGED"
    assert res[0][2] is not None


@pytest.mark.skip(reason="not implemented yet")
def test_push_state__update_sync(rc: RawConfig, responses: RequestsMock):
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
    time_before_sync_push = datetime.datetime.now()
    table = state.metadata.tables[model.name]
    conn.execute(
        table.insert().values(
            id="4d741843-4e94-4890-81d9-5af7c5b5989a",
            checksum="CHANGED",
            pushed=datetime.datetime.now(),
            error=False,
            synchronize=time_before_sync_push,
        )
    )

    rows = [
        PushRow(
            model,
            {
                "_type": model.name,
                "_id": "4d741843-4e94-4890-81d9-5af7c5b5989a",
                "name": "Vilnius",
            },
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
                }
            )
        ],
    )

    push(context, client, server, models, rows, state=state, timeout=(5, 300), syncronize=True)

    query = sa.select([table.c.id, table.c.checksum, table.c.synchronize])
    res = list(conn.execute(query))

    assert res[0][1] != "CHANGED"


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
            op="patch",
            saved=True,
        ),
    ]

    client = requests.Session()
    server = "https://example.com/"
    responses.add(POST, server, status=500, body="ERROR!")

    push(
        context,
        client,
        server,
        models,
        rows,
        timeout=(5, 300),
        state=state,
    )

    query = sa.select([table.c.id, table.c.revision, table.c.error])
    assert list(conn.execute(query)) == [
        (
            "4d741843-4e94-4890-81d9-5af7c5b5989a",
            rev_before,
            True,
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
            op="delete",
            saved=True,
        ),
    ]

    push(
        context,
        client,
        server,
        models,
        rows,
        timeout=(5, 300),
        state=state,
    )

    query = sa.select([table.c.id, table.c.revision, table.c.error])
    assert list(conn.execute(query)) == []


def test_push_keeps_unchanged_rows_when_source_recovers(rc: RawConfig, responses: RequestsMock, monkeypatch):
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
    table = state.metadata.tables[model.name]
    row_id = "4d741843-4e94-4890-81d9-5af7c5b5989a"
    source_row = {"_type": model.name, "_id": row_id, "_page": [row_id], "name": "Vilnius"}
    pushed = datetime.datetime.now()
    with state.engine.begin() as conn:
        conn.execute(
            table.insert().values(
                id=row_id,
                checksum=get_data_checksum(source_row, model),
                pushed=pushed,
                error=False,
                **{"page._id": row_id},
            )
        )

    def get_source_rows(*args, **kwargs):
        if source_unavailable:
            raise OSError("Source unavailable")
        yield source_row.copy()

    monkeypatch.setattr(commands, "getall", get_source_rows)
    with requests.Session() as client:
        for source_unavailable in (True, False):
            completed = []
            with context, state.engine.begin() as conn:
                context.set("push.state.conn", conn)
                rows = read_rows(
                    context,
                    client,
                    "https://example.com/",
                    models,
                    state,
                    completed_models=completed,
                    timeout=(5, 5),
                    no_progress_bar=True,
                )
                push(
                    context,
                    client,
                    "https://example.com/",
                    models,
                    rows,
                    timeout=(5, 5),
                    state=state,
                    chunk_size=1024,
                    stop_on_error=True,
                )
                assert conn.execute(sa.select(table.c.pushed)).scalar_one() == pushed

            assert not responses.calls
            assert completed == ([] if source_unavailable else models)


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
            op="insert",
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

    push(
        context,
        client,
        server,
        models,
        rows,
        timeout=(5, 300),
        state=state,
    )

    query = sa.select([table.c.id, table.c.revision, table.c.error])
    assert list(conn.execute(query)) == [(_id, rev, False)]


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
            op="patch",
            saved=True,
        ),
        PushRow(
            model,
            {
                "_type": model.name,
                "_id": _id2,
                "name": "Vilnius",
            },
            op="insert",
        ),
    ]

    client = requests.Session()
    server = "https://example.com/"
    responses.add(POST, server, status=409, body="Conflicting value")

    error_counter = ErrorCounter(1)
    push(
        context, client, server, models, rows, timeout=(5, 300), state=state, chunk_size=1, error_counter=error_counter
    )

    query = sa.select([table.c.id, table.c.revision, table.c.error])
    assert list(conn.execute(query)) == [(_id1, rev, True)]

    error_counter = ErrorCounter(2)
    push(
        context, client, server, models, rows, timeout=(5, 300), state=state, chunk_size=1, error_counter=error_counter
    )

    query = sa.select([table.c.id, table.c.revision, table.c.error])
    assert list(conn.execute(query)) == [(_id1, rev, True), (_id2, None, True)]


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
            op="insert",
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

    push(
        context,
        client,
        server,
        models,
        rows,
        timeout=(5, 300),
        state=state,
    )

    query = sa.select([table.c.id, table.c.revision, table.c.error, table.c["page._id"]])
    assert list(conn.execute(query)) == [(_id, rev, False, _id)]

    query = sa.select([page_table.c.model, page_table.c.property, page_table.c.value])
    assert list(conn.execute(query)) == [(model.name, "_id", '{"_id": "' + _id + '"}')]
