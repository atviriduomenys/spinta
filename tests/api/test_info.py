from datetime import datetime
from unittest.mock import Mock

import pytest
import sqlalchemy as sa
from starlette.requests import Request as HttpRequest

from spinta import commands
from spinta.api import info
from spinta.backends.memory.components import Memory
from spinta.components import Context, Model, UrlParams
from spinta.manifests.components import Manifest
from spinta.testing.client import create_test_client
from spinta.testing.data import send
from spinta.testing.manifest import bootstrap_manifest


@pytest.mark.asyncio
async def test_post_last_updated_delegates_to_metadata_backend(monkeypatch):
    context = Context("info")
    manifest = Manifest()
    target = Model()
    target.name = "Target"
    metadata = Model()
    metadata.backend = Memory()
    params = UrlParams()
    params.model = target
    params.info_field = "last_updated"
    record = Mock()
    monkeypatch.setattr(info, "authorized", Mock())
    monkeypatch.setattr(commands, "get_model", Mock(return_value=metadata))
    monkeypatch.setattr(commands, "record_model_update_attempt", record)

    response = await info.info_api_post(context, HttpRequest({"type": "http"}), params, manifest)

    assert response.status_code == 200
    record.assert_called_once_with(context, metadata.backend, metadata, target.name)


@pytest.fixture
def info_write_app(rc, postgresql, tmp_path, request):
    context = bootstrap_manifest(
        rc,
        """
    d | r | b | m         | property | type
    api/info/write        |          |
      |   |   | Target    |          |
      |   |   |           | name     | string
      |   |   | Other     |          |
      |   |   |           | name     | string
    """,
        backend=postgresql,
        tmp_path=tmp_path,
        manifest_type="csv",
        request=request,
    )
    return create_test_client(context)


def test_post_last_updated_requires_write_scope_on_target_model(info_write_app):
    app = info_write_app
    target = "api/info/write/Target"
    other = "api/info/write/Other"
    path = f"/{target}/:info/last_updated"

    assert app.post(path).status_code == 403

    app.authorize([f"uapi:/{target}/:getall"], strict_set=True)
    assert app.post(path).status_code == 403

    app.authorize(["uapi:/_model_info/:create"], strict_set=True)
    assert app.post(path).status_code == 403

    app.authorize([f"uapi:/{target}/:create"], strict_set=True)
    assert app.post(f"/{other}/:info/last_updated").status_code == 403

    context = app.context
    manifest = context.get("store").manifest
    metadata_model = commands.get_model(context, manifest, "_model_info")
    target_model = commands.get_model(context, manifest, target)
    backend = metadata_model.backend
    table = backend.get_table(metadata_model)
    rows = sa.select(table.c.model, table.c.last_updated_at).where(table.c.model.in_([target, other]))

    with backend.begin() as connection:
        assert connection.execute(rows).all() == []

    first = app.post(path)
    assert first.status_code == 200
    assert first.content == b""
    with backend.begin() as connection:
        [(model_name, first_timestamp)] = connection.execute(rows).all()
    assert model_name == target
    assert first_timestamp is not None

    assert app.post(path).status_code == 200
    with backend.begin() as connection:
        [(model_name, latest_timestamp)] = connection.execute(rows).all()
        assert connection.execute(sa.select(sa.func.count()).select_from(backend.get_table(target_model))).scalar() == 0
    assert model_name == target
    assert latest_timestamp > first_timestamp


@pytest.mark.parametrize(
    "scope",
    [
        "uapi:/api/info/write/Target/:create",
        "uapi:/api/info/write/Target/:update",
        "uapi:/api/info/write/Target/:patch",
        "uapi:/api/info/write/Target/:delete",
        "uapi:/api/info/:patch",
    ],
)
def test_post_last_updated_accepts_model_and_inherited_write_scopes(info_write_app, scope):
    app = info_write_app
    path = "/api/info/write/Target/:info/last_updated"
    assert app.get(path).json() == {"last_updated_at": None}

    app.authorize([scope], strict_set=True)
    response = app.post(path)
    assert response.status_code == 200
    assert response.content == b""

    app.unauthorize()
    response = app.get(path)
    assert response.status_code == 200
    timestamp = response.json()["last_updated_at"]
    assert datetime.fromisoformat(timestamp).tzinfo is None


def test_info_rejects_unsupported_methods_and_subresources(info_write_app):
    app = info_write_app
    target_path = "/api/info/write/Target"
    info_path = f"{target_path}/:info/last_updated"

    for method in ("PUT", "PATCH", "DELETE"):
        response = app.request(method, info_path)
        assert response.status_code == 405
        assert response.headers["Allow"] == "GET, HEAD, POST"

    head = app.head(info_path)
    assert head.status_code == 200
    assert head.headers["content-type"] == "application/json"
    assert head.content == b""

    assert app.post(f"{target_path}/:info").status_code == 404
    assert app.post(f"{target_path}/:info/unknown").status_code == 404
    assert app.get("/api/info/write/Unknown/:info/last_updated").status_code == 404
    record_path = f"{target_path}/3a39bdc0-c53b-4822-a767-cbcbbd7668d5/:info/last_updated"
    assert app.get(record_path).status_code == 404
    assert app.post(record_path).status_code == 404


def test_get_info_and_changelog_use_the_same_timestamp_format(info_write_app):
    app = info_write_app
    model = "api/info/write/Target"
    app.authmodel(model, ["insert", "changes"])
    send(app, model, "insert", {"name": "Example"})
    assert app.post(f"/{model}/:info/last_updated").status_code == 200

    changelog = app.get(f"/{model}/:changes").json()["_data"]
    info = app.get(f"/{model}/:info/last_updated").json()
    for timestamp in (changelog[0]["_created"], info["last_updated_at"]):
        parsed = datetime.fromisoformat(timestamp)
        assert parsed.tzinfo is None
        assert parsed.isoformat() == timestamp


@pytest.fixture
def info_read_app(rc, postgresql, tmp_path, request):
    context = bootstrap_manifest(
        rc,
        """
    d | r | b | m                      | property | type
      |   |   | api/info/Direct        |          |
      |   |   |                        | name     | string
      |   |   | api/info_other/Outside |          |
      |   |   |                        | name     | string
    api/info/read                      |          |
      |   |   | Target                 |          |
      |   |   |                        | name     | string
      |   |   | TargetExtra            |          |
      |   |   |                        | name     | string
      |   |   | Unreported             |          |
      |   |   |                        | name     | string
    api/info/read/nested               |          |
      |   |   | Child                  |          |
      |   |   |                        | name     | string
    api/info/empty                     |          |
    """,
        backend=postgresql,
        tmp_path=tmp_path,
        manifest_type="csv",
        request=request,
    )
    return create_test_client(context)


def _record_update(app, model_name):
    context = app.context
    manifest = context.get("store").manifest
    metadata = commands.get_model(context, manifest, "_model_info")
    backend = metadata.backend
    commands.record_model_update_attempt(context, backend, metadata, model_name)
    table = backend.get_table(metadata)
    with backend.begin() as connection:
        timestamp = connection.execute(
            sa.select(table.c.last_updated_at).where(table.c.model == model_name)
        ).scalar_one()
    return timestamp.isoformat()


def test_get_model_info_looks_up_the_exact_model(info_read_app):
    app = info_read_app
    target = "api/info/read/Target"
    path = f"/{target}/:info"
    _record_update(app, f"{target}Extra")

    response = app.get(f"{path}/last_updated")
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    assert response.json() == {"last_updated_at": None}

    timestamp = _record_update(app, target)
    for url in (path, f"{path}/last_updated"):
        response = app.get(url)
        assert response.status_code == 200
        assert response.json() == {"last_updated_at": timestamp}
    assert app.get(f"{path}/unknown").status_code == 404


def test_get_dataset_info_lists_members_without_nested_datasets(info_read_app):
    app = info_read_app
    target = "api/info/read/Target"
    timestamp = _record_update(app, target)
    _record_update(app, "api/info/read/nested/Child")

    expected = {
        "_data": [
            {"model": target, "last_updated_at": timestamp},
            {"model": f"{target}Extra", "last_updated_at": None},
            {"model": "api/info/read/Unreported", "last_updated_at": None},
        ]
    }
    for path in ("/api/info/read/:info", "/api/info/read/:info/last_updated"):
        response = app.get(path)
        assert response.status_code == 200
        assert response.headers["content-type"] == "application/json"
        assert response.json() == expected


def test_get_namespace_info_requires_all_to_include_descendants(info_read_app):
    app = info_read_app
    model = "api/info/Direct"
    child = "api/info/read/nested/Child"
    model_timestamp = _record_update(app, model)
    child_timestamp = _record_update(app, child)
    _record_update(app, "api/info_other/Outside")

    direct = app.get("/api/info/:info/last_updated")
    assert direct.status_code == 200
    assert direct.json() == {"_data": [{"model": model, "last_updated_at": model_timestamp}]}

    recursive = app.get("/api/info/:all/:info/last_updated")
    assert recursive.status_code == 200
    assert recursive.json() == {
        "_data": [
            {"model": model, "last_updated_at": model_timestamp},
            {"model": "api/info/read/Target", "last_updated_at": None},
            {"model": "api/info/read/TargetExtra", "last_updated_at": None},
            {"model": "api/info/read/Unreported", "last_updated_at": None},
            {"model": child, "last_updated_at": child_timestamp},
        ]
    }


@pytest.mark.parametrize("path", ["/api/info/empty/:info", "/api/:info"])
def test_get_info_returns_empty_collection(info_read_app, path):
    response = info_read_app.get(path)
    assert response.status_code == 200
    assert response.json() == {"_data": []}


@pytest.mark.parametrize("path", ["/api/info/read/:info/last_updated", "/api/info/:info/last_updated"])
def test_post_info_rejects_dataset_and_namespace_paths(info_read_app, path):
    info_read_app.authorize(["uapi:/:create"], strict_set=True)
    assert info_read_app.post(path).status_code == 404
