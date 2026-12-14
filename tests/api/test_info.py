from datetime import datetime

import pytest
import sqlalchemy as sa

from spinta import commands
from spinta.auth import authorized
from spinta.core.enums import Access, Action
from spinta.exceptions import ModelNotFound
from spinta.testing.client import create_test_client
from spinta.testing.data import send
from spinta.testing.manifest import bootstrap_manifest


@pytest.fixture
def info_write_app(rc, postgresql, tmp_path, request):
    rc = rc.fork({"default_auth_client": "default"})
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
    request.addfinalizer(lambda: context.wipe("_model_info"))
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
    app.authmodel(model, ["insert", "changes", "getall"])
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
    rc = rc.fork({"default_auth_client": "default"})
    context = bootstrap_manifest(
        rc,
        """
    d | r | b | m               | property | type   | access
      |   |   | api/info/Direct |          |        | open
      |   |   |                 | name     | string |
    api/info/read               |          |        | open
      |   |   | Target          |          |        | open
      |   |   |                 | name     | string |
      |   |   | TargetExtra     |          |        | protected
      |   |   |                 | name     | string |
      |   |   | Unreported      |          |        | open
      |   |   |                 | name     | string |
    api/info/read/nested        |          |        | open
      |   |   | Child           |          |        | open
      |   |   |                 | name     | string |
    api/info/empty              |          |        | open
    api/info_other              |          |        | open
      |   |   | Outside         |          |        | open
      |   |   |                 | name     | string |
    """,
        backend=postgresql,
        tmp_path=tmp_path,
        manifest_type="csv",
        request=request,
    )
    request.addfinalizer(lambda: context.wipe("_model_info"))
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


def test_info_reads_require_read_scope_for_protected_models(info_read_app, monkeypatch):
    app = info_read_app
    monkeypatch.setattr(app.context.get("config"), "access", Access.protected)
    target = "api/info/read/Target"
    restricted = f"{target}Extra"
    timestamp = _record_update(app, restricted)
    assert app.get(f"/{target}/:info").status_code == 404

    app.authorize([f"uapi:/{restricted}/:create", f"uapi:/{target}/:getall"], strict_set=True)
    assert app.get(f"/{restricted}/:info").status_code == 404
    assert app.head(f"/{restricted}/:info").status_code == 404
    assert app.head(f"/{target}/:info").status_code == 200
    for path in ("/api/info/read/:info", "/api/info/:all/:info"):
        response = app.get(path)
        assert response.status_code == 200
        models = {row["model"] for row in response.json()["_data"]}
        assert target in models
        assert restricted not in models

    app.authorize([f"uapi:/{restricted}/:getall"], strict_set=True)
    assert app.get(f"/{restricted}/:info").json() == {"last_updated_at": timestamp}
    assert {"model": restricted, "last_updated_at": timestamp} in app.get("/api/info/read/:info").json()["_data"]


def test_info_reads_follow_model_visibility(info_read_app):
    app = info_read_app
    target = "api/info/read/Target"
    restricted = f"{target}Extra"
    timestamp = _record_update(app, target)
    _record_update(app, restricted)

    assert app.get(f"/{restricted}/:info").status_code == 404
    assert app.get(f"/{target}/:info").json() == {"last_updated_at": timestamp}
    for path in ("/api/info/read/:info", "/api/info/:all/:info"):
        response = app.get(path)
        assert response.status_code == 200
        by_model = {row["model"]: row["last_updated_at"] for row in response.json()["_data"]}
        assert by_model[target] == timestamp
        assert restricted not in by_model


def test_internal_only_denies_model_and_property_access(info_read_app, monkeypatch):
    context = info_read_app.context
    model = commands.get_model(context, context.get("store").manifest, "api/info/read/Target")
    assert model.internal_only is False
    monkeypatch.setattr(model, "internal_only", True)

    for node in (model, model.properties["name"]):
        assert not authorized(context, node, Action.GETALL)
        with pytest.raises(ModelNotFound):
            authorized(context, node, Action.INSERT, throw=True)


@pytest.mark.parametrize("access", [Access.open, Access.private], ids=["open", "private"])
def test_info_rejects_direct_metadata_access(info_read_app, monkeypatch, access):
    app = info_read_app
    monkeypatch.setattr(app.context.get("config"), "access", access)
    app.authorize(["uapi:/:getall", "uapi:/:create"], strict_set=True)

    assert app.get("/_model_info").status_code == 404
    assert app.head("/_model_info").status_code == 404
    assert app.get("/_model_info/:info").status_code == 404
    assert app.post("/_model_info/:info/last_updated").status_code == 404
    assert app.post("/_model_info", json={"model": "api/info/read/Target"}).status_code == 404
    batch = {"_data": [{"_type": "_model_info", "_op": "insert", "model": "api/info/read/Target"}]}
    assert app.post("/", json=batch).status_code == 404


def test_root_info_uses_configured_namespace(info_read_app, monkeypatch):
    app = info_read_app
    monkeypatch.setattr(app.context.get("config"), "root", "api/info/read")
    response = app.get("/:all/:info")
    assert response.status_code == 200
    assert [row["model"] for row in response.json()["_data"]] == [
        "api/info/read/Target",
        "api/info/read/Unreported",
    ]


def test_get_dataset_info_lists_members_without_nested_datasets(info_read_app):
    app = info_read_app
    target = "api/info/read/Target"
    timestamp = _record_update(app, target)
    _record_update(app, "api/info/read/nested/Child")

    expected = {
        "_data": [
            {"model": target, "last_updated_at": timestamp},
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
            {"model": "api/info/read/Unreported", "last_updated_at": None},
            {"model": child, "last_updated_at": child_timestamp},
        ]
    }


def test_get_namespace_info_uses_request_manifest(rc, postgresql, tmp_path, request):
    context = bootstrap_manifest(
        rc,
        """
    d | r | b | m                      | property | type   | access
    api/partial/primary               |          |        | open
      |   |   | Direct                 |          |        | open
      |   |   |                        | name     | string |
    api/partial/primary/nested        |          |        | open
      |   |   | Child                  |          |        | open
      |   |   |                        | name     | string |
    api/partial_other                 |          |        | open
      |   |   | Other                  |          |        | open
      |   |   |                        | name     | string |
    """,
        backend=postgresql,
        tmp_path=tmp_path,
        manifest_type="internal_sql",
        full_load=False,
        request=request,
    )
    request.addfinalizer(lambda: context.wipe("_model_info"))
    app = create_test_client(context, scope=["uapi:/:getall"])
    direct = "api/partial/primary/Direct"
    child = "api/partial/primary/nested/Child"
    timestamps = {model: _record_update(app, model) for model in (direct, child)}

    for path, expected in (
        ("/api/partial/:info", []),
        ("/api/partial/:all/:info", [direct, child]),
        ("/api/partial/primary/:info", [direct]),
    ):
        response = app.get(path)
        assert response.status_code == 200
        assert response.json() == {
            "_data": [{"model": model, "last_updated_at": timestamps[model]} for model in expected]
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
