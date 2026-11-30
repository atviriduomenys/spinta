"""Forms of `scope.prepare` found while testing spinta#1922: array items (`tags[]`) and base model properties (#2112)."""

from pathlib import Path

import pytest

from spinta.components import Context
from spinta.core.config import RawConfig
from spinta.manifests.tabular.helpers import striptable
from spinta.spyna import parse, unparse
from spinta.testing.cli import SpintaCliRunner
from spinta.testing.client import TestClient, create_test_client
from spinta.testing.data import listdata
from spinta.testing.manifest import bootstrap_manifest
from spinta.testing.tabular import create_tabular_manifest
from spinta.testing.utils import error
from spinta.urlparams import _array_items_as_property

ARRAY = """
d | r | b | m | property | type    | ref    | prepare      | access
example/arrays           |         |        |              |
  |   |   | City         |         |        |              |
                         | scope   | tagged | tags[] = 'x' |
  |   |   |   | name     | string  |        |              | protected
  |   |   |   | tags[]   | string  |        |              | protected
"""

BASE = """
d | r | b | m | property | type    | ref     | prepare          | access
example/bases            |         |         |                  |
  |   |   | Place        |         |         |                  |
  |   |   |   | name     | string  |         |                  | protected
  |   | Place            |         |         |                  |
  |   |   | City         |         |         |                  |
                         | scope   | vilnius | name = 'Vilnius' |
  |   |   |   | name     | inherit |         |                  | protected
  |   |   |   | code     | string  |         |                  | protected
"""


def _check(context: Context, rc: RawConfig, cli: SpintaCliRunner, tmp_path: Path, manifest: str):
    create_tabular_manifest(context, tmp_path / "manifest.csv", striptable(manifest))
    return cli.invoke(rc, ["check", tmp_path / "manifest.csv"], fail=False)


def test_array_items_round_trip():
    assert unparse(parse("tags[] = 'x'")) == "tags[]='x'"


def test_check_accepts_array_items(context: Context, rc: RawConfig, cli: SpintaCliRunner, tmp_path: Path):
    result = _check(context, rc, cli, tmp_path, ARRAY)

    assert result.exit_code == 0, result.exception


def test_check_rejects_a_malformed_bracket_formula(
    context: Context, rc: RawConfig, cli: SpintaCliRunner, tmp_path: Path
):
    result = _check(context, rc, cli, tmp_path, ARRAY.replace("tags[] = 'x'", "missing[] = 'x'"))

    assert result.exit_code != 0
    assert "missing" in str(result.exception)
    assert not isinstance(result.exception, AttributeError)


def test_check_accepts_inherited_properties(context: Context, rc: RawConfig, cli: SpintaCliRunner, tmp_path: Path):
    result = _check(context, rc, cli, tmp_path, BASE)

    assert result.exit_code == 0, result.exception


def test_check_asks_to_declare_a_base_model_property(
    context: Context, rc: RawConfig, cli: SpintaCliRunner, tmp_path: Path
):
    # Queries read a base model's property only when the model declares it as `inherit`.
    result = _check(
        context,
        rc,
        cli,
        tmp_path,
        BASE.replace("  |   |   |   | name     | inherit |         |                  | protected\n", ""),
    )

    assert result.exit_code != 0
    assert "inherit" in str(result.exception) and "name" in str(result.exception)


def test_check_rejects_array_items_of_a_non_array(
    context: Context, rc: RawConfig, cli: SpintaCliRunner, tmp_path: Path
):
    result = _check(context, rc, cli, tmp_path, ARRAY.replace("tags[] = 'x'", "name[] = 'x'"))

    assert result.exit_code != 0
    assert "name" in str(result.exception) and "array" in str(result.exception)


def test_malformed_filter_is_left_as_it_is():
    expr = {"name": "filter", "args": [{"name": "bind", "args": ["tags"]}]}

    assert _array_items_as_property(expr) == expr


@pytest.fixture
def app(rc: RawConfig, tmp_path: Path, postgresql: str, request: pytest.FixtureRequest):
    def create(manifest: str) -> TestClient:
        context = bootstrap_manifest(
            rc.fork({"access": "protected"}), manifest, backend=postgresql, tmp_path=tmp_path, request=request
        )
        return create_test_client(context)

    return create


def test_scope_with_array_items_filters_rows(app):
    client = app(ARRAY)
    client.authmodel("example/arrays/City", ["insert", "getall", "search"])
    for name, tags in (("Vilnius", ["x", "y"]), ("Riga", ["y"])):
        assert client.post("/example/arrays/City", json={"name": name, "tags": tags}).status_code == 201

    resp = client.get("/example/arrays/City/@tagged")

    assert resp.status_code == 200, resp.text
    assert listdata(resp, "name") == ["Vilnius"]


def test_scope_with_base_model_property_filters_rows(app):
    client = app(BASE)
    client.authmodel("example/bases/Place", ["insert", "getall", "search"])
    client.authmodel("example/bases/City", ["insert", "getall", "search"])
    # A base model's object and its model's object share the same `_id`.
    client.authorize(["uapi:/:set_meta_fields"])
    for name, code in (("Vilnius", "vno"), ("Riga", "rix")):
        place = client.post("/example/bases/Place", json={"name": name}).json()
        resp = client.post("/example/bases/City", json={"_id": place["_id"], "code": code})
        assert resp.status_code == 201, resp.text

    resp = client.get("/example/bases/City/@vilnius")

    assert resp.status_code == 200, resp.text
    assert listdata(resp, "code") == ["vno"]


def test_inherited_property_can_be_filtered(app):
    client = app(BASE)
    client.authmodel("example/bases/Place", ["insert", "getall", "search"])
    client.authmodel("example/bases/City", ["insert", "getall", "search"])
    client.authorize(["uapi:/:set_meta_fields"])
    for name, code in (("Vilnius", "vno"), ("Riga", "rix")):
        place = client.post("/example/bases/Place", json={"name": name}).json()
        assert client.post("/example/bases/City", json={"_id": place["_id"], "code": code}).status_code == 201

    resp = client.get('/example/bases/City?name="Riga"')

    assert resp.status_code == 200, resp.text
    assert listdata(resp, "code") == ["rix"]


def test_url_filter_on_array_items(app):
    client = app(ARRAY)
    client.authmodel("example/arrays/City", ["insert", "getall", "search"])
    for name, tags in (("Vilnius", ["x", "y"]), ("Riga", ["y"])):
        assert client.post("/example/arrays/City", json={"name": name, "tags": tags}).status_code == 201

    resp = client.get('/example/arrays/City?tags[]="x"')

    assert resp.status_code == 200, resp.text
    assert listdata(resp, "name") == ["Vilnius"]


INHERITED = """
d | r | b | m | property   | type    | ref     | prepare      | access
example/inherited          |         |         |              |
  |   |   | Country        |         |         |              |
  |   |   |   | code       | string  |         |              | protected
  |   |   | Place          |         |         |              |
  |   |   |   | name       | string  |         |              | protected
  |   |   |   | population | integer |         |              | protected
  |   |   |   | country    | ref     | Country |              | protected
  |   |   |   | tags[]     | string  |         |              | protected
  |   | Place              |         |         |              |
  |   |   | City           |         |         |              |
                           | scope   | tagged  | tags[] = 'x' |
  |   |   |   | name       | inherit |         |              | protected
  |   |   |   | population | inherit |         |              | protected
  |   |   |   | country    | inherit |         |              | protected
  |   |   |   | tags       | inherit |         |              | protected
  |   |   |   | code       | string  |         |              | protected
"""


@pytest.fixture
def inherited(app) -> tuple[TestClient, dict[str, str]]:
    client = app(INHERITED)
    for model in ("Country", "Place", "City"):
        client.authmodel(f"example/inherited/{model}", ["insert", "getall", "search"])
    client.authorize(["uapi:/:set_meta_fields"])
    countries = {
        code: client.post("/example/inherited/Country", json={"code": code}).json()["_id"] for code in ("lt", "lv")
    }
    for name, population, code, tags in (("Vilnius", 590000, "lt", ["z", "x"]), ("Riga", 600000, "lv", ["y"])):
        place = client.post(
            "/example/inherited/Place",
            json={"name": name, "population": population, "country": {"_id": countries[code]}, "tags": tags},
        )
        assert place.status_code == 201, place.text
        city = client.post("/example/inherited/City", json={"_id": place.json()["_id"], "code": name[:3].lower()})
        assert city.status_code == 201, city.text
    return client, countries


@pytest.mark.parametrize(
    "query, code", [('population="abc"', "InvalidValue"), ('name.startswith("")', "EmptyStringSearch")]
)
def test_inherited_property_values_are_checked_like_the_base_ones(inherited, query: str, code: str):
    client, _ = inherited

    resp = client.get(f"/example/inherited/City?{query}")

    assert resp.status_code == 400, resp.text
    assert error(resp) == code


@pytest.mark.parametrize("query, codes", [("name!=null", ["rig", "vil"]), ("name=null", [])])
def test_inherited_property_compared_with_null(inherited, query: str, codes: list[str]):
    client, _ = inherited

    # Only `code` is read: reading an inherited reference (`country`) is a separate, older problem.
    resp = client.get(f"/example/inherited/City?{query}&select(code)")

    assert resp.status_code == 200, resp.text
    assert sorted(listdata(resp, "code")) == codes


@pytest.mark.parametrize("model", ["Place", "City"])
def test_inherited_reference_is_compared_like_the_base_one(inherited, model: str):
    client, countries = inherited

    resp = client.get(f'/example/inherited/{model}?country="{countries["lt"]}"&select(name)')

    # A reference is not compared with a plain id, on the base model or through `inherit`.
    assert resp.status_code == 400, resp.text
    assert error(resp) == "InvalidValue"


def test_scope_filters_inherited_array_items(inherited):
    client, _ = inherited

    resp = client.get("/example/inherited/City/@tagged?select(code)")

    assert resp.status_code == 200, resp.text
    assert listdata(resp, "code") == ["vil"]
