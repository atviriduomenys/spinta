import copy
import json
import pickle
from decimal import Decimal
from pathlib import Path

import pytest
import sqlalchemy as sa
from fsspec import AbstractFileSystem
from fsspec.implementations.memory import MemoryFileSystem
from pytest import FixtureRequest

from spinta import commands
from spinta.backends.helpers import validate_and_return_transaction
from spinta.backends.memory.components import Memory
from spinta.commands.write import dataitem_from_payload
from spinta.components import Store
from spinta.core.config import RawConfig
from spinta.core.enums import Mode
from spinta.datasets.backends.dataframe.backends.csv.commands.read import _csv_converters, _to_decimal
from spinta.exceptions import CurrencyNotGiven, InvalidCurrencyCode, InvalidValue
from spinta.manifests.components import Manifest
from spinta.testing.client import create_client, create_test_client
from spinta.testing.data import listdata
from spinta.testing.datasets import Sqlite
from spinta.testing.manifest import bootstrap_manifest, load_manifest, prepare_manifest
from spinta.testing.tabular import create_tabular_manifest
from spinta.types.datatype import Money
from spinta.ufuncs.loadbuilder.helpers import is_page_key_type
from spinta.utils.json import fix_data_for_json
from spinta.utils.money import MoneyValue

MANIFEST = """
d | r | b | m | property | type  | ref
datasets/gov/example     |       |
                         |       |
  |   |   | Product      |       |
  |   |   |   | price    | money | EUR
"""


def _load_price(rc: RawConfig, tmp_path: Path, value: object) -> object:
    context = bootstrap_manifest(rc, MANIFEST, backend="memory", tmp_path=tmp_path, full_load=True)
    store: Store = context.get("store")
    manifest: Manifest = store.manifest
    backend: Memory = manifest.backend
    model = commands.get_model(context, manifest, "datasets/gov/example/Product")
    payload = {"_op": "insert", "price": value}
    context.set("transaction", validate_and_return_transaction(context, backend, write=True))
    data = dataitem_from_payload(context, model, payload)
    data.given = commands.load(context, model, payload)
    commands.simple_data_check(context, data, model, backend)
    return data.given["price"]


@pytest.mark.manifests("internal_sql", "csv")
def test_money_manifest(manifest_type: str, tmp_path: Path, rc: RawConfig):
    manifest = load_manifest(rc, MANIFEST, manifest_type=manifest_type, tmp_path=tmp_path)
    assert manifest == MANIFEST
    prop = manifest.get_objects()["model"]["datasets/gov/example/Product"].properties["price"]
    assert isinstance(prop.dtype, Money)
    # Currency code is a unit of the amount, not an enum
    assert prop.unit == "EUR"
    assert prop.enum is None


@pytest.mark.parametrize(
    "value, expected",
    [
        (None, None),
        (0, Decimal("0")),
        (100, Decimal("100")),
        (99.99, Decimal("99.99")),
        (-5.5, Decimal("-5.5")),
        ("123", Decimal("123")),
        ("123.45", Decimal("123.45")),
        ("123 EUR", Decimal("123")),
        ("123.45 EUR", Decimal("123.45")),
        ("0.0000001 EUR", Decimal("0.0000001")),
    ],
)
def test_money_load(tmp_path: Path, rc: RawConfig, value: object, expected: Decimal | None):
    assert _load_price(rc, tmp_path, value) == expected


@pytest.mark.parametrize(
    "value",
    [
        True,
        "abc",
        "123.45 USD",
        "EUR",
        "123,45",
        "123.45 EUR extra",
        [1],
        Decimal("Infinity"),
        Decimal("NaN"),
        float("inf"),
    ],
)
def test_money_load_invalid(tmp_path: Path, rc: RawConfig, value: object):
    with pytest.raises(InvalidValue):
        _load_price(rc, tmp_path, value)


@pytest.mark.parametrize("ref", ["eur", "EURO", "1"])
def test_money_invalid_currency_code(tmp_path: Path, rc: RawConfig, ref: str):
    with pytest.raises(InvalidCurrencyCode):
        load_manifest(
            rc,
            f"""
            d | m | property     | type  | ref
            datasets/gov/example |       |
              | Product          |       |
              |   | price        | money | {ref}
            """,
            tmp_path=tmp_path,
        )


def test_money_without_currency_code(tmp_path: Path, rc: RawConfig):
    # Without `ref` currency must come from `prepare: money(amount, currency)`
    with pytest.raises(CurrencyNotGiven):
        load_manifest(
            rc,
            """
            d | m | property     | type
            datasets/gov/example |
              | Product          |
              |   | price        | money
            """,
            tmp_path=tmp_path,
        )


@pytest.mark.manifests("internal_sql", "csv")
def test_money_postgresql(
    manifest_type: str,
    tmp_path: Path,
    rc: RawConfig,
    postgresql: str,
    request: FixtureRequest,
):
    context = bootstrap_manifest(
        rc,
        """
    d | r | b | m | property          | type   | ref
    backends/postgres/dtypes/money    |        |
      |   |   | Product               |        |
      |   |   |   | name              | string |
      |   |   |   | price             | money  | EUR
    """,
        backend=postgresql,
        tmp_path=tmp_path,
        manifest_type=manifest_type,
        request=request,
        full_load=True,
    )
    model = "backends/postgres/dtypes/money/Product"
    app = create_test_client(context)
    app.authmodel(model, ["insert", "getall", "search"])

    for name, price in [("Duona", 1.99), ("Pienas", "0.1 EUR"), ("Sviestas", "3.30")]:
        resp = app.post(f"/{model}", json={"name": name, "price": price})
        assert resp.status_code == 201, resp.json()

    resp = app.post(f"/{model}", json={"name": "Sūris", "price": "5 USD"})
    assert resp.status_code == 400

    resp = app.get(f"/{model}?sort(name)")
    assert listdata(resp, "name", "price", sort=False) == [
        ("Duona", "1.99 EUR"),
        ("Pienas", "0.1 EUR"),
        ("Sviestas", "3.30 EUR"),
    ]

    resp = app.get(f"/{model}?price>1&sort(price)")
    assert listdata(resp, "name", sort=False) == ["Duona", "Sviestas"]


@pytest.mark.manifests("internal_sql", "csv")
def test_money_postgresql_precision(
    manifest_type: str,
    tmp_path: Path,
    rc: RawConfig,
    postgresql: str,
    request: FixtureRequest,
):
    context = bootstrap_manifest(
        rc,
        """
    d | r | b | m | property          | type   | ref
    backends/postgres/dtypes/money    |        |
      |   |   | Product               |        |
      |   |   |   | price             | money  | EUR
    """,
        backend=postgresql,
        tmp_path=tmp_path,
        manifest_type=manifest_type,
        request=request,
        full_load=True,
    )
    model = "backends/postgres/dtypes/money/Product"
    app = create_test_client(context)
    app.authmodel(model, ["insert", "getall", "search", "changes"])

    # More digits than float can hold
    price = "9007199254740993.01 EUR"
    for value in [price, "9007199254740993.02"]:
        resp = app.post(f"/{model}", json={"price": value})
        assert resp.status_code == 201, resp.json()
    assert resp.json()["price"] == "9007199254740993.02 EUR"

    # Quoted values are compared exactly, unquoted ones would be parsed as float
    resp = app.get(f'/{model}?price="9007199254740993.01"')
    assert listdata(resp, "price") == [price]
    resp = app.get(f'/{model}?price>"9007199254740993.01"')
    assert listdata(resp, "price") == ["9007199254740993.02 EUR"]
    resp = app.get(f"/{model}?price>1.5")
    assert len(listdata(resp, "price")) == 2

    resp = app.get(f"/{model}?sort(price)")
    assert listdata(resp, "price", sort=False) == [price, "9007199254740993.02 EUR"]

    resp = app.get(f"/{model}/:changes")
    assert [change["price"] for change in resp.json()["_data"]] == [price, "9007199254740993.02 EUR"]


MANIFEST_PREPARE = """
d | r | b | m | property | type   | ref | prepare
datasets/gov/example     |        |     |
                         |        |     |
  |   |   | Product      |        |     |
  |   |   |   | amount   | number |     |
  |   |   |   | currency | string |     |
  |   |   |   | price    | money  |     | money(amount, currency)
"""


@pytest.mark.manifests("internal_sql", "csv")
def test_money_prepare_manifest(manifest_type: str, tmp_path: Path, rc: RawConfig):
    manifest = load_manifest(rc, MANIFEST_PREPARE, manifest_type=manifest_type, tmp_path=tmp_path)
    assert manifest == MANIFEST_PREPARE
    prop = manifest.get_objects()["model"]["datasets/gov/example/Product"].properties["price"]
    assert isinstance(prop.dtype, Money)
    assert prop.unit is None


@pytest.fixture
def fs():
    fs = MemoryFileSystem()
    yield fs
    MemoryFileSystem.store.clear()


def test_money_prepare_csv(rc: RawConfig, fs: AbstractFileSystem):
    fs.pipe("products.csv", b"name,amount,currency\nDuona,1.99,EUR\nKava,5,USD\nArbata,100,EUR")
    context, manifest = prepare_manifest(
        rc,
        """
    d | r | b | m | property | type     | ref  | source                | prepare                 | access
    example                  |          |      |                       |                         |
      | res                  | dask/csv |      | memory://products.csv |                         |
      |   |   | Product      |          | name |                       |                         |
      |   |   |   | name     | string   |      | name                  |                         | open
      |   |   |   | amount   | number   |      | amount                |                         | private
      |   |   |   | currency | string   |      | currency              |                         | private
      |   |   |   | price    | money    |      |                       | money(amount, currency) | open
    """,
        mode=Mode.external,
    )
    context.loaded = True
    app = create_test_client(context)
    app.authmodel("example/Product", ["getall"])

    resp = app.get("/example/Product")
    assert listdata(resp, "name", "price", sort=False) == [
        ("Duona", "1.99 EUR"),
        ("Kava", "5 USD"),
        ("Arbata", "100 EUR"),
    ]


def test_money_prepare_csv_empty_cells(rc: RawConfig, fs: AbstractFileSystem):
    fs.pipe("products.csv", b"name,amount,currency\nDuona,1.99,EUR\nKava,,USD\nArbata,5,")
    context, manifest = prepare_manifest(
        rc,
        """
    d | r | b | m | property | type     | ref  | source                | prepare                 | access
    example                  |          |      |                       |                         |
      | res                  | dask/csv |      | memory://products.csv |                         |
      |   |   | Product      |          | name |                       |                         |
      |   |   |   | name     | string   |      | name                  |                         | open
      |   |   |   | amount   | number   |      | amount                |                         | private
      |   |   |   | currency | string   |      | currency              |                         | private
      |   |   |   | price    | money    |      |                       | money(amount, currency) | open
    """,
        mode=Mode.external,
    )
    context.loaded = True
    app = create_test_client(context)
    app.authmodel("example/Product", ["getall"])

    resp = app.get("/example/Product")
    assert listdata(resp, "name", "price", sort=False) == [
        ("Duona", "1.99 EUR"),
        ("Kava", None),
        ("Arbata", "5"),
    ]


def test_money_csv(rc: RawConfig, fs: AbstractFileSystem):
    fs.pipe("products.csv", b"name,price\nDuona,1.99\nKava,\nArbata,5")
    context, manifest = prepare_manifest(
        rc,
        """
    d | r | b | m | property | type     | ref  | source                | access
    example                  |          |      |                       |
      | res                  | dask/csv |      | memory://products.csv |
      |   |   | Product      |          | name |                       |
      |   |   |   | name     | string   |      | name                  | open
      |   |   |   | price    | money    | EUR  | price                 | open
    """,
        mode=Mode.external,
    )
    context.loaded = True
    app = create_test_client(context)
    app.authmodel("example/Product", ["getall"])

    resp = app.get("/example/Product")
    assert listdata(resp, "name", "price", sort=False) == [
        ("Duona", "1.99 EUR"),
        ("Kava", None),
        ("Arbata", "5 EUR"),
    ]


def test_money_csv_precision(rc: RawConfig, fs: AbstractFileSystem):
    # More digits than float can hold
    fs.pipe("products.csv", b"name,price\nDuona,9007199254740993.01\nKava,0.10")
    context, manifest = prepare_manifest(
        rc,
        """
    d | r | b | m | property | type     | ref  | source                | access
    example                  |          |      |                       |
      | res                  | dask/csv |      | memory://products.csv |
      |   |   | Product      |          | name |                       |
      |   |   |   | name     | string   |      | name                  | open
      |   |   |   | price    | money    | EUR  | price                 | open
    """,
        mode=Mode.external,
    )
    context.loaded = True
    app = create_test_client(context)
    app.authmodel("example/Product", ["getall", "search"])

    resp = app.get("/example/Product")
    assert listdata(resp, "name", "price", sort=False) == [
        ("Duona", "9007199254740993.01 EUR"),
        ("Kava", "0.10 EUR"),
    ]

    resp = app.get("/example/Product?price=0.1")
    assert listdata(resp, "name") == ["Kava"]


def test_money_prepare_csv_prepared_operand(rc: RawConfig, fs: AbstractFileSystem):
    fs.pipe("products.csv", b"name,amount,currency\nDuona,1.99,EUR\nKava,0.0000001,USD")
    context, manifest = prepare_manifest(
        rc,
        """
    d | r | b | m | property | type     | ref  | source                | prepare                 | access
    example                  |          |      |                       |                         |
      | res                  | dask/csv |      | memory://products.csv |                         |
      |   |   | Product      |          | name |                       |                         |
      |   |   |   | name     | string   |      | name                  |                         | open
      |   |   |   | amount   | number   |      | amount                |                         | private
      |   |   |   | currency | string   |      | currency              | cast()                  | private
      |   |   |   | price    | money    |      |                       | money(amount, currency) | open
    """,
        mode=Mode.external,
    )
    context.loaded = True
    app = create_test_client(context)
    app.authmodel("example/Product", ["getall"])

    resp = app.get("/example/Product")
    assert listdata(resp, "name", "price", sort=False) == [
        ("Duona", "1.99 EUR"),
        # Fixed point, not `1E-7 USD`
        ("Kava", "0.0000001 USD"),
    ]


def test_money_prepare_csv_given_currency(rc: RawConfig, fs: AbstractFileSystem):
    fs.pipe("products.csv", b"name,amount\nDuona,1.99\nKava,5")
    context, manifest = prepare_manifest(
        rc,
        """
    d | r | b | m | property | type     | ref  | source                | prepare                 | access
    example                  |          |      |                       |                         |
      | res                  | dask/csv |      | memory://products.csv |                         |
      |   |   | Product      |          | name |                       |                         |
      |   |   |   | name     | string   |      | name                  |                         | open
      |   |   |   | amount   | number   |      | amount                |                         | private
      |   |   |   | currency | string   |      |                       | "EUR"                   | private
      |   |   |   | price    | money    |      |                       | money(amount, currency) | open
    """,
        mode=Mode.external,
    )
    context.loaded = True
    app = create_test_client(context)
    app.authmodel("example/Product", ["getall"])

    resp = app.get("/example/Product")
    assert listdata(resp, "name", "price", sort=False) == [
        ("Duona", "1.99 EUR"),
        ("Kava", "5 EUR"),
    ]


def test_money_prepare_sql(rc: RawConfig, tmp_path: Path, sqlite: Sqlite):
    dataset = "example/money"
    create_tabular_manifest(
        rc,
        tmp_path / "manifest.csv",
        f"""
    d | r | b | m | property | type    | ref | source   | prepare                 | access
    {dataset}                |         |     |          |                         |
      | resource             | sql     | sql |          |                         |
      |   |   | Product      |         | id  | product  |                         |
      |   |   |   | id       | integer |     | id       |                         | open
      |   |   |   | amount   | number  |     | amount   |                         | private
      |   |   |   | currency | string  |     | currency |                         | private
      |   |   |   | price    | money   |     |          | money(amount, currency) | open
    """,
    )
    sqlite.init(
        {
            "product": [
                sa.Column("id", sa.Integer),
                sa.Column("amount", sa.Numeric(10, 2)),
                sa.Column("currency", sa.String),
            ],
        }
    )
    sqlite.write(
        "product",
        [
            {"id": 1, "amount": Decimal("1.99"), "currency": "EUR"},
            {"id": 2, "amount": Decimal("5.00"), "currency": "USD"},
            {"id": 3, "amount": None, "currency": "EUR"},
        ],
    )

    app = create_client(rc, tmp_path, sqlite)
    app.authmodel(dataset, ["getall"])

    resp = app.get(f"/{dataset}/Product")
    assert listdata(resp, "id", "price") == [
        (1, "1.99 EUR"),
        (2, "5.00 USD"),
        (3, None),
    ]


def test_money_prepare_sql_given_currency(rc: RawConfig, tmp_path: Path, sqlite: Sqlite):
    dataset = "example/money"
    create_tabular_manifest(
        rc,
        tmp_path / "manifest.csv",
        f"""
    d | r | b | m | property | type    | ref | source  | prepare                 | access
    {dataset}                |         |     |         |                         |
      | resource             | sql     | sql |         |                         |
      |   |   | Product      |         | id  | product |                         |
      |   |   |   | id       | integer |     | id      |                         | open
      |   |   |   | amount   | number  |     | amount  |                         | private
      |   |   |   | currency | string  |     |         | "EUR"                   | private
      |   |   |   | price    | money   |     |         | money(amount, currency) | open
    """,
    )
    sqlite.init({"product": [sa.Column("id", sa.Integer), sa.Column("amount", sa.Numeric(10, 2))]})
    sqlite.write("product", [{"id": 1, "amount": Decimal("1.99")}])

    app = create_client(rc, tmp_path, sqlite)
    app.authmodel(dataset, ["getall"])

    resp = app.get(f"/{dataset}/Product")
    assert listdata(resp, "id", "price") == [(1, "1.99 EUR")]


@pytest.mark.manifests("internal_sql", "csv")
def test_money_prepare_postgresql(
    manifest_type: str,
    tmp_path: Path,
    rc: RawConfig,
    postgresql: str,
    request: FixtureRequest,
):
    context = bootstrap_manifest(
        rc,
        """
    d | r | b | m | property          | type   | ref | prepare                 | access
    backends/postgres/dtypes/money    |        |     |                         |
      |   |   | Order                 |        |     |                         |
      |   |   |   | name              | string |     |                         | open
      |   |   |   | amount            | number |     |                         | private
      |   |   |   | currency          | string |     |                         | private
      |   |   |   | price             | money  |     | money(amount, currency) | open
    """,
        backend=postgresql,
        tmp_path=tmp_path,
        manifest_type=manifest_type,
        request=request,
        full_load=True,
    )
    model = "backends/postgres/dtypes/money/Order"
    app = create_test_client(context)
    app.authmodel(model, ["insert", "getall", "search"])

    for name, amount, currency in [("Duona", 1.99, "EUR"), ("Kava", 5, "USD")]:
        resp = app.post(f"/{model}", json={"name": name, "amount": amount, "currency": currency})
        assert resp.status_code == 201, resp.json()

    resp = app.get(f"/{model}?sort(name)")
    assert listdata(resp, "name", "price", sort=False) == [
        ("Duona", "1.99 EUR"),
        ("Kava", "5 USD"),
    ]

    # `amount` and `currency` are private, but `price` can still be selected
    resp = app.get(f"/{model}?select(name, price)&sort(name)")
    assert resp.status_code == 200, resp.json()
    assert listdata(resp, "name", "price", sort=False) == [
        ("Duona", "1.99 EUR"),
        ("Kava", "5 USD"),
    ]


@pytest.mark.parametrize(
    "value, expected",
    [
        (Decimal("0.0000001"), "0.0000001 EUR"),
        (Decimal("1E+3"), "1000 EUR"),
        (Decimal("123.40"), "123.40 EUR"),
    ],
)
def test_money_dump(tmp_path: Path, rc: RawConfig, value: Decimal, expected: str):
    manifest = load_manifest(rc, MANIFEST, tmp_path=tmp_path)
    dtype = manifest.get_objects()["model"]["datasets/gov/example/Product"].properties["price"].dtype
    assert dtype.dump(value) == expected
    # Dumped value loads back to the same amount
    assert dtype.load(expected) == value


MANIFEST_NESTED = """
d | r | b | m | property      | type   | ref
backends/postgres/dtypes/money       |        |
  |   |   | NestedOrder        |        |
  |   |   |   | details        | object |
  |   |   |   | details.price  | money  | EUR
  |   |   |   | prices[]       | money  | EUR
"""


def test_money_value_to_json():
    # No manifest needed, so nested objects, arrays and refs work alike
    amount = MoneyValue("9007199254740993.01", "EUR")
    data = {"_id": "1", "details": {"price": amount}, "prices": [amount, None], "ref": {"_id": "2", "price": amount}}
    assert fix_data_for_json(data) == {
        "_id": "1",
        "details": {"price": "9007199254740993.01 EUR"},
        "prices": ["9007199254740993.01 EUR", None],
        "ref": {"_id": "2", "price": "9007199254740993.01 EUR"},
    }


def test_money_value_keeps_currency():
    amount = MoneyValue("0.10", "EUR")
    assert copy.deepcopy(amount).currency == "EUR"
    assert pickle.loads(pickle.dumps(amount)).currency == "EUR"
    assert amount == Decimal("0.1")


@pytest.mark.manifests("internal_sql", "csv")
def test_money_postgresql_changes_nested(
    manifest_type: str,
    tmp_path: Path,
    rc: RawConfig,
    postgresql: str,
    request: FixtureRequest,
):
    context = bootstrap_manifest(
        rc,
        MANIFEST_NESTED,
        backend=postgresql,
        tmp_path=tmp_path,
        manifest_type=manifest_type,
        request=request,
        full_load=True,
    )
    model = "backends/postgres/dtypes/money/NestedOrder"
    app = create_test_client(context)
    app.authmodel(model, ["insert", "changes"])

    price = "9007199254740993.01 EUR"
    resp = app.post(f"/{model}", json={"details": {"price": price}})
    assert resp.status_code == 201, resp.json()

    resp = app.get(f"/{model}/:changes")
    assert [change["details"]["price"] for change in resp.json()["_data"]] == [price]


def test_money_prepare_sql_cast(rc: RawConfig, tmp_path: Path, sqlite: Sqlite):
    dataset = "example/money"
    create_tabular_manifest(
        rc,
        tmp_path / "manifest.csv",
        f"""
    d | r | b | m | property | type    | ref | source  | prepare | access
    {dataset}                |         |     |         |         |
      | resource             | sql     | sql |         |         |
      |   |   | Product      |         | id  | product |         |
      |   |   |   | id       | integer |     | id      |         | open
      |   |   |   | price    | money   | EUR | price   | cast()  | open
    """,
    )
    sqlite.init({"product": [sa.Column("id", sa.Integer), sa.Column("price", sa.Text)]})
    sqlite.write("product", [{"id": 1, "price": "9007199254740993.01"}])

    app = create_client(rc, tmp_path, sqlite)
    app.authmodel(dataset, ["getall"])

    resp = app.get(f"/{dataset}/Product")
    assert listdata(resp, "id", "price") == [(1, "9007199254740993.01 EUR")]


def test_money_csv_cast(rc: RawConfig, fs: AbstractFileSystem):
    fs.pipe("products.csv", b"name,price\nDuona,9007199254740993.01")
    context, manifest = prepare_manifest(
        rc,
        """
    d | r | b | m | property | type     | ref  | source                | prepare | access
    example                  |          |      |                       |         |
      | res                  | dask/csv |      | memory://products.csv |         |
      |   |   | Product      |          | name |                       |         |
      |   |   |   | name     | string   |      | name                  |         | open
      |   |   |   | price    | money    | EUR  | price                 | cast()  | open
    """,
        mode=Mode.external,
    )
    context.loaded = True
    app = create_test_client(context)
    app.authmodel("example/Product", ["getall"])

    resp = app.get("/example/Product")
    assert listdata(resp, "name", "price") == [("Duona", "9007199254740993.01 EUR")]


def test_money_is_not_a_page_key(tmp_path: Path, rc: RawConfig):
    # No exact numeric cursor in push state, see `is_page_key_type`
    manifest = load_manifest(rc, MANIFEST, tmp_path=tmp_path)
    prop = manifest.get_objects()["model"]["datasets/gov/example/Product"].properties["price"]
    assert not is_page_key_type(prop.dtype)


def test_money_csv_filter_with_currency(rc: RawConfig, fs: AbstractFileSystem):
    fs.pipe("products.csv", b"name,price\nDuona,0.1 EUR\nKava,0.10\nArbata,0.2 EUR")
    context, manifest = prepare_manifest(
        rc,
        """
    d | r | b | m | property | type     | ref  | source                | access
    example                  |          |      |                       |
      | res                  | dask/csv |      | memory://products.csv |
      |   |   | Product      |          | name |                       |
      |   |   |   | name     | string   |      | name                  | open
      |   |   |   | price    | money    | EUR  | price                 | open
    """,
        mode=Mode.external,
    )
    context.loaded = True
    app = create_test_client(context)
    app.authmodel("example/Product", ["getall", "search"])

    resp = app.get("/example/Product?price=0.1")
    assert listdata(resp, "name") == ["Duona", "Kava"]


def test_money_json_filter(tmp_path: Path, rc: RawConfig):
    json_file = tmp_path / "products.json"
    json_file.write_text(
        json.dumps({"products": [{"name": "Duona", "price": 0.1}, {"name": "Kava", "price": "0.1 EUR"}]})
    )
    context, manifest = prepare_manifest(
        rc,
        f"""
    d | r | b | m | property | type      | ref  | source      | access
    example                  |           |      |             |
      | res                  | dask/json |      | {json_file} |
      |   |   | Product      |           | name | products    |
      |   |   |   | name     | string    |      | name        | open
      |   |   |   | price    | money     | EUR  | price       | open
    """,
        mode=Mode.external,
    )
    context.loaded = True
    app = create_test_client(context)
    app.authmodel("example/Product", ["getall", "search"])

    resp = app.get("/example/Product?price=0.1")
    assert listdata(resp, "name") == ["Duona", "Kava"]


def test_money_csv_cast_empty_cell(rc: RawConfig, fs: AbstractFileSystem):
    fs.pipe("products.csv", b"name,price\nDuona,1.99\nKava,")
    context, manifest = prepare_manifest(
        rc,
        """
    d | r | b | m | property | type     | ref  | source                | prepare | access
    example                  |          |      |                       |         |
      | res                  | dask/csv |      | memory://products.csv |         |
      |   |   | Product      |          | name |                       |         |
      |   |   |   | name     | string   |      | name                  |         | open
      |   |   |   | price    | money    | EUR  | price                 | cast()  | open
    """,
        mode=Mode.external,
    )
    context.loaded = True
    app = create_test_client(context)
    app.authmodel("example/Product", ["getall"])

    resp = app.get("/example/Product")
    assert listdata(resp, "name", "price", sort=False) == [("Duona", "1.99 EUR"), ("Kava", None)]


def test_money_prepare_sql_cast_null(rc: RawConfig, tmp_path: Path, sqlite: Sqlite):
    dataset = "example/money"
    create_tabular_manifest(
        rc,
        tmp_path / "manifest.csv",
        f"""
    d | r | b | m | property | type    | ref | source  | prepare | access
    {dataset}                |         |     |         |         |
      | resource             | sql     | sql |         |         |
      |   |   | Product      |         | id  | product |         |
      |   |   |   | id       | integer |     | id      |         | open
      |   |   |   | price    | money   | EUR | price   | cast()  | open
    """,
    )
    sqlite.init({"product": [sa.Column("id", sa.Integer), sa.Column("price", sa.Text)]})
    sqlite.write("product", [{"id": 1, "price": None}])

    app = create_client(rc, tmp_path, sqlite)
    app.authmodel(dataset, ["getall"])

    resp = app.get(f"/{dataset}/Product")
    assert listdata(resp, "id", "price") == [(1, None)]


@pytest.mark.manifests("internal_sql", "csv")
def test_money_postgresql_array(
    manifest_type: str,
    tmp_path: Path,
    rc: RawConfig,
    postgresql: str,
    request: FixtureRequest,
):
    context = bootstrap_manifest(
        rc,
        MANIFEST_NESTED,
        backend=postgresql,
        tmp_path=tmp_path,
        manifest_type=manifest_type,
        request=request,
        full_load=True,
    )
    model = "backends/postgres/dtypes/money/NestedOrder"
    app = create_test_client(context)
    app.authmodel(model, ["insert", "getone", "changes"])

    prices = ["9007199254740993.01 EUR", "0.10 EUR"]
    resp = app.post(f"/{model}", json={"prices": prices})
    assert resp.status_code == 201, resp.json()
    assert resp.json()["prices"] == prices

    resp = app.get(f"/{model}/{resp.json()['_id']}")
    assert resp.json()["prices"] == prices

    resp = app.get(f"/{model}/:changes")
    assert [change["prices"] for change in resp.json()["_data"]] == [prices]


def test_money_csv_converters_nested(rc: RawConfig):
    # Dask CSV does not read objects yet, but nested money must not become float when it does
    context, manifest = prepare_manifest(
        rc,
        """
    d | r | b | m | property      | type     | ref  | source                | access
    example                       |          |      |                       |
      | res                       | dask/csv |      | memory://products.csv |
      |   |   | Product           |          | name |                       |
      |   |   |   | name          | string   |      | name                  | open
      |   |   |   | details       | object   |      |                       | open
      |   |   |   | details.price | money    | EUR  | price                 | open
    """,
        mode=Mode.external,
    )
    model = commands.get_model(context, manifest, "example/Product")
    assert _csv_converters(model) == {"price": _to_decimal}


@pytest.mark.manifests("internal_sql", "csv")
def test_money_postgresql_array_ne(
    manifest_type: str,
    tmp_path: Path,
    rc: RawConfig,
    postgresql: str,
    request: FixtureRequest,
):
    context = bootstrap_manifest(
        rc,
        MANIFEST_NESTED,
        backend=postgresql,
        tmp_path=tmp_path,
        manifest_type=manifest_type,
        request=request,
        full_load=True,
    )
    model = "backends/postgres/dtypes/money/NestedOrder"
    app = create_test_client(context)
    app.authmodel(model, ["insert", "getall", "search"])

    first = app.post(f"/{model}", json={"prices": ["1 EUR", "2 EUR"]}).json()["_id"]
    app.post(f"/{model}", json={"prices": ["3 EUR"]})

    for query in ["prices!=3", 'prices!="3 EUR"']:
        resp = app.get(f"/{model}?{query}")
        assert [row["_id"] for row in resp.json()["_data"]] == [first], query


def test_money_prepare_csv_precision(rc: RawConfig, fs: AbstractFileSystem):
    # A `number` amount column is still read exactly when it feeds `money()`
    fs.pipe("products.csv", b"name,amount,currency\nDuona,9007199254740993.01,EUR\nKava,1.99,USD")
    context, manifest = prepare_manifest(
        rc,
        """
    d | r | b | m | property | type     | ref  | source                | prepare                 | access
    example                  |          |      |                       |                         |
      | res                  | dask/csv |      | memory://products.csv |                         |
      |   |   | Product      |          | name |                       |                         |
      |   |   |   | name     | string   |      | name                  |                         | open
      |   |   |   | amount   | number   |      | amount                |                         | open
      |   |   |   | currency | string   |      | currency              |                         | open
      |   |   |   | price    | money    |      |                       | money(amount, currency) | open
    """,
        mode=Mode.external,
    )
    context.loaded = True
    app = create_test_client(context)
    app.authmodel("example/Product", ["getall", "search"])

    resp = app.get("/example/Product")
    assert listdata(resp, "name", "amount", "price", sort=False) == [
        ("Duona", 9007199254740993.01, "9007199254740993.01 EUR"),
        ("Kava", 1.99, "1.99 USD"),
    ]

    # `amount` is still a float `number` for filters
    resp = app.get("/example/Product?amount=1.99")
    assert listdata(resp, "name") == ["Kava"]


@pytest.mark.parametrize(
    "amount_type, amount_prepare, amount, expected",
    [
        ("integer", "", "5", 5),
        ("number", "cast()", "9007199254740993.01", 9007199254740993.01),
    ],
)
def test_money_prepare_csv_amount_types(
    rc: RawConfig,
    fs: AbstractFileSystem,
    amount_type: str,
    amount_prepare: str,
    amount: str,
    expected: object,
):
    fs.pipe("products.csv", f"name,amount,currency\nDuona,{amount},EUR".encode())
    context, manifest = prepare_manifest(
        rc,
        f"""
    d | r | b | m | property | type          | ref  | source                | prepare                 | access
    example                  |               |      |                       |                         |
      | res                  | dask/csv      |      | memory://products.csv |                         |
      |   |   | Product      |               | name |                       |                         |
      |   |   |   | name     | string        |      | name                  |                         | open
      |   |   |   | amount   | {amount_type} |      | amount                | {amount_prepare}        | open
      |   |   |   | currency | string        |      | currency              |                         | open
      |   |   |   | price    | money         |      |                       | money(amount, currency) | open
    """,
        mode=Mode.external,
    )
    context.loaded = True
    app = create_test_client(context)
    app.authmodel("example/Product", ["getall"])

    resp = app.get("/example/Product")
    assert resp.status_code == 200, resp.json()
    assert listdata(resp, "amount", "price") == [(expected, f"{amount} EUR")]


@pytest.mark.parametrize("fmt", ["html", "rdf"])
def test_money_html_rdf(tmp_path: Path, rc: RawConfig, postgresql: str, request: FixtureRequest, fmt: str):
    context = bootstrap_manifest(
        rc,
        """
    d | r | b | m | property | type  | ref | access
    backends/postgres/dtypes/money/format |  |     |
      |   |   | Product      |       |     |
      |   |   |   | price    | money | EUR | open
    """,
        backend=postgresql,
        tmp_path=tmp_path,
        request=request,
        full_load=True,
    )
    model = "backends/postgres/dtypes/money/format/Product"
    app = create_test_client(context)
    app.authmodel(model, ["insert", "getall"])
    resp = app.post(f"/{model}", json={"price": "1.99 EUR"})
    assert resp.status_code == 201, resp.json()

    resp = app.get(f"/{model}/:format/{fmt}")
    assert resp.status_code == 200
    assert "1.99 EUR" in resp.text
