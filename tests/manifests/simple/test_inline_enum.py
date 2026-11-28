"""The `simple` document of an inline enum reads back to the same elements (4.8)."""

import csv
import io

import pytest

from spinta.lib import Spinta
from spinta.manifests.simple.from_tabular import tabular_to_simple
from spinta.manifests.simple.helpers import read_simple_rows
from spinta.manifests.simple.schema import document_columns
from tests.manifests.tabular.test_inline_enum import CITY, ITEMS, _text


@pytest.fixture(scope="module")
def spinta():
    return Spinta()


def _doc(spinta: Spinta, text: str) -> dict:
    rows = ((str(i), r) for i, r in enumerate(csv.reader(io.StringIO(text)), 1))
    return tabular_to_simple(rows, type="csv", version=spinta.version)


def _elements(doc: dict) -> dict:
    """Each element by type and path, with its parent and its given cells."""
    return {
        (type_, path): ((element["parent"] or {}).get("path"), element["given"])
        for type_, elements in doc.items()
        if type_ not in ("spinta", "manifest")
        for path, element in elements.items()
    }


def test_inline_enum_round_trips_through_simple(spinta):
    doc = _doc(spinta, _text(CITY + ITEMS))
    # The bare `enum` row is the only error, and it is on the manifest, not on an element that is kept.
    assert [m for m, _ in doc["manifest"].items()] == ["<memory>"]
    assert [e["message"] for e in doc["manifest"]["<memory>"]["errors"]] == [
        "At least source or prepare must be specified for an enum.",
    ]
    assert not any(
        element["errors"]
        for type_, els in doc.items()
        if type_ not in ("spinta", "manifest")
        for element in els.values()
    )

    header = document_columns(doc)
    body = [cells for _line, cells in read_simple_rows(doc)][1:]
    again = tabular_to_simple(
        iter([("1", header)] + [(str(i + 2), cells) for i, cells in enumerate(body)]),
        type="csv",
        version=spinta.version,
    )

    assert _elements(again) == _elements(doc)
    assert set(again["enum"]) == {"datasets/exp/enum/City/lytis/V", "datasets/exp/enum/City/lytis/M"}
