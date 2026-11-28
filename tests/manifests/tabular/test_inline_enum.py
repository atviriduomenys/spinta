"""An inline enum opened by a bare `enum` row, and the rows that follow it (4.3).

A bare `enum` row is an error of its row (4.10), but the item rows below it are still items of that enum, not appends
of the property, so the output keeps them. A prepare that cannot take the source of an append, and an unknown access of
a comment, are handled errors of their rows.
"""

import csv
import io
from pathlib import Path

import pytest

from spinta.lib import Spinta
from spinta.manifests.simple.from_tabular import tabular_to_simple
from spinta.manifests.tabular.helpers import TabularManifestError, _read_tabular_manifest_rows

HEADER = [
    "dataset",
    "resource",
    "base",
    "model",
    "property",
    "type",
    "ref",
    "source",
    "prepare",
    "level",
    "access",
    "uri",
    "title",
    "description",
]

# A property with an inline enum: a bare `enum` row, then its items.
CITY = [
    {"dataset": "datasets/exp/enum"},
    {"model": "City"},
    {"property": "lytis", "type": "string", "level": "4", "access": "open", "title": "Lytis"},
]
ITEMS = [
    {"type": "enum"},
    {"source": "V", "prepare": '"Vyras"', "title": "Vyras"},
    {"source": "M", "prepare": '"Moteris"', "title": "Moteris"},
]


def _text(rows: list[dict[str, str]]) -> str:
    out = io.StringIO()
    writer = csv.writer(out)
    writer.writerow(HEADER)
    for row in rows:
        writer.writerow([row.get(column, "") for column in HEADER])
    return out.getvalue()


def _doc(spinta: Spinta, rows: list[dict[str, str]]) -> dict:
    lines = ((str(i), r) for i, r in enumerate(csv.reader(io.StringIO(_text(rows))), 1))
    return tabular_to_simple(lines, type="csv", version=spinta.version)


def _errors(spinta: Spinta, checked: dict) -> list[tuple[str, str, int]]:
    return [(e["code"], e["message"], e["index"]) for e in spinta.errors(checked)]


@pytest.fixture(scope="module")
def spinta():
    return Spinta()


def test_bare_enum_row_makes_the_items_below_it_enum_items(spinta):
    doc = _doc(spinta, CITY + ITEMS)

    assert not doc.get("append")
    assert set(doc["enum"]) == {
        "datasets/exp/enum/City/lytis/V",
        "datasets/exp/enum/City/lytis/M",
    }
    item = doc["enum"]["datasets/exp/enum/City/lytis/V"]
    assert item["parent"]["path"] == "datasets/exp/enum/City/lytis"
    assert item["given"] == {"source": "V", "prepare": '"Vyras"', "title": "Vyras"}
    assert item["index"] == 5


def test_bare_enum_row_is_an_error_of_its_row_and_its_items_are_kept(spinta):
    checked = spinta._check_document(_doc(spinta, CITY + ITEMS))

    assert _errors(spinta, checked) == [
        ("TabularManifestError", "At least source or prepare must be specified for an enum.", 4),
    ]
    assert set(checked["enum"]) == {
        "datasets/exp/enum/City/lytis/V",
        "datasets/exp/enum/City/lytis/M",
    }
    assert not [e for el in checked["enum"].values() for e in el["errors"]]


def test_bare_enum_row_with_a_name_names_its_items(spinta):
    rows = [
        {"dataset": "datasets/exp/enum"},
        {"type": "enum", "ref": "Lytis"},
        {"source": "V", "prepare": '"Vyras"', "title": "Vyras"},
    ]
    doc = _doc(spinta, rows)

    assert list(doc["enum"]) == ["datasets/exp/enum/Lytis/V"]
    assert doc["enum"]["datasets/exp/enum/Lytis/V"]["parent"]["path"] == "datasets/exp/enum"


def test_bare_enum_row_is_raised_at_its_row_when_there_is_no_log():
    lines = ((str(i), r) for i, r in enumerate(csv.reader(io.StringIO(_text(CITY + ITEMS))), 1))

    with pytest.raises(
        TabularManifestError, match=r"^line 5: At least source or prepare must be specified for an enum.$"
    ):
        list(_read_tabular_manifest_rows(None, lines))


def test_bare_enum_row_without_items_makes_no_element(spinta):
    checked = spinta._check_document(_doc(spinta, CITY + [{"type": "enum"}]))

    assert _errors(spinta, checked) == [
        ("TabularManifestError", "At least source or prepare must be specified for an enum.", 4),
    ]
    assert not checked.get("enum")
    assert not checked.get("append")


def test_item_without_source_or_prepare_is_an_error_of_its_row(spinta):
    rows = CITY + [{"type": "enum"}, {"source": "V", "prepare": '"Vyras"'}, {"title": "Moteris"}]
    checked = spinta._check_document(_doc(spinta, rows))

    assert _errors(spinta, checked) == [
        ("TabularManifestError", "At least source or prepare must be specified for an enum.", 4),
        ("TabularManifestError", "At least source or prepare must be specified for an enum.", 6),
    ]


def test_append_whose_prepare_is_not_a_call_is_an_error_of_its_row(spinta):
    # Without the bare `enum` row the item is an append of the property. Its prepare has no call to take the source.
    rows = CITY + [{"source": "V", "prepare": '"Vyras"', "title": "Vyras"}]
    doc = _doc(spinta, rows)

    checked = spinta._check_document(doc)
    assert _errors(spinta, checked) == [
        (
            "TabularManifestError",
            "line 5: Source 'V' cannot be combined with prepare '\"Vyras\"', which is not a function call.",
            4,
        ),
    ]


def test_append_with_a_prepare_that_is_a_call_is_combined(spinta):
    rows = CITY + [{"source": "V", "prepare": 'concat("a")', "title": "Vyras"}]
    checked = spinta._check_document(_doc(spinta, rows))

    assert _errors(spinta, checked) == []


def test_comment_with_unknown_access_is_an_error_of_its_row(spinta):
    rows = CITY + [{"type": "comment", "ref": "property", "access": "spinta:216", "prepare": 'update(property: "a")'}]
    checked = spinta._check_document(_doc(spinta, rows))

    assert _errors(spinta, checked) == [("TabularManifestError", "Unknown access 'spinta:216'.", 4)]
    comment = checked["comment"]["datasets/exp/enum/City/lytis/#1"]
    assert comment["given"]["access"] == "spinta:216"
    assert comment["implied"]["access"] is None


def test_copy_of_a_file_with_an_inline_enum_keeps_its_items(tmp_path: Path):
    path = tmp_path / "enum.csv"
    path.write_text(_text(CITY + ITEMS), encoding="utf-8")

    doc = Spinta().copy(str(path), None, on_error=None)

    assert set(doc["enum"]) == {
        "datasets/exp/enum/City/lytis/V",
        "datasets/exp/enum/City/lytis/M",
    }
    assert not doc.get("append")


def test_copy_of_a_file_with_an_unknown_comment_access_does_not_raise(tmp_path: Path):
    path = tmp_path / "comment.csv"
    rows = CITY + [{"type": "comment", "ref": "property", "access": "spinta:216", "prepare": 'update(property: "a")'}]
    path.write_text(_text(rows), encoding="utf-8")

    doc = Spinta().copy(str(path), None, on_error=None)

    # The comment is still an element, and its access is not used. The error is a problem of its row, so it does not
    # stop the output, and it is reported with the index of the row.
    comment = doc["comment"]["datasets/exp/enum/City/lytis/#1"]
    assert comment["errors"] == []
    (manifest,) = doc["manifest"].values()
    assert [(e["code"], e["message"], e["index"]) for e in manifest["errors"]] == [
        ("TabularManifestError", "Unknown access 'spinta:216'.", 4)
    ]
    assert Spinta().copy(str(path), "csv", on_error=None) is not None
