"""The CSV writer of `copy` (`datasets_to_tabular`): the `/` closers, and the `id` of a param.

A resource that has no models is written in the table. The reader keeps it open, so a model after it that is not
in it needs one `/` closer before it. One closer is written, not one per model. A param keeps the `id` it was read with.
"""

import csv
import io

import pytest

from spinta.lib import Spinta

DATASET = "datasets/gov/example/ds"
PARAM_ID = "577ab364-dd5a-47bf-bc85-4dc71f844594"


@pytest.fixture
def spinta():
    return Spinta()


def table(*rows: dict[str, str]) -> str:
    """A CSV manifest from rows given as dicts. The columns are the keys, in the order they first appear."""
    columns = list(dict.fromkeys(key for row in rows for key in row))
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=columns)
    writer.writeheader()
    writer.writerows(rows)
    return buffer.getvalue()


def _write(spinta, text: str) -> list[dict[str, str]]:
    """The rows that `copy` writes for a CSV manifest: it is read to `simple`, then written as CSV."""
    doc = spinta.copy(text.encode("utf-8"), "csv")
    return list(csv.DictReader(io.StringIO(spinta.copy(doc, "csv").decode("utf-8"))))


def test_resource_without_models_is_closed_once_before_the_models_outside_it(spinta):
    text = table(
        dict(dataset=DATASET),
        dict(resource="case_register", type="xml", source="https://example.com/case-register"),
        dict(type="param", ref="result", source="result", prepare="body()"),
        dict(resource="/"),
        dict(model="City", ref="id"),
        dict(property="id", type="integer"),
        dict(model="Hospital", ref="id"),
        dict(property="id", type="integer"),
    )

    rows = _write(spinta, text)

    # One `/` closes the resource the reader has open. The models after it need no closer of their own.
    closers = [i for i, row in enumerate(rows) if row["resource"] == "/"]
    [model] = [i for i, row in enumerate(rows) if row["model"] == "City"]
    assert len(closers) == 1
    assert closers[0] < model


def test_param_keeps_its_id(spinta):
    text = table(
        dict(dataset=DATASET),
        dict(resource="case_register", type="xml", source="https://example.com/case-register"),
        dict(id=PARAM_ID, type="param", ref="result", source="result", prepare="body()"),
    )

    [param] = [row for row in _write(spinta, text) if row["type"] == "param"]

    assert param["id"] == PARAM_ID
    assert param["ref"] == "result"
