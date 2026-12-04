"""The rows of a table output (`csv`, `xlsx`, `ascii`) written from a `simple` document (3.1, 4.8).

The rows are the `given` cells of the document, in input order (`row_order`), so a table has what the input has.
The values that Spinta derives (`implied`) are in a table only with `implied`, which fills the empty cells before
this module is called (`with_implied_cells`). The options are applied to the document here:

- `access`: an element whose effective access (its `implied` access) is below it is dropped with its children.
- `source`: `False` blanks the source cells of the models, properties, resources and enum items.
- `order_by`: `access` sorts the siblings of each type by access, as the node writer does.

A matched default base (3.1) is an element with no `index` and a `given`. It is not a row, but its model row
gets its `base` cell, so the table reads back with the same base.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from typing import Any

from spinta.core.enums import Access
from spinta.manifests.simple.helpers import row_order, simple_rows
from spinta.manifests.simple.schema import document_columns
from spinta.manifests.simple.types import MANIFEST_TYPE, SPINTA_KEY, SimpleManifest
from spinta.manifests.tabular.constants import DATASET
from spinta.spyna import unparse
from spinta.utils.enums import find_enum_by_name

Key = tuple[str, str]

# The element types that `access` filters. A dataset, a resource or a manifest element is never dropped.
_ACCESS_TYPES = frozenset({"model", "property", "enum"})

# The element types that `order_by` sorts, among their siblings.
_SORTED_TYPES = frozenset({"dataset", "model", "property", "enum"})

# The element types whose source cells `source=False` blanks, and the cells of each.
_SOURCE_CELLS = {
    "model": ("source", "source.type", "prepare"),
    "property": ("source", "source.type", "prepare"),
    "resource": ("source", "prepare", "ref"),
    "enum": ("source",),
}

ORDER_BY = ("access",)

# The element types that start a block of rows, after a blank row (4.8, step 4).
_SEPARATED_TYPES = frozenset({"dataset", "model"})

# The element types that `source=False` blanks, see `_SOURCE_CELLS`.
_SOURCE_TYPES = frozenset(_SOURCE_CELLS)


def table_rows(
    doc: SimpleManifest,
    *,
    access: Access = Access.private,
    source: bool = True,
    order_by: str | None = None,
    matched_models: Collection[Key] = (),
    after: Mapping[Key, list[dict[str, Any]]] | None = None,
    effective: Mapping[Key, Access] | None = None,
) -> list[dict[str, Any]]:
    """The rows of a table for `doc`, as dicts keyed by the `DATASET` columns (and the document columns).

    `matched_models` are the models whose default base was matched by this run (3.1). Their base is written as a
    row before the model. A base matched by an earlier run is not written again, as it is not a match of this one.
    `after` are rows to write after the row of an element: a downgrade comment of a reference or a base (3.4), or a
    prefix that inheritance adds to a dataset, with `implied` only. A `/` row that closes a scope is a row too. The
    header is not a row.
    """
    columns = document_columns(doc)
    effective = effective or {}
    hidden = _hidden_by_access(doc, access, effective)
    doc = _without(doc, hidden)
    if not source:
        doc = _without_sourced_resources(doc)
    matched = {model: base for model, base in _matched_bases(doc).items() if model in matched_models}
    order = _order(doc, order_by, matched, effective)
    base_rows = set(matched.values())
    after = after or {}

    rows: list[dict[str, Any]] = []
    previous: str | None = None  # the type of the element of the last row, `None` after a `/` row
    for key, line, cells in simple_rows(doc, order=order):
        if key is None and line == "1":
            continue  # the header
        if key is not None and line == "" and key[0] == "base" and key not in base_rows:
            # A base with no index is a default base, which is written only when this run matched it. Other
            # elements with no index are included elements (3.2), which are rows of the table.
            continue
        if key is not None and key[0] in _SEPARATED_TYPES and rows and any(rows[-1].values()):
            # A blank row before each dataset and model, after the `/` rows that close a scope (4.8, step 4). A
            # model that follows its base row is not separated from it.
            if not (key[0] == "model" and previous == "base"):
                rows.append(_row({}))
        values = dict(zip(columns, cells))
        if key is not None and key[0] in _SOURCE_TYPES and not source:
            if key[0] == "enum":
                _keep_enum_value(values)
            for cell in _SOURCE_CELLS[key[0]]:
                values[cell] = ""
        if key is not None and key[0] == "model" and _hides_a_key(key, values.get("ref"), hidden):
            # A model's key is written only when all its key properties are visible (4.8, `ref`).
            values["ref"] = ""
        rows.append(_row(values))
        for extra in after.get(key, []):
            rows.append(_row(extra))
        previous = key[0] if key is not None else None
    return rows


def _keep_enum_value(values: dict[str, Any]) -> None:
    """Move the value of an enum item to its `prepare`, before its `source` is blanked (`copy --no-source`).

    The source of an enum item is its value. An item that has only a source keeps its value as a string literal in
    `prepare`, so it is not lost. The reader keys an item without a source by its `prepare`, so the key stays too.
    """
    if values.get("source") and not values.get("prepare"):
        values["prepare"] = unparse(values["source"])


def _row(values: Mapping[str, Any]) -> dict[str, Any]:
    row: dict[str, Any] = {column: "" for column in DATASET}
    row.update(values)
    return row


def _elements(doc: SimpleManifest) -> dict[Key, dict[str, Any]]:
    return {
        (type_, path): elem for type_, elements in doc.items() if type_ != SPINTA_KEY for path, elem in elements.items()
    }


def _parent_key(elem: dict[str, Any]) -> Key | None:
    parent = elem["parent"]
    if parent is None or parent["type"] == MANIFEST_TYPE:
        return None
    return parent["type"], parent["path"]


def _access(key: Key, elem: dict[str, Any], effective: Mapping[Key, Access]) -> Access | None:
    """The effective access of an element, as its node gives it. Without a node: its `implied`, then its given access."""
    if key in effective:
        return effective[key]
    for values in (elem.get("implied"), elem.get("given")):
        # A given cell that names no access is not an access here: the reader reports it (4.10).
        member = find_enum_by_name(Access, values.get("access")) if values else None
        if member is not None:
            return member
    return None


def _without(doc: SimpleManifest, dropped: set[Key]) -> SimpleManifest:
    """`doc` without the `dropped` elements, and the elements under them (4.8)."""
    if not dropped:
        return doc
    elements = _elements(doc)

    def gone(key: Key) -> bool:
        current: Key | None = key
        while current is not None:
            if current in dropped:
                return True
            current = _parent_key(elements[current]) if current in elements else None
        return False

    out: SimpleManifest = {}
    for type_, values in doc.items():
        if type_ == SPINTA_KEY:
            out[type_] = values
            continue
        out[type_] = {path: elem for path, elem in values.items() if not gone((type_, path))}
    return out


def _hidden_by_access(doc: SimpleManifest, access: Access, effective: Mapping[Key, Access]) -> set[Key]:
    """The elements of `_ACCESS_TYPES` whose access is below `access` (4.8). Their children go with them."""
    hidden = set()
    for key, elem in _elements(doc).items():
        if key[0] in _ACCESS_TYPES:
            found = _access(key, elem, effective)
            if found is not None and found < access:
                hidden.add(key)
    return hidden


def _hides_a_key(model: Key, ref: str | None, hidden: set[Key]) -> bool:
    """Whether a model's `ref` (its key properties, by name) names a property that is hidden by access."""
    if not ref:
        return False
    return any(("property", f"{model[1]}/{name.strip()}") in hidden for name in ref.split(","))


def _without_sourced_resources(doc: SimpleManifest) -> SimpleManifest:
    """`doc` without the resources that a model reads from, with `copy --no-source` (3.1).

    The table writes the resource of a model only with its source, so a resource that a model uses is not written
    without it. A resource with no model is written.
    """
    used = {elem["resource"] for elem in doc.get("model", {}).values() if elem.get("resource")}
    return _without(doc, {("resource", path) for path in doc.get("resource", {}) if path in used})


def _order(
    doc: SimpleManifest,
    order_by: str | None,
    matched: Mapping[Key, Key],
    effective: Mapping[Key, Access],
) -> list[Key]:
    """The rows of `doc` in the order of the table: the input order, or the order of `order_by` (4.8).

    A matched default base row is placed before its model, as the model's `base` cell refers to it.
    """
    keys = row_order(doc) if order_by is None else _sorted(doc, order_by, effective)
    for model, base in matched.items():
        if base in keys and model in keys:
            keys.remove(base)
            keys.insert(keys.index(model), base)
    return keys


def _sorted(doc: SimpleManifest, order_by: str, effective: Mapping[Key, Access]) -> list[Key]:
    """The elements in the order of `order_by`, from the input order.

    `access` puts the siblings of each sorted type in order of access, highest first. The siblings of other
    types keep their places. An unknown `order_by` raises `ValueError`.
    """
    if order_by not in ORDER_BY:
        raise ValueError(f"Unknown order_by {order_by!r}, use one of: {', '.join(ORDER_BY)}.")

    elements = _elements(doc)
    keys = row_order(doc)
    rows = set(keys)

    def row_parent(key: Key) -> Key | None:
        current = _parent_key(elements[key])
        while current is not None and current not in rows:
            current = _parent_key(elements[current]) if current in elements else None
        return current

    children: dict[Key | None, list[Key]] = {}
    for key in keys:
        children.setdefault(row_parent(key), []).append(key)

    def sort_slots(group: list[Key]) -> list[Key]:
        slots = [i for i, key in enumerate(group) if key[0] in _SORTED_TYPES]
        ranked = sorted(
            (group[i] for i in slots),
            key=lambda key: _access(key, elements[key], effective) or Access.private,
            reverse=True,
        )
        out = list(group)
        for slot, key in zip(slots, ranked):
            out[slot] = key
        return out

    ordered: list[Key] = []

    def visit(key: Key) -> None:
        ordered.append(key)
        for child in sort_slots(children.get(key, [])):
            visit(child)

    for root in sort_slots(children.get(None, [])):
        visit(root)
    return ordered


def _matched_bases(doc: SimpleManifest) -> dict[Key, Key]:
    """The default base element of each model that has one (3.1), by the key of the model.

    A matched base has no `index` and a `given`. Its key is the base's key in the document, `#n` included (4.3).
    """
    bases = doc.get("base", {})
    found: dict[Key, Key] = {}
    for path, elem in doc.get("model", {}).items():
        base = elem.get("base")
        if base and base in bases and bases[base].get("index") is None and bases[base].get("given") is not None:
            found[("model", path)] = ("base", base)
    return found
