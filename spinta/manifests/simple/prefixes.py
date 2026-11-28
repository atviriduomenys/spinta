"""Prefixes are declared in a dataset (3.1, 4.3). A prefix at the manifest level is merged into the datasets.

A `prefix` element whose parent is the `manifest` is not in any dataset. Its manifest is one input, so the rule is
applied to each input document, before documents are merged (3.1):

- It is an error, `ManifestLevelPrefixError`. The error is collected and reported on the `manifest` element of the
  document, with the row of the prefix. It does not stop the output.
- The prefix is merged into each dataset of the same document: an element `{dataset}/{name}` with the given cells of
  the prefix, and no `index` (an implied element, 4.2). A dataset that declares a prefix of the same name keeps its own,
  which overrides the manifest's.
- The manifest-level element is removed. Two input files that declare the same name at the manifest level are then
  not a merge conflict (3.1): each one is merged into the datasets of its own file.

A document with no dataset has nothing to merge into, so its manifest-level prefixes are kept as they are, with the
error.
"""

from __future__ import annotations

import copy as _copy
from typing import Any

from spinta.manifests.simple.errors import read_error
from spinta.manifests.simple.types import MANIFEST_TYPE, SimpleManifest
from spinta.manifests.tabular.helpers import ManifestLevelPrefixError


def scope_manifest_prefixes(doc: SimpleManifest) -> SimpleManifest:
    """`doc` with its manifest-level prefixes merged into its datasets (see the module docstring).

    Returns `doc` itself when there is nothing to merge, and a changed copy otherwise, so the input is not changed.
    Applying it twice gives the same document: a merged prefix is not a manifest-level one any more.
    """
    prefixes = doc.get("prefix", {})
    names = [path for path, element in prefixes.items() if _is_manifest_level(element)]
    datasets = list(doc.get("dataset", {}))
    if not names or not datasets:
        return doc

    out = _copy.deepcopy(doc)
    manifest = next(iter(out[MANIFEST_TYPE].values()))
    for name in names:
        element = out["prefix"].pop(name)
        for dataset in datasets:
            key = f"{dataset}/{name}"
            # The dataset's own prefix of the same name overrides the manifest's.
            if key not in out["prefix"]:
                out["prefix"][key] = _merged(element, dataset)
        manifest["errors"].append(
            read_error(
                ManifestLevelPrefixError.__name__,
                f"Prefix {name!r} is declared at the manifest level. A prefix must be declared in a dataset. "
                "It is merged into each dataset of this manifest, and a dataset's own prefix of the same name "
                "overrides it.",
                element["index"],
            )
        )
    return out


def _is_manifest_level(element: dict[str, Any]) -> bool:
    return element["parent"] is not None and element["parent"]["type"] == MANIFEST_TYPE


def _merged(element: dict[str, Any], dataset: str) -> dict[str, Any]:
    """The implied prefix of `dataset`: the given cells of the manifest's prefix, without its `id` (4.2).

    The `id` names the row that the user wrote, so the merged copies have none.
    """
    given = {key: value for key, value in (element["given"] or {}).items() if key != "id"}
    return {
        "index": None,
        "parent": {"type": "dataset", "path": dataset},
        "given": given,
        "implied": None,
        "errors": [],
    }
