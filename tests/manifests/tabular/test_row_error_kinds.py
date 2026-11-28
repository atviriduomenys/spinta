"""Each kind of row error has its own code, and it is the code the document stores (task 0001).

A table is read with `tabular_to_simple`, the way `copy` reads it. The codes are read from the stored errors of the
document: the errors of its elements, and the errors of its manifest, where a row without an element is reported.
"""

import io

import pytest

from spinta.manifests.simple.from_tabular import tabular_to_simple
from spinta.manifests.simple.schema import validate_document
from spinta.manifests.simple.types import SPINTA_KEY
from spinta.manifests.tabular.helpers import (
    READ_ERROR_KINDS,
    CellCountMismatchError,
    ConflictingDimensionError,
    DuplicateDefinitionError,
    FormulaSyntaxError,
    InvalidDtypeError,
    ManifestLevelPrefixError,
    MissingValueError,
    NoElementError,
    SourcePrepareConflictError,
    TabularReadError,
    UnknownAccessError,
    UnknownColumnError,
    UnknownDatasetTypeError,
    UnknownDimensionError,
    UnsupportedInContextError,
    WrongContextError,
    _read_csv_manifest,
    _resolve_dtype,
)

# The kinds of row error, and a table that makes each of them.
CASES = [
    (UnknownColumnError, "dataset,typo\nexample,\n"),
    (CellCountMismatchError, "dataset,resource\nexample,\n,x,y\n"),
    (ConflictingDimensionError, "dataset,resource\nexample,res\n"),
    (UnknownDimensionError, "dataset,type\n,foo\n"),
    (UnknownDatasetTypeError, "dataset,type\nexample,catalog\n"),
    (
        UnknownAccessError,
        "dataset,model,property,type,ref,access\nexample,,,,,\n,City,,,,\n,,lytis,string,,\n,,,comment,property,spinta:216\n",
    ),
    (DuplicateDefinitionError, "dataset\nexample\nexample\n"),
    (UnsupportedInContextError, "dataset,title\nexample,A\n,B\n"),
    (WrongContextError, "dataset,model,property,type\nexample,,,\n,,name,string\n"),
    (
        MissingValueError,
        "dataset,model,property,type,ref,source,prepare\nexample,,,,,,\n,City,,,,,\n,,,enum,,,\n",
    ),
    (
        FormulaSyntaxError,
        "dataset,model,property,type,prepare\nexample,,,,\n,City,,,\n,,name,string,'''x'''\n",
    ),
    (InvalidDtypeError, "dataset,model,property,type\nexample,,,\n,City,,\n,,name,string unikue\n"),
    (
        SourcePrepareConflictError,
        'dataset,model,property,type,source,prepare\nexample,,,,,\n,City,,,,\n,,name,string,,\n,,,,V,"Vyras"\n',
    ),
]


def _codes(text: str) -> list[str]:
    rows = _read_csv_manifest(None, io.StringIO(text))
    doc = tabular_to_simple(rows, type="csv", version="2.2.0")
    validate_document(doc)
    codes = [e["code"] for e in doc["manifest"][next(iter(doc["manifest"]))]["errors"]]
    for type_, elements in doc.items():
        if type_ in (SPINTA_KEY, "manifest"):
            continue
        for element in elements.values():
            codes += [e["code"] for e in element["errors"]]
    return codes


@pytest.mark.parametrize("kind, text", CASES, ids=[kind.__name__ for kind, _ in CASES])
def test_row_error_is_stored_with_the_code_of_its_kind(kind, text):
    assert kind.__name__ in _codes(text)


def test_every_kind_is_a_row_error_with_its_own_code():
    # The kinds are the subclasses of `TabularReadError`, and each is listed under its own name, which is its code.
    # `ManifestLevelPrefixError` is not a row error of the reader: the merge of a manifest-level prefix into its
    # datasets stores it (see `test_uri_prefix_check.py`).
    kinds = {kind.__name__ for kind, _ in CASES} | {NoElementError.__name__, ManifestLevelPrefixError.__name__}
    assert set(READ_ERROR_KINDS) == kinds
    assert all(issubclass(kind, TabularReadError) for kind in READ_ERROR_KINDS.values())
    assert len(kinds) == 15


def test_the_legacy_code_is_still_read_as_a_row_error():
    from spinta.manifests.simple.errors import READ_ERROR_CODES

    assert "TabularManifestError" in READ_ERROR_CODES
    assert set(READ_ERROR_KINDS) <= READ_ERROR_CODES


def test_bare_dtype_argument_error_names_the_argument():
    # `_get_type_repr` raised without a message before. Its message names the unknown argument now.
    with pytest.raises(InvalidDtypeError) as e:
        _resolve_dtype(None, {"type": "string required foo"})
    assert e.value.message == "Invalid type arguments: foo."
    assert e.value.line is None


def test_bare_dtype_argument_error_in_a_row_has_the_line_and_the_argument():
    text = "dataset,model,property,type\nexample,,,\n,City,,\n,,name,string foo\n"
    rows = _read_csv_manifest(None, io.StringIO(text))
    doc = tabular_to_simple(rows, type="csv", version="2.2.0")
    messages = [e["message"] for element in doc["property"].values() for e in element["errors"]]
    assert messages == ["line 4: Invalid type arguments: foo."]
