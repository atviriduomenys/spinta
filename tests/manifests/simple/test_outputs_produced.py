"""An error of an element does not stop the outputs of its manifest (manifest check: outputs not produced).

Each test copies a small table to an output, and checks that the output is produced, and that the error is reported
with its code. The decision for each error is in `.my/tasks/manifest-check-outputs-not-produced.md`.
"""

import pytest

from spinta.lib import Spinta

HEADER = "dataset,resource,base,model,property,type,ref,source,prepare,level,access,uri\n"


@pytest.fixture(scope="module")
def spinta():
    return Spinta()


def _copy(spinta: Spinta, text: str) -> tuple[object, list[tuple[str, bool]]]:
    """Read the CSV `text` to `simple`, and return the document and the errors as `(code, raised)`."""
    errors: list[tuple[str, bool]] = []
    output = spinta.copy(
        (HEADER + text).encode("utf-8"),
        "csv",
        on_error=lambda error, raised: errors.append((error["code"], raised)),
    )
    return output, errors


def _outputs(spinta: Spinta, text: str) -> dict[str, tuple[bool, list[str]]]:
    """Each output format of `text`: whether it is produced, and the codes of the errors it stopped on."""
    simple, _ = _copy(spinta, text)
    assert simple is not None
    result = {}
    for fmt in ("csv", "rdf"):
        errors: list[tuple[str, bool]] = []
        output = spinta.copy(
            simple,
            fmt,
            on_error=lambda error, raised: errors.append((error["code"], raised)),
        )
        result[fmt] = (output is not None, [code for code, raised in errors if raised])
    return result


# Section 1: a reference to a model that is not in the manifest is `ModelNotFound`, which is reported, and the
# reference is downgraded to object. The partial `country.code` is read through it, while the other model is linked.
MODEL_NOT_FOUND = (
    "datasets/gov/ex,,,,,,,,,,,\n"
    ",,,Doc,,,id,,,,open,\n"
    ",,,,id,integer,,,,,open,\n"
    ",,,,persons,ref,Persons,,,,open,\n"
    ",,,,persons.person1[],backref,Person2,,,,open,\n"
    ",,,,persons.person1[].country.code,string,,,,,open,\n"
    ",,,Persons,,,id,,,,open,\n"
    ",,,,id,integer,,,,,open,\n"
    ",,,Person2,,,id,,,,open,\n"
    ",,,,id,integer,,,,,open,\n"
    ",,,,persons,ref,Persons,,,,open,\n"
    ",,,,country,ref,/datasets/gov/other/Country[code],,,,open,\n"
    ",,,,country.code,string,,,,,open,\n"
)


def test_reference_to_a_missing_model_does_not_stop_the_outputs(spinta):
    simple, _ = _copy(spinta, MODEL_NOT_FOUND)

    errors = spinta.check(simple)
    assert [e["code"] for e in errors] == ["ModelNotFound"]
    assert _outputs(spinta, MODEL_NOT_FOUND) == {
        "csv": (True, []),
        "rdf": (True, []),
    }


# Section 4.1: a composite property that the referenced model does not declare is an implied object, without an error.
# Here `fakto_potipis` refers to a model that is not in the manifest, so its composite part `fakto_tipas` is implied.
COMPOSITE_UNDER_MISSING_MODEL = (
    "datasets/gov/ex,,,,,,,,,,,\n"
    ",,,Faktas,,,id,,,,open,\n"
    ",,,,id,integer,,,,,open,\n"
    ",,,,fakto_potipis,ref,/datasets/gov/other/FactSubtype[code],,,,open,\n"
    ",,,,fakto_potipis.id,integer,,,,,open,\n"
    ",,,,fakto_potipis.fakto_tipas,ref,/datasets/gov/other/FactSubtype[fact_type],,,,open,\n"
    ",,,,fakto_potipis.fakto_tipas.id,integer required,,,,,open,\n"
    ",,,JuridinisAsmuo,,,id,,,,open,\n"
    ",,,,id,integer,,,,,open,\n"
    ",,,,faktai[],backref,Faktas,,,,open,\n"
    ",,,,faktai[].fakto_potipis.fakto_tipas.id,integer required,,,,,open,\n"
)


def test_composite_of_a_missing_model_is_implied_without_error(spinta):
    simple, _ = _copy(spinta, COMPOSITE_UNDER_MISSING_MODEL)

    codes = [e["code"] for e in spinta.check(simple)]

    assert "PartialIncorrectProperty" not in codes
    assert set(codes) <= {"UnresolvedReference", "ModelNotFound"}
    assert _outputs(spinta, COMPOSITE_UNDER_MISSING_MODEL) == {
        "csv": (True, []),
        "rdf": (True, []),
    }


# Section 4.2: a composite property with the `[]` mark that is not declared is reported, and it is implied to be an
# array, so the output goes on and keeps the property.
UNDECLARED_ARRAY = (
    "datasets/gov/ex,,,,,,,,,,,\n"
    ",,,Doc,,,id,,,,open,\n"
    ",,,,id,integer,,,,,open,\n"
    ",,,,langs[][].dialect,string,,,,,open,\n"
)


def test_undeclared_composite_array_is_reported_and_the_outputs_go_on(spinta):
    output, errors = _copy(spinta, UNDECLARED_ARRAY)

    assert errors == [("PartialTypeNotFound", False)]
    assert output is not None
    assert _outputs(spinta, UNDECLARED_ARRAY) == {
        "csv": (True, []),
        "rdf": (True, []),
    }
    rdf = spinta.copy(output, "rdf", on_error=None)
    assert "<https://example.com/id/datasets/gov/ex/Doc/langs>" in rdf


# Section 4.3: a property without a type, whose base does not declare it, is reported, and its type is implied empty.
UNDEFINED_TYPE = (
    "datasets/gov/ex,,,,,,,,,,,\n"
    ",,,Area,,,id,,,,open,\n"
    ",,,,id,integer,,,,,open,\n"
    ",,,,name,string,,,,,open,\n"
    ",,/datasets/gov/ex/Area,,,,id,,,,,\n"
    ",,,Country,,,,,,,open,\n"
    ",,,,code,,,,,,open,\n"
)


def test_undefined_property_type_does_not_stop_the_outputs(spinta):
    simple, _ = _copy(spinta, UNDEFINED_TYPE)

    assert [e["code"] for e in spinta.check(simple)] == ["UndefinedPropertyType"]
    assert _outputs(spinta, UNDEFINED_TYPE) == {
        "csv": (True, []),
        "rdf": (True, []),
    }


# Section 4.4: a `ref` as the primary key is not implemented. The error is reported, and the model has no primary key.
REF_PRIMARY_KEY = (
    "datasets/gov/ex,,,,,,,,,,,\n"
    ",,,City,,,country,,,,open,\n"
    ",,,,id,integer,,,,,open,\n"
    ",,,,country,ref,Country,,,,open,\n"
    ",,,,country.id,,,,,,open,\n"
    ",,,Country,,,id,,,,open,\n"
    ",,,,id,integer,,,,,open,\n"
)


def test_ref_primary_key_with_set_properties_does_not_stop_the_outputs(spinta):
    simple, _ = _copy(spinta, REF_PRIMARY_KEY)

    assert [e["code"] for e in spinta.check(simple)] == ["NotImplementedFeature"]
    assert _outputs(spinta, REF_PRIMARY_KEY) == {
        "csv": (True, []),
        "rdf": (True, []),
    }


# Section 4.5: a model that two references point to, by two of its properties, has an ambiguous backref. The backref
# is downgraded to object, and the output goes on.
AMBIGUOUS_BACKREF = (
    "datasets/gov/ex,,,,,,,,,,,\n"
    ",,,Holder,,,id,,,,open,\n"
    ",,,,id,integer,,,,,open,\n"
    ",,,,targets[],backref,Target,,,,open,\n"
    ",,,Target,,,id,,,,open,\n"
    ",,,,id,integer,,,,,open,\n"
    ",,,,a,ref,Holder,,,,open,\n"
    ",,,,b,ref,Holder,,,,open,\n"
)


def test_ambiguous_backref_is_downgraded_and_the_outputs_go_on(spinta):
    simple, _ = _copy(spinta, AMBIGUOUS_BACKREF)

    assert [e["code"] for e in spinta.check(simple)] == ["MultipleBackRefReferencesFound"]
    assert _outputs(spinta, AMBIGUOUS_BACKREF) == {
        "csv": (True, []),
        "rdf": (True, []),
    }
