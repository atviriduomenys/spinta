from __future__ import annotations

import csv
import logging
import pathlib
import textwrap
import types
from collections.abc import Callable, Iterable, Iterator
from itertools import zip_longest
from operator import itemgetter
from typing import (
    IO,
    Any,
    NamedTuple,
    TypeVar,
    cast,
)

import openpyxl
import xlsxwriter
from lark import LarkError
from tabulate import tabulate

from spinta import commands, spyna
from spinta.backends import Backend
from spinta.backends.constants import BackendOrigin
from spinta.components import Base, Context, Model, Namespace, PrepareGiven, Property
from spinta.core.enums import Access
from spinta.core.ufuncs import unparse
from spinta.datasets.components import Dataset, Param, Resource
from spinta.dimensions.comments.components import Comment
from spinta.dimensions.enum.components import EnumItem, Enums
from spinta.dimensions.lang.components import LangData
from spinta.dimensions.prefix.components import UriPrefix
from spinta.dimensions.scope.components import Scope
from spinta.exceptions import (
    BaseError,
    DataTypeCannotBeUsedForNesting,
    InvalidBackRefReferenceAmount,
    MultipleErrors,
    NestedDataTypeMismatch,
    NoModelDefined,
    PropertyNotFound,
    SourceOrPrepareNotAllowed,
    UserError,
)
from spinta.manifests.components import Manifest
from spinta.manifests.helpers import load_manifest_nodes
from spinta.manifests.tabular.ascii_table import (
    ASCII_TABLE_WIDTH,
    WRAP_MIN_WIDTH,
    escape,
    split_cells,
    split_continuation,
    strip_wrap_marker,
    unescape,
    wrap,
)
from spinta.manifests.tabular.components import (
    ACCESS,
    COUNT,
    DESCRIPTION,
    ELI,
    ID,
    LEVEL,
    MANIFEST_COLUMNS,
    ORIGIN,
    PREPARE,
    PROPERTY,
    REF,
    SOURCE,
    STATUS,
    TITLE,
    TYPE,
    URI,
    VISIBILITY,
    BackendRow,
    BaseRow,
    CommentData,
    DatasetRow,
    EnumRow,
    ManifestColumn,
    ManifestRow,
    ManifestTableRow,
    ModelRow,
    ParamRow,
    PrefixRow,
    PropertyRow,
    ResourceRow,
    ScopeRow,
    TabularFormat,
)
from spinta.manifests.tabular.constants import DATASET, DataTypeEnum
from spinta.manifests.tabular.elements import ElementTable, describe_row, is_skipped_row
from spinta.manifests.tabular.formats.gsheets import read_gsheets_manifest
from spinta.spyna import SpynaAST
from spinta.types.datatype import Array, ArrayBackRef, BackRef, DataType, Denorm, ExternalRef, Inherit, Object, Ref
from spinta.types.text.components import Text
from spinta.utils.data import take
from spinta.utils.enums import find_enum_by_name
from spinta.utils.schema import NA, NotAvailable

log = logging.getLogger(__name__)

ParsedRow = tuple[int, dict[str, Any]]

MAIN_DIMENSIONS = [
    "dataset",
    "resource",
    "base",
    "model",
    "property",
]

EXTRA_DIMENSIONS = [
    "",
    "prefix",
    "enum",
    "param",
    "comment",
    "ns",
    "lang",
    "unique",
    "scope",
]

ALLOWED_PARTIAL_TYPES = [
    DataTypeEnum._OBJECT.value,
    DataTypeEnum._PARTIAL.value,
    DataTypeEnum.REF.value,
    DataTypeEnum.BACKREF.value,
]

ALLOWED_ARRAY_TYPES = [
    DataTypeEnum.ARRAY.value,
    DataTypeEnum._PARTIAL_ARRAY.value,
    DataTypeEnum._ARRAY_BACKREF.value,
]

ALLOWED_NESTING_TYPES = ALLOWED_PARTIAL_TYPES + ALLOWED_ARRAY_TYPES + [DataTypeEnum.TEXT.value]


def _record_error(log: TabularReadLog, line: str, element: Any, e: BaseError) -> None:
    """Keep a read error with its row (4.10): on the element, or as a problem if there is none."""
    log.errors.append((line, e))
    code, message, context = _error_pair(e)
    if element is not None:
        element.errors.append((code, message, context))
    elif line not in log.table.failed_lines:
        log.table.problem(line, message, code)


def _error_pair(e: BaseError) -> tuple[str, str, dict[str, str]]:
    """The code, the message and the context of a read error, as stored on an element (4.10).

    The code is the class name of the error, so each kind of row error has its own code.
    """
    if isinstance(e, TabularReadError):
        # Its context names the row's place (for example the dataset), so it is kept.
        return type(e).__name__, e.message, dict(e.context)
    return type(e).__name__, e.message, {}


class TabularReadLog:
    """Filled by the tabular reader when a caller asks for it.

    `rows` maps each row label (`line`) to the cells of that row, as the user
    wrote them, with every column of the header. `errors` lists `(line, error)`
    for each row that could not be read. With a log the reader does not stop at
    a bad row, it records the error and reads the next row.
    """

    def __init__(self) -> None:
        self.rows: dict[str, dict[str, str]] = {}
        self.errors: list[tuple[str, BaseError]] = []
        # The element of each row, and the problems of rows that make none (section 7, change 2).
        self.table = ElementTable()


class TabularReadError(UserError):
    """A manifest row or header cannot be read. The base of every kind of row error.

    It is never raised itself. Each kind is a subclass, and its class name is its code (`BaseError`), so code that
    handles any row error catches this class. A row error is reported as a handled error.

    The message is already rendered, with the location of the row, so `template` is the message too, and `message`
    returns it as it is.

    `line` is the row label as the reader numbers it (the record number for CSV, `{sheet}:{row}` for XLSX), `column`
    the column name, if known. `context` is the place the error is about, as `context` of a stored error (3.3), e.g.
    `{"dataset": "locn"}`.
    """

    def __init__(
        self,
        message: str = "",
        *,
        line: str | None = None,
        column: str | None = None,
        context: dict[str, str] | None = None,
    ):
        super().__init__()
        self.text = message
        self.template = message
        self.line = line
        self.column = column
        self.context = dict(context or {})

    @property
    def message(self) -> str:
        return self.text

    def __str__(self) -> str:
        return self.text


class UnknownColumnError(TabularReadError):
    """A header has a column that the table does not have. The rows of the table cannot be read without it."""


class CellCountMismatchError(TabularReadError):
    """A row has a different number of cells than the header."""


class ConflictingDimensionError(TabularReadError):
    """A row names more than one main dimension (`dataset`, `resource`, `base`, `model` or `property`)."""


class UnknownDimensionError(TabularReadError):
    """A row names no main dimension, and its `type` is not an additional dimension (`prefix`, `enum`, ...)."""


class UnknownDatasetTypeError(TabularReadError):
    """`dataset.type` is not a known type of dataset."""


class UnknownAccessError(TabularReadError):
    """The `access` cell is not a known access (4.5)."""


class DuplicateDefinitionError(TabularReadError):
    """A name, an id or a value is already defined in its scope, so this row defines it a second time."""


class ManifestLevelPrefixError(TabularReadError):
    """A prefix is declared at the manifest level, not in a dataset (3.1).

    It is collected and reported, not raised. The prefix is merged into each dataset of its manifest, where the
    dataset's own prefix of the same name overrides it. The table is written.
    """


class UnsupportedInContextError(TabularReadError):
    """A kind of row is not supported in the context it is in, for example updates in a table that has none."""


class WrongContextError(TabularReadError):
    """A row is in a context that it must not be in, for example a property outside a model."""


class MissingValueError(TabularReadError):
    """A value that the row must have is missing, for example the name of a parameter."""


class FormulaSyntaxError(TabularReadError):
    """A formula, for example in `prepare`, does not parse."""


class InvalidDtypeError(TabularReadError):
    """A `type` cell does not parse, or has arguments that are not known."""


class NoElementError(TabularReadError):
    """A row is read without an error, and it makes no element.

    Not expected: a row that is not blank makes an element or a problem (4.3). The reader reports such a row with this kind.
    """


class SourcePrepareConflictError(TabularReadError):
    """The `source` and the `prepare` of an append row cannot be combined (4.6)."""


# The kind of a row error, by its code (the class name). A stored read error is turned back into its kind by this.
READ_ERROR_KINDS: dict[str, type[TabularReadError]] = {
    kind.__name__: kind for kind in TabularReadError.__subclasses__()
}


def _location(path: str | None, line: str | int) -> str:
    """A message prefix for a row: `path:line`, or only the line when the rows have no path.

    A `simple` document is read from memory, so it has no path (`None:4:` would
    name nothing).
    """
    return f"{path}:{line}" if path else f"line {line}"


def _detect_header(
    path: str | None,
    line: int,  # Line number
    row: Iterable[str],
) -> list[str]:
    header = [h.strip().lower() for h in row]
    unknown_columns = set(header[: len(DATASET)]) - set(DATASET)
    if unknown_columns:
        unknown_columns = ", ".join(sorted(unknown_columns, key=header.index))
        raise UnknownColumnError(f"{_location(path, line)}: Unknown columns: {unknown_columns}.")
    return header


def _detect_dimension(
    path: pathlib.Path | None,
    line: str,  # Line number with a prefix (depends on manifest format)
    row: dict[str, str],
) -> str | None:
    dimensions = [k for k in MAIN_DIMENSIONS if row[k]]

    if len(dimensions) == 1:
        return dimensions[0]

    if len(dimensions) > 1:
        dimensions = ", ".join([f"{k}: {row[k]}" for k in dimensions])
        raise ConflictingDimensionError(
            f"{_location(path, line)}: In one row only single dimension can be used, but found more than one: {dimensions}"
        )

    if row["type"]:
        if row["type"] not in EXTRA_DIMENSIONS:
            raise UnknownDimensionError(
                f"{_location(path, line)}:type: Unknown additional dimension name {row['type']}."
            )
        return row["type"]

    return ""


def _parse_spyna(
    reader: TabularReader,
    formula: str,
) -> SpynaAST | NotAvailable | None:
    if formula:
        try:
            return spyna.parse(formula)
        except LarkError as e:
            # Every lark error is a bad formula: a lexer error (`'''`) as well as a parse error.
            reader.error(f"Error while parsing formula {formula!r}:\n{e}", FormulaSyntaxError)
    return NA


class TabularReader:
    state: State
    path: str
    line: str
    type: str
    name: str
    # The element of the row, set only when the read keeps a log (see `_read_tabular_manifest_rows`).
    element: Any = None
    data: ManifestRow  # Used when `appendable` is False
    rows: list[dict[str, Any]]  # Used when `appendable` is True
    appendable: bool = False  # Tells if reader is appendable.
    allow_updates: bool = False  # Tells if manifest supports structure updates

    def __init__(self, state: State, path: str, line: str, allow_updates: bool = False):
        self.state = state
        self.path = path
        self.line = line
        self.data = {}
        self.rows = []
        self.allow_updates = allow_updates

    def __str__(self):
        return f"<{type(self).__name__} name={self.name!r}>"

    def read(self, row: dict[str, str]) -> None:
        raise NotImplementedError

    def append(self, row: dict[str, str]) -> None:
        if not self.allow_updates:
            if any(row.values()):
                self.error(f"Updates are not supported in context of {self.type!r}.", UnsupportedInContextError)

    def release(self, reader: TabularReader = None) -> bool:
        raise NotImplementedError

    def items(self) -> Iterator[ParsedRow]:
        if self.appendable:
            for data in self.rows:
                yield self.line, data
        else:
            yield self.line, self.data

    def enter(self) -> None:
        raise NotImplementedError

    def leave(self) -> None:
        raise NotImplementedError

    def error(self, message: str, kind: type[TabularReadError]) -> None:
        """Raise a row error of `kind`, with the location of this row."""
        raise kind(f"{_location(self.path, self.line)}: {message}", line=self.line)


class ManifestReader(TabularReader):
    type: str = "manifest"
    datasets: set[str]
    namespaces: set[str]
    data: ManifestTableRow

    def read(self, row: ManifestRow) -> None:
        self.name = str(self.path)
        self.data = {
            "type": "manifest",
        }

    def release(self, reader: TabularReader = None) -> bool:
        return reader is None

    def enter(self) -> None:
        self.datasets = set()
        self.namespaces = set()
        self.state.manifest = self

    def leave(self) -> None:
        self.state.manifest = None


class DatasetReader(TabularReader):
    type: str = "dataset"
    data: DatasetRow

    def read(self, row: dict[str, str]) -> None:
        self.name = row["dataset"]
        dataset_type = row["type"]

        if self.name == "/":
            self.data = {}
        else:
            if dataset_type not in {None, "", "dataset", "ns", "vocabulary", "registry"}:
                dataset_type = self._unknown_type(dataset_type)

            if row["dataset"] in self.state.manifest.datasets:
                self.error("Dataset already defined.", DuplicateDefinitionError)

            if dataset_type == "ns":
                self.data = get_namespace_data(row, dataset_type, self.name)
            else:
                # `vocabulary` and `registry` are kinds of a dataset, not components, so the component
                # type stays `dataset` and the kind goes to `dataset_type`.
                kind = dataset_type if dataset_type in {"vocabulary", "registry"} else "dataset"
                self.data = {
                    "type": "dataset",
                    "dataset_type": kind,
                    "id": row["id"],
                    "name": row["dataset"],
                    "source": row["source"],
                    "level": row["level"],
                    "access": row["access"],
                    "title": row["title"],
                    "description": row["description"],
                    "given_name": row["dataset"],
                    "resources": {},
                    "count": row["count"],
                }

    def _unknown_type(self, dataset_type: str) -> str:
        """Report an unknown `dataset.type` and return the default type, `dataset`, to read the dataset with.

        With a log the error is kept on the dataset's element and the reader goes on, so the rows of the
        dataset are read too. Without a log the error is raised.
        """
        error = UnknownDatasetTypeError(
            f"{_location(self.path, self.line)}: Unknown dataset.type `{dataset_type}`.",
            line=self.line,
            context={"dataset": self.name},
        )
        if self.element is None:
            raise error
        self.element.errors.append(_error_pair(error))
        return ""

    def release(self, reader: TabularReader = None) -> bool:
        return (
            reader is None
            or isinstance(
                reader,
                ManifestReader | DatasetReader,
            )
            or (isinstance(reader, ResourceReader | ModelReader) and self.name == "/")
        )

    def enter(self) -> None:
        self.state.dataset = self

    def leave(self) -> None:
        self.state.dataset = None


class ResourceReader(TabularReader):
    type: str = "resource"
    data: BackendRow | ResourceRow

    def read(self, row: dict[str, str]) -> None:
        self.name = row["resource"]

        if self.name == "/":
            self.data = {}
        else:
            if self.state.dataset is None:
                self.read_backend(row)
            else:
                self.read_resource(row)

    def read_backend(self, row: dict[str, str]) -> None:
        # Backends will be loaded using
        # `spinta.manifests.helpers._load_manifest_backends`.

        if "backends" not in self.state.manifest.data:
            self.state.manifest.data["backends"] = {}
        backends = self.state.manifest.data["backends"]

        if self.name in backends:
            self.error(f"Backend {self.name!r} with the same name already defined.", DuplicateDefinitionError)

        self.data = {
            "id": row["id"],
            "type": row["type"],
            "name": self.name,
            "dsn": row["source"],
            "title": row["title"],
            "description": row["description"],
        }

        backends[self.name] = self.data

    def read_resource(self, row: dict[str, str]) -> None:
        dataset = _get_state_obj(self.state.dataset)
        dataset = dataset.data if dataset else None

        if self.name in dataset["resources"]:
            self.error("Resource with the same name already defined in ", DuplicateDefinitionError)

        self.data = {
            "id": row["id"],
            "type": row["type"],
            "backend": row["ref"],
            "external": row["source"],
            "prepare": _parse_spyna(self, row[PREPARE]),
            "level": row["level"],
            "access": row["access"],
            "title": row["title"],
            "description": row["description"],
            "given_name": self.name,
            "source_type": row["source.type"],
        }

        dataset["resources"][self.name] = self.data

    def release(self, reader: TabularReader = None) -> bool:
        if self.state.dataset is None:
            return True
        return (
            reader is None
            or isinstance(reader, ManifestReader | DatasetReader | ResourceReader | EnumReader | PrefixReader)
            or (isinstance(reader, ModelReader) and self.name == "/")
        )

    def enter(self) -> None:
        self.state.resource = self

    def leave(self) -> None:
        self.state.resource = None


class BaseReader(TabularReader):
    type: str = "base"
    data: BaseRow

    def read(self, row: dict[str, str]) -> None:
        self.name = row["base"]

        if self.name == "/":
            self.data = {}
        else:
            dataset = _get_state_obj(self.state.dataset)
            dataset = dataset.data if dataset else None

            self.data = {
                "id": row["id"],
                "name": self.name,
                "model": get_relative_model_name(dataset, row["base"]),
                "pk": ([x.strip() for x in row["ref"].split(",")] if row["ref"] else []),
                "level": row["level"],
            }

    def release(self, reader: TabularReader = None) -> bool:
        return (
            reader is None
            or isinstance(
                reader,
                ManifestReader | DatasetReader | ResourceReader | BaseReader,
            )
            or (isinstance(reader, ModelReader) and self.name == "/")
        )

    def enter(self) -> None:
        self.state.base = self

    def leave(self) -> None:
        self.state.base = None


class ModelReader(TabularReader):
    type: str = "model"
    data: ModelRow

    def read(self, row: dict[str, str]) -> None:
        dataset = _get_state_obj(self.state.dataset)
        resource = _get_state_obj(self.state.resource)
        base = _get_state_obj(self.state.base)
        name = get_relative_model_name(
            dataset.data if dataset else None,
            row["model"],
        )

        if "/:" in name:
            name, features = name.rsplit("/:", 1)
        else:
            features = None

        if self.state.rename_duplicates:
            dup = 1
            _name = name
            while _name in self.state.models:
                _name = f"{name}_{dup}"
                dup += 1
            name = _name
        elif name in self.state.models:
            self.error(f"Model {name!r} with the same name is already defined.", DuplicateDefinitionError)

        self.name = name

        self.data = {
            "type": "model",
            "id": row["id"],
            "name": name,
            "base": {
                "id": base.data["id"],
                "name": base.name,
                "parent": base.data["model"],
                "pk": base.data["pk"],
                "level": base.data["level"],
            }
            if base and base.data
            else None,
            "level": row["level"],
            "access": row["access"],
            "title": row["title"],
            "description": row["description"],
            "properties": {},
            "scopes": {},
            "uri": row["uri"],
            "unique": [([x.strip().split("@")[0] for x in row["ref"].split(",")])] if row["ref"] else [],
            "external": {
                "dataset": dataset.name if dataset else "",
                "resource": resource.name if dataset and resource else "",
                "pk": ([x.strip().split("@")[0] for x in row["ref"].split(",")] if row["ref"] else []),
                "name": row["source"],
                "type": row["source.type"],
                "prepare": _parse_spyna(self, row[PREPARE]),
            },
            "given_name": name,
            "features": features,
            "status": row.get(STATUS),
            "visibility": row.get(VISIBILITY),
            "eli": row.get(ELI),
            "count": row.get(COUNT),
            "origin": row.get(ORIGIN),
        }
        if resource and not dataset:
            self.data["backend"] = resource.name

    def release(self, reader: TabularReader = None) -> bool:
        return reader is None or isinstance(
            reader,
            ManifestReader | DatasetReader | ResourceReader | BaseReader | ModelReader,
        )

    def enter(self) -> None:
        self.state.model = self
        self.state.models.add(self.name)

    def leave(self) -> None:
        self.state.model = None


def _parse_property_ref(ref: str) -> tuple[str, list[str]]:
    if "[" in ref:
        ref = ref.rstrip("]")
        ref_model, ref_props = ref.split("[", 1)
        ref_props = [p.strip() for p in ref_props.split(",")]
    else:
        ref_model = ref
        ref_props = []
    return ref_model, ref_props


def _parse_dtype_string(dtype: str) -> dict:
    args = []
    error = None
    required = unique = False
    invalid_args = []

    if "(" in dtype:
        dtype, args = dtype.split("(", 1)
        args, additional_args = args.split(")", 1)
        args = args.strip().rstrip(")")
        args = [a.strip() for a in args.split(",")]
    else:
        if len(dtype.split(None, 1)) > 1:
            dtype, additional_args = dtype.split(None, 1)
        else:
            additional_args = ""

    if additional_args:
        for arg in additional_args.split(None):
            if arg == "required":
                required = True
            elif arg == "unique":
                unique = True
            else:
                invalid_args.append(arg)
        if invalid_args:
            error = f"Invalid type arguments: {', '.join(invalid_args)}."

    return {
        "type": dtype,
        "type_args": args,
        "required": required,
        "unique": unique,
        "error": error,
    }


def _get_type_repr(dtype: DataType | str | None) -> str:
    if dtype is None:
        return DataTypeEnum.INHERIT.value

    if isinstance(dtype, DataType):
        args = ""
        required = " required" if dtype.required else ""
        unique = " unique" if dtype.unique else ""

        model = dtype.prop.model
        if model.external and model.external.unknown_primary_key is False:
            if len(model.external.pkeys) == 1 and dtype.prop in model.external.pkeys:
                unique = ""
        if dtype.type_args:
            args = ", ".join(dtype.type_args)
            args = f"({args})"
        dtype_name = (
            dtype.name
            if not isinstance(dtype, Denorm | Inherit | ExternalRef | ArrayBackRef)
            else dtype.get_type_repr()
        )
        return f"{dtype_name}{args}{required}{unique}"
    else:
        args = ""
        required = " required" if "required" in dtype else ""
        unique = " unique" if "unique" in dtype else ""
        additional_args = []
        if "(" in dtype:
            dtype, args = dtype.split("(", 1)
            args, additional_args = args.split(")", 1)
            args = args.strip().rstrip(")")
            args = [a.strip() for a in args.split(",")]
            args = ", ".join(args)
            args = f"({args})"
        else:
            if len(dtype.split(None, 1)) > 1:
                dtype, additional_args = dtype.split(None, 1)
            else:
                dtype = dtype.strip(" ")
        if additional_args:
            unknown_args = [
                additional_arg
                for additional_arg in additional_args.split()
                if additional_arg not in [required.strip(" "), unique.strip(" ")]
            ]
            if unknown_args:
                raise InvalidDtypeError(f"Invalid type arguments: {', '.join(unknown_args)}.")
        return f"{dtype}{args}{required}{unique}"


def _resolve_dtype(reader: TabularReader, row: dict) -> dict:
    try:
        dtype = _get_type_repr(row["type"])
    except InvalidDtypeError as e:
        # Raised without the row, so the location of the row is added here, when there is a reader to add it.
        if reader is None:
            raise
        reader.error(e.message, InvalidDtypeError)
    dtype = _parse_dtype_string(dtype)
    if dtype.get("error"):
        reader.error(dtype["error"], InvalidDtypeError)
    return dtype


class SourceNotCombinable(ValueError):
    """The source of an append row cannot be folded into the prepare of its property (4.6)."""

    def __init__(self, source: str, prepare: str) -> None:
        super().__init__(
            f"Source {source!r} cannot be combined with prepare {prepare!r}, which is not a function call."
        )


def combine_source_prepare(source, prepare):
    """The prepare with the source as the first argument of its first call.

    Raises `SourceNotCombinable` when the source is given and the prepare has no call to take it.
    """
    result = prepare
    if source:
        if result:
            split = result.split(".")
            formula = split[0]
            split_formula = formula.split("(")
            if len(split_formula) < 2:
                raise SourceNotCombinable(source, prepare)
            formatted = source.replace('"', '\\"').replace("'", "\\'")

            if split_formula[1].strip() == ")":
                reconstructed = f'{split_formula[0]}("{formatted}"{"(".join(split_formula[1:])}'
            else:
                reconstructed = f'{split_formula[0]}("{formatted}", {"(".join(split_formula[1:])}'
            split[0] = reconstructed
            result = ".".join(split)
        else:
            result = source
    return result


class PropertyReader(TabularReader):
    type: str = "property"
    data: PropertyRow
    enums: set[str]

    def read(self, row: dict[str, str]) -> None:
        # Parse the data type once, here at the boundary, and pass the parsed
        # result inward. Downstream code must not re-parse `row["type"]` or
        # compare against the raw string: modifiers (`required`, `unique`) and
        # arguments would make a type such as `backref required` or
        # `object required` unrecognisable. Parent and nesting resolution only
        # needs the bare type, while `_handle_datatype` keeps the modifiers.
        dtype = _resolve_dtype(self, row)
        bare_row = {**row, "type": dtype["type"]}
        complete_structure, parent_structure, prop_name = _extract_and_create_parent_data(
            self, bare_row, bare_row["property"]
        )

        prop_data = _handle_datatype(self, row, dtype)

        prop_name = _combine_parent_with_prop(prop_name, prop_data, parent_structure, complete_structure)

        # Edge case where there is no nesting, need to couple `prop_data` with `complete_structure`
        # This ensures that `self.data` is coupled with `self.state.mode.data`
        # Any changes done to `self.data` will also be reflected there (enum, etc.)
        if prop_data == complete_structure:
            prop_data = complete_structure

        self.data = prop_data
        self.name = prop_name
        self.state.model.data["properties"][prop_name] = complete_structure

    def append(self, row: dict[str, str]) -> None:
        if not row["property"]:
            result = combine_source_prepare(row["source"], row["prepare"])
            if not result:
                return
            self._append_prepare(row, result)

    def release(self, reader: TabularReader = None) -> bool:
        return reader is None or isinstance(
            reader,
            ManifestReader | DatasetReader | ResourceReader | BaseReader | ModelReader | PropertyReader | UniqueReader,
        )

    def enter(self) -> None:
        self.state.prop = self

    def leave(self) -> None:
        self._parse_prepare()
        if "external" in self.data:
            self.data["external"]["prepare"] = self.data.pop("prepare") if "prepare" in self.data else NA

        self.state.prop = None

    def _parse_prepare(self):
        if "prepare" in self.data:
            self.data["prepare"] = _parse_spyna(self, self.data["prepare"])
            prepare = self.data["prepare"]
            if prepare is not NA and isinstance(prepare, dict) and prepare.get("name") == "getattr":
                if external_name := self.data.get("external", {}).get("name"):
                    raise SourceOrPrepareNotAllowed(source=external_name)

    def _append_prepare(self, row: dict[str, str], prepare: str):
        if "prepare" in self.data:
            prep = self.data["prepare"]
            self.data["prepare"] = f"{prep}.{prepare}" if prep else prepare
        self.data["prepare_given"].append(PrepareGiven(appended=True, source=row["source"], prepare=row["prepare"]))


def _initial_normal_property_schema(given_name: str, dtype: dict, row: dict):
    return {
        "id": row.get("id"),
        "type": dtype["type"],
        "type_args": dtype["type_args"],
        "prepare": row.get(PREPARE),
        "level": row.get(LEVEL),
        "access": row.get(ACCESS),
        "uri": row.get(URI),
        "title": row.get(TITLE),
        "description": row.get(DESCRIPTION),
        "required": dtype["required"],
        "unique": dtype["unique"],
        "given_name": given_name,
        "prepare_given": [],
        "explicitly_given": True,
        "status": row.get(STATUS),
        "visibility": row.get(VISIBILITY),
        "eli": row.get(ELI),
        "count": row.get(COUNT),
        "origin": row.get(ORIGIN),
    }


def _initial_array_property_schema(given_name: str, dtype: dict, row: dict):
    result = _initial_normal_property_schema(given_name, dtype, row)
    result["items"] = {}
    return result


def _initial_partial_property_schema(given_name: str, dtype: dict, row: dict):
    result = _initial_normal_property_schema(given_name, dtype, row)
    result["properties"] = {}
    return result


def _initial_text_property_schema(given_name: str, dtype: dict, row: dict):
    result = _initial_normal_property_schema(given_name, dtype, row)
    result["langs"] = {}
    return result


def _datatype_handler(
    reader: PropertyReader, row: dict, initial_data_loader: Callable[[str, dict, dict], dict], dtype: dict = None
):
    if dtype is None:
        dtype = _resolve_dtype(reader, row)
    given_name = row["property"]
    reader.name = _clean_up_prop_name(row["property"].split(".")[-1])

    if reader.state.model is None:
        context = reader.state.stack[-1]
        reader.error(
            f"Property {reader.name!r} must be defined in a model context. "
            f"Now it is defined in {context.name!r} {context.type} context.",
            WrongContextError,
        )
    _check_if_property_already_set(reader, dtype["type"], given_name)

    if reader.state.base and not dtype["type"]:
        dtype["type"] = "inherit"
    elif "." in given_name and not dtype["type"]:
        dtype["type"] = "denorm"

    new_data = initial_data_loader(given_name, dtype, row)
    dataset = reader.state.dataset.data if reader.state.dataset else None

    if row["prepare"]:
        new_data["prepare_given"].append(PrepareGiven(appended=False, source="", prepare=row["prepare"]))

    if row["ref"]:
        if dtype["type"] in (
            DataTypeEnum.REF.value,
            DataTypeEnum.GENERIC.value,
            DataTypeEnum.BACKREF.value,
            DataTypeEnum.ARRAY.value,
        ):
            ref_model, ref_props = _parse_property_ref(row["ref"])
            new_data["model"] = get_relative_model_name(dataset, ref_model)

            if dtype["type"] == DataTypeEnum.BACKREF.value:
                if len(ref_props) > 1:
                    raise InvalidBackRefReferenceAmount(backref=reader.name)
                elif len(ref_props) == 1:
                    new_data["refprop"] = ref_props[0]

            else:
                new_data["refprops"] = ref_props

        else:
            # TODO: Detect if ref is a unit or an enum.
            new_data["enum"] = row["ref"]

    if dataset or row["source"]:
        new_data["external"] = {
            "name": row["source"],
            "type": row["source.type"],
        }

    return new_data


def _string_datatype_handler(reader: PropertyReader, row: dict, dtype: dict = None):
    if dtype is None:
        dtype = _resolve_dtype(reader, row)
    given_name = row["property"]
    reader.name = _clean_up_prop_name(row["property"].split(".")[-1])

    if reader.state.model is None:
        context = reader.state.stack[-1]
        reader.error(
            f"Property {reader.name!r} must be defined in a model context. "
            f"Now it is defined in {context.name!r} {context.type} context.",
            WrongContextError,
        )
    existing_data = _check_if_property_already_set(reader, dtype["type"], given_name)
    if dtype["type"] == DataTypeEnum.TEXT.value and existing_data:
        reader.error(
            f"Property {reader.name!r} with the same name is already "
            f"defined for this {reader.state.model.name!r} model.",
            DuplicateDefinitionError,
        )

    new_data = _initial_normal_property_schema(given_name, dtype, row)
    dataset = reader.state.dataset.data if reader.state.dataset else None

    if row["prepare"]:
        new_data["prepare_given"].append(PrepareGiven(appended=False, source="", prepare=row["prepare"]))
    if row["ref"]:
        new_data["enum"] = row["ref"]
    if dataset or row["source"]:
        new_data["external"] = {"name": row["source"], "type": row["source.type"]}

    return new_data


def _text_datatype_handler(reader: PropertyReader, row: dict, dtype: dict = None):
    if dtype is None:
        dtype = _resolve_dtype(reader, row)
    given_name = row["property"]
    reader.name = _clean_up_prop_name(row["property"].split(".")[-1])

    if reader.state.model is None:
        context = reader.state.stack[-1]
        reader.error(
            f"Property {reader.name!r} must be defined in a model context. "
            f"Now it is defined in {context.name!r} {context.type} context.",
            WrongContextError,
        )
    result = _check_if_property_already_set(reader, dtype["type"], given_name)
    if not (result and result["explicitly_given"] is False and result["type"] == DataTypeEnum.TEXT.value or not result):
        reader.error(
            f"Property {reader.name!r} with the same name is already "
            f"defined for this {reader.state.model.name!r} model.",
            DuplicateDefinitionError,
        )

    new_data = _initial_text_property_schema(given_name, dtype, row)
    dataset = reader.state.dataset.data if reader.state.dataset else None

    if row["prepare"]:
        new_data["prepare_given"].append(PrepareGiven(appended=False, source="", prepare=row["prepare"]))
    if row["ref"]:
        new_data["enum"] = row["ref"]
    if dataset or row["source"]:
        new_data["external"] = {
            "name": row["source"],
        }
    c_lang_name = f"{row['property']}@C"
    c_lang_data = _empty_property(
        _initial_normal_property_schema(
            c_lang_name,
            dtype,
            {
                "property": c_lang_name,
                "access": row["access"],
            },
        )
    )
    c_lang_data["type"] = DataTypeEnum.STRING.value
    c_lang_data["external"] = new_data["external"] if "external" in new_data else {}
    if result:
        new_data["langs"] = result["langs"]
        if new_data["level"] and int(new_data["level"]) <= 3:
            new_data["langs"]["C"] = c_lang_data
            if "external" in new_data and new_data["external"]:
                new_data["external"] = {}
        result.update(new_data)
        return result

    if new_data["level"] and int(new_data["level"]) <= 3:
        new_data["langs"] = {"C": c_lang_data}
        if "external" in new_data and new_data["external"]:
            new_data["external"] = {}
    return new_data


def _default_datatype_handler(reader: PropertyReader, row: dict, dtype: dict = None):
    return _datatype_handler(reader, row, _initial_normal_property_schema, dtype)


def _array_datatype_handler(reader: PropertyReader, row: dict, dtype: dict = None):
    return _datatype_handler(reader, row, _initial_array_property_schema, dtype)


def _partial_datatype_handler(reader: PropertyReader, row: dict, dtype: dict = None):
    return _datatype_handler(reader, row, _initial_partial_property_schema, dtype)


def _handle_datatype(reader: PropertyReader, row: dict, dtype: dict = None):
    if dtype is None:
        dtype = _resolve_dtype(reader, row)
    handler = DATATYPE_HANDLERS.get(dtype["type"], DATATYPE_HANDLERS["_default"])
    return handler(reader, row, dtype)


DATATYPE_HANDLERS = {
    "_default": _default_datatype_handler,
    DataTypeEnum._PARTIAL_ARRAY.value: _array_datatype_handler,
    DataTypeEnum.ARRAY.value: _array_datatype_handler,
    DataTypeEnum._ARRAY_BACKREF.value: _array_datatype_handler,
    DataTypeEnum._OBJECT.value: _partial_datatype_handler,
    DataTypeEnum._PARTIAL.value: _partial_datatype_handler,
    DataTypeEnum.REF.value: _partial_datatype_handler,
    DataTypeEnum.BACKREF.value: _partial_datatype_handler,
    DataTypeEnum.TEXT.value: _text_datatype_handler,
    DataTypeEnum.STRING.value: _string_datatype_handler,
}


def _get_root_prop(reader: PropertyReader, name: str):
    if reader.state.model is None:
        raise NoModelDefined(dimension="Property", name=name)
    if name in reader.state.model.data["properties"]:
        return reader.state.model.data["properties"][name]
    return None


def _clean_up_prop_name(name: str):
    return name.replace("[]", "").split("@", 1)[0]


def _name_complex(name: str) -> bool:
    return "." in name or "@" in name or "[]" in name


def _restore_previously_nested_data(prop: dict, existing_prop: dict) -> dict:
    if "properties" in existing_prop:
        prop["properties"] = existing_prop["properties"]
    elif "items" in existing_prop:
        prop["items"] = existing_prop["items"]
    elif "langs" in existing_prop:
        prop["langs"] = existing_prop["langs"]
    return prop


def _combine_parent_with_prop(prop_name: str, prop: dict, parent_prop: dict, full_prop: dict):
    return_name = _clean_up_prop_name(prop["given_name"])
    if parent_prop:
        if parent_prop["type"] in ALLOWED_PARTIAL_TYPES:
            if prop_name in parent_prop["properties"]:
                prop = _restore_previously_nested_data(prop, parent_prop["properties"][prop_name])
            parent_prop["properties"][prop_name] = prop
            return_name = _clean_up_prop_name(full_prop["given_name"].split(".")[0])
        elif parent_prop["type"] in ALLOWED_ARRAY_TYPES:
            if parent_prop["items"]:
                prop = _restore_previously_nested_data(prop, parent_prop["items"])
            parent_prop["items"] = prop
            return_name = _clean_up_prop_name(full_prop["given_name"].split(".")[0])
        elif parent_prop["type"] == DataTypeEnum.TEXT.value:
            given_name = prop["given_name"]
            lang_name = given_name.split("@")[-1] if "@" in given_name else "C"
            parent_prop["langs"][lang_name] = prop
            return_name = _clean_up_prop_name(full_prop["given_name"].split(".")[0])
        else:
            full_prop.clear()
            full_prop.update(prop)
    else:
        if full_prop:
            if prop["type"] in ALLOWED_ARRAY_TYPES:
                prop["items"] = full_prop["items"]
            elif prop["type"] in ALLOWED_PARTIAL_TYPES and "properties" in full_prop:
                prop["properties"] = full_prop["properties"]
        full_prop.update(prop)
    return return_name


def _empty_property(data: dict):
    data["explicitly_given"] = False
    return data


def _get_parent_data_array(reader: PropertyReader, given_row: dict, full_name: str, current_parent: dict):
    name = full_name.split(".")[-1]
    array_depth = name.count("[]")
    root_name = name.replace("[]", "")

    empty_array_row = torow(
        DATASET,
        {
            "property": full_name,
            "type": DataTypeEnum._PARTIAL_ARRAY.value,
            "access": given_row["access"],
            # Only the `x[]` row describes the array itself; `x[].y` describes one of its fields.
            "visibility": given_row.get("visibility") if full_name == given_row.get("property") else None,
        },
    )

    if not current_parent:
        current_parent.update(_empty_property(_array_datatype_handler(reader, empty_array_row)))

    adjustment = 1 if current_parent.get("type") in ALLOWED_ARRAY_TYPES else 0

    for _ in range(array_depth - adjustment):
        current_type = current_parent.get("type")

        if current_type in ALLOWED_ARRAY_TYPES:
            current_parent = _process_allowed_array_type(reader, current_parent, empty_array_row)
        elif current_type in ALLOWED_PARTIAL_TYPES:
            current_parent = _process_allowed_partial_type(reader, current_parent, root_name, empty_array_row)
        else:
            raise NestedDataTypeMismatch(initial=current_type, required=DataTypeEnum.ARRAY.value)

    if given_row.get("type") == DataTypeEnum.BACKREF.value:
        current_parent["type"] = DataTypeEnum._ARRAY_BACKREF.value

    return current_parent


def _process_allowed_array_type(reader: PropertyReader, current_parent: dict, empty_array_row: dict) -> dict:
    if current_parent.get("items") and current_parent["items"].get("type") not in ALLOWED_ARRAY_TYPES:
        raise NestedDataTypeMismatch(initial=current_parent["type"], required=DataTypeEnum.ARRAY.value)
    if not current_parent.get("items"):
        current_parent["items"] = _empty_property(_array_datatype_handler(reader, empty_array_row))

    return current_parent["items"]


def _process_allowed_partial_type(
    reader: PropertyReader, current_parent: dict, root_name: str, empty_array_row: dict
) -> dict:
    properties = current_parent.setdefault("properties", {})

    if root_name in properties:
        prop_type = properties[root_name].get("type")
        if prop_type not in ALLOWED_ARRAY_TYPES:
            raise NestedDataTypeMismatch(initial=current_parent["type"], required=DataTypeEnum.ARRAY.value)
    else:
        properties[root_name] = _empty_property(_array_datatype_handler(reader, empty_array_row))

    return properties[root_name]


def _get_parent_data_partial(reader: PropertyReader, given_row: dict, full_name: str, current_parent: dict):
    empty_partial_row = torow(
        DATASET,
        {
            "property": full_name,
            "type": "partial",
            "access": given_row["access"],
        },
    )
    name = _clean_up_prop_name(full_name.split(".")[-1])
    if not current_parent:
        current_parent.update(_empty_property(_partial_datatype_handler(reader, empty_partial_row)))
        return current_parent

    if current_parent["type"] in ALLOWED_ARRAY_TYPES:
        if current_parent["items"] and current_parent["items"]["type"] not in ALLOWED_PARTIAL_TYPES:
            raise NestedDataTypeMismatch(initial=current_parent["type"], required=DataTypeEnum._PARTIAL.value)
        elif not current_parent["items"]:
            current_parent["items"].update(_empty_property(_partial_datatype_handler(reader, empty_partial_row)))
        current_parent = current_parent["items"]
    elif current_parent["type"] in ALLOWED_PARTIAL_TYPES:
        if (
            name in current_parent["properties"]
            and current_parent["properties"][name]["type"] not in ALLOWED_PARTIAL_TYPES
        ):
            raise NestedDataTypeMismatch(initial=current_parent["type"], required=DataTypeEnum._PARTIAL.value)
        elif name not in current_parent["properties"]:
            current_parent["properties"][name] = _empty_property(_partial_datatype_handler(reader, empty_partial_row))
        current_parent = current_parent["properties"][name]
    return current_parent


def _get_parent_data_text(reader: PropertyReader, given_row: dict, full_name: str, current_parent: dict):
    split = full_name.split(".")
    name = _clean_up_prop_name(split[-1])
    empty_text_row = torow(
        DATASET,
        {
            "property": name if len(split) == 1 else ".".join(split[:-1] + [name]),
            "type": "text",
            "access": given_row["access"],
        },
    )

    if not current_parent:
        if given_row["type"] == "text":
            return current_parent

        current_parent.update(_empty_property(_text_datatype_handler(reader, empty_text_row)))
        return current_parent

    if current_parent["type"] in ALLOWED_ARRAY_TYPES:
        if current_parent["items"] and current_parent["items"]["type"] != DataTypeEnum.TEXT.value:
            raise NestedDataTypeMismatch(
                initial=current_parent["properties"][name]["type"], required=DataTypeEnum.TEXT.value
            )
        elif not current_parent["items"]:
            current_parent["items"].update(_empty_property(_text_datatype_handler(reader, empty_text_row)))
        current_parent = current_parent["items"]
    elif current_parent["type"] in ALLOWED_PARTIAL_TYPES:
        if (
            name in current_parent["properties"]
            and current_parent["properties"][name]["type"] != DataTypeEnum.TEXT.value
        ):
            raise NestedDataTypeMismatch(
                initial=current_parent["properties"][name]["type"], required=DataTypeEnum.TEXT.value
            )
        elif name not in current_parent["properties"]:
            current_parent["properties"][name] = _empty_property(_text_datatype_handler(reader, empty_text_row))
        current_parent = current_parent["properties"][name]
    return current_parent


def _extract_and_create_parent_data(reader: PropertyReader, current_row: dict, property_path: str) -> (dict, dict, str):
    property_parts = property_path.split(".")
    complete_structure = {}
    root_property = _get_root_prop(reader, _clean_up_prop_name(property_parts[0]))

    if root_property:
        complete_structure.update(root_property)

    current_nested_dict = None
    total_parts = len(property_parts)
    property_name = property_path
    accumulated_path = []

    for index, part in enumerate(property_parts):
        accumulated_path.append(part)

        if "[]" in part:
            current_nested_dict = _get_parent_data_array(
                reader, current_row, ".".join(accumulated_path), current_nested_dict or complete_structure
            )
        elif "@" in part:
            current_nested_dict = _get_parent_data_text(
                reader, current_row, ".".join(accumulated_path), current_nested_dict or complete_structure
            )

        if index < total_parts - 1:
            if not current_nested_dict and complete_structure:
                current_nested_dict = complete_structure
            else:
                current_nested_dict = _get_parent_data_partial(
                    reader, current_row, ".".join(accumulated_path), current_nested_dict or complete_structure
                )
        else:
            property_name = _clean_up_prop_name(part)

        if current_nested_dict and current_nested_dict["type"] not in ALLOWED_NESTING_TYPES:
            raise DataTypeCannotBeUsedForNesting(dtype=current_nested_dict["type"])

    return complete_structure, current_nested_dict, property_name


def _get_parent_data(reader: PropertyReader, given_row: dict, name: str):
    split_props = name.split(".")
    full_prop = {}
    root = _get_root_prop(reader, _clean_up_prop_name(split_props[0]))
    if root:
        full_prop.update(root)

    current_parent = None
    count = len(split_props)
    prop_name = name
    full_name = []
    for i, prop in enumerate(split_props):
        full_name.append(prop)
        if "[]" in prop:
            current_parent = _get_parent_data_array(reader, given_row, ".".join(full_name), current_parent or full_prop)
        if i + 1 != count:
            if not current_parent and full_prop:
                current_parent = full_prop
            else:
                current_parent = _get_parent_data_partial(
                    reader, given_row, ".".join(full_name), current_parent or full_prop
                )
        else:
            prop_name = _clean_up_prop_name(prop)
        if current_parent and (
            current_parent["type"] not in ALLOWED_PARTIAL_TYPES and current_parent["type"] not in ALLOWED_ARRAY_TYPES
        ):
            raise DataTypeCannotBeUsedForNesting(dtype=current_parent["type"])
    return full_prop, current_parent, prop_name


def _extract_children_from_nested(base: dict, children_name: str) -> dict:
    if base["type"] in ALLOWED_ARRAY_TYPES:
        base = base["items"]
    elif base["type"] in ALLOWED_PARTIAL_TYPES:
        base = base["properties"].get(children_name, None)
    elif base["type"] == DataTypeEnum.TEXT.value:
        base = base["langs"].get(children_name, None)
    else:
        raise DataTypeCannotBeUsedForNesting(dtype=base["type"])

    return base


def _check_if_property_already_set(reader: PropertyReader, given_type: str, full_name: str):
    # Treat '@' as normal '.', since '_extract_children_from_nested' is able to extract based on type
    split = full_name.replace("@", ".").split(".")
    base = {}

    properties = reader.state.model.data["properties"]
    root = True
    for name in split:
        base_name = name

        if not base and root:
            skip = True
            root = False
            if _name_complex(name):
                skip = False
                base_name = _clean_up_prop_name(name)

            if base_name not in properties:
                return

            base = properties[base_name]

            if skip:
                continue

        if not base:
            return

        if base.get("given_name", None) == full_name:
            break

        if "[]" in name:
            count = name.count("[]") + 1
            name = name.replace("[]", "")

            for _ in range(count):
                if not base:
                    return
                base = _extract_children_from_nested(base, name)
        else:
            base = _extract_children_from_nested(base, name)
    if base and base["given_name"] == full_name and base["explicitly_given"]:
        reader.error(
            f"Property {full_name!r} with the same name is already defined for this {reader.state.model.name!r} model.",
            DuplicateDefinitionError,
        )

    # `given_type` is the bare data type (modifiers and arguments already
    # stripped by the caller), so a nesting type such as `object` is recognised
    # even when it was declared as `object required`.
    if base and (
        (base["type"] in ALLOWED_PARTIAL_TYPES and given_type not in ALLOWED_PARTIAL_TYPES)
        or (base["type"] in ALLOWED_ARRAY_TYPES and given_type not in ALLOWED_ARRAY_TYPES)
    ):
        raise DataTypeCannotBeUsedForNesting(dtype=given_type)
    return base


def _continued_reader(state: State) -> TabularReader | None:
    """The reader that a row with an empty `type` continues: the nearest one on the stack that is not an append."""
    for reader in reversed(state.stack):
        if not isinstance(reader, AppendReader):
            return reader
    return None


class AppendReader(TabularReader):
    type: str = "append"
    data: ManifestRow

    def read(self, row: ManifestRow) -> None:
        self.name = row[REF]
        self.data = row
        # A property takes the source of this row into its prepare when the row is left (see `PropertyReader.append`).
        # A prepare that cannot take it is an error of this row, so it is checked here, before the row is pushed.
        if isinstance(_continued_reader(self.state), PropertyReader):
            try:
                combine_source_prepare(row["source"], row["prepare"])
            except SourceNotCombinable as e:
                self.error(str(e), SourcePrepareConflictError)

    def release(self, reader: TabularReader = None) -> bool:
        return True

    def enter(self) -> None:
        pass

    def leave(self) -> None:
        self.state.stack[-1].append(self.data)


class PrefixReader(TabularReader):
    type: str = "prefix"
    data: PrefixRow

    def read(self, row: dict[str, str]) -> None:
        if not str(row["ref"]).strip():
            # `ref` is a required parameter. A blank name is reported by the element reader, and is not a prefix.
            return

        self.name = row["ref"]

        node = (
            self.state.prop
            or self.state.model
            or self.state.base
            or self.state.resource
            or self.state.dataset
            or self.state.manifest
        )

        if "prefixes" not in node.data:
            node.data["prefixes"] = {}

        prefixes = node.data["prefixes"]

        if self.name in prefixes:
            self.error(
                f"Prefix {self.name!r} with the same name is already defined for this {node.name!r} {node.type}.",
                DuplicateDefinitionError,
            )

        self.data = {
            "id": row["id"],
            "eid": f"{self.path}:{self.line}",
            "type": self.type,
            "name": self.name,
            "uri": row["uri"],
            "title": row["title"],
            "description": row["description"],
        }

        prefixes[self.name] = self.data

    def append(self, row: dict[str, str]) -> None:
        self.read(row)

    def release(self, reader: TabularReader = None) -> bool:
        return not isinstance(reader, AppendReader)

    def enter(self) -> None:
        pass

    def leave(self) -> None:
        pass


class NamespaceReader(TabularReader):
    type: str = "ns"
    appendable: bool = True

    def read(self, row: dict[str, str]) -> None:
        if not row["dataset"]:
            self.error('Namespace does not have a name (specified in "dataset" column)', MissingValueError)

        self.name = row["dataset"]

        manifest = self.state.manifest

        if self.name in manifest.namespaces:
            self.error(f"Namespace {self.name!r} with the same name is already defined.", DuplicateDefinitionError)

        manifest.namespaces.add(self.name)
        self.rows.append(get_namespace_data(row, self.type, self.name))

    def append(self, row: dict[str, str]) -> None:
        self.read(row)

    def release(self, reader: TabularReader = None) -> bool:
        return not isinstance(reader, AppendReader)

    def enter(self) -> None:
        pass

    def leave(self) -> None:
        pass


def get_namespace_data(row: dict[str, str], dataset_type: str, dataset_name: str) -> dict[str, str]:
    return {
        "id": row["id"],
        "type": dataset_type,
        "name": dataset_name,
        "title": row["title"],
        "description": row["description"],
    }


class ParamReader(TabularReader):
    type: str = "param"
    data: ParamRow
    name: str = None

    def _get_node(self) -> TabularReader:
        return (
            self.state.prop
            or self.state.model
            or self.state.base
            or self.state.resource
            or self.state.dataset
            or self.state.manifest
        )

    def _get_data(self, name: str, row: ManifestRow):
        return {
            "id": row[ID],
            "name": name,
            "type": row["type"],
            "source": [row[SOURCE]],
            "prepare": [_parse_spyna(self, row[PREPARE])],
            "title": row[TITLE],
            "description": row[DESCRIPTION],
            "status": row[STATUS],
        }

    def _get_and_append_data(self, old: dict, row: ManifestRow):
        source = row[SOURCE]
        prepare = row[PREPARE]
        if source or prepare:
            old["source"].append(source)
            old["prepare"].append(_parse_spyna(self, prepare))

    def _ensure_params_list(self, node: TabularReader, name: str) -> None:
        if "params" not in node.data:
            node.data["params"] = {}

    def _check_param_name(self, node: TabularReader, name: str) -> None:
        if "params" in node.data and name in node.data["params"]:
            self.error(f"Parameter {name!r} with the same name already defined!", DuplicateDefinitionError)

    def read(self, row: ManifestRow) -> None:
        node = self._get_node()

        self.name = row[REF]
        if not self.name:
            self.error("Parameter must have a name.", MissingValueError)

        self._check_param_name(node, self.name)
        self._ensure_params_list(node, self.name)

        self.data = self._get_data(self.name, row)
        node.data["params"][self.name] = self.data

    def append(self, row: ManifestRow) -> None:
        node = self._get_node()

        if row[REF]:
            self.name = row[REF]
            self._check_param_name(node, self.name)
            self._ensure_params_list(node, self.name)
        params = node.data["params"]
        if self.name not in params:
            params[self.name] = self._get_data(self.name, row)
        else:
            self._get_and_append_data(params[self.name], row)

    def release(self, reader: TabularReader = None) -> bool:
        return not isinstance(reader, AppendReader | LangReader)

    def enter(self) -> None:
        pass

    def leave(self) -> None:
        pass


class EnumReader(TabularReader):
    type: str = "enum"
    data: EnumRow
    name: str = None
    # The error of a bare `enum` row (4.3). It is raised when the enum is left, so the items below the row are read
    # as items of the enum, and the output keeps them.
    opener_error: str = None

    def read(self, row: ManifestRow) -> None:
        if row[REF]:
            self.name = row[REF]
        else:
            self.name = self.name or ""

        if not any(
            [
                row[SOURCE],
                row[PREPARE],
                row[ACCESS],
                row[TITLE],
                row[DESCRIPTION],
            ]
        ):
            self.opener_error = "At least source or prepare must be specified for an enum."
            return

        # FIXME AST should be handled by Env
        source = row[SOURCE]
        source = str(source) if source else None
        if not source:
            prepare = _parse_spyna(self, row[PREPARE])
            if isinstance(prepare, dict):
                if prepare["name"] == "negative":
                    prepare = -prepare["args"][0]
                else:
                    prepare = row[PREPARE]
            source = str(prepare) if prepare is not NA else None

        if source is None:
            self.error("At least source or prepare must be specified for an enum.", MissingValueError)

        self.data = {
            "id": row[ID],
            "name": self.name,
            "source": row[SOURCE],
            "prepare": _parse_spyna(self, row[PREPARE]),
            "access": row[ACCESS],
            "title": row[TITLE],
            "description": row[DESCRIPTION],
            "level": row[LEVEL],
            "status": row[STATUS],
            "visibility": row[VISIBILITY],
            "eli": row[ELI],
            "count": row[COUNT],
            "uri": row[URI],
        }

        node_data: PropertyRow = self._get_node_data()

        if "enums" not in node_data:
            node_data["enums"] = {}

        if self.name not in node_data["enums"]:
            node_data["enums"][self.name] = {}

        enum = node_data["enums"][self.name]

        if source in enum:
            self.error(
                f"Enum {self.name!r} item {source!r} with the same value is already defined.", DuplicateDefinitionError
            )
        enum[source] = self.data

    def append(self, row: ManifestRow) -> None:
        # A blank row is not an item (4.3). It is not a bare `enum` row either, so it must not set `opener_error`.
        if not any(str(v or "").strip() for v in row.values()):
            return
        self.read(row)

    def release(self, reader: TabularReader = None) -> bool:
        return not isinstance(reader, AppendReader | LangReader)

    def enter(self) -> None:
        pass

    def leave(self) -> None:
        if self.opener_error:
            self.error(self.opener_error, MissingValueError)

    def _get_node_data(self) -> PropertyRow:
        node: TabularReader = (
            self.state.prop
            or self.state.model
            or self.state.base
            or self.state.resource
            or self.state.dataset
            or self.state.manifest
        )
        return node.data


class LangReader(TabularReader):
    type: str = "lang"

    def read(self, row: ManifestRow) -> None:
        reader = self.state.stack[-1]
        if not isinstance(
            reader, DatasetReader | ResourceReader | BaseReader | ModelReader | PropertyReader | EnumReader | LangReader
        ):
            self.error(f"Language metadata is not supported on {reader.type}.", UnsupportedInContextError)
            return

        if "lang" not in reader.data:
            reader.data["lang"] = {}

        lang = reader.data["lang"]

        self.name = row[REF]

        if self.name in lang:
            self.error(
                f"Language {self.name!r} with the same name is already defined for this {reader.name!r} {reader.type}.",
                DuplicateDefinitionError,
            )

        lang[self.name] = {
            "id": row[ID],
            "eid": f"{self.path}:{self.line}",
            "type": self.type,
            "ref": self.name,
            "title": row[TITLE],
            "description": row[DESCRIPTION],
        }

    def append(self, row: ManifestRow) -> None:
        self.read(row)

    def release(self, reader: TabularReader = None) -> bool:
        return not isinstance(reader, AppendReader)

    def enter(self) -> None:
        pass

    def leave(self) -> None:
        pass


class UniqueReader(TabularReader):
    type: str = "unique"

    def read(self, row: ManifestRow) -> None:
        self.name = row[REF]
        reader = self.state.stack[-1]

        if not isinstance(reader, ModelReader | UniqueReader | AppendReader):
            self.error(f"Unique reader is not supported for {reader.type}.", UnsupportedInContextError)
            return

        if self.type not in reader.data:
            reader.data["unique"] = []

    def append(self, row: ManifestRow) -> None:
        self.read(row)

    def release(self, reader: TabularReader = None) -> bool:
        return not isinstance(reader, AppendReader)

    def enter(self) -> None:
        data = [row.strip() for row in self.name.split(",")]
        if data not in self.state.model.data["unique"]:
            self.state.model.data["unique"].append(data)

    def leave(self) -> None:
        pass


class CommentReader(TabularReader):
    type: str = "comment"
    data: CommentData

    def _owner(self) -> TabularReader:
        # The element the comment belongs to. The stack top is not always the
        # owner: a comment row that follows another comment row (a second
        # comment, or a continuation row) finds the previous comment reader on
        # top of the stack, and comments stored there would be lost.
        for reader in reversed(self.state.stack):
            if not isinstance(reader, CommentReader | AppendReader):
                return reader
        return self.state.stack[-1]

    def _store(self, row: ManifestRow) -> None:
        if is_skipped_row(row):
            # A blank line after a comment is not a comment, it must not be stored as one.
            return

        reader = self._owner()

        if "comments" not in reader.data:
            reader.data["comments"] = []

        comments = reader.data["comments"]

        comments.append(
            {
                "id": row[ID],
                "parent": row[REF],
                "author": row[SOURCE],
                "access": row[ACCESS],
                # TODO: parse datetime
                "created": row[TITLE],
                "comment": row[DESCRIPTION],
                "prepare": row[PREPARE],
                "level": row[LEVEL],
                "status": row[STATUS],
                "uri": row[URI],
            }
        )

    def _check_access(self, row: ManifestRow) -> None:
        # The access cell names an Access (4.5). A value that does not is an error of its row (4.10). The comment is
        # still an element, and its access is not used, so with a log the error is a problem of the row, and the
        # output goes on. Without a log the row is an error, as it always was.
        value = row[ACCESS]
        if value and find_enum_by_name(Access, value) is None:
            message = f"Unknown access {value!r}."
            if self.state.table is None:
                self.error(message, UnknownAccessError)
            self.state.table.problem(self.line, message, UnknownAccessError.__name__)

    def read(self, row: ManifestRow) -> None:
        # Stored in `enter`, when the reader is pushed. By then the rows read
        # before it are released, so a continuation row (see `append`) that
        # comes before it is stored first and the order of rows is kept.
        self._check_access(row)
        self.comment_row = row

    def append(self, row: ManifestRow) -> None:
        self._check_access(row)
        self._store(row)

    def release(self, reader: TabularReader = None) -> bool:
        return not isinstance(reader, AppendReader)

    def enter(self) -> None:
        self._store(self.comment_row)

    def leave(self) -> None:
        pass


class ScopeReader(TabularReader):
    type: str = "scope"
    data: ScopeRow

    def read(self, row: ManifestRow) -> None:
        node = self.state.model

        self.name = row[REF]
        prepare = row[PREPARE]

        if not self.name:
            self.error("Scope must have a ref.", MissingValueError)
            return

        if node is None:
            raise NoModelDefined(dimension="Scope", name=self.name)

        if not prepare:
            self.error("Scope must have a prepare row.", MissingValueError)
            return

        if "scopes" not in node.data:
            node.data["scopes"] = {}

        scopes = node.data["scopes"]

        if self.name in scopes:
            self.error(
                f"Scope {self.name!r} with the same name is already defined for this {node.name!r} {node.type}.",
                DuplicateDefinitionError,
            )
            return

        parsed_prepare = _parse_spyna(self, prepare)
        if parsed_prepare is NA:
            return

        self.data = {
            "id": row[ID],
            "name": self.name,
            "prepare": parsed_prepare,
            "access": row[ACCESS],
            "level": row[LEVEL],
            "status": row[STATUS],
            "visibility": row[VISIBILITY],
            "count": row[COUNT],
            "eli": row[ELI],
            "uri": row[URI],
            "title": row[TITLE],
            "description": row[DESCRIPTION],
        }

        scopes[self.name] = self.data

    def append(self, row: ManifestRow) -> None:
        self.read(row)

    def release(self, reader: TabularReader = None) -> bool:
        return True

    def enter(self) -> None:
        pass

    def leave(self) -> None:
        pass


READERS = {
    # Main dimensions
    "dataset": DatasetReader,
    "resource": ResourceReader,
    "base": BaseReader,
    "model": ModelReader,
    "property": PropertyReader,
    # Extra dimensions
    "": AppendReader,
    "prefix": PrefixReader,
    "ns": NamespaceReader,
    "param": ParamReader,
    "enum": EnumReader,
    "lang": LangReader,
    "comment": CommentReader,
    "unique": UniqueReader,
    "scope": ScopeReader,
}


class State:
    stack: list[TabularReader]

    backends: dict[str, dict[str, str]] = None

    models: set[str]

    manifest: ManifestReader = None
    dataset: DatasetReader = None
    resource: ResourceReader = None
    base: BaseReader = None
    model: ModelReader = None
    prop: PropertyReader = None

    rename_duplicates: bool = False
    # The table of a read with a log. Problems of rows that still make their element are kept there (`CommentReader`).
    table: ElementTable | None = None

    def __init__(self):
        self.stack = []
        self.models = set()

    def release(self, reader: TabularReader = None) -> Iterator[ParsedRow]:
        for parent in list(reversed(self.stack)):
            if parent.release(reader):
                if (
                    isinstance(
                        parent,
                        ManifestReader | NamespaceReader | DatasetReader | ModelReader,
                    )
                    and parent.name != "/"
                ):
                    yield from parent.items()
                self.stack.pop()
                try:
                    parent.leave()
                except BaseError as e:
                    # The error belongs to the reader that is leaving (for example a
                    # property whose `prepare` is not allowed), not to the row being read.
                    e.reader = parent
                    raise
            else:
                break

        if reader:
            reader.enter()
            self.stack.append(reader)


def _read_tabular_manifest_rows(
    path: str | None,
    rows: Iterator[tuple[str, list[str]]],
    *,
    rename_duplicates: bool = True,
    allow_updates: bool = False,
    log: TabularReadLog | None = None,
) -> Iterator[ParsedRow]:
    """Read rows into schemas.

    With `log` a row that cannot be read is not fatal: its error is recorded
    in `log.errors` and the reader goes on with the next row. Without it the
    first error is raised, as before.
    """
    _, header = next(rows, (None, None))
    if header is None:
        # Looks like an empty file.
        return
    header = _detect_header(path, 1, header)
    if log is not None:
        log.table.columns = list(header)

    defaults = {k: "" for k in MANIFEST_COLUMNS}

    state = State()
    state.rename_duplicates = rename_duplicates
    if log is not None:
        log.table.rename_duplicates = rename_duplicates
        state.table = log.table
    reader = ManifestReader(state, path, "1", allow_updates=allow_updates)
    reader.read({})
    yield from state.release(reader)

    for line, row in rows:
        element = None
        try:
            _check_row_size(path, line, header, row)
            row = dict(zip(header, row))
            row = {**defaults, **row}
            if log is not None:
                log.rows[line] = row
            dimension = _detect_dimension(path, line, row)
            Reader = READERS[dimension]
            reader = Reader(state, path, line, allow_updates=allow_updates)
            if log is not None:
                element = describe_row(log.table, state, dimension, row, line)
                reader.element = element
            reader.read(row)
            released = list(state.release(reader))
        except BaseError as e:
            if isinstance(e, TabularReadError) and e.line is None:
                e.line = line
            if log is None:
                raise
            leaving = getattr(e, "reader", None)
            if leaving is not None:
                _record_error(log, leaving.line, getattr(leaving, "element", None), e)
            else:
                _record_error(log, line, element, e)
            continue
        if log is not None and element is None and line not in log.table.failed_lines:
            if not is_skipped_row(row):
                log.table.problem(line, "This row does not make an element.", NoElementError.__name__)
        yield from released

    try:
        yield from state.release()
    except BaseError as e:
        if log is None:
            raise
        leaving = getattr(e, "reader", None)
        _record_error(log, leaving.line, getattr(leaving, "element", None), e)


def _check_row_size(
    path: str | None,
    line: int,
    header: list[str],
    row: list[str],
):
    if len(header) != len(row):
        header = ["header", "row"]
        table = [["∅" if x is None else x for x in v] for v in zip_longest(header, row)]
        table = tabulate(table, headers=["header", "row"])
        raise CellCountMismatchError(
            f"{_location(path, line)}: "
            "Number of row cells do not match table header, see what is "
            "missing, missing cells marked with ∅ symbol:\n"
            f"{table}"
        )


def read_tabular_manifest(
    format_: TabularFormat = None,
    *,
    path: str = None,
    file: IO = None,
    rename_duplicates: bool = False,
    log: TabularReadLog | None = None,
) -> Iterator[ParsedRow]:
    if format_ == TabularFormat.GSHEETS:
        rows = read_gsheets_manifest(path)
    elif format_ == TabularFormat.CSV:
        rows = _read_csv_manifest(path, file)
    elif format_ == TabularFormat.ASCII:
        rows = _read_txt_manifest(path, file)
    elif format_ == TabularFormat.XLSX:
        rows = _read_xlsx_manifest(path)
    else:
        raise ValueError(f"Unknown tabular manifest format {format_!r}.")

    try:
        yield from _read_tabular_manifest_rows(
            path,
            rows,
            rename_duplicates=rename_duplicates,
            log=log,
        )
    except Exception:
        if isinstance(rows, types.GeneratorType):
            rows.close()
        raise


def _read_txt_manifest(
    path: str,
    file: IO[str] = None,
) -> Iterator[tuple[str, list[str]]]:
    if file:
        yield from _read_ascii_tabular_manifest(file)
    else:
        with pathlib.Path(path).open(encoding="utf-8-sig") as f:
            yield from _read_ascii_tabular_manifest(f)


def _read_csv_manifest(
    path: str,
    file: IO[str] = None,
) -> Iterator[tuple[str, list[str]]]:
    if file:
        rows = csv.reader(file)
        for i, row in enumerate(rows, 1):
            yield str(i), row
    else:
        with pathlib.Path(path).open(encoding="utf-8") as f:
            rows = csv.reader(f)
            for i, row in enumerate(rows, 1):
                yield str(i), row


def _empty_rows_counter():
    empty_rows = 0

    def _counter(row):
        nonlocal empty_rows
        if any(row):
            empty_rows = 0
        else:
            empty_rows += 1
        return empty_rows

    return _counter


def _read_xlsx_manifest(path: str, file: IO[bytes] = None) -> Iterator[tuple[str, list[str]]]:
    wb = openpyxl.load_workbook(file if file is not None else path)

    yield "1", DATASET

    for sheet in wb:
        rows = sheet.iter_rows(values_only=True)
        cols = next(rows, None)
        if cols is None:
            continue
        cols = normalizes_columns(cols)
        cols = [cols.index(c) if c in cols else None for c in DATASET]

        empty_rows = _empty_rows_counter()
        for i, row in enumerate(rows, 2):
            row = [row[c] or "" if c is not None else None for c in cols]
            yield f"{sheet.title}:{i}", row

            if empty_rows(row) > 100:
                log.warning(f"Too many consequent empty rows, stop reading {path} at {i} row.")
                break


def striptable(table):
    return textwrap.dedent(table).strip()


def _fit_row(row: list[str], header: list[str], dim: int) -> list[str]:
    """Put the cells of a row into the columns of the header.

    Merged dimension cells are written without the separators between them,
    so the missing cells are inserted right after the value of the merged cell.
    """
    row = row[: len(header)]
    rem = len(header) - len(row)
    row = row[: dim - rem] + [""] * rem + row[dim - rem :]
    assert len(header) == len(row), row
    return row


def _read_ascii_tabular_manifest(
    lines: Iterable[str],
    *,
    check_column_names: bool = True,
) -> Iterator[tuple[str, list[str]]]:
    lines = (line.strip() for line in lines)
    lines = filter(None, lines)

    # Read header
    header = next(lines, None)
    if header is None:
        return
    header = normalizes_columns(
        split_cells(header),
        check_column_names=check_column_names,
    )
    yield "1", header

    # Find index where dimension columns end.
    dim = sum(1 for h in header if h in DATASET[:6])

    # A wrapped row continues on the following lines, so the row is only
    # yielded, when the next row starts (or the table ends).
    row: list[str] | None = None
    row_line = ""
    continued = False
    for i, line in enumerate(lines, 2):
        line, wrapped = strip_wrap_marker(line)
        if continued:
            # Continuation line of a wrapped row, its cells are appended to the
            # cells of the row above.
            pieces = _fit_row(split_continuation(line), header, dim)
            for j, piece in enumerate(pieces):
                if piece:
                    row[j] += unescape(piece)
        else:
            if row is not None:
                yield row_line, row
            row = [unescape(cell) for cell in _fit_row(split_cells(line), header, dim)]
            row_line = str(i)
        continued = wrapped

    if row is not None:
        yield row_line, row


def read_ascii_tabular_table(manifest: str) -> tuple[list[ManifestColumn], list[ManifestRow]]:
    """Read an ASCII table as the column names and rows, that `render_tabular_manifest_rows` can render."""
    rows = read_ascii_tabular_rows(manifest)
    cols: list[ManifestColumn] = next(rows, [])
    return cols, [torow(cols, dict(zip(cols, row))) for row in rows]


def read_ascii_tabular_rows(
    manifest: str,
    *,
    strip: bool = False,
    check_column_names: bool = True,
) -> Iterator[list[str]]:
    if strip:
        manifest = striptable(manifest)
    rows = _read_ascii_tabular_manifest(
        manifest.splitlines(),
        check_column_names=check_column_names,
    )
    for line, row in rows:
        yield row


def read_ascii_tabular_manifest(
    manifest: str,
    *,
    strip: bool = False,
    rename_duplicates: bool = False,
) -> Iterator[ParsedRow]:
    if strip:
        manifest = striptable(manifest)
    rows = _read_ascii_tabular_manifest(manifest.splitlines())
    yield from _read_tabular_manifest_rows(
        None,
        rows,
        rename_duplicates=rename_duplicates,
    )


def load_ascii_tabular_manifest(
    context: Context,
    manifest: Manifest,
    manifest_ascii_table: str,
    *,
    strip: bool = False,
) -> None:
    schemas = read_ascii_tabular_manifest(manifest_ascii_table, strip=strip)
    load_manifest_nodes(context, manifest, schemas)
    commands.link(context, manifest)


def get_relative_model_name(dataset: [str, dict], name: str) -> str:
    if isinstance(dataset, str):
        return name.replace(dataset, "")
    if name.startswith("/"):
        return name[1:]
    elif "/" in name:
        return name
    elif not dataset or "name" not in dataset:
        # No dataset, or the `/` placeholder dataset (`{}`), which has no name.
        return name
    else:
        return "/".join(
            [
                dataset["name"],
                name,
            ]
        )


def to_relative_model_name(model: Model, dataset: Dataset = None) -> str:
    """Convert absolute model `name` to relative."""
    if dataset is None:
        return model.name
    if model.name == f"{dataset.name}/{model.basename}":
        return model.basename
    else:
        return "/" + model.name


def _relative_referenced_model_name(
    relative_model: Model,
    referenced_model: Model,
    refprops: list[Property],
    explicit: bool = False,
    explicit_only: bool = False,
) -> str:
    relative_model_name = None
    if relative_model.external and relative_model.external.dataset:
        relative_model_name = to_relative_model_name(
            referenced_model,
            relative_model.external.dataset,
        )

    return referenced_model_name(
        referenced_model=referenced_model,
        refprops=refprops,
        explicit=explicit,
        relative_model_name=relative_model_name,
        explicit_only=explicit_only,
    )


def referenced_model_name(
    referenced_model: Model,
    refprops: list[Property],
    explicit: bool = False,
    explicit_only: bool = False,
    relative_model_name: str | None = None,
) -> str:
    model_name = relative_model_name
    if model_name is None:
        model_name = referenced_model.name

    pkeys = referenced_model.external.pkeys
    keys = []
    if explicit_only and explicit:
        keys = refprops
    elif not explicit_only and ((refprops and pkeys != refprops) or explicit):
        keys = refprops

    if keys:
        rkeys = ", ".join([p.place for p in keys])
        model_name += f"[{rkeys}]"

    return model_name


def tabular_eid(model: Model):
    if isinstance(model.eid, int):
        return model.eid
    else:
        return 0


class OrderBy(NamedTuple):
    func: Callable[[Dataset | Model | Property | EnumItem], Any]
    reverse: bool = False


def _order_datasets_by_access(dataset: Dataset):
    return dataset.access or Access.private


def _order_datasets_by_name(dataset: Dataset):
    return dataset.name


DATASETS_ORDER_BY = {
    "access": OrderBy(_order_datasets_by_access, reverse=True),
    "default": OrderBy(_order_datasets_by_name),
}


def _order_models_by_access(model: Model):
    return model.access or Access.private


MODELS_ORDER_BY = {
    "access": OrderBy(_order_models_by_access, reverse=True),
    "default": OrderBy(tabular_eid),
}


def _order_properties_by_access(prop: Property):
    return prop.access or Access.private


PROPERTIES_ORDER_BY = {
    "access": OrderBy(_order_properties_by_access, reverse=True),
}

T = TypeVar("T", Dataset, Model, Property, EnumItem)


def sort(
    ordering: dict[str, OrderBy],
    items: Iterable[T],
    order_by: str | None,
) -> Iterable[T]:
    order: OrderBy | None = None

    if order_by:
        order = ordering[order_by]
    elif "default" in ordering:
        order = ordering["default"]

    if order:
        return sorted(items, key=order.func, reverse=order.reverse)
    else:
        return items


def _end_marker(name):
    yield torow(DATASET, {name: "/"})


def _prefixes_to_tabular(
    prefixes: dict[str, UriPrefix],
    *,
    separator: bool = False,
) -> Iterator[ManifestRow]:
    first = True
    for name, prefix in prefixes.items():
        yield torow(
            DATASET,
            {
                "id": prefix.id,
                "type": prefix.type if first else "",
                "ref": name,
                "uri": prefix.uri,
                "title": prefix.title,
                "description": prefix.description,
            },
        )
        first = False

    if separator and prefixes:
        yield torow(DATASET, {})


def _backends_to_tabular(
    backends: dict[str, Backend],
    *,
    separator: bool = False,
) -> Iterator[ManifestRow]:
    for name, backend in backends.items():
        yield torow(
            DATASET,
            {
                "id": backend.config.get("id"),
                "type": backend.type,
                "resource": name,
                "source": backend.config.get("dsn"),
            },
        )

    if separator and backends:
        yield torow(DATASET, {})


def _namespaces_to_tabular(
    namespaces: dict[str, Namespace],
    *,
    separator: bool = False,
) -> Iterator[ManifestRow]:
    namespaces = {k: ns for k, ns in namespaces.items() if not ns.generated}
    for name, ns in namespaces.items():
        yield torow(
            DATASET,
            {
                "id": ns.id,
                "type": ns.type,
                "dataset": name,
                "title": ns.title,
                "description": ns.description,
            },
        )

    if separator and namespaces:
        yield torow(DATASET, {})


def _order_enums_by_access(item: EnumItem):
    return item.access or Access.private


ENUMS_ORDER_BY = {
    "access": OrderBy(_order_enums_by_access, reverse=True),
}


def _enums_to_tabular(
    enums: Enums | None,
    *,
    external: bool = True,
    access: Access = Access.private,
    order_by: ManifestColumn = None,
    separator: bool = False,
    inline: bool = False,
) -> Iterator[ManifestRow]:
    # An inline enum is the enum of a property. It has no name, so its first row has no `ref`.
    if enums is None:
        return
    for name, enum in enums.items():
        first = True
        items = sort(ENUMS_ORDER_BY, enum.values(), order_by)
        for item in items:
            if item.access is not None and item.access < access:
                continue
            yield torow(
                DATASET,
                {
                    "id": item.id,
                    "type": "enum" if first else "",
                    "ref": "" if inline else (name if first else ""),
                    "source": item.source if external else "",
                    "prepare": unparse(item.prepare),
                    "access": item.given.access,
                    "title": item.title,
                    "description": item.description,
                    "level": item.level.value if item.level is not None else "",
                    "status": item.status.name if item.status else "",
                    "visibility": item.visibility.name if item.visibility else "",
                    "eli": item.eli,
                    "count": item.count,
                    "uri": item.uri,
                },
            )
            if lang := list(_lang_to_tabular(item.lang)):
                first = True
                yield from lang
            else:
                first = False

    if separator and enums:
        yield torow(DATASET, {})


def _lang_to_tabular(
    lang: LangData | None,
) -> Iterator[ManifestRow]:
    if lang is None:
        return
    first = True
    for name, data in sorted(lang.items(), key=itemgetter(0)):
        yield torow(
            DATASET,
            {
                "id": data["id"],
                "type": "lang" if first else "",
                "ref": name if first else "",
                "title": data["title"],
                "description": data["description"],
            },
        )
        first = False


def _text_to_tabular(prop):
    if not isinstance(prop.dtype, Text):
        return
    for lang in prop.dtype.langs:
        yield torow(
            DATASET,
            {
                "id": prop.id,
                "property": prop.name + "@" + lang,
                "type": prop.dtype.name,
                "level": prop.level.value if prop.level is not None else "",
                "access": prop.given.access,
            },
        )


def inherited_uris(context: Context, manifest: Manifest) -> dict[tuple[str, str], str]:
    """The `uri` of each model and property of the nodes, by the `(type, path)` of the element (3.1).

    A node's uri is the one it gives, or the one it inherits from its base (`inherit`). A table with `implied` writes
    it in the `uri` cell that has no given value. The key of a property is the path of its model and its place, as
    in `simple`.
    """
    found: dict[tuple[str, str], str] = {}
    for model in commands.get_models(context, manifest).values():
        if model.uri:
            found[("model", model.name)] = model.uri
        for prop in model.properties.values():
            if prop.uri:
                found[("property", f"{model.name}/{prop.place}")] = prop.uri
    return found


def added_prefix_rows(
    context: Context, manifest: Manifest, present: set[tuple[str, str]]
) -> dict[tuple[str, str], list[ManifestRow]]:
    """The prefixes of each dataset that are not in the document, by the `(type, path)` of the dataset (3.1, 4.8).

    Inheritance adds a prefix to the dataset of a model whose inherited CURIE uses it (see `spinta.manifests.inherit`).
    The prefix is not a row of the input, so a table writes it only with `implied`, after its dataset row. `present`
    are the `(type, path)` of the prefix elements of the document.
    """
    found: dict[tuple[str, str], list[ManifestRow]] = {}
    for dataset in commands.get_datasets(context, manifest).values():
        added = {
            name: prefix
            for name, prefix in (dataset.prefixes or {}).items()
            if ("prefix", f"{dataset.name}/{name}") not in present
        }
        rows = list(_prefixes_to_tabular(added))
        if rows:
            found[("dataset", dataset.name)] = rows
    return found


def downgrade_rows(context: Context, manifest: Manifest) -> dict[tuple[str, str], list[ManifestRow]]:
    """The comment rows that a downgrade adds (3.4), by the `(type, path)` of the element they belong to.

    A reference that is not in the manifest is downgraded to an object, and the property gets an `update(...)`
    comment; a base that is not in the manifest gets an `insert(...)` comment on its model. Both have no `id`, so
    they are told apart from the comments of the input. A table with `implied` writes them (3.1, 4.8).
    """
    found: dict[tuple[str, str], list[ManifestRow]] = {}

    def is_downgrade(comment: Comment) -> bool:
        return comment.id is None and comment.parent in ("type", "base")

    for model in commands.get_models(context, manifest).values():
        rows = [row for c in model.comments or [] if is_downgrade(c) for row in _comments_to_tabular([c])]
        if rows:
            found[("model", model.name)] = rows
        for prop in model.properties.values():
            rows = [row for c in prop.comments or [] if is_downgrade(c) for row in _comments_to_tabular([c])]
            if rows:
                found[("property", f"{model.name}/{prop.place}")] = rows
    return found


def _comments_to_tabular(
    comments: list[Comment] | None,
    *,
    access: Access = Access.private,
) -> Iterator[ManifestRow]:
    if comments is None:
        return
    first = True
    for comment in comments:
        if comment.access < access:
            return
        yield torow(
            DATASET,
            {
                "id": comment.id,
                "type": "comment" if first else "",
                "ref": comment.parent,
                "source": comment.author,
                "access": comment.given.access,
                "prepare": comment.prepare,
                "level": comment.level,
                "status": comment.status.name if comment.status else "",
                "uri": comment.uri,
                "title": comment.created,
                "description": comment.comment,
            },
        )
        first = False


def _unique_to_tabular(model_unique_data, hide_list: list) -> Iterator[ManifestRow]:
    if not model_unique_data:
        return
    for row in model_unique_data:
        if row not in hide_list:
            yield torow(DATASET, {"type": "unique", "ref": ", ".join([r.name for r in row])})


def _params_to_tabular(params: list[Param]) -> Iterator[ManifestRow]:
    if not params:
        return
    for param in params:
        for i, (source, prepare) in enumerate(zip(param.source, param.prepare)):
            if isinstance(prepare, NotAvailable):
                prepare = ""
            else:
                prepare = spyna.unparse(prepare)
            if i == 0:
                yield torow(
                    DATASET,
                    {
                        "id": param.id,
                        "type": param.type,
                        "ref": param.name,
                        "source": source,
                        "prepare": prepare,
                        "status": param.status.name if param.status else "",
                        "title": param.title,
                        "description": param.description,
                    },
                )
            else:
                yield torow(DATASET, {"source": source, "prepare": prepare})


def _dataset_to_tabular(
    dataset: Dataset,
    *,
    external: bool = True,
    access: Access = Access.private,
    order_by: ManifestColumn = None,
) -> Iterator[ManifestRow]:
    yield torow(
        DATASET,
        {
            "id": dataset.id,
            "dataset": dataset.name,
            "type": "" if dataset.dataset_type in (None, "", "dataset") else dataset.dataset_type,
            "level": dataset.level,
            "access": dataset.given.access,
            "title": dataset.title,
            "description": dataset.description,
            "count": dataset.count,
        },
    )
    yield from _lang_to_tabular(dataset.lang)
    yield from _prefixes_to_tabular(dataset.prefixes, separator=True)
    yield from _enums_to_tabular(
        dataset.ns.enums,
        external=external,
        access=access,
        order_by=order_by,
    )


def _resource_to_tabular(
    resource: Resource,
    *,
    external: bool = True,
    access: Access = Access.private,
) -> Iterator[ManifestRow]:
    backend = resource.backend
    yield torow(
        DATASET,
        {
            "id": resource.id,
            "resource": resource.name,
            "source": resource.external if external else "",
            "source.type": resource.source_type,
            "prepare": unparse(resource.prepare or NA) if external else "",
            "type": resource.type,
            "ref": (backend.name if (external and backend and backend.origin != BackendOrigin.resource) else ""),
            "level": resource.level,
            "access": resource.given.access,
            "title": resource.title,
            "description": resource.description,
        },
    )
    yield from _params_to_tabular(resource.params)
    yield from _comments_to_tabular(resource.comments, access=access)
    yield from _lang_to_tabular(resource.lang)


def _base_to_tabular(
    base: Base,
) -> Iterator[ManifestRow]:
    data = {
        "base": base.name,
        "level": base.level.value if base.level is not None else "",
        "id": base.id,
    }
    if base.pk:
        data["ref"] = ", ".join([pk.place for pk in base.pk])
    yield torow(DATASET, data)
    yield from _lang_to_tabular(base.lang)


def _property_to_tabular(
    prop: Property,
    *,
    external: bool = True,
    access: Access = Access.private,
    order_by: ManifestColumn = None,
) -> Iterator[ManifestRow]:
    if prop.name.startswith("_") and not prop.explicitly_given:
        return

    if prop.access is not None and prop.access < access:
        return

    data = {
        "property": prop.given.name or prop.name,
        "id": prop.id,
        "type": _get_type_repr(prop.dtype),
        "level": prop.level.value if prop.level is not None else "",
        "access": prop.given.access,
        "uri": prop.uri,
        "title": prop.title,
        "description": prop.description,
        "status": prop.status.name if prop.status else "",
        "visibility": prop.visibility.name if prop.visibility else "",
        "eli": prop.eli,
        "count": prop.count,
        "origin": prop.origin,
    }

    if external and prop.external:
        if isinstance(prop.external, list):
            # data['source'] = ', '.join(x.name for x in prop.external)
            # data['prepare'] = ', '.join(
            #     unparse(x.prepare or NA)
            #     for x in prop.external if x.prepare
            # )
            raise DeprecationWarning("Source can't be a list, use prepare instead.")
        elif prop.external:
            data.update(
                {
                    "source": prop.external.name,
                    "source.type": prop.external.type,
                    "prepare": unparse(prop.external.prepare or NA),
                }
            )

    yield_rows = []

    model = prop.model
    if isinstance(prop.dtype, Array):
        if prop.dtype.model:
            data["ref"] = _relative_referenced_model_name(
                relative_model=model,
                referenced_model=prop.dtype.model,
                refprops=prop.dtype.refprops,
                explicit=prop.dtype.explicit,
            )
        yield_array_row = prop.dtype.items
        yield_rows.append(yield_array_row)

    elif isinstance(prop.dtype, ArrayBackRef):
        yield_array_row = prop.dtype.items
        yield_rows.append(yield_array_row)

    elif isinstance(prop.dtype, Ref):
        data["ref"] = _relative_referenced_model_name(
            relative_model=model,
            referenced_model=prop.dtype.model,
            refprops=prop.dtype.refprops,
            explicit=prop.dtype.explicit,
        )

        if prop.dtype.properties:
            for obj_prop in prop.dtype.properties.values():
                yield_rows.append(obj_prop)

    elif isinstance(prop.dtype, BackRef):
        data["ref"] = _relative_referenced_model_name(
            relative_model=model,
            referenced_model=prop.dtype.model,
            refprops=[prop.dtype.refprop],
            explicit=prop.dtype.explicit,
            explicit_only=True,
        )

        if prop.dtype.properties:
            for obj_prop in prop.dtype.properties.values():
                yield_rows.append(obj_prop)

    elif isinstance(prop.dtype, Object):
        for obj_prop in prop.dtype.properties.values():
            yield_rows.append(obj_prop)
    elif isinstance(prop.dtype, Text):
        for lang_prop in prop.dtype.langs.values():
            yield_rows.append(lang_prop)

    elif prop.enum is not None:
        data["ref"] = prop.given.enum
    elif prop.unit is not None:
        data["ref"] = prop.given.unit
    data, prepare_rows = _prepare_to_tabular(data, prop)
    if prop.given.explicit:
        yield torow(DATASET, data)
    yield from prepare_rows
    yield from _comments_to_tabular(prop.comments, access=access)
    yield from _lang_to_tabular(prop.lang)
    yield from _enums_to_tabular(
        prop.enums,
        external=external,
        access=access,
        order_by=order_by,
        inline=True,
    )
    if yield_rows:
        for yield_row in yield_rows:
            if yield_row:
                yield from _property_to_tabular(yield_row, external=external, access=access, order_by=order_by)


def _prepare_to_tabular(data, prop):
    prep_rows = []
    if prop.given.prepare:
        data["prepare"] = ""
        for prep in prop.given.prepare:
            if prep["appended"]:
                prep_rows.append(torow(DATASET, {"source": prep["source"], "prepare": prep["prepare"]}))
            else:
                if prop.external:
                    data["prepare"] = prep["prepare"]
    return data, prep_rows


def _scopes_to_tabular(scopes: dict[str, Scope]) -> Iterator[ManifestRow] | None:
    if not scopes:
        return
    for scope in scopes.values():
        yield torow(
            DATASET,
            {
                "id": scope.id,
                "type": "scope",
                "ref": scope.name,
                "prepare": spyna.unparse(scope.prepare),
                "access": scope.given.access,
                "level": scope.level.value if scope.level is not None else "",
                "status": scope.status.name if scope.status else "",
                "visibility": scope.visibility.name if scope.visibility else "",
                "count": scope.count,
                "eli": scope.eli,
                "uri": scope.uri if scope.uri else "",
                "title": scope.title,
                "description": scope.description,
            },
        )


def _model_to_tabular(
    model: Model,
    *,
    external: bool = True,
    access: Access = Access.private,
    order_by: ManifestColumn = None,
    implied: bool = False,
) -> Iterator[ManifestRow]:
    # The inherited uri of a model is written only with `implied`; otherwise the table has the given uri.
    uri = model.uri if implied else model.given.uri
    data = {
        "id": model.id,
        "model": model.name,
        "level": model.level.value if model.level is not None else "",
        "access": model.given.access,
        "title": model.title,
        "description": model.description,
        "uri": uri if uri else "",
        "status": model.status.name if model.status else "",
        "visibility": model.visibility.name if model.visibility else "",
        "eli": model.eli,
        "count": model.count,
        "origin": model.origin,
    }
    if model.external and model.external.dataset:
        data["model"] = to_relative_model_name(
            model,
            model.external.dataset,
        )
    if model.features:
        data["model"] = f"{data['model']}{model.features}"
    if external and model.external:
        data.update(
            {
                "source": model.external.name,
                "source.type": model.external.type,
                "prepare": unparse(model.external.prepare or NA),
            }
        )
    if (
        model.external
        and not model.external.unknown_primary_key
        and all(p.access >= access for p in model.external.pkeys)
    ):
        # Add `ref` only if all properties are available in the
        # resulting manifest. `ref` lists the model's primary-key
        # property names and is preserved even when source metadata
        # is stripped (e.g. `copy --no-source`).
        data["ref"] = ", ".join([p.given.name or p.name for p in model.external.pkeys])

    hide_list = []
    if model.external:
        if not model.external.unknown_primary_key:
            hide_list = [model.external.pkeys]
    yield torow(DATASET, data)
    yield from _scopes_to_tabular(model.scopes)
    yield from _params_to_tabular(model.params)
    yield from _comments_to_tabular(model.comments, access=access)
    yield from _lang_to_tabular(model.lang)
    yield from _unique_to_tabular(model.unique, hide_list)
    props = sort(PROPERTIES_ORDER_BY, model.properties.values(), order_by)
    for prop in props:
        yield from _property_to_tabular(
            prop,
            external=external,
            access=access,
            order_by=order_by,
        )


def datasets_to_tabular(
    context: Context,
    manifest: Manifest,
    *,
    external: bool = True,  # clean content of source and prepare
    access: Access = Access.private,
    internal: bool = False,  # internal models with _ prefix like _txn
    order_by: ManifestColumn = None,
    implied: bool = False,  # the inherited values of a model's uri (see `_model_to_tabular`)
) -> Iterator[ManifestRow]:
    yield from _prefixes_to_tabular(manifest.prefixes, separator=True)
    yield from _backends_to_tabular(manifest.backends, separator=True)
    yield from _namespaces_to_tabular(commands.get_namespaces(context, manifest), separator=True)
    yield from _enums_to_tabular(
        manifest.enums,
        external=external,
        access=access,
        order_by=order_by,
        separator=True,
    )
    seen_datasets = set()
    dataset = None
    resource = None
    base = None
    models = commands.get_models(context, manifest)
    models = models if internal else take(models)
    models = sort(MODELS_ORDER_BY, models.values(), order_by)

    separator = False
    for model in models:
        if model.access < access:
            continue

        if model.external:
            if dataset is None or (model.external.dataset and dataset.name != model.external.dataset.name):
                dataset = model.external.dataset
                if dataset:
                    seen_datasets.add(dataset.name)
                    resource = None
                    separator = True
                    yield from _dataset_to_tabular(
                        dataset,
                        external=external,
                        access=access,
                        order_by=order_by,
                    )
                    for resource in get_resources_without_models(dataset):
                        yield from _resource_to_tabular(resource)
            elif dataset is not None and model.external.dataset is None:
                dataset = None
                resource = None
                base = None
                separator = True
                yield from _end_marker("dataset")

            if (
                external
                and model.external
                and model.external.resource
                and (resource is None or resource.name != model.external.resource.name)
            ):
                resource = model.external.resource
                if resource:
                    separator = True
                    yield from _resource_to_tabular(
                        resource,
                        external=external,
                        access=access,
                    )
            elif (
                external
                and model.external
                and model.external.resource is None
                and dataset is not None
                and resource is not None
            ):
                base = None
                # The closer closes the resource the reader has open, so the next model is not read into it.
                resource = None
                yield from _end_marker("resource")

        if separator:
            yield torow(DATASET, {})
        else:
            separator = False

        if model.base and (not base or not is_base_same(model.base, base)):
            base = model.base
            yield from _base_to_tabular(model.base)
        elif base and not model.base:
            base = None
            yield from _end_marker("base")
        yield from _model_to_tabular(
            model,
            external=external,
            access=access,
            order_by=order_by,
            implied=implied,
        )

    datasets = sort(DATASETS_ORDER_BY, commands.get_datasets(context, manifest).values(), order_by)
    for dataset in datasets:
        if dataset.name in seen_datasets:
            continue
        yield from _dataset_to_tabular(
            dataset,
            external=external,
            access=access,
            order_by=order_by,
        )
        for resource in dataset.resources.values():
            yield from _resource_to_tabular(resource)


def is_base_same(a: Base, b: Base):
    return a.name == b.name and a.level == b.level and a.pk == b.pk


def torow(keys, values) -> ManifestRow:
    return {k: values.get(k) for k in keys}


def render_tabular_manifest(
    context: Context,
    manifest: Manifest,
    cols: list[ManifestColumn] = None,
) -> str:
    rows = datasets_to_tabular(context, manifest)
    return render_tabular_manifest_rows(rows, cols)


_DIM_STEP = len(" | ") + 1  # A dimension column, that is merged into a value, and its separator.


def render_tabular_manifest_rows(
    rows: Iterable[ManifestRow],
    cols: list[ManifestColumn] = None,
    *,
    width: int = ASCII_TABLE_WIDTH,
) -> str:
    """Render rows as an ASCII table, `_read_ascii_tabular_manifest` reads it back to the same rows.

    Without `cols` only columns that have at least one value are shown, with
    `cols` columns are shown as requested. Columns are always in `DATASET`
    order.

    Dimension values are merged from the first value to the `type` column.
    Values, that do not fit into the table `width`, are wrapped into several
    lines, see `spinta.manifests.tabular.ascii_table`.
    """
    cells = [{c: _ascii_value(row.get(c)) for c in DATASET} for row in rows]
    if cols is None:
        cols = [c for c in DATASET if any(cell[c] for cell in cells)]
    else:
        requested = set(cols)
        cols = [c for c in DATASET if c in requested]
    if not cols:
        return ""

    layout = _ascii_layout(cells, cols, width)
    lines = [_ascii_header(layout)]
    for cell in cells:
        lines.extend(_ascii_row(cell, layout))
    return "\n".join(lines)


class _AsciiLayout(NamedTuple):
    cols: list[str]
    dims: list[str]
    widths: dict[str, int]


def _ascii_value(value: Any) -> str:
    """A cell value as text, a table row can not contain line breaks."""
    if value is None:
        return ""
    return " ".join(str(value).splitlines()).strip()


def _ascii_label(col: str) -> str:
    """Dimension columns are shown with a single letter header, except `property`."""
    if col in MAIN_DIMENSIONS and col != PROPERTY:
        return col[:1]
    return col


def _ascii_layout(cells: list[dict[str, str]], cols: list[str], width: int) -> _AsciiLayout:
    dims = [c for c in cols if c in MAIN_DIMENSIONS]
    minimum = {c: len(_ascii_label(c)) for c in cols}

    widths: dict[str, int] = {}
    if ID in cols:
        widths[ID] = minimum[ID]
    for col in dims[:-1]:
        widths[col] = minimum[col]
    if dims:
        widths[dims[-1]] = max([minimum[dims[-1]]] + _merged_widths(cells, dims))

    natural = {c: max([minimum[c]] + [len(escape(cell[c])) for cell in cells]) for c in cols if c not in widths}
    if TYPE in natural:
        # The type column is never wrapped.
        widths[TYPE] = natural.pop(TYPE)

    # Other text columns can be wrapped, when the table is wider than `width`.
    separators = len(" | ") * (len(cols) - 1)
    fixed = sum(widths.values())
    budget = max(width, sum(minimum.values()) + separators) - separators - fixed
    if sum(natural.values()) <= budget:
        widths.update(natural)
    else:
        floor = {c: min(natural[c], max(minimum[c], WRAP_MIN_WIDTH)) for c in natural}
        widths.update(_shrink(natural, floor, budget))
    return _AsciiLayout(cols=cols, dims=dims, widths=widths)


def _merged_widths(cells: list[dict[str, str]], dims: list[str]) -> list[int]:
    """Widths of the last dimension column, that are needed to show merged values."""
    result = []
    last = len(dims) - 1
    for cell in cells:
        filled = [i for i, c in enumerate(dims) if cell[c]]
        if len(filled) == 1:
            i = filled[0]
            result.append(len(escape(cell[dims[i]])) - _DIM_STEP * (last - i))
        elif len(filled) > 1 and cell[dims[last]]:
            result.append(len(escape(cell[dims[last]])))
    return result


def _shrink(
    natural: dict[str, int],
    floor: dict[str, int],
    budget: int,
) -> dict[str, int]:
    """Shrink the widest columns, so that all of them together fit into `budget`.

    A column is never shrunk below its `floor`. Columns, that are narrower than
    the widest ones, keep their natural width.
    """

    def widths(cap: int) -> dict[str, int]:
        return {c: min(natural[c], max(cap, floor[c])) for c in natural}

    if sum(widths(0).values()) > budget:
        return dict(floor)

    low, high = 0, max(natural.values())
    while low < high:
        middle = (low + high + 1) // 2
        if sum(widths(middle).values()) <= budget:
            low = middle
        else:
            high = middle - 1

    result = widths(low)
    spare = budget - sum(result.values())
    for c in natural:
        if spare <= 0:
            break
        if result[c] < natural[c]:
            result[c] += 1
            spare -= 1
    return result


def _ascii_header(layout: _AsciiLayout) -> str:
    cells = [_ascii_label(c).ljust(layout.widths[c]) for c in layout.cols]
    return " | ".join(cells).rstrip()


def _ascii_row(cell: dict[str, str], layout: _AsciiLayout) -> list[str]:
    """Render a row, returns one line, or more lines when the row is wrapped."""
    widths = layout.widths
    pieces = {c: wrap(cell[c], widths[c]) for c in layout.cols if c not in layout.dims and c != ID}
    lines = max([len(p) for p in pieces.values()] + [1])

    # Each segment is a list of texts, one text for each line of the row.
    segments: list[list[str]] = []
    if ID in layout.cols:
        # Identifiers are shown shortened, only the first two characters.
        segments.append([escape(cell[ID][:2].strip()).ljust(widths[ID])] + [" " * widths[ID]] * (lines - 1))

    filled = [i for i, c in enumerate(layout.dims) if cell[c]]
    if len(filled) > 1:
        # Values in several dimensions, they can not be merged.
        for c in layout.dims:
            segments.append(_ascii_segment(escape(cell[c]), widths[c], lines))
    else:
        first = filled[0] if filled else len(layout.dims)
        for c in layout.dims[:first]:
            segments.append(_ascii_segment("", widths[c], lines))
        if filled:
            span = layout.dims[first:]
            size = sum(widths[c] for c in span) + len(" | ") * (len(span) - 1)
            segments.append(_ascii_segment(escape(cell[span[0]]), size, lines))

    for c in layout.cols:
        if c in layout.dims or c == ID:
            continue
        texts = [piece.ljust(widths[c]) for piece in pieces[c]]
        texts += [" " * widths[c]] * (lines - len(texts))
        segments.append(texts)

    result = []
    for n in range(lines):
        separator = " | " if n == 0 else " : "
        line = separator.join(segment[n] for segment in segments).rstrip()
        if n < lines - 1:
            line += " \\"
        result.append(line)
    return result


def _ascii_segment(text: str, size: int, lines: int) -> list[str]:
    return [text.ljust(size)] + [" " * size] * (lines - 1)


SHORT_NAMES = {
    "d": "dataset",
    "r": "resource",
    "b": "base",
    "m": "model",
    "p": "property",
    "t": "type",
}


def normalizes_columns(
    cols: list[str],
    *,
    check_column_names: bool = True,
) -> list[ManifestColumn]:
    result: list[ManifestColumn] = []
    unknown: list[str] = []
    invalid: list[str] = []
    for col in cols:
        col = col or ""
        col = col.strip().lower()
        col = SHORT_NAMES.get(col, col)
        col = cast(ManifestColumn, col)
        if col not in MANIFEST_COLUMNS:
            unknown.append(col)
        else:
            if unknown:
                result += unknown
                invalid += unknown
                unknown = []
            result.append(col)
    if check_column_names and invalid:
        if len(invalid) == 1:
            raise PropertyNotFound(property=invalid[0])
        else:
            raise MultipleErrors(PropertyNotFound(property=col) for col in invalid)
    return result


def write_tabular_manifest(
    context: Context,
    path: str,
    rows: Manifest | Iterable[ManifestRow] | None = None,
    cols: list[ManifestColumn] = None,
) -> None:
    requested = cols
    cols = cols or DATASET

    if rows is None:
        rows = []
    elif isinstance(rows, Manifest):
        rows = datasets_to_tabular(context, rows)

    rows = ({c: row[c] for c in cols} for row in rows)
    if path.endswith(".csv"):
        write_csv(pathlib.Path(path), rows, cols)
    elif path.endswith(".xlsx"):
        write_xlsx(pathlib.Path(path), rows, cols)
    elif path.endswith(".txt"):
        # Without `cols` the ASCII table shows only the columns that have values.
        table = render_tabular_manifest_rows(rows, requested)
        pathlib.Path(path).write_text(table, encoding="utf-8")
    else:
        raise ValueError(f"Unknown tabular manifest format {path!r}.")


def write_csv(
    path: pathlib.Path,
    rows: Iterator[ManifestRow],
    cols: list[ManifestColumn],
) -> None:
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=cols)
        writer.writeheader()
        writer.writerows(rows)


def write_xlsx(
    path: Any,
    rows: Iterator[ManifestRow],
    cols: list[ManifestColumn],
) -> None:
    workbook = xlsxwriter.Workbook(
        path,
        {
            "in_memory": True,
            "strings_to_formulas": False,
            "strings_to_urls": False,
        },
    )

    bold = workbook.add_format({"bold": True})

    formats = {
        "id": workbook.add_format(
            {
                "align": "right",
                "valign": "top",
            }
        ),
        "dataset": workbook.add_format(
            {
                "bold": True,
                "valign": "top",
                "font_color": "#127622",
            }
        ),
        "resource": workbook.add_format(
            {
                "valign": "top",
            }
        ),
        "base": workbook.add_format(
            {
                "valign": "top",
            }
        ),
        "model": workbook.add_format(
            {
                "bold": True,
                "valign": "top",
                "font_color": "#127622",
            }
        ),
        "property": workbook.add_format(
            {
                "valign": "top",
                "font_color": "#127622",
            }
        ),
        "type": workbook.add_format(
            {
                "valign": "top",
            }
        ),
        "ref": workbook.add_format(
            {
                "valign": "top",
                "font_color": "#127622",
            }
        ),
        "source": workbook.add_format(
            {
                "valign": "top",
                "font_color": "#c9211e",
            }
        ),
        "prepare": workbook.add_format(
            {
                "valign": "top",
                "font_color": "#c9211e",
            }
        ),
        "level": workbook.add_format(
            {
                "valign": "top",
            }
        ),
        "access": workbook.add_format(
            {
                "valign": "top",
            }
        ),
        "uri": workbook.add_format(
            {
                "valign": "top",
                "font_color": "#284f80",
            }
        ),
        "title": workbook.add_format(
            {
                "valign": "top",
                "text_wrap": True,
            }
        ),
        "description": workbook.add_format(
            {
                "valign": "top",
                "text_wrap": True,
            }
        ),
    }

    sheet = workbook.add_worksheet()
    sheet.freeze_panes(1, 0)  # Freeze the first row.

    sheet.set_column("A:E", 2)  # id, d, r, b, m
    sheet.set_column("F:F", 20)  # property
    sheet.set_column("I:J", 20)  # source, prepare
    sheet.set_column("N:N", 20)  # title
    sheet.set_column("O:O", 30)  # description

    for j, col in enumerate(cols):
        sheet.write(0, j, col, bold)

    for i, row in enumerate(rows, 1):
        for j, col in enumerate(cols):
            val = row[col]
            fmt = formats.get(col)
            sheet.write(i, j, val, fmt)

    workbook.close()


def _get_state_obj(reader: TabularReader) -> TabularReader | None:
    if reader is None or reader.name == "/":
        return None
    else:
        return reader


def get_resources_without_models(dataset: Dataset) -> list[Resource]:
    return [resource for resource in dataset.resources.values() if not resource.models]
