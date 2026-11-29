"""Public API of Spinta as a library (section 3 of `.tmp/specs/exchange.md`).

Other packages import only from this module. Every name they need is in
`__all__`. Everything else under `spinta` is internal.

Implemented so far: `Spinta.version`, `Spinta.copy` (CSV, ASCII and XLSX
sources to `simple`; `simple` to `simple`, `csv`, `xlsx`, `ascii`, `mermaid`,
`rdf` and `jsonld`), `Spinta.check` (link and check, without a backend) and
`Spinta.errors`. Rendered outputs are built from the loaded nodes, with the
same writers as `spinta copy` (D14). An option that an output does not take
raises `ValueError`, and an option not implemented yet raises
`NotImplementedError`, so a caller never gets a silently ignored option.
"""

from __future__ import annotations

import copy
import csv
import io
import json
import os
import threading
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import IO, Any, Literal, get_args

from spinta import commands
from spinta.core.config import Path as ConfigPath
from spinta.core.config import RawConfig
from spinta.core.enums import Access
from spinta.exceptions import BaseError, DefaultBaseNotFound
from spinta.manifests.jsonld.writer import render_jsonld_manifest
from spinta.manifests.mermaid.helpers import write_mermaid_manifest
from spinta.manifests.rdf.writer import render_rdf_manifest
from spinta.manifests.simple.bases import DefaultBases, default_models, visibility_scope, with_default_base_elements
from spinta.manifests.simple.check import LoadedDocument, _with_errors, check_document, load_document, with_implied
from spinta.manifests.simple.errors import element_in_context, index_of_line, manifest_error, read_error
from spinta.manifests.simple.from_tabular import tabular_to_simple
from spinta.manifests.simple.helpers import check_format
from spinta.manifests.simple.implied import node_access, with_implied_cells
from spinta.manifests.simple.include import include_documents
from spinta.manifests.simple.merge import merge_documents
from spinta.manifests.simple.prefixes import scope_manifest_prefixes
from spinta.manifests.simple.schema import validate_document
from spinta.manifests.simple.table import table_rows
from spinta.manifests.simple.types import (
    ELEMENT_TYPES,
    FORMAT_VERSION,
    MANIFEST_TYPE,
    SPINTA_KEY,
    ElementRef,
    ManifestError,
    SimpleManifest,
    SimpleManifestError,
)
from spinta.manifests.tabular.constants import DATASET
from spinta.manifests.tabular.helpers import (
    _read_ascii_tabular_manifest,
    _read_tabular_manifest_rows,
    _read_xlsx_manifest,
    added_prefix_rows,
    datasets_to_tabular,
    downgrade_rows,
    inherited_uris,
    normalizes_columns,
    render_tabular_manifest_rows,
    write_xlsx,
)
from spinta.naming.helpers import reformat_names
from spinta.utils.enums import get_enum_by_name

ReadFormat = Literal["csv", "ascii", "xlsx", "gsheets", "xml", "json", "xsd", "rdf", "sql", "openapi", "simple"]
WriteFormat = Literal["csv", "ascii", "xlsx", "mermaid", "rdf", "simple", "jsonld"]
RawSource = str | os.PathLike | bytes | IO
Manifests = SimpleManifest | Sequence[SimpleManifest]

__all__ = [
    "ELEMENT_TYPES",
    "FORMAT_VERSION",
    "ElementRef",
    "ManifestError",
    "Manifests",
    "RawSource",
    "ReadFormat",
    "SimpleManifest",
    "SimpleManifestError",
    "Spinta",
    "WriteFormat",
]

# Formats that are implemented. The rest are refused.
_IMPLEMENTED_READ = frozenset({"csv", "ascii", "xlsx", "simple"})

# The options of 3.1 that each output takes. Any other value of an option raises.
_OUTPUT_OPTIONS: dict[str, frozenset[str]] = {
    "ascii": frozenset(
        {"source", "access", "columns", "order_by", "format_names", "rename_duplicates", "implied", "dataset"}
    ),
    "csv": frozenset({"source", "access", "order_by", "format_names", "rename_duplicates", "implied", "dataset"}),
    "xlsx": frozenset({"source", "access", "order_by", "format_names", "rename_duplicates", "implied", "dataset"}),
    "mermaid": frozenset({"dataset", "format_names", "rename_duplicates"}),
    "rdf": frozenset({"access", "dataset", "format_names", "rename_duplicates"}),
    "jsonld": frozenset({"dataset", "model"}),
    "simple": frozenset({"dataset"}),
}
_RENAMES = frozenset({"format_names", "rename_duplicates"})
# The outputs where `dataset` is the dataset of the copy, which `base` and `include` apply to (`-d`). It is not a filter
# of the output, and it needs `base` or `include`. In the other outputs it selects the models that are written.
_SCOPED_BY_DATASET = frozenset({"ascii", "csv", "xlsx", "simple"})
_DEFAULTS: dict[str, Any] = {
    "source": True,
    "access": "private",
    "dataset": None,
    "columns": None,
    "order_by": None,
    "format_names": False,
    "rename_duplicates": False,
    "implied": False,
    "model": None,
}


@dataclass
class _CopyRun:
    """The result of a copy, and the errors it reports (3.5).

    `output` is what `copy` returns, `None` when a table could not be written.
    `reports` are the errors of the run, in order, each with whether it was raised
    by the reader. `stop` is the exception of the error that stopped the run.
    `copy` raises `stop` when there is no `on_error`, and the run is a table that
    was not written, or a table with a row that the reader could not read (`raises`).
    """

    output: Any
    reports: list[tuple[ManifestError, bool]]
    stop: Exception | None
    raises: bool = False


class Spinta:
    """Spinta with its configuration and one context.

    Options are config keys, given by the caller only. No file, `.env` or
    environment variable is read (D15). `uri` is the only option (10.15): the
    base of the IRIs that the outputs build, as `SPINTA_URI` is for the CLI.
    Any other option raises `ValueError`; `config` names files and is always
    refused.

    One instance is safe for threads: `copy` and `errors` take `self._lock`,
    so the calls run one after another.
    """

    def __init__(self, **options: Any) -> None:
        if "config" in options:
            raise ValueError("`config` names files, which only the CLI reads (3.6). Pass config keys instead.")
        rc = _package_config()
        if "uri" in options:
            uri = options.pop("uri")
            if not isinstance(uri, str):
                raise ValueError(f"`uri` takes a string, such as `https://data.gov.lt`, not {type(uri).__name__}.")
            rc = rc.fork({"uri": uri})
        if options:
            names = ", ".join(sorted(options))
            raise ValueError(f"Unknown option(s): {names}. The only option is `uri`.")
        self._lock = threading.RLock()
        self._rc = rc

    @classmethod
    def _from_context(cls, context: Any) -> Spinta:
        """A `Spinta` with the configuration of a CLI context (3.6, point 6).

        Not in `__all__`: only the CLI uses it. It keeps the configuration of
        `context` (`.env`, `spinta.yml`, `SPINTA_*`), but not its logging. The
        CLI's own config load sets logging up, once per run.
        """
        spinta = cls.__new__(cls)
        spinta._lock = threading.RLock()
        spinta._rc = context.get("rc").fork({"setup_logging": False})
        return spinta

    @property
    def version(self) -> str:
        """Running Spinta version, as `spinta --version` prints it."""
        import spinta

        return spinta.__version__

    def copy(
        self,
        manifest: Manifests | RawSource,
        format: ReadFormat | WriteFormat | None = None,
        *,
        source: bool = True,
        access: str = "private",
        dataset: str | None = None,
        model: str | None = None,
        columns: Sequence[str] | None = None,
        order_by: str | None = None,
        include: Sequence[SimpleManifest] = (),
        base: Sequence[SimpleManifest | str | os.PathLike] = (),
        base_visibility: Sequence[str] | None = None,
        format_names: bool = False,
        rename_duplicates: bool = False,
        implied: bool = False,
        on_error: Callable[[ManifestError, bool], None] | None = None,
    ) -> SimpleManifest | str | bytes | None:
        """Read a raw source to `simple`, or write a `simple` document (3.1).

        A raw source (a path, bytes or an open file) is always read to a
        `simple` manifest. A `simple` manifest, or a list of them, is written
        in `format`, `simple` by default. A list is merged first.

        `include` is a list of `simple` documents whose elements the references
        of `manifest` need (3.2). Only the targets of the references are kept,
        with their parent chain, the prefixes of their CURIEs and the items of
        their enums; they are merged after `manifest`. In a `simple` result they
        have no `index`, and keep their `given` and `implied`. Pruning does not link
        or load anything.

        `base` is a list of default base manifests, paths or `simple` documents
        (`spinta copy -b`). A model that has no base is matched to the one model
        of the same name, without its dataset, in them: the match is written as
        the model's base. No match, or more than one, is a `DefaultBaseNotFound`
        error of the model, and the model is written without a base. `base_visibility`
        names the visibilities (`public`, `package`, `protected`, `private`) of the
        models that must match; the others get no error. `None` is all of them.
        The matched base models are written with the document, as the targets of its base elements (`include` keeps
        them), so the output reads back with its bases. The base manifests are not written otherwise.

        `dataset`, for a table or `simple` result with `base` or `include`, is the dataset of the copy: only its models
        are matched to a default base, and only the references of its elements are included. The other models get no
        base and no error, and their references are not followed. The output keeps every model. The dataset must be a
        dataset of `manifest`. Without `base` or `include` the option raises.

        A value that a model or a property does not set (`status`, `visibility`,
        `access`, `uri`, `eli`, `title`, `description`) is inherited from its
        nearest base that sets it, see `spinta.manifests.inherit`. Datasets and
        resources are not inherited. A `simple` result keeps
        `given` and fills in `implied`; an RDF or Mermaid result writes the
        inherited values as if they were given. A table (`csv`, `xlsx`, `ascii`) has the rows of the input, with
        the `given` cells only, so an inherited value or a downgrade (3.4) is not in it.

        `implied` (a table result only: `csv`, `xlsx`, `ascii`) writes the `implied` value of a `title`,
        `description`, `eli`, `status`, `visibility` or `access` cell that has no given value. A given value is
        kept. For a model, it also writes the uri that the model inherits from its base, when it has no given
        `uri`; the URI that `implied` derives is not written. A table with `base` keeps the base model in its rows, so
        the uri is inherited when it is read back. A `type` or `ref` that was downgraded (3.4) keeps its given
        cell, and the downgrade is written as an `update(...)` comment row after the element. A table without
        `implied` has the given values only, so it reads back as given.
        It is refused with `base`: the `implied` of a document is the one it was written with.

        Errors do not raise. Each error of the run is passed to `on_error(error,
        raised)`, in order: the errors stored in a `simple` result, or the errors
        found while writing a table. A row that cannot be read is reported, and
        the table is still written: its element is kept with its errors. Only a
        link error that raises stops a table: then nothing is written and the
        result is `None`. `raised` is true for the read error that the reader
        raised, the one that `spinta copy` exits with status 1 for. A row that
        makes no element (a prefix without a name, for example) is reported, not
        raised, and the table is still written. Without `on_error` the error
        that stopped the table, or the read error that the reader raised, is
        raised instead, as `spinta copy` did (3.5, rule 4).

        `jsonld` writes the JSON-LD context documents of the manifest (10.13, 10.15), as canonical JSON. Each key of
        the result is a model name, and each value is that model's context document. `dataset` limits the models to
        one dataset. `model` writes one model: its context document itself, not the object, so it can be hosted as
        `{uri}/context/{model path}.jsonld`. A `protected` or `private` model has no context, and an unknown model, or
        one outside `dataset`, raises `ValueError`. The IRIs of the contexts are the `uri` of `Spinta(uri=...)`, as
        the `implied.uri` values of the same call.
        """
        run = self._copy_run(
            manifest,
            format,
            source=source,
            access=access,
            dataset=dataset,
            model=model,
            columns=columns,
            order_by=order_by,
            include=include,
            base=base,
            base_visibility=base_visibility,
            format_names=format_names,
            rename_duplicates=rename_duplicates,
            implied=implied,
        )
        return _report(run, on_error)

    def _copy_run(
        self,
        manifest: Manifests | RawSource,
        format: str | None,
        *,
        source: bool,
        access: str | Access,
        dataset: str | None,
        model: str | None,
        columns: Sequence[str] | None,
        order_by: str | None,
        include: Sequence[SimpleManifest],
        base: Sequence[SimpleManifest | str | os.PathLike],
        base_visibility: Sequence[str] | None,
        format_names: bool,
        rename_duplicates: bool,
        implied: bool,
    ) -> _CopyRun:
        """`copy`, with its errors and the error that stopped it (see `_CopyRun`)."""
        with self._lock:
            options = _copy_options(
                source, access, dataset, columns, order_by, format_names, rename_duplicates, implied, model
            )
            if not _is_document(manifest):
                # A raw source is read to `simple`. Renaming happens in the read, so it is allowed (3.1).
                scoped = bool(base or include)
                _refuse_output_options("simple", {**options, "rename_duplicates": False}, scoped=scoped)
                _refuse_implied_with_base(options, base)
                bases = self._default_bases(base, base_visibility)
                doc, stop = self._read_with_stop(manifest, format, rename_duplicates=rename_duplicates)
                if bases is not None:
                    return self._matched_with_include([doc], include, stop, bases, options["dataset"])[0]
                return self._simple_run(self._combined([doc], include, options["dataset"]), stop, bases)
            fmt = format or "simple"
            # The output is checked before any base is read, so a refused option raises before anything is loaded.
            _check_output_format(fmt)
            _refuse_output_options(fmt, options, scoped=bool(base or include))
            _refuse_implied_with_base(options, base)
            docs = _checked_documents(manifest)
            bases = self._default_bases(base, base_visibility)
            return self._write_docs(docs, fmt, options, stop=None, bases=bases, include=include)

    def _copy_files(
        self,
        files: Sequence[tuple[str, str | None]],
        format: str,
        *,
        source: bool = True,
        access: str = "private",
        dataset: str | None = None,
        model: str | None = None,
        columns: Sequence[str] | None = None,
        order_by: str | None = None,
        format_names: bool = False,
        rename_duplicates: bool = False,
        implied: bool = False,
        base: Sequence[SimpleManifest | str | os.PathLike] = (),
        base_visibility: Sequence[str] | None = None,
        include: Sequence[SimpleManifest] = (),
        on_error: Callable[[ManifestError, bool], None] | None = None,
    ) -> Any:
        """`spinta copy FILE... -o OUTPUT`: each file is read to `simple` (3.5, rule 2), then the documents are written.

        `files` are `(path, input format)` pairs; a `None` format is detected from the path. A row that cannot
        be read is reported as raised, and the table is written all the same (3.5, rule 4). A `simple` output keeps
        every element (4.10), so it is written with its errors. `base` is the `-b` default bases, see `copy`.
        """
        with self._lock:
            options = _copy_checked(
                format,
                scoped=bool(base or include),
                source=source,
                access=access,
                dataset=dataset,
                model=model,
                columns=columns,
                order_by=order_by,
                format_names=format_names,
                rename_duplicates=rename_duplicates,
                implied=implied,
            )
            _refuse_implied_with_base(options, base)
            bases = self._default_bases(base, base_visibility)
            reads = [self._read_with_stop(path, fmt, rename_duplicates=rename_duplicates) for path, fmt in files]
            stop = next((error for _, error in reads if error is not None), None)
            docs = [doc for doc, _ in reads]
            if options["implied"] and len(docs) > 1:
                # Several inputs are one manifest: their `implied` is derived for the merged set, as `copy` to
                # `simple` derives it (3.1). A `base` of one input is then seen by the others.
                docs = [self._simple_run(self._combined(docs, ()), None).output]
            elif options["implied"]:
                # A raw input has no `implied` stored with it. It gets the one that `copy` to `simple` gives it (4.6),
                # so `--implied` gives the same table from the input and from its `simple` document.
                docs = [
                    doc if (fmt or _detect_format(path)) == "simple" else self._simple_run(doc, None).output
                    for doc, (path, fmt) in zip(docs, files)
                ]
            run = self._write_docs(docs, format, options, stop, bases=bases, include=include)
            if stop is not None and format != "simple":
                # The reader stopped at a row or a file, but the table is written all the same (3.5, rule 4).
                run = _with_read_stop(run, stop)
            return _report(run, on_error)

    def _write_docs(
        self,
        docs: list[SimpleManifest],
        fmt: str,
        options: dict[str, Any],
        stop: Exception | None,
        bases: DefaultBases | None = None,
        include: Sequence[SimpleManifest] = (),
    ) -> _CopyRun:
        """Write `docs` as one document (3.1), in `fmt`. `options` are checked by `_refuse_output_options`."""
        _check_output_format(fmt)
        _refuse_output_options(fmt, options, scoped=bases is not None or bool(include))
        # `dataset` scopes the bases and the includes only in a table or `simple` result. In the others it selects the
        # models that are written.
        scope = options["dataset"] if fmt in _SCOPED_BY_DATASET else None
        if bases is not None:
            # The default bases match the models of `docs` only (3.1). The included elements get no base of their own.
            run, bases = self._matched_with_include(docs, include, stop if fmt == "simple" else None, bases, scope)
            if fmt == "simple":
                return run
            doc = run.output
        else:
            doc = self._combined(docs, include, scope)
            if fmt == "simple":
                return self._simple_run(doc, stop, bases)
        # The `implied` a document has is the one it was written with, unless this run merges documents or has
        # default bases that it did not have (see `_given_table`).
        keep_implied = len(docs) == 1 and bases is None
        return self._render(
            doc, fmt, bases, keep_implied=keep_implied, **{name: options[name] for name in _RENDER_OPTIONS}
        )

    def _matched_with_include(
        self,
        docs: list[SimpleManifest],
        include: Sequence[SimpleManifest],
        stop: Exception | None,
        bases: DefaultBases,
        dataset: str | None = None,
    ) -> tuple[_CopyRun, DefaultBases]:
        """`docs` with `include`, as a `simple` result, and the default bases that match it (3.1, 3.2).

        The default bases match the models of `docs` before `include` adds the targets of their references. So the
        base element of a match is in the document that `include` keeps from, and the included elements get no default
        base of their own. One call then gives what two calls give.

        The base models of the matches are included too, from the base manifests: `include` keeps only the targets of
        the base elements, so the base reads back, and its inherited values are kept (3.2).

        With `dataset` (`-d`), only the models of that dataset are matched, and only their references are included. The
        other models get no base and no error (3.1, 3.2).

        The returned bases are the ones to render with: a table is rendered from the document, and its errors are found
        again by that render, so every unmatched model is reported once more there (see `_render`).
        """
        main_doc = self._combined(docs, (), dataset)
        # Only the rows of `docs` match: an included model has no `index` (3.2), so it is no match, and it gets no
        # error. The matched models are matched again by the second run, so they keep their inherited values, and
        # the others keep the errors of the first run.
        main = _rows_only(bases, main_doc, dataset)
        matched = self._simple_run(main_doc, stop, main)
        again = main.restricted(_matched_models(matched.output))
        includes = [*include, *bases.documents]
        doc = _without_colliding_bases(self._combined([matched.output], includes, dataset), again.only or frozenset())
        run = self._simple_run(doc, stop, again, matched=matched.output)
        return run, main

    def _combined(
        self, docs: list[SimpleManifest], include: Sequence[SimpleManifest], dataset: str | None = None
    ) -> SimpleManifest:
        """The documents as one (3.1), with the elements of `include` that they need (3.2).

        The included elements have no `index` (4.2), see `spinta.manifests.simple.include`. With `dataset` (`-d`) only
        the references of that dataset are followed, and it must be a dataset of `docs`.
        """
        doc = docs[0] if len(docs) == 1 else merge_documents(docs, version=self.version)
        if dataset is not None and dataset not in doc.get("dataset", {}):
            raise ValueError(f"`dataset` {dataset!r} is not a dataset of the manifest (3.1).")
        return include_documents(doc, _included_documents(include), version=self.version, dataset=dataset).doc

    def _default_bases(
        self,
        base: Sequence[SimpleManifest | str | os.PathLike],
        base_visibility: Sequence[str] | None,
    ) -> DefaultBases | None:
        """The index of the default bases (`copy -b`), or `None` when there are none (3.1).

        Each base manifest is loaded only to list its models, in a context of its own. The index keeps
        names and keys, so the contexts are released once it is built.
        """
        if base is None:
            base = ()
        if isinstance(base, str | bytes | os.PathLike | dict) or not isinstance(base, Sequence):
            raise ValueError("`base` takes a list of manifests, not one manifest (3.1).")
        bases = list(base)
        if not bases:
            if base_visibility is not None:
                raise ValueError("`base_visibility` needs `base`: name the default base manifests too (3.1).")
            return None
        index = DefaultBases(scope=visibility_scope(base_visibility))
        for item in bases:
            doc = self._base_document(item)
            index.documents.append(copy.deepcopy(doc))
            loaded = load_document(self._rc, doc, check_names=None, strict_references=False)
            index.add(default_models(loaded.context, loaded.manifest))
        return index

    def _base_document(self, item: SimpleManifest | str | os.PathLike) -> SimpleManifest:
        """A default base given as a path, read by its format, or as a `simple` document (3.1)."""
        if isinstance(item, dict):
            return _checked_documents(item)[0]
        if isinstance(item, str | os.PathLike):
            doc, _ = self._read_with_stop(item, None)
            return doc
        raise ValueError(f"A default base is a path or a `simple` document, not {type(item).__name__} (3.1).")

    def _simple_run(
        self,
        doc: SimpleManifest,
        stop: Exception | None,
        bases: DefaultBases | None = None,
        *,
        matched: SimpleManifest | None = None,
    ) -> _CopyRun:
        """A `simple` result: `doc` with the link errors of this run stored on its elements (3.4, 4.10).

        `matched` is the result of a run that matched the default bases before `doc` was built (see `_write_docs`).
        Its `DefaultBaseNotFound` errors are kept, as this run does not match the bases again.

        The document is loaded as `check` loads it, without `strict_references`. So a reference that is not in
        the document is downgraded, and its element gets an `UnresolvedReference` warning, as the table outputs
        report it. The read errors are kept. A read that stopped does not remove the elements: the output keeps
        every element (4.10), so `stop` only marks the error that stopped the read. The included elements (3.2)
        have no `index`, and keep their `given`.
        """
        loaded = load_document(
            self._rc,
            doc,
            check_names=None,
            strict_references=False,
            default_bases=bases,
        )
        out = _with_errors(doc, loaded.log, loaded.collector.errors)
        out = with_implied(with_default_base_elements(out, loaded.context, loaded.manifest), loaded)
        if matched is not None:
            _carry_default_base_errors(out, matched)
        return _CopyRun(out, _simple_reports(out, stop), stop)

    def _render(
        self,
        doc: SimpleManifest,
        fmt: str,
        bases: DefaultBases | None = None,
        *,
        source: bool,
        access: str,
        dataset: str | None,
        columns: Sequence[str] | None,
        order_by: str | None,
        format_names: bool,
        rename_duplicates: bool,
        implied: bool = False,
        model: str | None = None,
        keep_implied: bool = False,
    ) -> _CopyRun:
        """Render `doc` from its nodes, with the writers that `spinta copy` uses (D14).

        The document is loaded as `check` loads it, with downgraded references
        (3.4). Names are not checked when they are renamed, as the CLI does.
        """
        loaded = load_document(
            self._rc,
            doc,
            check_names=False if (format_names or rename_duplicates) else None,
            strict_references=False,
            rename_duplicates=rename_duplicates,
            default_bases=bases,
        )
        # The read errors are reported, and none of them stops the table: a row that makes no element (a prefix without
        # a name, for example) has no node, and a row that cannot be read keeps its element, with its errors (3.5,
        # rule 4). They are the errors of the reader found again in this run, and the stored ones that it does not
        # find again (4.10), as `check` has them.
        reads = _stored_errors(_with_errors(doc, loaded.log, []))
        reports = [(error, False) for error in reads]
        stop = _link_stop(loaded)
        if stop is not None:
            # The nodes are only partly linked, so they cannot be written. The error that stopped the run is
            # returned, as the CLI raised it before (3.5).
            return _CopyRun(None, reports + [(_as_error(stop), True)], stop)

        context, manifest = loaded.context, loaded.manifest
        if format_names:
            reformat_names(context, manifest)

        acc = get_enum_by_name(Access, access)
        if fmt in ("csv", "xlsx", "ascii"):
            if format_names or rename_duplicates:
                # The renames are made on the nodes, so the rows are the nodes' (3.1).
                rows = list(
                    datasets_to_tabular(
                        context, manifest, external=source, access=acc, order_by=order_by, implied=implied
                    )
                )
            else:
                rows = _given_table(doc, loaded, acc, source, order_by, implied, keep_implied)
            if fmt == "ascii":
                cols = normalizes_columns(list(columns)) if columns else None
                output: Any = render_tabular_manifest_rows(rows, cols)
            elif fmt == "csv":
                output = _csv_bytes(rows)
            else:
                output = _xlsx_bytes(rows)
        elif fmt == "mermaid":
            output = write_mermaid_manifest(context, manifest, dataset, None)
        elif fmt == "jsonld":
            output = render_jsonld_manifest(context, manifest, dataset=dataset, model=model)
        else:
            output = render_rdf_manifest(context, manifest, access=acc, dataset=dataset)
        return _CopyRun(output, reports + [(manifest_error(e), False) for e in loaded.collector.errors], None)

    def check(
        self,
        manifest: Manifests,
        *,
        code: str | Sequence[str] | None = None,
        check_names: bool | None = None,
        strict_references: bool = True,
    ) -> list[ManifestError]:
        """Read, load, link and check a `simple` document, without a backend, and return its errors.

        Every phase reports its errors: the reader (rows that cannot be read), the load, the link and the
        check. All of them are collected, so the result has every error that can be found. Nothing is raised
        for the content of the document. The input is not changed. Each call loads the document into a new
        context, so calls do not see each other's nodes.

        The errors are in document order (4.1), each as `errors` stores it, except that `context` has `type`
        first and then `manifest`: the name the input has for the file the error is about (4.3), when it is
        known. `code` keeps only the errors whose `code` is in it: a string is one code, a list or tuple is
        several, and `None` keeps all. A list is checked as one document: it is merged first (3.1).
        `check_names=None` keeps the configured value. `strict_references` makes an unresolved reference an
        error; otherwise it is a warning (3.4).
        """
        errors, _ = self._check_errors(
            manifest,
            code=code,
            check_names=check_names,
            strict_references=strict_references,
        )
        return errors

    def _check_errors(
        self,
        manifest: Manifests,
        *,
        code: str | Sequence[str] | None = None,
        check_names: bool | None = None,
        strict_references: bool = True,
    ) -> tuple[list[ManifestError], bool]:
        """`check`, and whether the run stopped on an error (see `check_document`). The CLI uses the flag for its
        exit status (3.5)."""
        doc, failed = self._check(manifest, check_names=check_names, strict_references=strict_references)
        # The input is not changed by the check, so its sources are the ones it had (after `_check` validated it).
        sources = _sources(_documents(manifest))
        errors = _filter_codes(_stored_errors(doc), _codes(code))
        return [_located(error, sources.of(error)) for error in errors], failed

    def _check_document(
        self,
        manifest: Manifests,
        *,
        check_names: bool | None = None,
        strict_references: bool = True,
    ) -> SimpleManifest:
        """The document of `check`, with the errors of each element set (4.10). Not in the API: `check` returns
        the errors, and `errors` reads them from a document, which tests use."""
        doc, _ = self._check(manifest, check_names=check_names, strict_references=strict_references)
        return doc

    def _check(
        self,
        manifest: Manifests,
        *,
        check_names: bool | None = None,
        strict_references: bool = True,
    ) -> tuple[SimpleManifest, bool]:
        """`check`, and whether the run raised an error (see `check_document`). The CLI uses the flag for its
        exit status (3.5)."""
        with self._lock:
            docs = _checked_documents(manifest)
            doc = docs[0] if len(docs) == 1 else merge_documents(docs, version=self.version)
            return check_document(
                self._rc,
                doc,
                check_names=check_names,
                strict_references=strict_references,
            )

    def errors(
        self,
        manifest: Manifests,
        code: str | Sequence[str] | None = None,
    ) -> list[ManifestError]:
        """The errors that a `simple` document stores (3.3, 4.10).

        The errors of every element come in document order (4.1). The errors
        that belong to no element are on its `manifest`. Nothing is linked or
        checked.
        """
        with self._lock:
            docs = _documents(manifest)
            for doc in docs:
                validate_document(doc)
            found: list[ManifestError] = []
            for doc in docs:
                found.extend(_stored_errors(doc))
            return _filter_codes(found, _codes(code))

    def _read_with_stop(
        self,
        source: RawSource,
        format: str | None,
        *,
        rename_duplicates: bool = False,
    ) -> tuple[SimpleManifest, Exception | None]:
        """A raw source read to `simple`, and the error that stopped the read, if any (3.5).

        A table row that cannot be read is stored in the document, so the read
        goes on. The CLI stops at it, as it did before: the first error the
        reader raises is returned, with the same type and message.
        """
        # A path is opened by the reader. Bytes and open files are read here:
        # `text` for the text formats, `data` for XLSX.
        text: str | None = None
        data: bytes | None = None
        if isinstance(source, str | os.PathLike):
            name = os.fspath(source)
            fmt = format or _detect_format(name)
        elif isinstance(source, bytes | bytearray) or hasattr(source, "read"):
            if format is None:
                raise ValueError("`format` is required for bytes and open files (3.1).")
            name = "<memory>"
            fmt = format
            raw = source if isinstance(source, bytes | bytearray) else source.read()
            if isinstance(raw, str):
                text = raw
            elif fmt == "xlsx":
                data = bytes(raw)
            else:
                text = bytes(raw).decode("utf-8-sig")
        else:
            raise ValueError(f"Unsupported source {type(source).__name__}; expected a path, bytes or an open file.")

        _check_input_format(fmt)

        if fmt == "simple":
            if text is None:
                with open(name, encoding="utf-8") as f:
                    text = f.read()
            doc = _parse_json(text, name)
            check_format(doc)
            validate_document(doc)
            return scope_manifest_prefixes(doc), None

        doc = scope_manifest_prefixes(
            tabular_to_simple(
                _tabular_rows(fmt, name, text, data),
                type=fmt,
                version=self.version,
                source=name,
                rename_duplicates=rename_duplicates,
            )
        )
        if not _stored_errors(doc):
            return doc, None
        return doc, _first_read_error(fmt, name, text, data, rename_duplicates=rename_duplicates)


def _included_documents(include: Sequence[SimpleManifest]) -> list[SimpleManifest]:
    """The included documents, checked as the main documents are (3.2). A file is read by the caller first."""
    if isinstance(include, str | bytes | os.PathLike | dict) or not isinstance(include, Sequence):
        raise ValueError("`include` takes a list of `simple` documents, not one document (3.2).")
    docs = []
    for item in include:
        if not isinstance(item, dict):
            raise ValueError(
                f"An included manifest is a `simple` document, not {type(item).__name__}. "
                "Read a file with `copy` first, as `spinta copy -i` does (3.2)."
            )
        validate_document(item)
        check_format(item)
        docs.append(scope_manifest_prefixes(item))
    return docs


def _package_config() -> RawConfig:
    """The package defaults, with logging off and an in-memory keymap (3.6).

    Only `spinta/config.py` is read. No config file, `.env` or environment
    variable, and no directory is created.
    """
    rc = RawConfig()
    rc.read([ConfigPath("spinta", "spinta.config:CONFIG")])
    return rc.fork(
        {
            "setup_logging": False,
            "keymaps.default": {"type": "sqlalchemy", "dsn": "sqlite://"},
        }
    )


def _is_document(manifest: Any) -> bool:
    return isinstance(manifest, dict | list | tuple)


def _documents(manifest: Any) -> list[SimpleManifest]:
    if isinstance(manifest, dict):
        return [manifest]
    if isinstance(manifest, list | tuple):
        return list(manifest)
    raise ValueError("Expected a simple manifest or a list of them (3.1).")


def _checked_documents(manifest: Any) -> list[SimpleManifest]:
    docs = _documents(manifest)
    if len(docs) == 0:
        raise ValueError("An empty list of manifests has nothing to check.")
    for doc in docs:
        validate_document(doc)
        check_format(doc)
    return [scope_manifest_prefixes(doc) for doc in docs]


def _rows_only(bases: DefaultBases, doc: SimpleManifest, dataset: str | None = None) -> DefaultBases:
    """`bases`, for the models of `doc` that are its rows (`index` is set). Included models are not matched (3.2).

    With `dataset` (`-d`), only the rows of that dataset are matched.
    """
    return bases.restricted(
        path
        for path, element in doc.get("model", {}).items()
        if element["index"] is not None and (dataset is None or _dataset_of(element) == dataset)
    )


def _dataset_of(element: dict[str, Any]) -> str | None:
    """The dataset that a model element is in, by its parent. `None` for a model without one."""
    parent = element.get("parent")
    return parent["path"] if parent is not None and parent["type"] == "dataset" else None


def _without_colliding_bases(doc: SimpleManifest, matched: frozenset[str]) -> SimpleManifest:
    """`doc`, without the default base elements that name a model of its rows (3.2).

    A base element names its model by path, and the loader links it to the model of that path. When that model is a
    row of the document, a dataset that is its own base, the link would go to the model itself. Such a base is left
    out, so the model is matched to its default base again, as in the first run. The bases that the models give
    themselves, and the other base elements, are kept. `doc` is returned as it is when there is none to leave out.
    """
    models = doc.get("model", {})
    bases = doc.get("base", {})
    collide = {
        element["base"]
        for path, element in models.items()
        if path in matched
        and element.get("base") in bases
        and (element.get("implied") or {}).get("base") in models
        and models[element["implied"]["base"]]["index"] is not None
    }
    if not collide:
        return doc
    out = copy.deepcopy(doc)
    for element in out["model"].values():
        if element.get("base") in collide:
            element["base"] = None
    for key in collide:
        out["base"].pop(key, None)
    return out


def _matched_models(doc: SimpleManifest) -> list[str]:
    """The paths of the models of `doc` that a default base matched: their `base` is a default base element (4.2)."""
    bases = doc.get("base", {})
    return [
        path
        for path, element in doc.get("model", {}).items()
        if element.get("base") in bases and bases[element["base"]].get("index") is None
    ]


def _carry_default_base_errors(doc: SimpleManifest, matched: SimpleManifest) -> None:
    """Add to the elements of `doc` the `DefaultBaseNotFound` errors that `matched` stores on the same elements (3.1).

    Changes `doc` in place. Only the default-base match makes this error, and it runs on `matched` alone.
    """
    code = DefaultBaseNotFound.__name__
    for type_, elements in matched.items():
        if type_ == SPINTA_KEY or type_ not in doc:
            continue
        for path, element in elements.items():
            found = [error for error in element["errors"] if error["code"] == code]
            if found and path in doc[type_]:
                doc[type_][path]["errors"].extend(found)


def _stored_errors(doc: SimpleManifest) -> list[ManifestError]:
    """The errors of every element of `doc`, in document order (4.10). A manifest holds the errors of its input."""
    found: list[ManifestError] = []
    for type_, elements in doc.items():
        if type_ != SPINTA_KEY:
            for element in elements.values():
                found.extend(element["errors"])
    return found


def _tabular_rows(fmt: str, name: str, text: str | None, data: bytes | None):
    if fmt == "xlsx":
        return _xlsx_rows(name, data, text)
    if fmt == "csv":
        return _csv_rows(name, text)
    return _ascii_rows(name, text)


def _first_read_error(
    fmt: str,
    name: str,
    text: str | None,
    data: bytes | None,
    *,
    rename_duplicates: bool,
) -> Exception | None:
    """The error that the reader raises for the first bad row, as it raised them before `log` (3.5)."""
    try:
        for _ in _read_tabular_manifest_rows(
            name, _tabular_rows(fmt, name, text, data), rename_duplicates=rename_duplicates
        ):
            pass
    except Exception as e:
        return e
    return None


def _link_stop(loaded: LoadedDocument) -> Exception | None:
    """The link error that stopped a rendered run (3.5). Its nodes are only partly linked, so the table is not written."""
    if loaded.collector.raised:
        return loaded.collector.raised[0]
    return None


def _with_read_stop(run: _CopyRun, stop: Exception) -> _CopyRun:
    """`run` with the error that the reader raised flagged as raised (3.5, rule 4).

    The reader stops at the first row that cannot be read, so the first report with its code is that row. The
    reader's error often has no line, so the index is not compared. One that the render does not report again (a
    file without a header, for example) is added first.
    """
    error = _as_error(stop)
    reports = list(run.reports)
    for i, (report, _) in enumerate(reports):
        if report["code"] == error["code"]:
            reports[i] = (report, True)
            break
    else:
        reports.insert(0, (error, True))
    return _CopyRun(run.output, reports, stop, raises=True)


def _given_table(
    doc: SimpleManifest,
    loaded: LoadedDocument,
    access: Access,
    source: bool,
    order_by: str | None,
    implied: bool,
    keep_implied: bool,
) -> list[dict]:
    """The rows of a table, from the `given` cells of `doc` (3.1, 4.8).

    The document is prepared as `copy` to `simple` prepares it: its default bases are added. Its `implied` is the
    one it was written with when `keep_implied` is set (one document, no default base in this run). Otherwise the
    `implied` is derived for this run, as `copy` to `simple` derives it. An element with no `implied` gets the one
    this run derives. With `implied`, the empty cells take their `implied` values, and the uris that the models and
    properties inherit, and the downgrade comments of this run are written too (3.4). Without it, a table has the
    given values only.
    """
    prepared = with_default_base_elements(copy.deepcopy(doc), loaded.context, loaded.manifest)
    derived = with_implied(copy.deepcopy(prepared), loaded)
    for type_, elements in prepared.items():
        if type_ == SPINTA_KEY:
            continue
        for path, element in elements.items():
            if not keep_implied or element.get("implied") is None:
                element["implied"] = derived[type_][path]["implied"]
    # The models whose default base this run matched (3.1): their base is written as a row.
    matched = [
        ("model", model.name)
        for model in commands.get_models(loaded.context, loaded.manifest).values()
        if model.base is not None and getattr(model.base, "default", False)
    ]
    after = None
    if implied:
        uris = inherited_uris(loaded.context, loaded.manifest)
        prepared = with_implied_cells(prepared, uris)
        present = {(type_, path) for type_, elements in prepared.items() if type_ != SPINTA_KEY for path in elements}
        after = {
            **added_prefix_rows(loaded.context, loaded.manifest, present),
            **downgrade_rows(loaded.context, loaded.manifest),
        }
    return table_rows(
        prepared,
        access=access,
        source=source,
        order_by=order_by,
        matched_models=matched,
        after=after,
        effective=node_access(loaded.context, loaded.manifest),
    )


def _csv_bytes(rows: list) -> bytes:
    """The table as `spinta copy -o FILE.csv` writes it: UTF-8, no BOM."""
    buffer = io.StringIO(newline="")
    writer = csv.DictWriter(buffer, fieldnames=DATASET)
    writer.writeheader()
    writer.writerows({c: row[c] for c in DATASET} for row in rows)
    return buffer.getvalue().encode("utf-8")


def _xlsx_bytes(rows: list) -> bytes:
    buffer = io.BytesIO()
    write_xlsx(buffer, ({c: row[c] for c in DATASET} for row in rows), DATASET)
    return buffer.getvalue()


def _codes(code: str | Sequence[str] | None) -> set[str] | None:
    if code is None:
        return None
    if isinstance(code, str):
        return {code}
    return set(code)


def _filter_codes(errors: list[ManifestError], wanted: set[str] | None) -> list[ManifestError]:
    """The errors whose `code` is in `wanted`, in their order. `None` keeps all of them."""
    if wanted is None:
        return errors
    return [e for e in errors if e["code"] in wanted]


@dataclass(frozen=True)
class _Sources:
    """The source of each element of the input documents, see `_sources`."""

    by_element: dict[tuple[str, str], str]
    only: str | None

    def of(self, error: ManifestError) -> str | None:
        """The source of the element `error` is about, or the one source of all the input, if it has one."""
        element = element_in_context(error["context"])
        if element is not None and element in self.by_element:
            return self.by_element[element]
        return self.only


def _sources(docs: list[SimpleManifest]) -> _Sources:
    """Where the elements of `docs` come from. A document was read from one source (its `manifest` element is
    named after it, 4.3), so each of its elements is from that source. A document with another number of
    `manifest` elements does not name the source of its elements. `only` is the source of all of `docs`, when
    they have one."""
    by_element: dict[tuple[str, str], str] = {}
    names = [list(doc.get(MANIFEST_TYPE, {})) for doc in docs]
    for doc, sources in zip(docs, names):
        if len(sources) != 1:
            continue
        for type_, elements in doc.items():
            if type_ not in (SPINTA_KEY, MANIFEST_TYPE):
                for path in elements:
                    by_element.setdefault((type_, path), sources[0])
    singles = {sources[0] for sources in names if len(sources) == 1}
    only = singles.pop() if len(singles) == 1 and all(len(sources) == 1 for sources in names) else None
    return _Sources(by_element, only)


def _located(error: ManifestError, source: str | None) -> ManifestError:
    """`error` with `type` first, then `manifest` (the `source`), then the rest of its `context`. A copy: the
    document keeps its errors as they are."""
    context = error["context"]
    ordered: dict[str, Any] = {}
    if "type" in context:
        ordered["type"] = context["type"]
    if source is not None:
        ordered["manifest"] = source
    for key, value in context.items():
        if key not in ordered and key != "manifest":
            ordered[key] = value
    return {**error, "context": ordered}


_RENDER_OPTIONS = (
    "source",
    "access",
    "dataset",
    "model",
    "columns",
    "order_by",
    "format_names",
    "rename_duplicates",
    "implied",
)


def _copy_options(
    source: bool,
    access: str | Access,
    dataset: str | None,
    columns: Sequence[str] | None,
    order_by: str | None,
    format_names: bool,
    rename_duplicates: bool,
    implied: bool = False,
    model: str | None = None,
) -> dict[str, Any]:
    """The options of `copy`, by name. An `Access` is given by its name."""
    if isinstance(access, Access):
        access = access.name
    return {
        "source": source,
        "access": access,
        "dataset": dataset,
        "columns": columns,
        "order_by": order_by,
        "format_names": format_names,
        "rename_duplicates": rename_duplicates,
        "implied": implied,
        "model": model,
    }


def _copy_checked(format: str, *, scoped: bool = False, **options: Any) -> dict[str, Any]:
    """The options of a copy to `format`, checked before anything is read or written (3.1). `scoped` is whether the
    copy has `base` or `include` (see `_refuse_output_options`)."""
    _check_output_format(format)
    checked = _copy_options(**options)
    _refuse_output_options(format, checked, scoped=scoped)
    return checked


def _refuse_implied_with_base(options: dict[str, Any], base: Sequence[Any] | None) -> None:
    """`implied` does not take `base` (3.1). The `implied` of a document is the one it was written with. A base of this
    run changes what `implied` derives (the access of a property, for one), so the values would be stale."""
    if options.get("implied") and base:
        raise ValueError(
            "`implied` does not take `base` (3.1): the `implied` of a document is the one it was written with. "
            "Write the document with its base first (`copy -b ... -o x.simple.json`), then copy that to the table "
            "with `implied`."
        )


def _refuse_output_options(format: str, options: dict[str, Any], *, scoped: bool = False) -> None:
    """An option that the output does not take raises, it is never ignored (3.1). `_OUTPUT_OPTIONS` says which.

    A table or `simple` result takes `dataset` only when the copy is `scoped`, that is with `base` or `include`. Without
    them the dataset would do nothing, so it raises.
    """
    for name, value in options.items():
        if name == "dataset" and value is not None and format in _SCOPED_BY_DATASET and not scoped:
            where = "a `simple` result" if format == "simple" else f"`{format}` output"
            raise ValueError(f"`dataset` does not apply to {where} without `base` or `include` (3.1).")
        if value == _DEFAULTS[name] or name in _OUTPUT_OPTIONS[format]:
            continue
        if format == "simple" and name in _RENAMES:
            raise NotImplementedError(f"`{name}` is not implemented yet for `simple`.")
        if format == "simple":
            raise ValueError(f"`{name}` does not apply to a `simple` result (3.1).")
        raise ValueError(f"`{name}` does not apply to `{format}` output (3.1).")


def _as_error(error: Exception) -> ManifestError:
    """The `ManifestError` of an error that stopped a run (3.5). A row that cannot be read is a read error."""
    if isinstance(error, BaseError):
        return manifest_error(error)
    return read_error(type(error).__name__, str(error), index_of_line(getattr(error, "line", None)))


def _simple_reports(doc: SimpleManifest, stop: Exception | None) -> list[tuple[ManifestError, bool]]:
    """The stored errors of a `simple` result, and which one stopped the read (3.5, rule 4).

    The reader stops at the first row that cannot be read: that is the stored error with the lowest index.
    """
    errors = _stored_errors(doc)
    first = min(errors, key=lambda e: (e["index"] is None, e["index"] or 0), default=None) if stop else None
    return [(error, error is first) for error in errors]


def _report(run: _CopyRun, on_error: Callable[[ManifestError, bool], None] | None) -> Any:
    """Pass the errors of `run` to `on_error`. Without a handler, the error that stopped a table is raised."""
    if on_error is None:
        if run.stop is not None and (run.output is None or run.raises):
            raise run.stop
        return run.output
    for error, raised in run.reports:
        on_error(error, raised)
    return run.output


def _detect_format(path: str) -> str:
    if path.endswith(".simple.json"):
        return "simple"
    for suffix, fmt in ((".csv", "csv"), (".xlsx", "xlsx"), (".txt", "ascii")):
        if path.endswith(suffix):
            return fmt
    raise ValueError(f"Cannot detect the format of {path!r}; pass `format` (3.1).")


def _check_input_format(fmt: str) -> None:
    if fmt not in get_args(ReadFormat):
        raise ValueError(f"Unknown input format {fmt!r}.")
    if fmt not in _IMPLEMENTED_READ:
        raise NotImplementedError(f"Reading {fmt!r} is not implemented yet.")


def _check_output_format(fmt: str) -> None:
    if fmt not in get_args(WriteFormat):
        raise ValueError(f"Unknown output format {fmt!r}.")


def _parse_json(text: str, name: str) -> dict:
    try:
        return json.loads(text)
    except json.JSONDecodeError as e:
        raise SimpleManifestError(f"{name}: {e}") from e


def _csv_rows(name: str, text: str | None):
    if text is None:
        with open(name, encoding="utf-8-sig", newline="") as f:
            text = f.read()
    return _rows_of(csv.reader(io.StringIO(text, newline="")))


def _rows_of(reader):
    for i, row in enumerate(reader, 1):
        yield str(i), row


def _ascii_rows(name: str, text: str | None):
    if text is None:
        with open(name, encoding="utf-8-sig") as f:
            text = f.read()
    return _read_ascii_tabular_manifest(io.StringIO(text))


def _xlsx_rows(name: str, data: bytes | None, text: str | None):
    file = io.BytesIO(data) if data is not None else None
    return _read_xlsx_manifest(name, file)
