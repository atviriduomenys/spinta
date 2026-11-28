from __future__ import annotations

import logging
from collections.abc import Iterable
from datetime import datetime, timezone
from typing import TYPE_CHECKING

from spinta import exceptions
from spinta.components import Base, Config, Context, Model, Property
from spinta.core.enums import Access, Level, load_level
from spinta.dimensions.comments.components import Comment, CommentGiven
from spinta.dimensions.scope.components import Scope
from spinta.exceptions import BackendNotFound, BaseError, InvalidName, UnresolvedReference
from spinta.types import TYPE_OBJECT
from spinta.utils.naming import is_valid_model_name, is_valid_property_name

logger = logging.getLogger(__name__)


if TYPE_CHECKING:
    from spinta.types.datatype import DataType, Object

ALLOWED_RESERVED_PROPERTY_NAMES = {
    "_id",
    "_created",
    "_updated",
    "_revision",
    "_label",
}

RESERVED_PROPERTY_NAMES = {
    *ALLOWED_RESERVED_PROPERTY_NAMES,
    "_op",
    "_type",
    "_txn",
    "_cid",
    "_where",
    "_base",
    "_uri",
    "_page",
    "_same_as",
}

C_LANG = "C"


def check_no_extra_keys(dtype: DataType, schema: Iterable, data: Iterable):
    unknown = set(data) - set(schema)
    if unknown:
        raise exceptions.MultipleErrors(
            exceptions.FieldNotInResource(
                dtype.prop,
                property=f"{dtype.prop.place}.{prop}",
            )
            for prop in sorted(unknown)
        )


def set_dtype_backend(dtype: DataType):
    if dtype.backend:
        backends = dtype.prop.model.manifest.store.backends
        if isinstance(dtype.backend, str):
            if dtype.backend not in backends:
                raise BackendNotFound(dtype, name=dtype.backend)
            dtype.backend = backends[dtype.backend]
    else:
        dtype.backend = dtype.prop.model.backend


def get_unresolved_references_mode(context: Context) -> str:
    """`downgrade` (default) or `error`, see config key `unresolved_references`."""
    rc = context.get("rc")
    mode = rc.get("unresolved_references", default="downgrade")
    if mode not in ("downgrade", "error"):
        raise ValueError(f"Unknown unresolved_references mode {mode!r}, use 'downgrade' or 'error'.")
    return mode


def _dataset_name(model: Model) -> str | None:
    dataset = model.external.dataset if model.external else None
    return getattr(dataset, "name", dataset) or None


# The message of a reference that is downgraded to an object, when the error is collected (see
# `_report_unresolved_reference`).
_DOWNGRADED_TEMPLATE = (
    "Model {ref!r} referenced by {type!r} property {property!r} was not found in the manifest. "
    "Downgrading to object (level 2)."
)


def _report_unresolved_reference(context: Context, error: UnresolvedReference) -> bool:
    """Store the error as a warning when errors are collected (downgrade mode).

    Returns `True` when it is stored. Then it is the only report of the reference, so the caller does not log it
    too. Otherwise the caller logs it. In `error` mode the caller raises instead, see
    `get_unresolved_references_mode`.
    """
    manager = context.get("error_manager")
    if manager.collect:
        error.severity = "warning"
        manager.handle_error(error)
        return True
    return False


def replace_missing_key_with_object(
    context: Context,
    dtype: DataType,
    original_type: str,
    error: BaseError,
    ref_str: str,
) -> None:
    """A `ref` whose key is not in its model is made an `object` (level 2), and `error` is reported (3.5, rule 4).

    The error is stored when errors are collected, and the table is written. Otherwise it is raised, as before.
    `ref_str` is the reference that was given, for the comment (see `downgrade_to_object`).
    """
    manager = context.get("error_manager")
    if not manager.collect:
        raise error
    manager.handle_error(error)
    downgrade_to_object(context, dtype.prop, original_type, ref_str)


def replace_undeclared_ref_with_object(
    context: Context,
    prop: Property,
    original_type: str,
    original_model: str,
    refprops: list[str] | None = None,
) -> None:
    ref_str = f"{original_model}[{','.join(refprops)}]" if refprops else original_model

    model = prop.model
    dataset = _dataset_name(model)
    error = UnresolvedReference(
        type=original_type,
        dataset=dataset,
        model=model.name,
        property=prop.place,
        # The reader already made the target a full path (`/` stripped, or the dataset added).
        ref=original_model,
    )
    if get_unresolved_references_mode(context) == "error":
        raise error
    error.template = _DOWNGRADED_TEMPLATE
    if not _report_unresolved_reference(context, error):
        logger.warning(
            "Model %r referenced by %r property %r was not found in the manifest. Downgrading to object (level 2).",
            original_model,
            original_type,
            prop.place,
        )

    downgrade_to_object(context, prop, original_type, ref_str)


def implied_object(prop: Property, properties: dict[str, Property] | None = None) -> Object:
    """Set `prop` to an `object` dtype with `properties`, and return the dtype."""
    from spinta.types.datatype import Object

    new_dtype = Object()
    new_dtype.name = TYPE_OBJECT
    new_dtype.type = TYPE_OBJECT
    new_dtype.type_args = []
    new_dtype.prop = prop
    new_dtype.properties = dict(properties or {})
    prop.dtype = new_dtype
    set_dtype_backend(new_dtype)
    return new_dtype


def downgrade_to_object(context: Context, prop: Property, original_type: str, ref_str: str) -> None:
    """Make `prop` an `object` (level 2), the given type is kept as an `update(...)` comment (3.4).

    `original_type` and `ref_str` are the type and the reference that were given, for the comment.
    """
    implied_object(prop)

    load_level(context, prop, Level.structured)

    if prop.comments is None:
        prop.comments = []

    prop.comments.append(
        Comment(
            id=None,
            parent="type",
            author="",
            access=Access.private,
            created=datetime.now(timezone.utc).isoformat(),
            comment="",
            given=CommentGiven(access=None),
            prepare=f'update(type:"{original_type}", ref:"{ref_str}")',
            level=4,
        )
    )


def replace_undeclared_base_with_comment(
    context: Context,
    base: Base,
) -> None:
    model = base.model
    base_model = base.parent
    pk: list[str] = base.pk
    base_level: Level | None = base.level

    dataset = _dataset_name(model)
    error = UnresolvedReference(
        type="base",
        dataset=dataset,
        model=model.name,
        ref=base_model,
    )
    error.template = "Model {ref!r} used as base of {model!r} was not found in the manifest."
    if get_unresolved_references_mode(context) == "error":
        raise error
    _report_unresolved_reference(context, error)

    model.base = None
    model_level = model.level if model.level and model.level > Level.structured else None

    if model_level:
        logger.warning(
            "Base %r used by model %r was not found in the manifest. Dropping base reference and downgrading model level to %d.",
            base_model,
            model.name,
            Level.structured.value,
        )
        load_level(context, model, Level.structured)
    else:
        logger.warning(
            "Base %r used by model %r was not found in the manifest. Dropping base reference.",
            base_model,
            model.name,
        )

    if model.comments is None:
        model.comments = []

    prepare_parts = [f'base:"{base_model}"']
    if pk:
        prepare_parts.append(f'ref:"{", ".join(pk)}"')
    if base_level is not None:
        prepare_parts.append(f"level:{base_level.value}")
    prepare = f"insert({', '.join(prepare_parts)})"
    model.comments.append(
        Comment(
            id=None,
            parent="base",
            author="",
            access=Access.private,
            created=datetime.now(timezone.utc).isoformat(),
            comment="",
            given=CommentGiven(access=None),
            prepare=prepare,
            level=model_level.value if model_level else None,
        )
    )


def check_model_name(context: Context, model: Model):
    config: Config = context.get("config")
    if config.check_names:
        if "/" in model.name:
            name = model.name.rsplit("/", 1)[1]
        else:
            name = model.name
        if name not in ["_ns", "_txn", "_schema", "_schema/Version"]:
            if not is_valid_model_name(name):
                raise InvalidName(model, name=name, type="model")


def check_property_name(context: Context, prop: Property):
    config: Config = context.get("config")
    if config.check_names:
        if prop.name.startswith("_"):
            if prop.explicitly_given:
                if prop.name in ALLOWED_RESERVED_PROPERTY_NAMES:
                    return  #  prop.name atėjo iš DSA ir yra mažajame  sąraše
            elif prop.name in RESERVED_PROPERTY_NAMES:
                return  # prop.name sugeneruotas sistemos (nėra DSA) ir yra dyžiajame sąraše
        elif is_valid_property_name(prop.name):
            return
        # "C" as default language: dataset1/City?select(id,name@lt,name@pl,name@C)
        elif prop.name == C_LANG:
            return
        raise InvalidName(prop, name=prop.name, type="property")


def check_scope_name(context: Context, scope: Scope) -> None:
    config: Config = context.get("config")
    # Scope names follow the same naming rules as property names,
    # so we reuse `is_valid_property_name` for validation.
    if config.check_names and not is_valid_property_name(scope.name):
        raise InvalidName(scope, name=scope.name, type="scope")
