from copy import copy

from spinta import commands
from spinta.components import Context, Model, Property
from spinta.core.enums import Mode
from spinta.exceptions import ParentNodeNotFound, PartialIncorrectProperty, PartialTypeNotFound
from spinta.types import TYPE_OBJECT
from spinta.types.datatype import (
    NESTING_TYPES,
    Array,
    ArrayBackRef,
    BackRef,
    DataType,
    Object,
    Partial,
    Ref,
)
from spinta.types.helpers import is_downgraded_ref, set_dtype_backend


def _resolve_model(context: Context, prop: Property, dtype: DataType, *, downgrade: bool = True) -> Model | None:
    """Return ``dtype.model`` as a Model, or None if it can not be resolved.

    ``dtype.model`` is still a model name, when the model owning ``dtype`` was
    not linked yet, which depends on the order models are defined in. If the
    model is not in the manifest at all and `downgrade` is set, ``dtype`` is
    linked here, so that it downgrades itself to an object, exactly as it would
    have, had its own model been linked first.
    """
    model = getattr(dtype, "model", None)
    if isinstance(model, Model):
        return model
    if not isinstance(model, str):
        return None

    manifest = prop.model.manifest
    if commands.has_model(context, manifest, model):
        dtype.model = commands.get_model(context, manifest, model)
        return dtype.model

    if downgrade:
        commands.link(context, dtype)
    return None


def get_referenced_properties(context: Context, node: Property) -> tuple[Model, dict[str, Property]] | None:
    """Model and properties a property declared under `node` is looked up in.

    `node` is a reference, `salis` or `miestai[]`, or an object reached through one, `adresas` of
    `salis.adresas.gatve`. Anything else is `None`.
    """
    dtype = node.dtype
    if isinstance(dtype, NESTING_TYPES):
        if isinstance(dtype.model, str):
            dtype.model = commands.get_model(context, node.model.manifest, dtype.model)
        properties = dtype.model.properties
        # A reference taken from another model also has what is declared under
        # it there, `Fact.subtype.fact_type` for `facts[].subtype.fact_type`.
        source = getattr(dtype, "taken_from", None)
        if source is not None and source.dtype.properties:
            properties = {**source.dtype.properties, **properties}
        return dtype.model, properties
    if isinstance(dtype, Object) and isinstance(node.parent, Property):
        referenced = get_referenced_properties(context, node.parent)
        target = referenced[1].get(node.name) if referenced else None
        if target is not None and isinstance(target.dtype, Object):
            return referenced[0], target.dtype.properties
    return None


def get_ref_value(context: Context, prop: Property) -> Property | None:
    parent = prop.parent
    referenced = get_referenced_properties(context, parent) if isinstance(parent, Property) else None
    if referenced is None or prop.name not in referenced[1]:
        return None

    result = referenced[1][prop.name]
    # Resolve the model referenced by the taken property, so that deeper levels
    # can be taken too, no matter in which order models are linked.
    _resolve_model(context, prop, result.dtype)
    return result


def _take_dtype_from(context: Context, dtype: Partial, source: Property) -> None:
    prop = dtype.prop
    prop.dtype = copy(source.dtype)
    prop.dtype.properties = dtype.properties
    prop.dtype.inherited = True
    prop.dtype.taken_from = source
    prop.dtype.prop = prop
    prop.given.explicit = False
    prop.given.name = ""
    if prop.level is None:
        prop.level = source.level
    # For external mode copy the external mapping
    # For internal mode leave it as is, because it breaks multi-level denormalization
    if source.external and prop.model.mode == Mode.external:
        prop.external = copy(source.external)
    if isinstance(prop.dtype, Object) and is_downgraded_ref(source):
        prop.dtype.downgraded = True
    elif isinstance(prop.dtype, Ref):
        # refprops belong to the model the property was taken from, `link`
        # resolves them again for this model.
        prop.dtype.refprops = []
    elif isinstance(prop.dtype, BackRef):
        # refprop points back to the model the property was taken from, so a
        # given one (a name before `link`, explicit after) is kept only there.
        refprop = source.dtype.refprop
        if isinstance(refprop, Property) and not source.dtype.explicit:
            refprop = None
        if source.model is prop.model and refprop is not None:
            prop.dtype.refprop = refprop.name if isinstance(refprop, Property) else refprop
        else:
            prop.dtype.refprop = None
            prop.dtype.explicit = False
    commands.link(context, prop.dtype)


def _replace_with_object(context: Context, dtype: Partial) -> None:
    """Parent was taken from a `ref`/`backref` whose model is not in the
    manifest and was downgraded to an object, so there is nothing left to take
    the type from. Keep the nested properties as a plain object."""
    prop = dtype.prop
    object_dtype = Object()
    object_dtype.name = TYPE_OBJECT
    object_dtype.type = TYPE_OBJECT
    object_dtype.type_args = []
    object_dtype.prop = prop
    object_dtype.properties = dtype.properties
    object_dtype.inherited = True
    object_dtype.downgraded = True
    prop.dtype = object_dtype
    prop.given.explicit = False
    prop.given.name = ""
    set_dtype_backend(object_dtype)
    commands.link(context, object_dtype)


def _type_repr(dtype: DataType) -> str:
    # `partial_array` is an internal type, in a manifest it is written as `array`.
    if isinstance(dtype, Array | ArrayBackRef):
        return "array"
    return dtype.name


@commands.link.register(Context, Partial)
def link(context: Context, dtype: Partial):
    prop = dtype.prop
    parent = prop.parent

    if not isinstance(parent, Property):
        raise ParentNodeNotFound(
            dtype,
            model_name=prop.model.name,
            property_names=",".join([f"{prop.name}.{i}" for i in dtype.properties.keys()]),
            missing_property_name=prop.name,
        )

    if isinstance(parent.dtype, Object) and is_downgraded_ref(parent):
        _replace_with_object(context, dtype)
        return

    referenced = get_referenced_properties(context, parent)
    if referenced is None:
        raise PartialTypeNotFound(
            dtype,
            model_name=prop.model.name,
            parent_property_name=parent.given.name or parent.place,
            parent_property_type=_type_repr(parent.dtype),
            property_names=", ".join(
                child.given.name or f"{prop.place}.{name}" for name, child in dtype.properties.items()
            ),
            missing_property_name=prop.given.name or prop.place,
        )

    result = get_ref_value(context, prop)
    if result is None:
        raise PartialIncorrectProperty(
            dtype,
            property_name=prop.name,
            parent_property_name=parent.given.name or parent.place,
            referenced_model=referenced[0].name,
        )

    _take_dtype_from(context, dtype, result)
