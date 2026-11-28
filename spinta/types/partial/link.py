from copy import copy

from spinta import commands
from spinta.components import Context, Model, Property
from spinta.core.enums import Mode
from spinta.exceptions import ModelNotFound, ParentNodeNotFound, PartialTypeNotFound
from spinta.types.array import TYPE_ARRAY
from spinta.types.backref import TYPE_BACKREF
from spinta.types.datatype import Array, BackRef, Object, Partial, Ref
from spinta.types.helpers import downgrade_to_object, implied_object, set_dtype_backend
from spinta.types.ref import TYPE_REF
from spinta.utils.errors import report_handled


def _referenced_model(context: Context, node: Property) -> Model | None:
    """The model that the reference `node` refers to, `None` when that model is not in the manifest.

    A model that is not found is reported as `ModelNotFound`, and the reference is downgraded to an object (the rule
    of the manifest check: the output goes on). Such a reference is then an object, see `link`.
    """
    dtype = node.dtype
    if not isinstance(dtype.model, str):
        return dtype.model
    manifest = node.model.manifest
    if commands.has_model(context, manifest, dtype.model):
        dtype.model = commands.get_model(context, manifest, dtype.model)
        return dtype.model
    # The context of the error is the property that refers to the model, so the error is on its element.
    error = ModelNotFound(node)
    error.template = "Model {ref!r} referenced by property {property!r} was not found in the manifest."
    error.context["ref"] = dtype.model
    report_handled(context.get("error_manager"), error)
    original_type = TYPE_BACKREF if isinstance(dtype, BackRef) else TYPE_REF
    downgrade_to_object(context, node, original_type, dtype.model)
    return None


def get_referenced_properties(context: Context, node: Property) -> tuple[Model, dict[str, Property]] | None:
    """Model and properties a property declared under `node` is looked up in.

    `node` is a reference, `salis` or `miestai[]`, or an object reached through one, `adresas` of
    `salis.adresas.gatve`. Anything else is `None`, and so is a reference to a model that is not found.
    """
    dtype = node.dtype
    if isinstance(dtype, Ref | BackRef):
        model = _referenced_model(context, node)
        return (model, model.properties) if model is not None else None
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

    model_property_value = referenced[1][prop.name]
    model_dtype = model_property_value.dtype
    if isinstance(model_dtype, Ref | BackRef):
        _referenced_model(context, model_property_value)
    elif isinstance(getattr(model_dtype, "model", None), str) and commands.has_model(
        context, prop.model.manifest, model_dtype.model
    ):
        # Other types with a model (an array's intermediate table) are linked by their own link, when it is missing.
        model_dtype.model = commands.get_model(context, prop.model.manifest, model_dtype.model)
    return model_property_value


def _is_array_name(prop: Property) -> bool:
    """Whether the name of `prop`, as it is written, has the array mark `[]` at its end."""
    name = prop.given.name if prop.given and prop.given.name else prop.place
    return bool(name) and name.endswith("[]")


def _implied_array(context: Context, prop: Property, dtype: Partial) -> None:
    """The composite property is an array of objects, implied by the `[]` mark of its name (4.2).

    Its items are an object with the properties of the composite property.
    """
    items = copy(prop)
    items.list = prop
    items.parent = prop
    items.name = prop.name
    implied_object(items, dtype.properties)
    for item_prop in items.dtype.properties.values():
        item_prop.parent = items

    array = Array()
    array.name = TYPE_ARRAY
    array.type = TYPE_ARRAY
    array.type_args = []
    array.prop = prop
    array.items = items
    prop.dtype = array
    set_dtype_backend(array)
    commands.link(context, array)


def _implied_object(context: Context, prop: Property, dtype: Partial) -> None:
    """The composite property is an object with its own properties, which are not looked up in another model.

    This is the case of a composite property that is not declared in the model its parent refers to, and of a
    composite property whose parent is an object, for example a reference to a model that is not found (4.1).
    The line of the composite property is optional, so there is no error.
    """
    commands.link(context, implied_object(prop, dtype.properties))


@commands.link.register(Context, Partial)
def link(context: Context, dtype: Partial):
    prop = dtype.prop
    parent = prop.parent
    if not (parent and isinstance(parent, Property)):
        raise ParentNodeNotFound(
            dtype,
            model_name=prop.model.name,
            property_names=",".join([f"{prop.name}.{i}" for i in dtype.properties.keys()]),
            missing_property_name=prop.name,
        )

    if get_referenced_properties(context, parent) is not None:
        result = get_ref_value(context, prop)
        if result is None:
            _implied_object(context, prop, dtype)
            return
        props = dtype.properties
        prop.dtype = copy(result.dtype)
        prop.dtype.properties = props
        prop.dtype.inherited = True
        prop.given.explicit = False
        prop.given.name = ""
        prop.dtype.prop = prop
        if prop.level is None:
            prop.level = result.level
        # For external mode copy the external mapping
        # For internal mode leave it as is, because it breaks multi-level denormalization
        if result.external and prop.model.mode == Mode.external:
            prop.external = copy(result.external)
        if isinstance(prop.dtype, Ref):
            prop.dtype.refprops = []
        if isinstance(prop.dtype, BackRef):
            # A backref is linked already, with the model and the refprop of `result`. Linking it again would look its
            # refprop up from the model of this property, so only its own properties are linked.
            for inner_prop in props.values():
                commands.link(context, inner_prop)
        else:
            commands.link(context, prop.dtype)
    elif isinstance(parent.dtype, Object):
        # The parent is an object, for example a reference that was downgraded, see `_referenced_model`.
        _implied_object(context, prop, dtype)
    else:
        # The error is reported, and the output goes on (4.2).
        report_handled(context.get("error_manager"), PartialTypeNotFound(dtype))
        if _is_array_name(prop):
            _implied_array(context, prop, dtype)
        else:
            _implied_object(context, prop, dtype)
