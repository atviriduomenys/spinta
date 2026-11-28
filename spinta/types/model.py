from __future__ import annotations

import itertools
import pydoc
from typing import TYPE_CHECKING, Any, cast, overload

from spinta import commands, exceptions
from spinta.auth import authorized
from spinta.backends.components import Backend, DistributionStrategy
from spinta.backends.constants import BackendFeatures, DistributionType
from spinta.backends.nobackend.components import NoBackend
from spinta.commands import authorize, check, configure, load
from spinta.components import Base, Context, Model, Page, PageBy, PageInfo, Property, UrlParams, pagination_enabled
from spinta.core.access import link_access_param, load_access_param
from spinta.core.config import RawConfig
from spinta.core.enums import Action, Level, Mode, load_level, load_status, load_visibility
from spinta.datasets.components import ExternalBackend
from spinta.dimensions.comments.helpers import load_comments
from spinta.dimensions.enum.helpers import link_enums, link_prop_enum, load_enums
from spinta.dimensions.lang.helpers import load_lang_data
from spinta.dimensions.param.helpers import load_params
from spinta.dimensions.prefix.checks import check_uri_eli_prefixes
from spinta.dimensions.scope.components import Scope
from spinta.dimensions.scope.helpers import load_scopes
from spinta.exceptions import (
    InlineEnumWithName,
    InvalidCustomPropertyTypeConfiguration,
    KeymapNotSet,
    MissingConfigurationParameter,
    ModelNotFound,
    NotImplementedFeature,
    PropertyNotFound,
    ReservedPropertySourceOrModelRefShouldBeSet,
    ReservedPropertyTypeShouldMatchPrimaryKey,
    UnknownPropertyType,
)
from spinta.hacks.urlparams import extract_params_sort_values
from spinta.manifests.components import Manifest
from spinta.manifests.tabular.components import PropertyRow
from spinta.nodes import get_node, load_model_properties, load_node
from spinta.types.datatype import UUID, Array, Integer, Ref, String
from spinta.types.helpers import (
    check_model_name,
    check_property_name,
    check_scope_name,
    replace_undeclared_base_with_comment,
)
from spinta.types.namespace import load_namespace_from_name
from spinta.ufuncs.loadbuilder.components import LoadBuilder
from spinta.ufuncs.loadbuilder.helpers import get_allowed_page_property_types, page_contains_unsupported_keys
from spinta.units.helpers import is_unit
from spinta.utils.enums import get_enum_by_value
from spinta.utils.errors import report_handled
from spinta.utils.nestedstruct import flat_dicts_to_nested
from spinta.utils.schema import NA

if TYPE_CHECKING:
    from spinta.datasets.components import Attribute

INCORRECT_DTYPE_COUPLES = [(Integer, UUID), (Integer, String), (UUID, String), (UUID, Integer)]


def _load_namespace_from_model(context: Context, manifest: Manifest, model: Model):
    ns = load_namespace_from_name(context, manifest, model.name)
    ns.models[model.model_type()] = model
    model.ns = ns


def _parse_distribution_strategy(
    model: Model,
    distribute: dict,
) -> DistributionStrategy:
    distribute_type_str = distribute.get("type", None)
    if distribute_type_str is None:
        raise MissingConfigurationParameter(
            model,
            config_type="Model",
            config_object=model.model_type(),
            missing_params="distribute.type",
        )

    distribute_type = get_enum_by_value(DistributionType, distribute_type_str)
    match distribute_type:
        case DistributionType.TABLE:
            if (prop := distribute.get("property", None)) is None:
                raise MissingConfigurationParameter(
                    model,
                    config_type="Model",
                    config_object=model.model_type(),
                    missing_params="distribute.property",
                )
            return DistributionStrategy(distribute_type, prop)
        case _:
            return DistributionStrategy(distribute_type)


@configure.register(Context, Model)
def configure(context: Context, model: Model):
    rc: RawConfig = context.get("rc")
    model_path = ("models", model.name)
    if not rc.has(*model_path):
        return

    model_config = rc.to_dict("models", model.name)
    model_config = flat_dicts_to_nested(model_config)
    if not model_config:
        return

    if backend := model_config.get("backend"):
        model.backend = backend

    if distribute := model_config.get("distribute"):
        model.distribution_strategy = _parse_distribution_strategy(model, distribute)


@load.register(Context, Model, dict, Manifest)
def load(
    context: Context,
    model: Model,
    data: dict,
    manifest: Manifest,
    *,
    source: Manifest = None,
) -> Model:
    model.parent = manifest
    model.manifest = manifest
    model.mode = manifest.mode  # TODO: mode should be inherited from namespace.
    load_node(context, model, data)

    # load_node overwrites everything, so we either set data through configure, or we call configure after and set it directly
    commands.configure(context, model)

    model.lang = load_lang_data(context, model.lang)
    model.comments = load_comments(model, model.comments)
    model.given.name = data.get("given_name", None)
    if model.keymap:
        model.keymap = manifest.store.keymaps[model.keymap]
    else:
        model.keymap = manifest.keymap

    _load_namespace_from_model(context, manifest, model)
    load_access_param(
        model,
        data.get("access"),
        itertools.chain(
            [model.ns],
            model.ns.parents(),
        ),
    )
    load_level(context, model, model.level)
    load_status(model, model.status)
    # What the manifest gave, not the attribute: the node loader has already put the
    # schema default into it when none was given, and `given` would record that
    # default as given. Enum items and scopes pass the given value the same way.
    load_visibility(model, data.get("visibility"))
    # The uri the manifest gives. `uri` of the node is set from it, and then may be inherited from the base.
    model.given.uri = data.get("uri") or None

    load_model_properties(context, model, Property, data.get("properties"))

    # Quick access static properties
    model.id_prop = model.properties.get("_id")
    model.revision_prop = model.properties.get("_revision")

    # XXX: Maybe it is worth to leave possibility to override _id access?
    model.id_prop.access = model.access

    model.scopes = load_scopes(context, [model], data.get("scopes"))

    config = context.get("config")

    if model.base:
        base: dict = model.base
        model.base = get_node(
            context,
            config,
            manifest,
            model.eid,
            base,
            group="nodes",
            ctype="base",
            parent=model,
        )
        load_node(context, model.base, base)
        model.base.model = model
        commands.load(context, model.base, base, manifest)
    if model.unique:
        unique_properties = []
        for unique_set in model.unique:
            prop_set = []
            for prop_name in unique_set:
                if "." in prop_name:
                    prop_name = prop_name.split(".")[0]
                if prop_name not in model.properties:
                    raise PropertyNotFound(model, property=prop_name)
                prop_set.append(model.properties[prop_name])
            if prop_set:
                unique_properties.append(prop_set)
        model.unique = unique_properties

    if model.external:
        external: dict = model.external
        model.external = get_node(
            context,
            config,
            manifest,
            model.eid,
            external,
            group="datasets",
            ctype="entity",
            parent=model,
        )
        model.external.model = model
        load_node(context, model.external, external, parent=model)
        commands.load(context, model.external, external, manifest)
        model.given.pkeys = external.get("pk", [])
        _detect_cooperating_reserved_properties_and_check_validity(model)
    else:
        model.external = None
        model.given.pkeys = []

    builder = LoadBuilder(context)
    builder.update(model=model)
    builder.load_page()

    model.params = load_params(context, manifest, model.params)

    if not model.name.startswith("_") and not model.basename[0].isupper():
        raise Exception(model.basename, "MODEL NAME NEEDS TO BE UPPER CASED")

    if not model.distribution_strategy:
        model.distribution_strategy = config.default_distribution_strategy

    return model


@load.register(Context, Base, dict, Manifest)
def load(context: Context, base: Base, data: dict, manifest: Manifest) -> None:
    # Not every manifest format gives a level for a base, for example RDF.
    load_level(context, base, data.get("level"))


@overload
@commands.link.register(Context, Model)
def link(context: Context, model: Model):
    # Link external source.
    config = context.get("config")
    if model.external:
        commands.link(context, model.external)

        if model.keymap is None:
            raise KeymapNotSet(model)

    # Link model backend.
    if model.backend and isinstance(model.backend, str):
        if model.backend in model.manifest.backends:
            model.backend = model.manifest.backends[model.backend]
        else:
            model.backend = model.manifest.store.backends[model.backend]
    elif model.mode == Mode.external and model.external and model.external.resource and model.external.resource.backend:
        model.backend = model.external.resource.backend
    elif model.mode == Mode.external:
        model.backend = NoBackend()
    else:
        model.backend = model.manifest.backend

    if model.external and model.external.dataset:
        link_access_param(
            model,
            itertools.chain(
                [model.external.dataset],
                [model.ns],
                model.ns.parents(),
            ),
            default_access=config.default_access_level,
        )
    else:
        link_access_param(
            model,
            itertools.chain(
                [model.ns],
                model.ns.parents(),
            ),
            default_access=config.default_access_level,
        )

    # Link base
    if model.base:
        commands.link(context, model.base)

    # Link model properties. Each property is guarded, so with error
    # collection one bad property does not stop the others.
    manager = context.get("error_manager")
    for prop in model.properties.values():
        with manager.guard(prop):
            commands.link(context, prop)

    _link_model_page(model)


def _disable_page_in_model(model: Model):
    model.page.enabled = False


def _link_model_page(model: Model):
    if not model.backend or not model.backend.supports(BackendFeatures.PAGINATION):
        _disable_page_in_model(model)
        return
    # Disable page if external backend and model.ref not given
    if isinstance(model.backend, ExternalBackend):
        if (model.external and not model.external.name) or not model.external:
            _disable_page_in_model(model)
            return

        if "_id" in model.page.keys:
            model.page.keys.pop("_id")
        if "-_id" in model.page.keys:
            model.page.keys.pop("-_id")
    else:
        # Force '_id' to be page key if other keys failed the checks
        if not model.page.enabled and page_contains_unsupported_keys(model.page):
            model.page.keys = {"_id": model.id_prop}
            model.page.enabled = True

        # Add _id to internal, if it's not added
        if "_id" not in model.page.keys and "-_id" not in model.page.keys:
            model.page.keys["_id"] = model.id_prop

    if len(model.page.keys) == 0:
        _disable_page_in_model(model)


@overload
@commands.link.register(Context, Base)
def link(context: Context, base: Base):
    if base.default:
        # Matched to a default base (`copy -b`). Its model is not loaded, so there is nothing to link (3.x).
        return
    parent_name: str = base.parent
    try:
        base.parent = commands.get_model(context, base.model.manifest, parent_name)
    except ModelNotFound:
        base.parent = parent_name
        replace_undeclared_base_with_comment(context, base)
        return
    base.pk = [base.parent.properties[pk] for pk in base.pk] if base.pk else []
    if commands.identifiable(base):
        if base.pk and base.pk != base.parent.external.pkeys:
            base.parent.add_keymap_property_combination(base.pk)


@configure.register(Context, Property)
def configure(context: Context, prop: Property):
    rc: RawConfig = context.get("rc")
    prop_path = ("models", prop.model.name, "properties", prop.place)
    if not rc.has(*prop_path):
        return

    prop_config = rc.to_dict(*prop_path)
    prop_config = flat_dicts_to_nested(prop_config)

    if not prop_config:
        return

    if backend := prop_config.get("backend"):
        prop.backend = backend

    if prop_type := prop_config.get("type"):
        values = {key: rc.get(*prop_path, "type", key) for key in prop_type}
        prop_type = values.pop("name", None)
        if prop_type is None:
            raise MissingConfigurationParameter(
                prop, config_type="Property", config_object=prop.place, missing_params="type.name"
            )

        try:
            custom_type = pydoc.locate(prop_type)(**values)
            if custom_type is None:
                raise Exception
        except Exception:
            raise InvalidCustomPropertyTypeConfiguration(prop, custom_property_type=prop_type, args=values)

        # Since this is called before load, it expects dict data that will be converted to Attribute
        if not hasattr(prop, "external"):
            prop.external = {
                "custom_type": custom_type,
            }
        else:
            if not isinstance(prop.external, dict):
                prop.external = {"name": prop.external}

            prop.external["custom_type"] = custom_type


@load.register(Context, Property, dict, Manifest)
def load(
    context: Context,
    prop: Property,
    data: PropertyRow,
    manifest: Manifest,
) -> Property:
    config = context.get("config")
    prop.type = "property"
    # Read before `load_node`, which hands back only what its schema did not take,
    # `visibility` not among it, and puts the schema default into the attribute.
    given_visibility = data.get("visibility")
    prop, data = load_node(context, prop, data, mixed=True)
    prop = cast(Property, prop)

    # load_node overwrites everything, so we either set data through configure, or we call configure after and set it directly
    commands.configure(context, prop)

    parents = list(
        itertools.chain(
            [prop.model, prop.model.ns],
            prop.model.ns.parents(),
        )
    )
    load_access_param(prop, prop.access, parents)
    prop.lang = load_lang_data(context, prop.lang)
    prop.comments = load_comments(prop, prop.comments)
    if prop.prepare_given:
        prop.given.prepare = prop.prepare_given
    load_level(context, prop, prop.level)

    # todo properties should inherit those from model OR have a default. They shouldn't be empty
    #  Now they are empty in cases when model gets a default value, for example in inspect - tests/apie/test_inspect.py

    #  todo the bug is probably in the place where the models and properties are written
    # prop.given.status = prop.status
    # prop.status = load_enum_type_item(prop, prop.status, Status)
    load_status(prop, prop.status)
    load_visibility(prop, given_visibility)

    if data["type"] is None:
        raise UnknownPropertyType(prop, type=data["type"])
    if data["type"] == "ref" and not commands.identifiable(prop):
        data["type"] = "_external_ref"
    prop.dtype = get_node(
        context,
        config,
        manifest,
        prop.model.eid,
        data,
        group="types",
        parent=prop,
    )
    prop.dtype.type = "type"
    prop.dtype.prop = prop
    load_node(context, prop.dtype, data)
    # Generate external if defined in prop or model (legacy support).
    # Older features lack NA checks, so both are handled here for now.
    # Eventually might need to remove prop.model.external check and fix NA checks.
    if prop.external or prop.model.external:
        prop.external = _load_property_external(context, manifest, prop, prop.external)
    else:
        prop.external = NA
    commands.load(context, prop.dtype, data, manifest)
    # if prop.model.unique:
    #     if isinstance(prop.dtype, Ref):
    #         if '.id' not in prop.name:
    #             prop.model.unique = [list(map(lambda val: val.replace(
    #                 prop.name, prop.name + '._id'), val)) for val in prop.model.unique]
    unit: str | None = prop.enum
    if unit is None:
        prop.given.enum = None
        prop.given.unit = None
        prop.enum = None
        prop.unit = None
    elif is_unit(prop.dtype, unit):
        prop.given.enum = None
        prop.given.unit = unit
        prop.enum = None
        prop.unit = unit
    else:
        prop.given.enum = unit
    prop.given.explicit = prop.explicitly_given if prop.explicitly_given is not None else True
    prop.given.name = prop.given_name
    prop.enums = load_enums(context, [prop] + parents, prop.enums)
    return prop


def property_is_private(prop: Property) -> bool:
    return prop.name.startswith("_")


@overload
@commands.link.register(Context, Property)
def link(context: Context, prop: Property):
    commands.link(context, prop.dtype)
    if prop.external:
        if isinstance(prop.external, list):
            for external in prop.external:
                commands.link(context, external)
        else:
            commands.link(context, prop.external)

    model = prop.model

    if prop.model.external and prop.model.external.dataset:
        parents = list(
            itertools.chain(
                [model],
                [model.external.dataset],
                [model.ns],
                model.ns.parents(),
            )
        )
    else:
        parents = list(
            itertools.chain(
                [model],
                [model.ns],
                model.ns.parents(),
            )
        )
    config = context.get("config")
    link_access_param(
        prop, parents, use_given=not property_is_private(prop), default_access=config.default_access_level
    )
    link_enums([prop] + parents, prop.enums, default_access=config.default_access_level)
    if isinstance(prop.dtype, Array) and prop.dtype.items is not None:
        # Array items are not linked as properties, so their access and inline enums are linked here.
        # Items inherit access from the array property, and enums inherit it from the items.
        items = prop.dtype.items
        link_access_param(
            items,
            [prop] + parents,
            use_given=not property_is_private(prop),
            default_access=config.default_access_level,
        )
        link_enums([items, prop] + parents, items.enums, default_access=config.default_access_level)
    # Until linked, `enum` holds the enum name. An unknown name raises `UndefinedEnum`
    # and must not leave the name behind, so `check` never sees a string.
    prop.enum = None
    prop.enum = link_prop_enum(prop)


def _detect_cooperating_reserved_properties_and_check_validity(model: Model) -> None:
    prop = model.id_prop
    if prop is None or not prop.explicitly_given:
        return

    model_ref_set = prop.model.unique
    reserved_id_source_set = prop.external.name

    if (not model_ref_set and not reserved_id_source_set) or (model_ref_set and reserved_id_source_set):
        raise ReservedPropertySourceOrModelRefShouldBeSet(property=prop)

    if model_ref_set:
        if len(model_ref_set[0]) > 1:
            model_primary_key_dtype = String()
            model_primary_key_dtype.name = "string"
        else:
            model_primary_key_dtype = model_ref_set[0][0].dtype
        if model_ref_set and (type(prop.dtype), type(model_primary_key_dtype)) in INCORRECT_DTYPE_COUPLES:
            raise ReservedPropertyTypeShouldMatchPrimaryKey(
                property=prop,
                model=model.name,
                reserved_type=prop.dtype.name,
                primary_type=model_primary_key_dtype.name,
            )


def _load_property_external(
    context: Context,
    manifest: Manifest,
    prop: Property,
    data: Any,  # external data
) -> Attribute:
    if not isinstance(data, dict):
        return _load_property_external(context, manifest, prop, {"name": data})

    config = context.get("config")
    external: Attribute = get_node(
        context,
        config,
        manifest,
        prop.model.eid,
        data,
        group="datasets",
        ctype="attribute",
        parent=prop,
    )
    load_node(context, external, data, parent=prop)
    commands.load(context, external, data, manifest)
    return external


@load.register(Context, Model, dict)
def load(context: Context, model: Model, data: dict) -> dict:
    # check that given data does not have more keys, than model's schema
    non_hidden_keys = []
    for key, prop in model.properties.items():
        if not prop.hidden:
            non_hidden_keys.append(key)

    unknown_props = set(data.keys()) - set(non_hidden_keys)
    if unknown_props:
        raise exceptions.MultipleErrors(
            exceptions.FieldNotInResource(model, property=prop) for prop in sorted(unknown_props)
        )

    result = {}
    for name, prop in model.properties.items():
        value = data.get(name, NA)
        value = load(context, prop.dtype, value)
        if value is not NA:
            result[name] = value
    return result


@load.register(Context, Property, object)
def load(context: Context, prop: Property, value: object) -> object:
    # This load function should be called only with /Model/prop (subresource)
    value = _prepare_prop_data(prop.name, value)
    value[prop.name] = load(context, prop.dtype, value[prop.name])
    return value


def _prepare_prop_data(name: str, data: dict):
    return {
        **{k: v for k, v in data.items() if k.startswith("_") and k not in ("_id", "_content_type")},
        name: {k: v for k, v in data.items() if not k.startswith("_") or k in ("_id", "_content_type")},
    }


@check.register(Context, Model)
def check(context: Context, model: Model):
    check_model_name(context, model)
    if "_id" not in model.properties:
        raise exceptions.MissingRequiredProperty(model, prop="_id")
    dataset = _model_dataset(model)
    check_uri_eli_prefixes(context, model, model, owner="model", dataset=dataset, manifest=model.manifest)
    for scope in model.scopes.values():
        commands.check(context, scope)
        check_uri_eli_prefixes(
            context, model, scope, owner=f"scope {scope.name!r}", dataset=dataset, manifest=model.manifest
        )
    manager = context.get("error_manager")
    for prop in model.properties.values():
        with manager.guard(prop):
            commands.check(context, prop)

    # Check if the model configuration does not contain unknown properties
    rc: RawConfig = context.get("rc")
    model_config = rc.to_dict("models", model.name)
    model_config = flat_dicts_to_nested(model_config)
    if not model_config:
        return

    if properties := model_config.get("properties"):
        for prop in properties:
            if prop not in model.flatprops:
                raise PropertyNotFound(model, property=prop)

    if model.external and not model.external.unknown_primary_key:
        for pkey in model.external.pkeys:
            if isinstance(pkey.dtype, Ref) and pkey.dtype.properties:
                # Not implemented, so the error is reported and the model is implied to have no primary key.
                report_handled(
                    manager,
                    NotImplementedFeature(
                        pkey.dtype,
                        feature=(
                            "Ability to use `ref` type (which contains other set properties) as model's primary key"
                        ),
                    ),
                )
                model.external.unknown_primary_key = True
                break


@check.register(Context, Model, Backend)
def check(context: Context, model: Model, backend: Backend) -> None:
    pass


@check.register(Context, Scope)
def check(context: Context, scope: Scope) -> None:
    check_scope_name(context, scope)


def _model_dataset(model: Model) -> Any:
    """The dataset of a model, which is where the prefixes of its `uri` and `eli` are declared."""
    external = model.external
    return external.dataset if external is not None else None


@check.register(Context, Property)
def check(context: Context, prop: Property):
    check_property_name(context, prop)
    if prop.model is not None:
        dataset = _model_dataset(prop.model)
        manifest = prop.model.manifest
        check_uri_eli_prefixes(context, prop, prop, owner="property", dataset=dataset, manifest=manifest)
        for item in (prop.enum or {}).values():
            owner = f"enum item {item.source!r}"
            check_uri_eli_prefixes(context, prop, item, owner=owner, dataset=dataset, manifest=manifest)
    if prop.enums:
        for enum_name in prop.enums:
            if enum_name:
                manager = context.get("error_manager")
                manager.handle_error(InlineEnumWithName(prop, enum=enum_name))
    if prop.enum:
        for value, item in prop.enum.items():
            commands.check(context, item, prop.dtype, item.prepare)

    commands.check(context, prop.dtype)


@authorize.register(Context, Action, Model)
def authorize(context: Context, action: Action, model: Model):
    authorized(context, model, action, throw=True)


@authorize.register(Context, Action, Property)
def authorize(context: Context, action: Action, prop: Property):
    authorized(context, prop, action, throw=True)


@overload
@commands.get_error_context.register(Model)
def get_error_context(model: Model, *, prefix="this") -> dict[str, str]:
    context = commands.get_error_context(model.manifest, prefix=f"{prefix}.manifest")
    context["schema"] = f"{prefix}.get_eid_for_error_context()"
    context["model"] = f"{prefix}.name"
    context["dataset"] = f"{prefix}.external.dataset.name"
    context["resource"] = f"{prefix}.external.resource.name"
    context["resource.backend"] = f"{prefix}.external.resource.backend.name"
    context["entity"] = f"{prefix}.external.name"
    return context


@overload
@commands.get_error_context.register(Property)
def get_error_context(prop: Property, *, prefix="this") -> dict[str, str]:
    context = commands.get_error_context(prop.model, prefix=f"{prefix}.model")
    context["property"] = f"{prefix}.place"
    context["attribute"] = f"{prefix}.external.name"
    return context


@overload
@commands.get_error_context.register(Page)
def get_error_context(prop: Page, *, prefix="this") -> dict[str, str]:
    context = commands.get_error_context(prop.model, prefix=f"{prefix}.model")
    context["page"] = f"{prefix}.get_repr_for_error()"
    return context


@commands.identifiable.register(Model)
def identifiable(model: Model):
    return model.level is None or model.level >= Level.identifiable


@commands.identifiable.register(Base)
def identifiable(base: Base):
    return base.level is None or base.level >= Level.identifiable


@commands.identifiable.register(Property)
def identifiable(prop: Property):
    return prop.level is None or prop.level >= Level.identifiable


@commands.create_page.register(PageInfo)
def create_page(page_info: PageInfo) -> Page:
    return Page(
        model=page_info.model,
        size=page_info.size,
        enabled=page_info.enabled,
        by={key: PageBy(prop) for key, prop in page_info.keys.items()},
    )


@commands.create_page.register(PageInfo, UrlParams)
def create_page(page_info: PageInfo, params: UrlParams) -> Page:
    params_page = params.page

    enabled = pagination_enabled(page_info.model, params)
    sort_values = extract_params_sort_values(page_info.model, params)
    if sort_values is None:
        enabled = False

    page_by = {key: PageBy(prop) for key, prop in page_info.keys.items()}
    if enabled and sort_values:
        new_order = {}
        allowed_types = get_allowed_page_property_types()
        for key, value in sort_values.items():
            if not isinstance(value.dtype, allowed_types):
                enabled = False
                break

            new_order[key] = PageBy(value)

        for key, value in page_by.items():
            reversed_key = key[1:] if key.startswith("-") else f"-{key}"
            if key not in new_order and reversed_key not in new_order:
                new_order[key] = value

        page_by = new_order

    page = Page(
        model=page_info.model, size=params_page and params_page.size or page_info.size, enabled=enabled, by=page_by
    )

    if enabled and params_page and params_page.values:
        page.update_values_from_list(params_page.values)

    return page


@commands.create_page.register(PageInfo, dict)
def create_page(page_info: PageInfo, data: dict) -> Page:
    page = commands.create_page(page_info)
    model = page_info.model
    for key, value in data.items():
        prop = model.properties.get(key)
        if prop:
            page.add_prop(key, prop, value)
    return page


@commands.create_page.register(PageInfo, (list, set, tuple))
def create_page(page_info: PageInfo, data: list | set | tuple) -> Page:
    page = commands.create_page(page_info)
    page.update_values_from_list(data)
    return page


@commands.create_page.register(PageInfo, object)
def create_page(page_info: PageInfo, data: Any) -> Page:
    return commands.create_page(page_info)


@commands.resolve_property.register(Property, str)
def resolve_property(parent_prop: Property, prop: str) -> Property | None:
    return commands.resolve_property(parent_prop.dtype, prop)


@commands.resolve_property.register(Base, str)
def resolve_property(base: Base, prop: str) -> Property | None:
    if base.default:
        # The model of a default base is not loaded, so none of its properties can be resolved.
        return None
    return commands.resolve_property(base.parent, prop)


@commands.resolve_property.register(Model, str)
def resolve_property(model: Model, prop: str) -> Property | None:
    if prop in model.flatprops:
        return model.flatprops[prop]

    if model.base is not None:
        resolved_base = commands.resolve_property(model.base, prop)
        if resolved_base is not None:
            return resolved_base

    if "." in prop:
        split = prop.split(".")
        resolved_prop = None
        for i in range(len(split) - 1, 0, -1):
            parent_prop = ".".join(split[:i])
            child_prop = ".".join(split[i:])
            parent_resolved_prop = commands.resolve_property(model, parent_prop)
            if parent_resolved_prop is not None:
                resolved_prop = commands.resolve_property(parent_resolved_prop, child_prop)

            if resolved_prop is not None:
                return resolved_prop

    return None
