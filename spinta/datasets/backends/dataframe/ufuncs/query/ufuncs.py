from __future__ import annotations

from collections.abc import Iterator
from decimal import Decimal
from functools import partial, reduce
from typing import Any

from dask.dataframe import Series
from pandas.api.types import is_numeric_dtype

from spinta.backends.helpers import is_custom_id_prop, is_custom_revision_prop
from spinta.components import Property
from spinta.core.enums import Action
from spinta.core.ufuncs import Bind, Expr, GetAttr, Unresolved, ufunc
from spinta.datasets.backends.dataframe.ufuncs.query.components import (
    RESERVED_COUNT_PROP,
    Count,
    DaskDataFrameQueryBuilder,
)
from spinta.datasets.backends.dataframe.ufuncs.query.components import (
    DaskSelected as Selected,
)
from spinta.datasets.backends.dataframe.ufuncs.query.helpers import (
    select_external_ref_foreign_key_properties,
    select_ref_foreign_key_properties,
)
from spinta.datasets.components import Param
from spinta.datasets.enums import ExternalIdPattern
from spinta.datasets.helpers import authorized_or_system_request
from spinta.datasets.utils import iterparams
from spinta.dimensions.param.components import ParamProperty, is_param_property
from spinta.exceptions import (
    InvalidArgumentInExpression,
    PropertyNotFound,
    SourceCannotBeList,
    SourceOrPrepareNotAllowed,
)
from spinta.types.datatype import (
    Boolean,
    DataType,
    ExternalRef,
    Integer,
    Money,
    Number,
    PrimaryKey,
    Ref,
)
from spinta.types.text.components import Text
from spinta.ufuncs.components import ForeignProperty
from spinta.ufuncs.querybuilder.helpers import process_literal_value
from spinta.utils.data import take
from spinta.utils.money import parse_money
from spinta.utils.schema import NA


@ufunc.resolver(DaskDataFrameQueryBuilder, Expr)
def testlist(env: DaskDataFrameQueryBuilder, expr: Expr) -> tuple:
    args, kwargs = expr.resolve(env)
    result = []
    for arg in args:
        result.append(process_literal_value(arg))
    return tuple(result)


@ufunc.resolver(DaskDataFrameQueryBuilder, Expr, name="and")
def and_(env, expr):
    args, kwargs = expr.resolve(env)
    # `ParamProperty` is a request-time value sent to the data source as a query param, not a row filter.
    args = [a for a in args if a is not None and not isinstance(a, ParamProperty)]
    return env.call("and", args)


@ufunc.resolver(DaskDataFrameQueryBuilder, list, name="and")
def and_(env, args):
    if len(args) > 1:
        return reduce(lambda x, y: x & y, args)
    elif args:
        return args[0]


@ufunc.resolver(DaskDataFrameQueryBuilder, Expr, name="or")
def or_(env, expr):
    args, kwargs = expr.resolve(env)
    args = [a for a in args if a is not None]
    return env.call("or", args)


@ufunc.resolver(DaskDataFrameQueryBuilder, list, name="or")
def or_(env, args):
    if len(args) > 1:
        return reduce(lambda x, y: x | y, args)
    elif args:
        return args[0]


@ufunc.resolver(DaskDataFrameQueryBuilder)
def distinct(env: DaskDataFrameQueryBuilder):
    if env.model and env.model.external and not env.model.external.unknown_primary_key:
        extracted_columns = [prop.external.name for prop in env.model.external.pkeys if prop.external]
        env.dataframe = env.dataframe.drop_duplicates(extracted_columns)
    else:
        env.dataframe = env.dataframe.drop_duplicates()


@ufunc.resolver(DaskDataFrameQueryBuilder, int)
def limit(env: DaskDataFrameQueryBuilder, n: int):
    env.limit = n


@ufunc.resolver(DaskDataFrameQueryBuilder, int)
def offset(env: DaskDataFrameQueryBuilder, n: int):
    env.offset = n


@ufunc.resolver(DaskDataFrameQueryBuilder, GetAttr)
def _resolve_property(env: DaskDataFrameQueryBuilder, attr: GetAttr) -> Property:
    obj = str(attr.obj)
    name = str(attr.name)
    if obj in env.model.properties:
        prop = env.model.properties.get(obj)
        dtype = getattr(prop, "dtype", None)
        langs = getattr(dtype, "langs", None)
        if isinstance(dtype, Text) and langs:
            if name in langs:
                return env.call("_resolve_property", langs[name])
    return env.call("_resolve_property", attr.obj)


@ufunc.resolver(DaskDataFrameQueryBuilder, Bind)
def _resolve_property(env: DaskDataFrameQueryBuilder, bind: Bind) -> Property | None:
    return env.call("_resolve_property", bind.name)


@ufunc.resolver(DaskDataFrameQueryBuilder, str)
def _resolve_property(env: DaskDataFrameQueryBuilder, prop: str) -> Property | None:
    if prop in env.model.flatprops:
        return env.model.flatprops.get(prop)
    return None


@ufunc.resolver(DaskDataFrameQueryBuilder, Property)
def _resolve_property(env: DaskDataFrameQueryBuilder, prop: Property) -> Property:
    return prop


@ufunc.resolver(DaskDataFrameQueryBuilder, object)
def _resolve_unresolved(env: DaskDataFrameQueryBuilder, value: Any) -> Any:
    if isinstance(value, Unresolved):
        raise ValueError(f"Unresolved value {value!r}.")
    else:
        return value


@ufunc.resolver(DaskDataFrameQueryBuilder, Bind)
def _resolve_unresolved(env: DaskDataFrameQueryBuilder, field: Bind) -> str:
    prop = env.model.flatprops.get(field.name)
    if prop:
        return prop.external.name
    else:
        raise PropertyNotFound(env.model, property=field.name)


@ufunc.resolver(DaskDataFrameQueryBuilder)
def count(env: DaskDataFrameQueryBuilder) -> Count:
    return Count()


@ufunc.resolver(DaskDataFrameQueryBuilder, Expr)
def select(env: DaskDataFrameQueryBuilder, expr: Expr):
    keys = [str(k) for k in expr.args]
    args, kwargs = expr.resolve(env)
    args = list(zip(keys, args)) + list(kwargs.items())

    if env.selected is not None:
        raise RuntimeError("`select` was already called.")

    env.selected = {}
    if args:
        for key, arg in args:
            env.selected[key] = env.call("select", arg)
    else:
        for prop in take(["_id", "_revision", all], env.model.properties).values():
            if prop.name == "_revision" and not is_custom_revision_prop(prop):
                continue
            if authorized_or_system_request(env.context, prop, Action.GETALL):
                env.selected[prop.place] = env.call("select", prop)


@ufunc.resolver(DaskDataFrameQueryBuilder, Bind)
def select(env: DaskDataFrameQueryBuilder, item: Bind, *, nested: bool = False):
    prop = _get_property_for_select(env, item.name, nested=nested)
    return env.call("select", prop)


def _get_property_for_select(
    env: DaskDataFrameQueryBuilder,
    name: str,
    *,
    nested: bool = False,
) -> Property:
    # TODO: `name` can refer to (in specified order):
    #       - var - a defined variable
    #       - param - a parameter if parametrization is used
    #       - item - an item of a dict or list
    #       - prop - a property
    #       Currently only `prop` is resolved.
    prop = env.call("_resolve_property", name)
    if (
        # Check authorization only for top level properties in select list.
        # XXX: Not sure if nested is the right property to user, probably better
        #      option is to check if this call comes from a prepare context. But
        #      then how prepare context should be defined? Probably resolvers
        #      should be called with a different env class?
        #      tag:resolving_private_properties_in_prepare_context
        nested or authorized_or_system_request(env.context, prop, Action.SEARCH)
    ):
        return prop
    else:
        raise PropertyNotFound(env.model, property=name)


@ufunc.resolver(DaskDataFrameQueryBuilder, Property, set)
def select(env: DaskDataFrameQueryBuilder, prop: Property, keys: set) -> Selected:
    return env.call("select", prop.dtype, keys)


@ufunc.resolver(DaskDataFrameQueryBuilder, Property)
def select(env: DaskDataFrameQueryBuilder, prop: Property) -> Selected:
    if prop.place not in env.resolved:
        if isinstance(prop.external, list):
            raise SourceCannotBeList(prop)
        if is_param_property(prop):
            # Source-less property linked to a resource param (`param()`) has no dataframe column. Its value
            # was already resolved by the query builder (URL value or `input()` default) and is passed in
            # `env.params` by param name.
            result = Selected(prop=prop, prep=env.params.get(prop.param.name))
        elif prop.external and prop.external.prepare is not NA:
            # If property doesn't have external name - it describes query parameter
            # If `prepare` formula is given, evaluate formula.
            if isinstance(prop.external.prepare, Expr):
                result = env(this=prop).resolve(prop.external.prepare)
            else:
                result = prop.external.prepare
            # XXX: Maybe interpretation of prepare formula should be done under
            #      a different Env? This way, select resolvers would know when
            #      properties are resolved under a formula context and for
            #      example would be able to decide to not check permissions on
            #      properties.
            #      tag:resolving_private_properties_in_prepare_context
            result = env.call("select", prop.dtype, result)
        elif prop.external and prop.external.name:
            # If prepare is not given, then take value from `source`.
            result = env.call("select", prop.dtype)
        elif is_custom_id_prop(prop):
            pkeys = prop.model.external.pkeys or list(take(prop.model.properties).values())
            if len(pkeys) == 1:
                prep = env.call("select", pkeys[0])
            else:
                prep = [env.call("select", pk) for pk in pkeys]
            result = Selected(prop=prop, prep=prep)
        elif prop.is_reserved():
            # Reserved properties never have external source.
            result = env.call("select", prop.dtype)
        elif not prop.dtype.requires_source:
            # Some property types do not require source (object, text, etc)
            result = env.call("select", prop.dtype)
        else:
            # If `source` is not given, return None.
            result = Selected(prop=prop, prep=None)
        assert isinstance(result, Selected), prop
        env.resolved[prop.place] = result
    return env.resolved[prop.place]


@ufunc.resolver(DaskDataFrameQueryBuilder, Text, set)
def select(env: DaskDataFrameQueryBuilder, dtype: Text, languages: set) -> Selected:
    prep = {}
    for lang in languages:
        if lang in dtype.langs:
            prep[lang] = env.call("select", dtype.langs[lang])
        else:
            raise PropertyNotFound(dtype.prop.model, property=dtype.prop, lang=lang)
    return Selected(prop=dtype.prop, prep=prep)


@ufunc.resolver(DaskDataFrameQueryBuilder, DataType)
def select(env: DaskDataFrameQueryBuilder, dtype: DataType) -> Selected:
    return Selected(
        item=dtype.prop.external.name,
        prop=dtype.prop,
    )


@ufunc.resolver(DaskDataFrameQueryBuilder, Text)
def select(env: DaskDataFrameQueryBuilder, dtype: Text) -> Selected:
    prep = {}
    for lang, prop in dtype.langs.items():
        prep[lang] = env.call("select", prop)
    return Selected(prop=dtype.prop, prep=prep)


@ufunc.resolver(DaskDataFrameQueryBuilder, DataType, object)
def select(env: DaskDataFrameQueryBuilder, dtype: DataType, prep: Any) -> Selected:
    if isinstance(prep, str):
        # XXX: Backwards compatibility thing.
        #      str values are interpreted as Bind values and Bind values are
        #      assumed to be properties. So here we skip
        #      `env.call('select', prep)` and return `prep` as is.
        #      This should be eventually removed, once backwards compatibility
        #      for resolving strings as properties is removed.
        return Selected(prop=dtype.prop, prep=prep)
    elif isinstance(prep, Expr):
        # If `prepare` expression returns another expression, then this means,
        # it must be processed on values returned by query.
        prop = dtype.prop
        if prop.external and prop.external.name:
            sel = env.call("select", dtype)
            return Selected(item=sel.item, prop=sel.prop, prep=prep)
        else:
            return Selected(item=None, prop=prop, prep=prep)
    else:
        if prep is not None:
            result = env.call("select", prep)
        else:
            result = None
        if isinstance(result, Selected):
            return result
        return Selected(prop=dtype.prop, prep=result)


@ufunc.resolver(DaskDataFrameQueryBuilder, PrimaryKey)
def select(
    env: DaskDataFrameQueryBuilder,
    dtype: PrimaryKey,
) -> Selected:
    model = dtype.prop.model
    pkeys = (model.base and model.base.pk) or model.external.pkeys
    if not pkeys:
        # If primary key is not specified use all properties to uniquely
        # identify row.
        pkeys = take(model.properties).values()

    result = {
        ExternalIdPattern.ID_KEY.value: {prop.name: env.call("select", prop) for prop in pkeys},
        ExternalIdPattern.COMBINATIONS_KEY.value: {},
    }
    for required_pk_combination in model.required_keymap_properties:
        combination_result = {}
        for prop_name in required_pk_combination:
            prop = env.call("_resolve_property", prop_name)
            combination_result[prop.name] = env.call("select", prop)
        result[ExternalIdPattern.COMBINATIONS_KEY.value][required_pk_combination] = combination_result
    return Selected(prop=dtype.prop, prep=result)


@ufunc.resolver(DaskDataFrameQueryBuilder, Selected)
def select(env: DaskDataFrameQueryBuilder, selected: Selected) -> Selected:
    return selected


@ufunc.resolver(DaskDataFrameQueryBuilder, Ref, GetAttr)
def select(env: DaskDataFrameQueryBuilder, dtype: Ref, prep: GetAttr) -> Selected | None:
    resolved_prep = env.call("select", prep)

    result = {}
    if not dtype.inherited:
        refprop = dtype.refprops[0]
        result[ExternalIdPattern.ID_KEY.value] = Selected(prop=dtype.prop, prep={refprop.name: resolved_prep})

    for prop in dtype.properties.values():
        sel = env.call("select", prop)
        result[prop.name] = sel

    return Selected(prop=dtype.prop, prep=result)


@ufunc.resolver(DaskDataFrameQueryBuilder, Ref, object)
def select(env: DaskDataFrameQueryBuilder, dtype: Ref, prep: Any) -> Selected:
    fpr = ForeignProperty(None, dtype, dtype.model.id_prop.dtype)
    return Selected(
        prop=dtype.prop,
        prep=env.call("select", fpr, fpr.right.prop),
    )


@ufunc.resolver(DaskDataFrameQueryBuilder, Ref)
def select(env: DaskDataFrameQueryBuilder, dtype: Ref) -> Selected:
    prep = {}
    if not dtype.inherited:
        prep[ExternalIdPattern.ID_KEY.value] = Selected(
            prop=dtype.prop, prep=select_ref_foreign_key_properties(env, dtype)
        )

    for prop in dtype.properties.values():
        sel = env.call("select", prop)
        prep[prop.name] = sel

    return Selected(prop=dtype.prop, prep=prep)


@ufunc.resolver(DaskDataFrameQueryBuilder, Ref, (list, tuple))
def select(env: DaskDataFrameQueryBuilder, dtype: Ref, data: list | tuple) -> Selected:
    prep = {}
    if not dtype.inherited:
        prep[ExternalIdPattern.ID_KEY.value] = Selected(
            prop=dtype.prop, prep=select_ref_foreign_key_properties(env, dtype, properties=data)
        )

    for prop in dtype.properties.values():
        sel = env.call("select", prop)
        prep[prop.name] = sel

    return Selected(prop=dtype.prop, prep=prep)


@ufunc.resolver(DaskDataFrameQueryBuilder, ExternalRef)
def select(env: DaskDataFrameQueryBuilder, dtype: ExternalRef) -> Selected:
    prep = {}
    if not dtype.inherited:
        prep.update(select_external_ref_foreign_key_properties(env, dtype))

    for prop in dtype.properties.values():
        sel = env.call("select", prop)
        prep[prop.name] = sel

    return Selected(prop=dtype.prop, prep=prep)


@ufunc.resolver(DaskDataFrameQueryBuilder, ExternalRef, (list, tuple))
def select(env: DaskDataFrameQueryBuilder, dtype: ExternalRef, data: list | tuple) -> Selected:
    prep = {}
    if not dtype.inherited:
        prep.update(select_external_ref_foreign_key_properties(env, dtype, properties=data))

    for prop in dtype.properties.values():
        sel = env.call("select", prop)
        prep[prop.name] = sel

    return Selected(prop=dtype.prop, prep=prep)


@ufunc.resolver(DaskDataFrameQueryBuilder, GetAttr)
def select(env: DaskDataFrameQueryBuilder, attr: GetAttr) -> Selected:
    resolved = env.resolve_property(attr)
    return env.call("select", resolved)


@ufunc.resolver(DaskDataFrameQueryBuilder, ForeignProperty)
def select(
    env: DaskDataFrameQueryBuilder,
    fpr: ForeignProperty,
) -> Selected:
    return env.call("select", fpr, fpr.right.prop)


@ufunc.resolver(DaskDataFrameQueryBuilder, ForeignProperty, Property)
def select(
    env: DaskDataFrameQueryBuilder,
    fpr: ForeignProperty,
    prop: Property,
) -> Selected:
    resolved_key = fpr / prop
    if resolved_key not in env.resolved:
        if isinstance(prop.external, list):
            raise ValueError("Source can't be a list, use prepare instead.")
        if prop.external.prepare is not NA:
            if isinstance(prop.external.prepare, Expr):
                result = env(this=prop).resolve(prop.external.prepare)
            else:
                result = prop.external.prepare
            result = env.call("select", fpr, prop.dtype, result)
        else:
            result = env.call("select", fpr, prop.dtype)
        assert isinstance(result, Selected), prop
        env.resolved[resolved_key] = result
    return env.resolved[resolved_key]


@ufunc.resolver(DaskDataFrameQueryBuilder, ForeignProperty, DataType)
def select(
    env: DaskDataFrameQueryBuilder,
    fpr: ForeignProperty,
    dtype: DataType,
) -> Selected:
    # TODO need join for this to work
    return Selected(
        item=dtype.prop.external.name,
        prop=dtype.prop,
    )


@ufunc.resolver(DaskDataFrameQueryBuilder, ForeignProperty, DataType, object)
def select(
    env: DaskDataFrameQueryBuilder,
    fpr: ForeignProperty,
    dtype: DataType,
    prep: Any,
) -> Selected:
    result = env.call("select", fpr, prep)
    return Selected(prop=dtype.prop, prep=result)


@ufunc.resolver(DaskDataFrameQueryBuilder, ForeignProperty, tuple)
def select(
    env: DaskDataFrameQueryBuilder,
    fpr: ForeignProperty,
    prep: tuple[Any],
) -> tuple[Any]:
    return tuple(env.call("select", fpr, v) for v in prep)


@ufunc.resolver(DaskDataFrameQueryBuilder, ForeignProperty, Bind)
def select(env: DaskDataFrameQueryBuilder, fpr: ForeignProperty, item: Bind):
    model = fpr.right.prop.model
    prop = env.call("_resolve_property", item)
    if authorized_or_system_request(env.context, prop, Action.SEARCH):
        return env.call("select", fpr, prop)
    else:
        raise PropertyNotFound(model, property=item.name)


@ufunc.resolver(DaskDataFrameQueryBuilder, ForeignProperty, PrimaryKey)
def select(
    env: DaskDataFrameQueryBuilder,
    fpr: ForeignProperty,
    dtype: PrimaryKey,
) -> Selected:
    model = dtype.prop.model
    pkeys = model.external.pkeys

    if not pkeys:
        raise RuntimeError(f"Can't join {dtype.prop} on right table without primary key.")

    if len(pkeys) == 1:
        prop = pkeys[0]
        result = env.call("select", fpr, prop)
    else:
        result = [env.call("select", fpr, prop) for prop in pkeys]
    return Selected(prop=dtype.prop, prep=result)


@ufunc.resolver(DaskDataFrameQueryBuilder, list)
def select(
    env: DaskDataFrameQueryBuilder,
    prep: list[Any],
) -> list[Any]:
    return [env.call("select", v) for v in prep]


@ufunc.resolver(DaskDataFrameQueryBuilder, tuple)
def select(
    env: DaskDataFrameQueryBuilder,
    prep: tuple[Any],
) -> tuple[Any]:
    return tuple(env.call("select", v) for v in prep)


@ufunc.resolver(DaskDataFrameQueryBuilder, dict)
def select(
    env: DaskDataFrameQueryBuilder,
    prep: dict[str, Any],
) -> dict[str, Any]:
    return {k: env.call("select", v) for k, v in prep.items()}


@ufunc.resolver(DaskDataFrameQueryBuilder, Count)
def select(
    env: DaskDataFrameQueryBuilder,
    value: Count,
) -> Selected:
    env.count = True
    return Selected(item=RESERVED_COUNT_PROP)


@ufunc.resolver(DaskDataFrameQueryBuilder, Expr)
def base64(env: DaskDataFrameQueryBuilder, expr: Expr) -> Expr:
    return expr  # Expression will be resolved in ResultBuilder


COMPARE = [
    "eq",
    "ne",
    "lt",
    "le",
    "gt",
    "ge",
    "startswith",
    "contains",
]


@ufunc.resolver(DaskDataFrameQueryBuilder, Bind, object, names=COMPARE)
def compare(env: DaskDataFrameQueryBuilder, op: Bind, field: object, value: Any):
    prop = env.call("_resolve_property", field)
    if prop:
        if is_param_property(prop):
            # Source-less property linked to a resource param (`param()`): the value is sent to the data source
            # as a query parameter and there is no dataframe column to filter by.
            return None
        return env.call(op, prop.dtype, value)
    return None


@ufunc.resolver(DaskDataFrameQueryBuilder, DataType, object, name="eq")
def eq_(env: DaskDataFrameQueryBuilder, dtype: DataType, obj: object) -> Series:
    name = dtype.prop.external.name
    return env.dataframe[name] == str(obj)


@ufunc.resolver(DaskDataFrameQueryBuilder, Integer, object, name="eq")
def eq_(env: DaskDataFrameQueryBuilder, dtype: Integer, obj: object) -> Series:
    name = dtype.prop.external.name
    return env.dataframe[name] == obj


@ufunc.resolver(DaskDataFrameQueryBuilder, Number, object, name="eq")
def eq_(env: DaskDataFrameQueryBuilder, dtype: Number, obj: object) -> Series:
    name = dtype.prop.external.name
    column = env.dataframe[name]
    if not is_numeric_dtype(column.dtype):
        # Amount of `money()` is read as Decimal, but `number` compares as float
        column = column.map(_decimal_to_float, meta=(name, object))
    return column == obj


def _decimal_to_float(value: Any) -> Any:
    return float(value) if isinstance(value, Decimal) else value


@ufunc.resolver(DaskDataFrameQueryBuilder, Money, object, name="eq")
def eq_(env: DaskDataFrameQueryBuilder, dtype: Money, obj: object) -> Series:
    # Source may hold floats or "0.1 EUR" strings, and Decimal("0.1") != 0.1
    name = dtype.prop.external.name
    column = env.dataframe[name].map(partial(_parse_money, currency=dtype.prop.unit), meta=(name, object))
    return column == dtype.load(obj)


def _parse_money(value: Any, currency: str | None) -> Any:
    try:
        return parse_money(value, currency)
    except ValueError:
        return value


@ufunc.resolver(DaskDataFrameQueryBuilder, Boolean, object, name="eq")
def eq_(env: DaskDataFrameQueryBuilder, dtype: Boolean, obj: object) -> Series:
    name = dtype.prop.external.name
    return env.dataframe[name] == obj


@ufunc.resolver(DaskDataFrameQueryBuilder, Param, name="eval")
def eval_(env: DaskDataFrameQueryBuilder, param: Param) -> Iterator[str]:
    resolved_values = (
        param_values.get(param.name)
        for param_values in iterparams(env.context, env.model, env.model.manifest, [param], env.query)
        if param_values.get(param.name)
    )

    return resolved_values


@ufunc.resolver(DaskDataFrameQueryBuilder, Bind, Bind, name="getattr")
def getattr_(env: DaskDataFrameQueryBuilder, obj: Bind, attr: Bind) -> Any:
    return GetAttr(obj, attr)


@ufunc.resolver(DaskDataFrameQueryBuilder, Bind, Bind, Bind, name="getattr")
def getattr_(env: DaskDataFrameQueryBuilder, source: Bind, obj: Bind, attr: Bind) -> Any:
    raise SourceOrPrepareNotAllowed(source=str(source))


@ufunc.resolver(DaskDataFrameQueryBuilder, Expr)
def cast(env: DaskDataFrameQueryBuilder, expr: Expr) -> Expr:
    args, kwargs = expr.resolve(env)
    if args or kwargs:
        arguments = args + list(kwargs.values())
        raise InvalidArgumentInExpression(arguments=arguments, expr="cast")

    return Expr("cast")


@ufunc.resolver(DaskDataFrameQueryBuilder, Bind, Bind)
def money(env: DaskDataFrameQueryBuilder, amount: Bind, currency: Bind) -> Expr:
    return Expr(
        "money",
        env.call("select", amount, nested=True),
        env.call("select", currency, nested=True),
    )
