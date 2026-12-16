from collections.abc import Callable, Iterator
from decimal import Decimal, InvalidOperation
from typing import Any

import dask

from spinta import commands
from spinta.components import Context, Model, Property
from spinta.core.ufuncs import Expr
from spinta.datasets.backends.dataframe.backends.csv.components import Csv
from spinta.datasets.backends.dataframe.commands.read import dask_get_all, parametrize_bases
from spinta.datasets.backends.dataframe.ufuncs.components import TabularResource
from spinta.dimensions.param.components import ResolvedParams
from spinta.dimensions.param.helpers import get_param_props, linked_param_values, resolve_url_query_params
from spinta.types.datatype import DataType, Money, Number
from spinta.typing import ObjectData


@commands.getall.register(Context, Model, Csv)
def getall(
    context: Context,
    model: Model,
    backend: Csv,
    *,
    query: Expr = None,
    resolved_params: ResolvedParams = None,
    extra_properties: dict[str, Property] = None,
    **kwargs,
) -> Iterator[ObjectData]:
    resource_builder = TabularResource(context)
    resource_builder.resolve(model.external.resource.prepare)
    url_query = resolve_url_query_params(context, model, model.external.resource, get_param_props(kwargs.get("params")))
    bases = parametrize_bases(
        context,
        model,
        model.external.resource,
        resolved_params,
        model.external.name,
        url_query=url_query,
    )

    builder = backend.query_builder_class(context)
    builder.update(model=model)
    df = dask.dataframe.read_csv(
        list(bases),
        sep=resource_builder.seperator,
        converters=_csv_converters(model),
    )
    params = linked_param_values(model, url_query)
    yield from dask_get_all(context, query, df, backend, model, builder, extra_properties, params=params)


def _csv_converters(model: Model) -> dict[str, Callable[[str], Any]]:
    converters = {
        prop.external.name: converter
        for prop in model.flatprops.values()
        if prop.external and prop.external.name
        for dtype, converter in CSV_CONVERTERS.items()
        if isinstance(prop.dtype, dtype)
    }
    for name in _money_amount_props(model):
        prop = model.flatprops.get(name)
        # Integer amounts are exact already
        if prop and isinstance(prop.dtype, Number) and prop.external and prop.external.name:
            converters[prop.external.name] = _to_decimal
    return converters


def _money_amount_props(model: Model) -> Iterator[str]:
    # A `number` amount of `money(amount, currency)` must not pass through float either
    for prop in model.flatprops.values():
        prepare = prop.external.prepare if prop.external else None
        if isinstance(prop.dtype, Money) and isinstance(prepare, Expr) and prepare.name == "money" and prepare.args:
            amount = prepare.args[0]
            if isinstance(amount, Expr) and amount.name == "bind" and amount.args:
                yield amount.args[0]


def _to_decimal(value: str) -> Decimal | str | None:
    value = value.strip()
    if not value:
        return None
    try:
        amount = Decimal(value)
    except InvalidOperation:
        amount = None
    # Invalid and non-finite left for Money.load() to report
    return amount if amount is not None and amount.is_finite() else value


# Column converters by data type, for values Dask would otherwise parse wrong
CSV_CONVERTERS: dict[type[DataType], Callable[[str], Any]] = {
    # Dask would parse amounts as float, money must stay Decimal
    Money: _to_decimal,
}
