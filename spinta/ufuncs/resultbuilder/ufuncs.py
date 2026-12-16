import binascii
import datetime
import json
import math
from decimal import Decimal, InvalidOperation
from typing import Any

import shapely
from shapely.geometry.base import BaseGeometry

from spinta.core.ufuncs import Expr, ufunc
from spinta.exceptions import InvalidBase64String, InvalidValue, NotImplementedFeature, UnableToCast
from spinta.types.datatype import (
    Binary,
    Boolean,
    DataType,
    Date,
    DateTime,
    Integer,
    Money,
    Number,
    String,
    Time,
)
from spinta.types.geometry.components import Geometry
from spinta.ufuncs.querybuilder.components import Selected
from spinta.ufuncs.resultbuilder.components import ResultBuilder
from spinta.ufuncs.resultbuilder.helpers import get_row_value
from spinta.utils.config import asbool
from spinta.utils.money import MoneyValue


@ufunc.resolver(ResultBuilder)
def count(env: ResultBuilder):
    pass


@ufunc.resolver(ResultBuilder, Selected, Selected)
def point(env: ResultBuilder, x: Selected, y: Selected) -> str:
    x = env.data[x.item]
    y = env.data[y.item]
    return f"POINT ({x} {y})"


def _money_operand(env: ResultBuilder, sel: Selected) -> Any:
    # Resolves prepared values (`prepare: "EUR"`) and enums, not only columns
    value = get_row_value(env.context, env, env.data, sel)
    # Dask returns empty CSV cells as NaN
    if isinstance(value, float) and math.isnan(value):
        return None
    return value


@ufunc.resolver(ResultBuilder, Selected, Selected)
def money(env: ResultBuilder, amount: Selected, currency: Selected) -> MoneyValue | None:
    if _is_plain_cast(amount.prep):
        # `number` cast() goes through float, the raw value is exact
        amount = Selected(amount.item, amount.prop)
    amount = _money_operand(env, amount)
    currency = _money_operand(env, currency)
    if amount is None:
        return None
    return MoneyValue(_money_amount(env, amount), currency)


def _is_plain_cast(prep: Any) -> bool:
    return isinstance(prep, Expr) and prep.name == "cast" and not prep.args and not prep.kwargs


def _money_amount(env: ResultBuilder, amount: Any) -> Decimal:
    if isinstance(amount, Decimal):
        return amount
    # A `number` amount is a float, str() keeps the digits it was given with
    if isinstance(amount, float) and amount.is_integer():
        amount = int(amount)
    try:
        return Decimal(str(amount))
    except InvalidOperation:
        raise InvalidValue(env.prop.dtype, value=amount)


@ufunc.resolver(ResultBuilder, Expr)
def split(env: ResultBuilder, expr: Expr):
    args, kwargs = expr.resolve(env)
    return env.call("split", env.this, *args, **kwargs)


@ufunc.resolver(ResultBuilder, type(None), str)
def split(env: ResultBuilder, data: type(None), separator: str):
    return None


@ufunc.resolver(ResultBuilder, str, str)
def split(env: ResultBuilder, data: str, separator: str):
    return data.split(separator)


@ufunc.resolver(ResultBuilder, object, str)
def split(env: ResultBuilder, data: object, separator: str):
    if hasattr(data, "split"):
        return data.split(separator)
    raise NotImplementedFeature(env.prop, feature=f"Ability to split '{type(data)}' type")


@ufunc.resolver(ResultBuilder, str)
def split(env: ResultBuilder, separator: str):
    return env.this.split(separator)


@ufunc.resolver(ResultBuilder, Expr)
def flip(env: ResultBuilder, expr: Expr):
    args, kwargs = expr.resolve(env)
    return env.call("flip", *args, **kwargs)


@ufunc.resolver(ResultBuilder)
def flip(env: ResultBuilder):
    return env.call("flip", env.prop.dtype, env.this)


@ufunc.resolver(ResultBuilder, Geometry, str)
def flip(env: ResultBuilder, dtype: Geometry, value: str):
    values = value.split(";", 1)
    shape: BaseGeometry = shapely.wkt.loads(values[-1])
    inverted: BaseGeometry = shapely.ops.transform(lambda x, y: (y, x), shape)
    inverted: str = shapely.wkt.dumps(inverted, trim=True)
    if len(values) > 1:
        return ";".join([*values[:-1], inverted])
    return inverted


@ufunc.resolver(ResultBuilder, Expr)
def swap(env: ResultBuilder, expr: Expr):
    args, kwargs = expr.resolve(env)
    return env.call("swap", *args, *kwargs)


@ufunc.resolver(ResultBuilder, Expr)
def base64(env: ResultBuilder, expr: Expr) -> str:
    return env.call("base64", env.prop.dtype)


@ufunc.resolver(ResultBuilder, String)
def base64(env: ResultBuilder, dtype: String) -> str:
    try:
        return env.call("base64", env.this).decode("utf-8")
    except (binascii.Error, ValueError):
        raise InvalidBase64String(env.prop.model, property=env.prop.name, value=env.this)


@ufunc.resolver(ResultBuilder, Binary)
def base64(env: ResultBuilder, dtype: Binary) -> bytes:
    try:
        return env.call("base64", env.this)
    except (binascii.Error, ValueError):
        raise InvalidBase64String(env.prop.model, property=env.prop.name, value=env.this)


@ufunc.resolver(ResultBuilder)
def cast(env: ResultBuilder) -> Any:
    return env.call("cast", env.prop.dtype, env.this)


@ufunc.resolver(ResultBuilder, Expr)
def cast(env: ResultBuilder, expr: Expr) -> Any:
    return env.call("cast", env.prop.dtype, env.this)


@ufunc.resolver(ResultBuilder, String, int)
def cast(env: ResultBuilder, dtype: String, value: int) -> str:
    return str(value)


@ufunc.resolver(ResultBuilder, String, type(None))
def cast(env: ResultBuilder, dtype: String, value: None) -> str:
    return ""


@ufunc.resolver(ResultBuilder, Integer, Decimal)
def cast(env: ResultBuilder, dtype: Integer, value: Decimal) -> int:
    return env.call("cast", dtype, float(value))


@ufunc.resolver(ResultBuilder, Integer, float)
def cast(env: ResultBuilder, dtype: Integer, value: float) -> int:
    if value % 1 > 0:
        raise UnableToCast(dtype, value=value, type=dtype.name)
    else:
        return int(value)


@ufunc.resolver(ResultBuilder, String, str)
def cast(env: ResultBuilder, dtype: String, value: str) -> str:
    return value


@ufunc.resolver(ResultBuilder, Integer, str)
def cast(env: ResultBuilder, dtype: Integer, value: str) -> int:
    if value.removeprefix("-").isdigit() or value.removeprefix("+").isdigit():
        return int(value)
    else:
        raise UnableToCast(dtype, value=value, type=dtype.name)


@ufunc.resolver(ResultBuilder, Number, str)
def cast(env: ResultBuilder, dtype: Number, value: str) -> float:
    try:
        return float(Decimal(value))
    except InvalidOperation:
        raise UnableToCast(dtype, value=value, type=dtype.name)


@ufunc.resolver(ResultBuilder, Money, (str, Decimal, int, float, type(None)))
def cast(env: ResultBuilder, dtype: Money, value: Any) -> Decimal:
    # Not through Number cast, which goes through float
    try:
        return dtype.load(value)
    except InvalidValue:
        raise UnableToCast(dtype, value=value, type=dtype.name)


@ufunc.resolver(ResultBuilder, Boolean, str)
def cast(env: ResultBuilder, dtype: Boolean, value: str) -> bool:
    try:
        return asbool(value)
    except ValueError:
        raise UnableToCast(dtype, value=value, type=dtype.name)


@ufunc.resolver(ResultBuilder, Date, str)
def cast(env: ResultBuilder, dtype: Date, value: str) -> datetime.date:
    try:
        return datetime.date.fromisoformat(value)
    except ValueError:
        pass

    try:
        return datetime.datetime.fromisoformat(value).date()
    except ValueError:
        raise UnableToCast(dtype, value=value, type=dtype.name)


@ufunc.resolver(ResultBuilder, Time, str)
def cast(env: ResultBuilder, dtype: Time, value: str) -> datetime.time:
    try:
        return datetime.time.fromisoformat(value)
    except ValueError:
        pass

    try:
        return datetime.datetime.fromisoformat(value).time()
    except ValueError:
        raise UnableToCast(dtype, value=value, type=dtype.name)


@ufunc.resolver(ResultBuilder, DateTime, str)
def cast(env: ResultBuilder, dtype: DateTime, value: str) -> datetime.datetime:
    try:
        return datetime.datetime.fromisoformat(value)
    except ValueError:
        raise UnableToCast(dtype, value=value, type=dtype.name)


@ufunc.resolver(ResultBuilder, String, dict)
def cast(env: ResultBuilder, dtype: String, value: dict) -> str:
    return json.dumps(value, ensure_ascii=False)


@ufunc.resolver(ResultBuilder, String, list)
def cast(env: ResultBuilder, dtype: String, value: list) -> str:
    return json.dumps(value, ensure_ascii=False)


@ufunc.resolver(ResultBuilder, DataType, object)
def cast(env: ResultBuilder, dtype: DataType, value: Any) -> None:
    raise NotImplementedFeature(dtype, feature=f'Prepare method "cast()" for data type {dtype.name}')
