import base64
import datetime
import decimal
import pathlib
import uuid

from shapely.geometry.base import BaseGeometry

from spinta.utils.money import MoneyValue


def fix_data_for_json(data):
    if isinstance(data, dict):
        return {k: fix_data_for_json(v) for k, v in data.items()}
    if isinstance(data, list):
        return [fix_data_for_json(v) for v in data]
    if isinstance(data, tuple):
        return tuple(fix_data_for_json(v) for v in data)
    if isinstance(data, datetime.datetime | datetime.date | datetime.time):
        return data.isoformat()
    if isinstance(data, bytes):
        return base64.b64encode(data).decode("ascii")
    if isinstance(data, pathlib.Path):
        return str(data)
    if isinstance(data, MoneyValue):
        return data.dump()
    if isinstance(data, decimal.Decimal):
        return float(data)
    if isinstance(data, int | float | str | type(None)):
        return data
    if isinstance(data, BaseGeometry):
        return data.wkt
    if isinstance(data, uuid.UUID):
        return data.hex
    raise TypeError(f"{type(data)} probably won't serialize to JSON.")
