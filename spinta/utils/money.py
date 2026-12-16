import re
from decimal import Decimal
from typing import Any

MONEY_PATTERN = r"^([+-]?\d+(?:\.\d+)?)(?: ([A-Z]{3}))?$"
_money_re = re.compile(MONEY_PATTERN)


class MoneyValue(Decimal):
    # Amount with its currency, so any serializer can write "1.99 EUR"
    # without looking up the property, and never through float.

    currency: str | None

    def __new__(cls, value: Any, currency: str | None = None):
        self = super().__new__(cls, value)
        self.currency = currency
        return self

    def __reduce__(self):
        return type(self), (str(self), self.currency)

    def __copy__(self):
        return self

    def __deepcopy__(self, memo):
        return self

    def __repr__(self) -> str:
        return f"MoneyValue({str(self)!r}, {self.currency!r})"

    def dump(self) -> str:
        return format_money(self, self.currency)


def format_money(amount: Decimal, currency: str | None) -> str:
    # Fixed point, because `1E-7` would not load back
    amount = format(amount, "f")
    return f"{amount} {currency}" if currency else amount


def parse_money(value: Any, currency: str | None) -> Decimal:
    if isinstance(value, bool):
        raise ValueError(value)
    if isinstance(value, int):
        return Decimal(value)
    if isinstance(value, MoneyValue) and value.currency not in (None, currency):
        raise ValueError(value)
    if isinstance(value, Decimal | float):
        # `str()` keeps the given digits, `Decimal(0.1)` would not
        amount = Decimal(str(value))
        if not amount.is_finite():
            raise ValueError(value)
        return amount
    if isinstance(value, str):
        match = _money_re.match(value)
        if match is None or match.group(2) not in (None, currency):
            raise ValueError(value)
        return Decimal(match.group(1))
    raise ValueError(value)


def dump_money_values(data: Any) -> Any:
    # For JSON columns, which do not go through fix_data_for_json()
    if isinstance(data, MoneyValue):
        return data.dump()
    if isinstance(data, dict):
        return {k: dump_money_values(v) for k, v in data.items()}
    if isinstance(data, list):
        return [dump_money_values(v) for v in data]
    return data
