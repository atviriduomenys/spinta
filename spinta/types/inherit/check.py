from spinta import commands
from spinta.components import Context, Model
from spinta.exceptions import UndefinedPropertyType
from spinta.types.datatype import Inherit


@commands.check.register(Context, Inherit)
def check(context: Context, dtype: Inherit) -> None:
    property = dtype.prop
    if property.is_reserved():
        return None

    property_model = property.model
    property_name = property.name
    base = property_model.base
    if base is not None and not isinstance(base.parent, Model):
        # The base was not linked (its error is already collected), so the property can't be looked up in it.
        return None
    if not base or not base.parent.properties.get(property_name):
        raise UndefinedPropertyType(property_model, property=property_name)
