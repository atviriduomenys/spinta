from spinta import commands
from spinta.components import Context, Model, Property
from spinta.exceptions import RefPropTypeMissmatch
from spinta.types.datatype import ExternalRef, Ref


def _is_linked(dtype: Ref) -> bool:
    """Whether `link` resolved the referenced model and its refprops.

    A link that failed (its error is already collected) leaves the model and the refprops as the names read from
    the manifest. Such a reference has nothing to compare, so `check` skips it.
    """
    return isinstance(dtype.model, Model) and all(isinstance(refprop, Property) for refprop in dtype.refprops or [])


@commands.check.register(Context, Ref)
def check(context: Context, dtype: Ref):
    for prop in dtype.properties.values():
        commands.check(context, prop)


@commands.check.register(Context, ExternalRef)
def check(context: Context, dtype: ExternalRef):
    linked = _is_linked(dtype)
    for prop in dtype.properties.values():
        commands.check(context, prop)
        if not linked:
            continue
        for ref_prop in dtype.refprops:
            if ref_prop.name == prop.name:
                if not isinstance(ref_prop.dtype, type(prop.dtype)):
                    raise RefPropTypeMissmatch(
                        prop.dtype, refprop=ref_prop.name, required_type=ref_prop.dtype.name, given_type=prop.dtype.name
                    )
