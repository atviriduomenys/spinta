from spinta import commands
from spinta.components import Context, Model
from spinta.exceptions import MissingRefModel, ModelReferenceKeyNotFound
from spinta.types.datatype import Ref
from spinta.types.helpers import replace_missing_key_with_object, replace_undeclared_ref_with_object, set_dtype_backend
from spinta.types.ref import TYPE_REF


@commands.link.register(Context, Ref)
def link(context: Context, dtype: Ref) -> None:
    set_dtype_backend(dtype)

    # XXX: https://github.com/atviriduomenys/spinta/issues/44
    rmodel: str = dtype.model
    if rmodel is None:
        raise MissingRefModel(
            dtype,
            model_name=dtype.prop.model.basename,
            property_name=dtype.prop.name,
            property_type=dtype.prop.dtype.name,
        )
    if rmodel == dtype.prop.model.name:
        # Self reference.
        dtype.model = dtype.prop.model
    else:
        if isinstance(rmodel, Model):
            rmodel = rmodel.name
        if not commands.has_model(context, dtype.prop.model.manifest, rmodel):
            replace_undeclared_ref_with_object(context, dtype.prop, TYPE_REF, rmodel, dtype.refprops or [])
            return
        dtype.model = commands.get_model(context, dtype.prop.model.manifest, rmodel)

    if dtype.refprops:
        refprops = []
        # XXX: https://github.com/atviriduomenys/spinta/issues/44
        raw_refprops: list[str] = dtype.refprops
        for rprop in raw_refprops:
            if rprop not in dtype.model.flatprops:
                error = ModelReferenceKeyNotFound(dtype, ref=rprop, model=dtype.model)
                ref_str = f"{dtype.model.name}[{','.join(raw_refprops)}]"
                replace_missing_key_with_object(context, dtype, TYPE_REF, error, ref_str)
                return
            refprops.append(dtype.model.flatprops[rprop])
        dtype.refprops = refprops
        dtype.explicit = True
    elif dtype.model.external:
        dtype.refprops = [*dtype.model.external.pkeys]
    else:
        dtype.refprops = [dtype.model.id_prop]

    if dtype.model.external and dtype.refprops != dtype.model.external.pkeys:
        dtype.model.add_keymap_property_combination(dtype.refprops)

    if dtype.properties:
        for denorm_prop in dtype.properties.values():
            # denorm_prop.model = dtype.model
            commands.link(context, denorm_prop)
