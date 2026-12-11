from starlette.exceptions import HTTPException
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from spinta import commands
from spinta.auth import authorized
from spinta.backends.helpers import validate_and_return_transaction
from spinta.components import Config, Context, Model, Namespace, UrlParams
from spinta.core.constants import MODEL_INFO_NAME, SYSTEM_MODEL_NAMES
from spinta.core.enums import Action
from spinta.core.ufuncs import Expr, bind
from spinta.exceptions import InvalidExtraScopes, ModelNotFound, NoScopesForNamespaces
from spinta.manifests.components import Manifest
from spinta.utils.json import fix_data_for_json


async def info_api_get(context: Context, request: Request, params: UrlParams, manifest: Manifest) -> Response:
    if params.info_field not in (None, "last_updated"):
        raise HTTPException(status_code=404, detail="Unknown info endpoint.")

    node = params.model
    if params.pk is not None or params.prop is not None:
        raise ModelNotFound(model=node.name)

    if isinstance(node, Model):
        if not _can_read_info(context, node):
            raise ModelNotFound(model=node.name)
        timestamps = _read_update_times(context, manifest, [node.name])
        return JSONResponse({"last_updated_at": timestamps.get(node.name)})

    if not isinstance(node, Namespace):
        raise ModelNotFound(model=node.name)

    # Internal SQL manifests load models into the request's manifest.
    manifest = node.manifest
    config: Config = context.get("config")
    if config.root and node.is_root():
        node = commands.get_namespace(context, manifest, config.root)

    if commands.has_dataset(context, manifest, node.name):
        models = commands.get_dataset_models(context, manifest, node.name).values()
    else:
        models = (
            model
            for model in commands.get_models(context, manifest).values()
            if model.ns.name == node.name
            or params.all
            and any(parent.name == node.name for parent in model.ns.parents())
        )

    model_names = sorted(
        model.name for model in models if not model.name.startswith("_") and _can_read_info(context, model)
    )
    timestamps = _read_update_times(context, manifest, model_names)
    data = [{"model": name, "last_updated_at": timestamps.get(name)} for name in model_names]
    return JSONResponse({"_data": data})


def _can_read_info(context: Context, model: Model) -> bool:
    if model.name in SYSTEM_MODEL_NAMES:
        return False

    try:
        return authorized(context, model, Action.GETALL)
    except (InvalidExtraScopes, NoScopesForNamespaces):
        return False


def _read_update_times(context: Context, manifest: Manifest, model_names: list[str]) -> dict[str, str | None]:
    if not model_names:
        return {}
    model_info = commands.get_model(context, manifest, MODEL_INFO_NAME)
    backend = model_info.backend
    context.attach("transaction", validate_and_return_transaction, context, backend)
    query = Expr("eq", bind("model"), model_names[0]) if len(model_names) == 1 else None
    requested = set(model_names)
    rows = commands.getall(context, model_info, backend, query=query)
    return {row["model"]: fix_data_for_json(row["last_updated_at"]) for row in rows if row["model"] in requested}


async def info_api_post(context: Context, request: Request, params: UrlParams, manifest: Manifest) -> Response:
    if params.info_field != "last_updated":
        raise HTTPException(status_code=404, detail="Unknown info endpoint.")

    model = params.model
    if not isinstance(model, Model) or params.pk is not None or params.prop is not None:
        raise ModelNotFound(model=model.name)

    authorized(
        context,
        model,
        (Action.INSERT, Action.UPDATE, Action.PATCH, Action.DELETE),
        throw=True,
    )

    model_info = commands.get_model(context, manifest, MODEL_INFO_NAME)
    commands.record_model_update_attempt(context, model_info.backend, model_info, model.name)
    return Response(status_code=200)
