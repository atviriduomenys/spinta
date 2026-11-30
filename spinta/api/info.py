from datetime import UTC, datetime

from starlette.exceptions import HTTPException
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from spinta import commands
from spinta.auth import authorized
from spinta.backends.helpers import validate_and_return_transaction
from spinta.components import Context, Model, Namespace, UrlParams
from spinta.core.enums import Action
from spinta.core.ufuncs import Expr, bind
from spinta.exceptions import ModelNotFound
from spinta.manifests.components import Manifest


async def info_api_get(context: Context, request: Request, params: UrlParams, manifest: Manifest) -> Response:
    if params.info_field not in (None, "last_updated"):
        raise HTTPException(status_code=404, detail="Unknown info endpoint.")

    node = params.model
    if params.pk is not None or params.prop is not None:
        raise ModelNotFound(model=node.name)

    if isinstance(node, Model):
        timestamps = _read_update_times(context, manifest, [node.name])
        return JSONResponse({"last_updated_at": timestamps.get(node.name)})

    if not isinstance(node, Namespace):
        raise ModelNotFound(model=node.name)

    if commands.has_dataset(context, manifest, node.name):
        model_names = sorted(commands.get_dataset_models(context, manifest, node.name))
    else:
        model_names = sorted(
            model.name
            for model in commands.get_models(context, manifest).values()
            if not model.name.startswith("_")
            and (
                model.ns.name == node.name
                or params.all
                and any(parent.name == node.name for parent in model.ns.parents())
            )
        )

    timestamps = _read_update_times(context, manifest, model_names)
    data = [{"model": name, "last_updated_at": timestamps.get(name)} for name in model_names]
    return JSONResponse({"_data": data})


def _read_update_times(context: Context, manifest: Manifest, model_names: list[str]) -> dict[str, str | None]:
    if not model_names:
        return {}
    model_info = commands.get_model(context, manifest, "_model_info")
    backend = model_info.backend
    context.attach("transaction", validate_and_return_transaction, context, backend)
    query = Expr("or", *(Expr("eq", bind("model"), name) for name in model_names))
    rows = commands.getall(context, model_info, backend, query=query)
    return {row["model"]: _format_update_time(row["last_updated_at"]) for row in rows}


def _format_update_time(timestamp: datetime | None) -> str | None:
    if timestamp is None:
        return None
    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=UTC)
    return timestamp.astimezone(UTC).isoformat().replace("+00:00", "Z")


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

    model_info = commands.get_model(context, manifest, "_model_info")
    commands.record_model_update_attempt(context, model_info.backend, model_info, model.name)
    return Response(status_code=200)
