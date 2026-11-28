import logging
from typing import TYPE_CHECKING

from spinta import exceptions
from spinta.typing import ObjectData

if TYPE_CHECKING:
    from spinta.handlers import ErrorManager

log = logging.getLogger(__name__)


def report_error(
    exc: Exception,
    data: ObjectData | None = None,
    *,
    stop_on_error: bool = True,
) -> Exception:
    if data and "_id" in data and isinstance(exc, exceptions.BaseError):
        exc.context["id"] = data["_id"]
    if stop_on_error:
        raise exc
    else:
        log.error(str(exc))
    return exc


def report_handled(manager: "ErrorManager", error: exceptions.BaseError) -> None:
    """Report an error of an element that is downgraded, so the output goes on (manifest check rule).

    With error collection the error is stored, and the caller goes on with the downgraded element. Without it the error
    is logged, the same way as a downgraded reference (see `spinta.types.helpers`).
    """
    if manager.collect:
        manager.handle_error(error)
    else:
        log.warning(str(error))
