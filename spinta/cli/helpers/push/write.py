import itertools
import json
import time
import uuid
from collections.abc import Iterable, Iterator
from copy import copy
from typing import Any
from urllib.parse import quote

import pprintpp
import requests
import sqlalchemy as sa

import spinta.cli.push as cli_push
from spinta import spyna
from spinta.cli.helpers.data import ModelRow
from spinta.cli.helpers.errors import ErrorCounter
from spinta.cli.helpers.push.components import Error, PushRow, State
from spinta.cli.helpers.push.state import check_push_state, save_push_state
from spinta.cli.helpers.push.utils import get_data_checksum
from spinta.components import Context, Model
from spinta.core.ufuncs import asttoexpr
from spinta.utils.json import fix_data_for_json
from spinta.utils.response import RequestResult, format_request_error, request


def _prepare_rows_for_push(rows: Iterable[PushRow]) -> Iterator[PushRow]:
    for row in rows:
        row.data["_op"] = row.op
        if row.op == "patch":
            where = {
                "name": "eq",
                "args": [
                    {"name": "bind", "args": ["_id"]},
                    row.data["_id"],
                ],
            }
            row.data["_where"] = spyna.unparse(where)
        elif row.op == "insert":
            # if _revision is passed insert action gives ManagedProperty error
            if "_revision" in row.data:
                row.data.pop("_revision")
        elif row.op == "delete" or not row.send:
            pass
        else:
            raise NotImplementedError(row.op)
        yield row


def prepare_rows_with_errors(
    client: requests.Session,
    server: str,
    context: Context,
    rows,
    model: Model,
    table: sa.Table,
    timeout: tuple[float, float],
    error_counter: ErrorCounter = None,
) -> Iterable[ModelRow]:
    conn = context.get("push.state.conn")
    for row in rows:
        type = model.model_type()
        _id = row[table.c.id]
        checksum = row[table.c.checksum]
        data = json.loads(row[table.c.data]) if row[table.c.data] else {}

        result = send_request(
            client,
            f"{server}/{type}/{_id}",
            "GET",
            rows=[],
            data="",
            ignore_statuses=[404],
            error_counter=error_counter,
            timeout=timeout,
        )

        if result.status_code == 404:
            # Was deleted on both - local and target servers
            if not data:
                conn.execute(table.delete().where(table.c.id == _id))
                yield PushRow(model, {"_type": type}, send=False)
            # Need to push again
            else:
                yield PushRow(model, data, checksum=checksum, saved=True, op="insert", error=True)

        elif result.ok and not result.ignored:
            resp = result.data
            # Was deleted on local server, but found on target server,
            # which means we need to delete it
            if not data:
                yield prepare_rows_for_deletion(model, _id, error=True)
            # Was inserted or updated without errors
            elif checksum == get_data_checksum(resp, model):
                conn.execute(
                    table.update().where(table.c.id == _id).values(revision=resp["_revision"], error=False, data=None)
                )
                yield PushRow(model, {"_type": type}, send=False)
                # Need to push again
            else:
                data["_revision"] = resp["_revision"]
                yield PushRow(model, data, checksum=checksum, saved=True, op="patch", error=True)


def prepare_rows_for_deletion(model: Model, _id: str, error: bool = False):
    where = {
        "name": "eq",
        "args": [
            {"name": "bind", "args": ["_id"]},
            _id,
        ],
    }
    return PushRow(model, {"_type": model.name, "_where": spyna.unparse(where)}, saved=True, op="delete", error=error)


def get_row_for_error(
    rows: list[PushRow],
    errors: list[Error] | None = None,
) -> str:
    message = []
    size = len(rows)

    if errors:
        rows_by_id = {row.data["_id"]: row for row in rows if row.data and "_id" in row.data}
        for error in errors:
            ctx = error.get("context") or {}
            if "id" in ctx and ctx["id"] in rows_by_id:
                row = rows_by_id[ctx["id"]]
                message += [
                    f" Model {row.model.name}, data:",
                    " " + pprintpp.pformat(row.data),
                ]

    if len(message) == 0 and size > 0:
        row = rows[0]
        data = pprintpp.pformat(row.data)
        message += [(f" Model {row.model.name}, items in chunk: {size}, first item in chunk:"), data]

    return "\n".join(message)


def _push_to_remote_spinta(
    client: requests.Session,
    server: str,
    rows: Iterable[PushRow],
    chunk_size: int,
    timeout: tuple[float, float],
    *,
    dry_run: bool = False,
    stop_on_error: bool = False,
    error_counter: ErrorCounter = None,
) -> Iterator[PushRow]:
    prefix = '{"_data":['
    suffix = "]}"
    slen = len(suffix)
    chunk = prefix
    ready: list[PushRow] = []

    for row in rows:
        if error_counter:
            if error_counter.has_reached_max():
                break

        data = fix_data_for_json(row.data)
        tmp = data

        if "_page" in data:
            tmp = copy(data)
            tmp.pop("_page")
        data = json.dumps(tmp, ensure_ascii=False)
        if ready and (len(chunk) + len(data) + slen > chunk_size or row.push):
            yield from _send_and_receive(
                client,
                server,
                ready,
                chunk + suffix,
                dry_run=dry_run,
                stop_on_error=stop_on_error,
                error_counter=error_counter,
                timeout=timeout,
            )
            chunk = prefix
            ready = []
        if not row.push and row.send:
            chunk += ("," if ready else "") + data
            ready.append(row)

    if ready:
        if error_counter:
            if not error_counter.has_reached_max():
                yield from _send_and_receive(
                    client,
                    server,
                    ready,
                    chunk + suffix,
                    dry_run=dry_run,
                    stop_on_error=stop_on_error,
                    error_counter=error_counter,
                    timeout=timeout,
                )
        else:
            yield from _send_and_receive(
                client,
                server,
                ready,
                chunk + suffix,
                dry_run=dry_run,
                stop_on_error=stop_on_error,
                error_counter=error_counter,
                timeout=timeout,
            )


def _send_and_receive(
    client: requests.Session,
    server: str,
    rows: list[PushRow],
    data: str,
    timeout: tuple[float, float],
    *,
    dry_run: bool = False,
    stop_on_error: bool = False,
    error_counter: ErrorCounter | None = None,
) -> Iterator[PushRow]:
    if dry_run:
        recv = _send_data_dry_run(data)
    else:
        result = send_request(
            client,
            server,
            "POST",
            rows,
            data,
            stop_on_error=stop_on_error,
            error_counter=error_counter,
            timeout=timeout,
        )
        recv = result.data if result.ok and not result.ignored else None
        if isinstance(recv, dict):
            recv = recv.get("_data")
    yield from _map_sent_and_recv(rows, recv)


def _send_data_dry_run(
    data: str,
) -> list[dict[str, Any]] | None:
    """Pretend data has been sent to a target location."""
    recv = json.loads(data)["_data"]
    for row in recv:
        # Extract id from delete case, it is stored in _where eq expression
        if "_op" in row and row["_op"] == "delete" and "_where" in row:
            id_ = spyna.parse(asttoexpr(row["_where"]))["args"][1]
            row["_id"] = id_

        if "_id" not in row:
            row["_id"] = str(uuid.uuid4())
        if "_revision" not in row:
            row["_revision"] = str(uuid.uuid4())
    return recv


def _map_sent_and_recv(
    sent: list[PushRow],
    recv: list[dict[str, Any]] | None,
) -> Iterator[PushRow]:
    if recv is None:
        # We don't have a response, because there was an error while
        # communicating with the target server.
        for row in sent:
            row.error = True
            yield row
    else:
        assert len(sent) == len(recv), f"len(sent) = {len(sent)}, len(received) = {len(recv)}"
        for sent_row, recv_row in zip(sent, recv):
            if "_id" in sent_row.data:
                _id = sent_row.data["_id"]
            else:
                # after delete
                _id = spyna.parse(sent_row.data["_where"])["args"][1]

            assert _id == recv_row["_id"], f"sent._id = {_id}, received._id = {recv_row['_id']}"
            sent_row.data["_revision"] = recv_row["_revision"]
            sent_row.error = False
            yield sent_row


def _push_rows(
    rows: Iterator[PushRow],
    stop_on_error: bool = False,
    error_counter: ErrorCounter = None,
) -> bool:
    completed = True
    while True:
        try:
            next(rows)
        except StopIteration:
            return completed
        except Exception:
            completed = False
            if error_counter:
                error_counter.increase()

            if stop_on_error:
                raise
            cli_push.log.exception("Error while reading data.")
        if error_counter and error_counter.has_reached_max():
            return False


def send_request(
    client: requests.Session,
    server: str,
    method: str,
    rows: list[PushRow],
    data: str,
    timeout: tuple[float, float],
    *,
    stop_on_error: bool = False,
    ignore_statuses: list[int] | None = None,
    error_counter: ErrorCounter | None = None,
) -> RequestResult:
    data = data.encode("utf-8")
    resp = request(
        client,
        server,
        method,
        data=data,
        timeout=timeout,
        ignore_statuses=ignore_statuses,
        error_counter=error_counter,
        # Cannot add stop_on_error here; otherwise we will lose error message, since its handled separately
    )

    if not resp.ok:
        errors = resp.data.get("errors") if isinstance(resp.data, dict) else None
        cli_push.log.error(
            "Error when sending and receiving data.\n%s\n%s",
            format_request_error(resp, server, timeout),
            get_row_for_error(rows, errors),
        )
        if stop_on_error:
            resp.raise_for_error()

    return resp


def report_model_updates(
    client: requests.Session, server: str, model_names: Iterable[str], timeout: tuple[float, float]
) -> None:
    for model_name in model_names:
        path = quote(model_name, safe="/")
        url = f"{server.rstrip('/')}/{path}/:info/last_updated"
        result = request(client, url, "POST", timeout=timeout, allow_empty_response=True)
        if not result.ok:
            cli_push.log.warning(
                "Could not report the update for %s.\n%s", model_name, format_request_error(result, url, timeout)
            )


def push(
    context: Context,
    client: requests.Session,
    server: str,  # https://example.com/
    models: list[Model],
    rows: Iterable[PushRow],
    timeout: tuple[float, float],
    *,
    state: State | None = None,
    stop_time: int | None = None,  # seconds
    stop_row: int | None = None,  # stop aftern given number of rows
    chunk_size: int | None = None,  # split into chunks of given size in bytes
    dry_run: bool = False,  # do not send or write anything
    stop_on_error: bool = False,  # raise error immediately
    error_counter: ErrorCounter = None,
) -> bool:
    if stop_time:
        rows = _add_stop_time(rows, stop_time)

    if state:
        rows = check_push_state(context, rows, state.metadata)

    rows = _prepare_rows_for_push(rows)

    if stop_row:
        rows = itertools.islice(rows, stop_row)

    rows = _push_to_remote_spinta(
        client, server, rows, chunk_size, dry_run=dry_run, error_counter=error_counter, timeout=timeout
    )
    if state and not dry_run:
        rows = save_push_state(context, rows, state.metadata)

    return _push_rows(rows, stop_on_error, error_counter)


def _add_stop_time(
    rows: Iterable[PushRow],
    stop: int,  # seconds
) -> Iterator[PushRow]:
    start = time.time()
    for row in rows:
        yield row
        if time.time() - start > stop:
            break
