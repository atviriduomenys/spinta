import logging
import pathlib
import uuid

import requests
from typer import Argument, Exit, Option, echo
from typer import Context as TyperContext

from spinta import commands, exceptions
from spinta.auth import get_client_id_from_name, get_clients_path
from spinta.cli.helpers.auth import require_auth
from spinta.cli.helpers.data import ensure_data_dir
from spinta.cli.helpers.errors import ErrorCounter
from spinta.cli.helpers.manifest import convert_str_to_manifest_path
from spinta.cli.helpers.message import cli_error, cli_message
from spinta.cli.helpers.push.components import PUSH_SESSION_ID, State
from spinta.cli.helpers.push.read import read_rows
from spinta.cli.helpers.push.state import init_push_state
from spinta.cli.helpers.push.sync import sync_push_state
from spinta.cli.helpers.push.utils import extract_dependant_nodes, load_initial_page_data
from spinta.cli.helpers.push.write import push_rows
from spinta.cli.helpers.store import attach_backends, attach_keymaps, prepare_manifest
from spinta.client import get_access_token, get_client_credentials
from spinta.components import Config, pagination_enabled
from spinta.core.context import configure_context
from spinta.core.enums import Action, Mode
from spinta.datasets.keymaps.sync import sync_keymap
from spinta.types.namespace import sort_models_by_ref_and_base
from spinta.utils.units import tobytes, toseconds

log = logging.getLogger(__name__)


def push(
    ctx: TyperContext,
    manifests: list[str] | None = Argument(None, help="Source manifest files to copy from"),
    output: str | None = Option(
        None, "-o", "--output", help="Output data to a given location, by default outputs to stdout"
    ),
    credentials: str = Option(
        None, "--credentials", help="Credentials file, defaults to {config_path}/credentials.cfg"
    ),
    dataset: str = Option(None, "-d", "--dataset", help="Push only specified dataset"),
    auth: str = Option(None, "-a", "--auth", help="Authorize as a client, defaults to {default_auth_client}"),
    limit: int = Option(None, help="Limit the number of rows processed per paginated model, including deletions."),
    chunk_size: str = Option("1m", help="Push data in chunks (1b, 1k, 2m, ...), default: 1m"),
    stop_time: str | None = Option(
        None,
        help="Stop pushing after given time (1s, 1m, 2h, ...), by default does not stops until all data is pushed",
    ),
    stop_row: int = Option(None, help="Stop after pushing n rows, by default does not stop until all data is pushed"),
    state: pathlib.Path = Option(
        None,
        help=(
            "Save push state into a file, by default state is saved to "
            "{data_path}/push/{remote}.db SQLite database file"
        ),
    ),
    mode: Mode = Option("external", help="Mode of backend operation, default: external"),
    dry_run: bool = Option(
        False, "--dry-run", help="Read data to be pushed, but do not push or write data to the destination."
    ),
    stop_on_error: bool = Option(False, "--stop-on-error", help="Exit immediately on first error."),
    no_progress_bar: bool = Option(False, "--no-progress-bar", help="Skip counting total rows to improve performance."),
    retry_count: int = Option(5, "--retries", help="Repeat push until this count if there are errors."),
    max_error_count: int = Option(
        50, "--max-errors", help="If errors exceed given number, push command will be stopped."
    ),
    incremental: bool = Option(
        False, "-i", "--incremental", help="Resume each paginated model from its last saved page."
    ),
    page: list[str] | None = Option(None, "--page", help="Page value from which rows will be pushed."),
    page_model: str = Option(None, "--model", help="Model of the page value."),
    synchronize: bool = Option(
        False,
        "--sync",
        help="Synchronize push state and keymap, in {data_path}/push/{remote}.db and {data_path}/keymap.db",
    ),
    read_timeout: float = Option(
        300,
        "--read-timeout",
        help="Timeout for reading a response, default: 5 minutes (300s). The value is in seconds.",
    ),
    connect_timeout: float = Option(5, "--connect-timeout", help="Timeout for connecting, default: 5 seconds."),
):
    """Push data to external data store"""
    synchronize_keymap = synchronize
    synchronize_state = synchronize

    if chunk_size is None:
        cli_error("Chunk size is required and cannot be null.")

    chunk_size = tobytes(chunk_size)

    if stop_time is not None:
        stop_time = toseconds(stop_time)

    timeout = (connect_timeout, read_timeout)

    manifests = convert_str_to_manifest_path(manifests)
    context = configure_context(ctx.obj, manifests, mode=mode)
    store = prepare_manifest(context, full_load=True)
    config: Config = context.get("config")

    if credentials:
        credsfile = pathlib.Path(credentials)
        if not credsfile.exists():
            cli_error(f"Credentials file {credsfile} does not exit.")
    else:
        credsfile = config.credentials_file
    # TODO: Read client credentials only if a Spinta URL is given.
    creds = get_client_credentials(credsfile, output)

    if not state:
        ensure_data_dir(config.data_path / "push")
        state = config.data_path / "push" / f"{creds.remote}.db"

    state = f"sqlite+spinta:///{state}"

    manifest = store.manifest
    if dataset and not commands.has_dataset(context, manifest, dataset):
        cli_error(str(exceptions.NodeNotFound(manifest, type="dataset", name=dataset)))

    ns = commands.get_namespace(context, manifest, "")

    echo(f"Get access token from {creds.server}")
    token = get_access_token(creds)

    client = requests.Session()
    client.headers["Content-Type"] = "application/json"
    client.headers["Authorization"] = f"Bearer {token}"

    override_page = {}
    if page_model and page:
        override_page = {page_model: page}

    max_retries = config.sync_retry_count
    delay_range = config.sync_retry_delay_range

    with context:
        context.set(PUSH_SESSION_ID, str(uuid.uuid4()))

        auth_client = auth or config.default_auth_client
        auth_client = get_client_id_from_name(get_clients_path(config), auth_client)
        require_auth(context, auth_client)

        attach_backends(context, store, manifest)
        attach_keymaps(context, store)
        error_counter = ErrorCounter(max_count=max_error_count)

        models = commands.traverse_ns_models(context, ns, manifest, Action.SEARCH, dataset_=dataset, source_check=True)
        models = sort_models_by_ref_and_base(list(models))

        if incremental or limit is not None:
            options = " and ".join(
                option
                for option, enabled in (("--incremental", incremental), ("--limit", limit is not None))
                if enabled
            )
            non_paginated = [model.name for model in models if not pagination_enabled(model)]
            if models and len(non_paginated) == len(models):
                cli_error(f"{options} require pagination support. All selected models use non-paginated push.")
            if non_paginated:
                cli_message(f"Ignoring {options} for models without pagination: {', '.join(non_paginated)}.")

        state = State(*init_push_state(state, models))
        context.attach("push.state.conn", state.engine.begin)

        # Synchronize keymaps
        with manifest.keymap as km:
            synced = km.has_synced_before()
            if not synced:
                synchronize_keymap = True
            dependant_models = extract_dependant_nodes(context, models, not synchronize_keymap)
            dependant_models = sort_models_by_ref_and_base(dependant_models)
            sync_keymap(
                context=context,
                keymap=km,
                client=client,
                server=creds.server,
                models=dependant_models,
                error_counter=error_counter,
                no_progress_bar=no_progress_bar,
                reset_cid=synchronize_keymap,
                dry_run=dry_run,
                timeout=timeout,
                max_retries=max_retries,
                delay_range=delay_range,
            )

        # Synchronize push state
        if synchronize_state:
            sync_push_state(
                context=context,
                models=models,
                client=client,
                server=creds.server,
                error_counter=error_counter,
                no_progress_bar=no_progress_bar,
                metadata=state.metadata,
                timeout=timeout,
                max_retries=max_retries,
                delay_range=delay_range,
            )

        initial_page_data = load_initial_page_data(context, state.metadata, models, incremental, override_page)

        rows = read_rows(
            context,
            client,
            creds.server,
            models,
            state,
            timeout,
            limit=limit,
            stop_on_error=stop_on_error,
            retry_count=retry_count,
            no_progress_bar=no_progress_bar,
            error_counter=error_counter,
            initial_page_data=initial_page_data,
        )

        push_rows(
            context,
            client,
            creds.server,
            rows,
            state,
            chunk_size,
            timeout,
            stop_time=stop_time,
            stop_row=stop_row,
            dry_run=dry_run,
            stop_on_error=stop_on_error,
            error_counter=error_counter,
        )

        if error_counter.has_errors():
            raise Exit(code=1)
