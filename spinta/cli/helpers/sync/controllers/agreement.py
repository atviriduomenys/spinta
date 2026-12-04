from __future__ import annotations

from http import HTTPStatus

import requests
from typer import echo

from spinta.cli import REQUEST_TIMEOUT
from spinta.cli.helpers.sync import IDENTIFIER
from spinta.cli.helpers.sync.api_helpers import validate_api_response
from spinta.exceptions import AgreementSyncFailed, UnexpectedAPIResponse


def get_agreement_ids(base_path: str, headers: dict[str, str]) -> list[str]:
    response = requests.get(f"{base_path}/Agreement/", headers=headers, timeout=REQUEST_TIMEOUT)
    validate_api_response(response, {HTTPStatus.OK}, "List agreements")
    return [agreement[IDENTIFIER] for agreement in response.json().get("_data", [])]


def sync_done_agreement(base_path: str, headers: dict[str, str], agreement_id: str) -> None:
    response = requests.put(
        f"{base_path}/Agreement/{agreement_id}/sync-done/",
        headers=headers,
        timeout=REQUEST_TIMEOUT,
    )
    validate_api_response(response, {HTTPStatus.NO_CONTENT}, "Agreement sync done")


def sync_agreements(base_path: str, headers: dict[str, str]) -> None:
    """Marks every agreement the agent can see as synced (status ACTIVE).

    A failing agreement does not stop the others. Failures are reported at the end.
    """
    agreement_ids = get_agreement_ids(base_path, headers)
    if not agreement_ids:
        echo("No agreements to activate.")
        return

    failed_agreement_ids = []
    for agreement_id in agreement_ids:
        try:
            sync_done_agreement(base_path, headers, agreement_id)
        except UnexpectedAPIResponse as error:
            echo(
                f"✗ Agreement {agreement_id} was not activated "
                f"(HTTP {error.context['response_status_code']}): {error.context['response_data']}"
            )
            failed_agreement_ids.append(agreement_id)
        else:
            echo(f"✓ Agreement {agreement_id} activated.")

    if failed_agreement_ids:
        raise AgreementSyncFailed(
            failed_count=len(failed_agreement_ids),
            total_count=len(agreement_ids),
            agreement_ids=", ".join(failed_agreement_ids),
        )

    echo(f"✓ {len(agreement_ids)} agreement(s) activated.")
