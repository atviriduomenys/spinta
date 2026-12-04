# Agent instructions for this repository

## Development environment

Run everything inside the Nix dev shell. It provides Python 3.11, the
`poetry` version used by this project, the pinned `ruff`, and the system
libraries Python packages need.

```sh
nix develop
```

Python packages are installed with Poetry, from `poetry.lock`:

```sh
nix develop --command poetry install
```

- Do not use the system `python`, `pip`, or `python -m venv`. The system
  Python has none of the project dependencies.
- The virtualenv is in `.venv/` inside the repository (`poetry.toml` sets
  `in-project = true`). The dev shell puts it on `PATH`.
- Run commands with `nix develop --command <cmd>` or from inside the shell,
  for example `pytest tests/manifests/rdf -q`.
- Use `poetry add` or `poetry update` to change dependencies, and commit the
  updated `poetry.lock`. Do not `pip install` packages into `.venv`.

## Tests and linting

```sh
nix develop --command pytest tests/manifests/rdf -q
nix develop --command ruff check spinta tests
nix develop --command ruff format --check spinta tests
```

Some tests use PostgreSQL (`spinta/testing/config.py`). A test that needs it
fails without a running database, which is not a code problem.

The test database is the `db` service in `docker-compose.yml` (Citus + PostGIS,
port `54321`, user `admin`, password `admin123`). Plain PostgreSQL does not work,
the tests create the `citus` extension.

### Running the database and tests

Other projects on this machine run their own compose stacks, and port `54321`
can clash with them. Before running `docker compose up`, stop running stacks
from other directories. Do not add `-v`, so their volumes are kept. This
prints nothing when only this checkout is running:

```sh
docker compose ls --format json \
  | jq -r --arg cwd "$PWD" '.[] | select(.Status | startswith("running")) | select(.ConfigFiles | startswith($cwd + "/") | not) | .Name' \
  | while read -r name; do docker compose -p "$name" down; done
```

Then start the database, run the tests, and stop the database:

```sh
docker compose up -d db
docker compose ps db            # wait until STATUS shows (healthy)
nix develop --command pytest tests/manifests/mermaid -q
docker compose stop db          # when done
```

## Scope of file changes

Only modify files inside the repository. Put scratch files in `./.tmp/`,
which is git-ignored.
