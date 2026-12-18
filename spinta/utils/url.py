import urllib.parse
from typing import Any

from spinta import exceptions
from spinta.backends.helpers import is_accessible_by_equals_sign
from spinta.components import UrlParseNode
from spinta.spyna import unparse

RULES = {
    "path": {
        "minargs": 0,
    },
    "ns": {
        "maxargs": 0,
    },
    # Recursivelly return all objects under that namespace.
    "all": {
        "maxargs": 0,
    },
    "changes": {
        "minargs": 0,
        "maxargs": 1,
    },
    "format": {
        "maxargs": 1,
    },
    # In batch requests, return summary of what was done.
    "summary": {
        "maxargs": 2,
    },
    # In batch requests, continue execution even if some actions fail.
    "fault-tolerant": {
        "maxargs": 0,
    },
    # Wipe all data of a model or all models in a namespace.
    "wipe": {
        "maxargs": 0,
    },
    # Check manifest.
    "check": {
        "maxargs": 0,
    },
    "inspect": {"maxargs": 0},
    "schema": {"maxargs": 0},
    "move": {"maxargs": 0},
    "custom-scope": {
        "maxargs": 1,
    },
    "info": {
        "minargs": 0,
        "maxargs": 1,
    },
}


def apply_query_rules(rules, params):
    for param in params:
        name = param["name"]
        args = param["args"]

        if name not in rules:
            raise exceptions.UnknownRequestParameter(name=name)

        rule = rules[name]
        maxargs = rule.get("maxargs")
        minargs = rule.get("minargs", 0 if maxargs == 0 else 1)
        if len(args) < minargs:
            # FIXME: This should be an UserError.
            raise Exception(f"At least {minargs} argument is required for {name!r} URL parameter.")

        if maxargs is not None and len(args) > maxargs:
            # FIXME: This should be an UserError.
            raise Exception(f"URL parameter {name!r} can only have {maxargs} arguments.")
    return params


def parse_url_path(path) -> list[UrlParseNode]:
    query = []
    name = None if path.startswith(":") else "path"
    args = []
    parts = map(urllib.parse.unquote, path.split("/")) if path else []
    for part in parts:
        if part.startswith(":"):
            if name is not None:
                query.append(
                    {
                        "name": name,
                        "args": args,
                    }
                )
            name = part[1:]
            args = []
        elif part.startswith("@"):
            if name is not None:
                query.append({"name": name, "args": args})
            name = "custom-scope"
            args = [part[1:]]
        else:
            args.append(part)
    query.append(
        {
            "name": name,
            "args": args,
        }
    )
    apply_query_rules(RULES, query)
    return query


def build_url_path(query: list[UrlParseNode]):
    parts = []
    other = []
    for param in query:
        name = param["name"]
        args = param["args"]
        if (id_prop := param.get("id_prop")) and is_accessible_by_equals_sign(id_prop, args[-1]):
            args[-1] = "=" + args[-1]
        if name == "path":
            parts.extend(args)
        elif name in ("format", "ns", "changes", "info"):
            parts.extend([f":{name}"] + args)
        elif name == "custom-scope":
            parts.append(f"@{args[0]}")
        else:
            other.append(param)
    path = "/".join(map(str, parts))
    if other:
        other = unparse({"type": "expression", "name": "and", "args": other})
        return f"{path}?{other}"
    else:
        return path


def append_query_params(url: str, params: dict[str, Any] | None) -> str:
    """Append `params` to the query string of `url`, existing query parameters are kept."""
    if not params:
        return url
    parsed = urllib.parse.urlparse(url)
    pairs = urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
    pairs.extend((name, str(value)) for name, value in params.items())
    return parsed._replace(query=urllib.parse.urlencode(pairs)).geturl()
