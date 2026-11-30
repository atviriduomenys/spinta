from __future__ import annotations

import base64
import dataclasses
import datetime
import enum
import json
import logging
import os
import pathlib
import re
import time
import uuid
import warnings
from collections import defaultdict
from functools import cached_property
from itertools import chain
from threading import Lock
from typing import Any, Literal, TypedDict

import requests
import ruamel.yaml
from authlib.oauth2 import OAuth2Error, OAuth2Request, rfc6749, rfc6750, rfc7662
from authlib.oauth2.rfc6749 import OAuth2Payload, grants, list_to_scope
from authlib.oauth2.rfc6749.errors import InvalidClientError
from authlib.oauth2.rfc6749.util import scope_to_list
from authlib.oauth2.rfc6750.errors import InsufficientScopeError
from authlib.oauth2.rfc8414 import AuthorizationServerMetadata
from cachetools import LRUCache, cached
from cachetools.keys import hashkey
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives.asymmetric import rsa
from joserfc import jwt
from joserfc.errors import BadSignatureError, DecodeError, InvalidTokenError, JoseError
from joserfc.jwk import RSAKey, import_key
from joserfc.jwt import JWTClaimsRegistry
from multipledispatch import dispatch
from requests import RequestException
from starlette.datastructures import FormData, Headers, QueryParams
from starlette.exceptions import HTTPException
from starlette.responses import JSONResponse

from spinta import commands
from spinta.components import Config, Context, Model, Namespace, Property, ScopeFormatterFunc
from spinta.core.enums import Access, Action
from spinta.exceptions import (
    AuthorizedClientsOnly,
    BasicAuthRequired,
    ClientAlreadyExists,
    ClientsIdFolderNotFound,
    ClientsKeymapNotFound,
    ClientWithNameAlreadyExists,
    InvalidClientFileFormat,
    InvalidClientsKeymapStructure,
    InvalidExtraScopes,
    InvalidScopes,
    InvalidToken,
    ModelNotFound,
    NoScopesForNamespaces,
    NoTokenValidationKey,
    RequiredConfigParam,
)
from spinta.utils import passwords
from spinta.utils.config import get_clients_path, get_helpers_path, get_id_path, get_keymap_path
from spinta.utils.scopes import name_to_scope
from spinta.utils.types import is_str_uuid
from spinta.warnings import ScopeFormatDeprecationWarning

log = logging.getLogger(__name__)
yaml = ruamel.yaml.YAML(typ="safe")

yml = ruamel.yaml.YAML()
yml.indent(mapping=2, sequence=4, offset=2)
yml.width = 80
yml.explicit_start = False

# File permission constants for sensitive authentication files
OWNER_READABLE_FILE = 0o600  # rw------- (owner read/write only)
OWNER_READABLE_DIR = 0o700  # rwx------ (owner read/write/execute only)
WORLD_READABLE_FILE = 0o644  # rw-r--r-- (owner read/write, others read)

# Cache limits
CLIENT_FILE_CACHE_SIZE_LIMIT = 1000
KEYMAP_CACHE_SIZE_LIMIT = 1
DEFAULT_CLIENT_ID_CACHE_SIZE_LIMIT = 1
# `credentials.cfg` section with the Catalog credentials; `default` is its old name.
KATALOGAS_CREDENTIALS_SECTION = "katalogas"
DEFAULT_CREDENTIALS_SECTION = "default"
DEPRECATED_SCOPE_PREFIX = "spinta_"

# joserfc requires an explicit allow-list of signing algorithms (unlike the
# deprecated authlib.jose, it rejects non-recommended algorithms such as RS512
# by default). These match the key types supported by decode_kty_from_alg.
ALLOWED_JWT_ALGORITHMS = ["RS256", "RS384", "RS512", "ES256", "ES384", "ES512"]

# Scope types taken from authlib.oauth2.rfc6749.util.scope_to_list
SCOPE_TYPE = tuple | list | set | str | None
Kid = str  # key id


class JWK(TypedDict):
    kid: str
    kty: str
    alg: str
    use: str
    n: str
    e: str


class JWKS(TypedDict):
    keys: list[JWK]


class KeyType(enum.Enum):
    public = "public"
    private = "private"


class Scopes(enum.Enum):
    """
    These are special scopes, that are not created from `Action` enum using authorize function.
    """

    # Grants access to manipulate client files through API
    AUTH_CLIENTS = "auth_clients"

    # Grants access to introspect access tokens issued to any client
    AUTH_INTROSPECT = "auth_introspect"

    # Grants access to change its own client file backends
    CLIENT_BACKENDS_UPDATE_SELF = "client_backends_update_self"

    # Grants access to generate inspect files through API
    INSPECT = "inspect"

    # Grants access to manipulate backend schema through API
    SCHEMA_WRITE = "schema_write"

    # Grants access to change meta fields (like _id) through request
    SET_META_FIELDS = "set_meta_fields"

    def __str__(self) -> str:
        return self.value


class AuthorizationServer(rfc6749.AuthorizationServer):
    def __init__(self, context):
        super().__init__()
        self.register_grant(grants.ClientCredentialsGrant)
        self.register_token_generator(
            "default",
            rfc6750.BearerToken(
                access_token_generator=self._generate_token,
                expires_generator=self._get_expires_in,
            ),
        )
        self._context = context
        self._private_key = None

        config = self.context.get("config")
        if not (config.token_validation_key or config.token_validation_keys_download_url):
            self._private_key = load_key(context, KeyType.private, required=False)

        self.register_endpoint(IntrospectionEndpoint)

    @property
    def context(self) -> Context:
        return self._context

    def enabled(self) -> bool:
        return self._private_key is not None

    def create_oauth2_request(self, request: StarletteOAuth2Data) -> OAuth2Request:
        return get_auth_request(request)

    def handle_response(self, status_code: int, payload: Any, headers: Any) -> JSONResponse:
        return JSONResponse(payload, status_code=status_code, headers=dict(headers))

    def handle_error_response(
        self,
        request: OAuth2Request,
        error: OAuth2Error,
    ) -> JSONResponse:
        log.exception("Authorization server error: %s", error)
        return super().handle_error_response(request, error)

    def send_signal(self, *args, **kwargs):
        pass

    def query_client(self, client_name: str) -> Client:
        path = get_clients_path(self._context.get("config"))
        return query_client(path, client_name, is_name=True)

    def save_token(self, token, request):
        pass

    def _get_expires_in(self, client: Client, grant_type: str) -> int:
        return int(datetime.timedelta(days=10).total_seconds())

    def _generate_token(self, grant_type: str, client: Client, user: str, scope: str, **kwargs) -> str:
        expires_in = self._get_expires_in(client, grant_type)
        scopes = set(scope.split()) if scope else set()
        return create_access_token(self._context, self._private_key, client.id, expires_in, scopes)


class ResourceProtector(rfc6749.ResourceProtector):
    def __init__(
        self,
        context: Context,
        Validator: type[rfc6750.BearerTokenValidator],
    ):
        super().__init__()
        self.register_token_validator(Validator(context))


class IntrospectionEndpoint(rfc7662.IntrospectionEndpoint):
    CLIENT_AUTH_METHODS = ["client_secret_basic"]
    SUPPORTED_TOKEN_TYPES = ("access_token",)

    def query_token(self, token_string: str, token_type_hint: str | None) -> Token | None:
        protector: ResourceProtector = self.server.context.get("auth.resource_protector")
        try:
            return authenticate_token(protector, token_string, "bearer")
        except (InvalidToken, JoseError):
            return None

    def check_params(self, request: OAuth2Request, client: Client) -> None:
        super().check_params(request, client)
        if not client_has_scope(self.server.context, client, Scopes.AUTH_INTROSPECT):
            raise InsufficientScopeError()

    def check_permission(self, token: Token, client: Client, request: OAuth2Request) -> bool:
        # Client scope is enforced in check_params (403 if missing); no per-token limit.
        return True

    def introspect_token(self, token: Token) -> dict:
        return {
            "active": True,
            "token_type": "Bearer",
            "client_id": token.get_client_id(),
            "scope": token.get_scope(),
            "sub": token.get_sub(),
            "aud": token.get_aud(),
            "iss": token.get_iss(),
            "exp": token.get_exp(),
            "iat": token.get_iat(),
            "jti": token.get_jti(),
        }


def load_all_public_keys(context: Context) -> list[RSAKey]:
    config = context.get("config")
    token_validation_key = config.token_validation_key
    token_validation_keys_download_url = config.token_validation_keys_download_url

    if isinstance(token_validation_key, dict) and token_validation_key:
        local_public_keys: list[RSAKey] = []
        if "keys" in token_validation_key:
            for key in token_validation_key["keys"]:
                local_public_keys.append(import_key(key))
        else:
            local_public_keys = [import_key(token_validation_key)]
        return local_public_keys
    elif token_validation_keys_download_url:
        return load_downloaded_public_keys(context)
    else:
        return [load_key(context, KeyType.public)]


def load_downloaded_public_keys(context: Context) -> list[RSAKey]:
    config = context.get("config")
    if not config.downloaded_public_keys_file:
        log.error("config.downloaded_public_keys_file is not set")
        return []
    if not config.downloaded_public_keys_file.exists():
        log.error(f"File {config.downloaded_public_keys_file} does not exist")
        return []

    with config.downloaded_public_keys_file.open() as f:
        return [import_key(key) for key in json.load(f)["keys"]]


def download_and_store_public_keys(context: Context) -> JWKS | None:
    config = context.get("config")
    if not config.token_validation_keys_download_url:
        return None
    log.info("Downloading public keys from %s", config.token_validation_keys_download_url)
    try:
        response = requests.get(config.token_validation_keys_download_url)
    except RequestException as e:
        log.exception(
            f"Failed to download public keys from {config.token_validation_keys_download_url}. Exception: {e}"
        )
        return None
    if not response.ok or "keys" not in response.json():
        log.error(
            f"Failed to download public keys from {config.token_validation_keys_download_url}. Response: {response.text}"
        )
        return None

    jwks: JWKS = response.json()

    if not os.path.exists(config.downloaded_public_keys_file):
        log.warning(f"Warning: {config.downloaded_public_keys_file=} does not exist. Creating it now.")
        os.makedirs(os.path.dirname(config.downloaded_public_keys_file), exist_ok=True)
        with open(config.downloaded_public_keys_file, "x") as f:
            json.dump({}, f)

    with open(config.downloaded_public_keys_file, "w") as f:
        json.dump(jwks, f, indent=4)
        log.info(f"Successfully downloaded public keys ({jwks}) from {config.downloaded_public_keys_file=}")

    return jwks


class BearerTokenValidator(rfc6750.BearerTokenValidator):
    def __init__(self, context: Context):
        super().__init__()
        self._context = context
        self._default_public_key: RSAKey = load_key(context, KeyType.public)
        self._all_public_keys: list[RSAKey] = load_all_public_keys(context)

    def _decode(self, token_string: str, key) -> dict:
        claims = jwt.decode(token_string, key, algorithms=ALLOWED_JWT_ALGORITHMS).claims
        config = self._context.get("config")
        _require_auth_config(config)
        JWTClaimsRegistry(
            iss={"essential": True, "value": config.auth_server_id},
            aud={"essential": True, "value": config.resource_server_id},
            client_id={"essential": True},
            exp={"essential": True},
            iat={"essential": True},
        ).validate(claims)
        return claims

    def decode_token(self, token_string: str) -> dict:
        if not token_string:
            raise InvalidToken("Token string is required")

        try:
            token_header = decode_unverified_header(token_string)
            if kid := (token_header.get("kid") or token_header.get("key")):
                for key in self._all_public_keys:
                    if key.kid and str(key.kid) == str(kid):
                        return self._decode(token_string, key)
            if "alg" not in token_header:
                raise InvalidToken(error="Token header missing 'alg'")
            token_kty = decode_kty_from_alg(token_header["alg"])
            for key in self._all_public_keys:
                is_not_encryption_key = key.get("use") != "enc"
                key_algorithm = key.get("alg")
                is_same_algorithm = key_algorithm and token_header["alg"] == key_algorithm
                is_same_algorithm_type = key.key_type and key.key_type == token_kty
                if is_not_encryption_key and (is_same_algorithm or is_same_algorithm_type):
                    try:
                        return self._decode(token_string, key)
                    except BadSignatureError:
                        continue
        except (JoseError, DecodeError, InvalidTokenError) as e:
            raise InvalidToken(error=str(e))
        raise InvalidToken(f"No public key found for token {token_header=}")

    def authenticate_token(self, token_string: str) -> Token:
        return Token(token_string, self)


class Client(rfc6749.ClientMixin):
    id: str
    name: str
    secret_hash: str
    scopes: set[str]
    backends: dict[str, dict[str, Any]]
    contract_scopes: dict[str, list[str]]

    def __init__(
        self,
        *,
        id_: str,
        name_: str,
        secret_hash: str,
        scopes: list[str],
        backends: dict[str, dict[str, Any]],
        contract_scopes: dict[str, list[str]],
    ) -> None:
        self.id = id_
        self.name = name_
        self.secret_hash = secret_hash
        self.scopes = set(scopes)
        self.backends = backends
        self.contract_scopes = contract_scopes

        # Auth method used for token endpoint.
        # More info: token_endpoint_auth_method https://datatracker.ietf.org/doc/html/rfc7591#autoid-5
        self.token_endpoint_auth_method = "client_secret_basic"

        # Allowed grant types.
        # More info: grant_types https://datatracker.ietf.org/doc/html/rfc7591#autoid-5
        self.grant_types = ["client_credentials"]

    def __repr__(self) -> str:
        cls = type(self)
        return f"{cls.__module__}.{cls.__name__}(id={self.id!r})"

    def get_client_id(self) -> str:
        return self.id

    def get_allowed_scope(self, scope: str) -> str:
        scopes = set(scope_to_list(scope))
        unknown_scopes = scopes - self.scopes
        if unknown_scopes:
            log.warning("requested unknown scopes: %s", ", ".join(sorted(unknown_scopes)))
            unknown_scopes = ", ".join(sorted(unknown_scopes))
            raise InvalidScopes(scopes=unknown_scopes)
        else:
            result = list_to_scope(scopes)
            return result

    def check_client_secret(self, client_secret: Any) -> bool:
        log.debug(f"Incorrect client {self.id!r} secret hash.")
        return passwords.verify(client_secret, self.secret_hash)

    def check_endpoint_auth_method(self, method: str, endpoint: str) -> bool:
        if endpoint in ("token", "introspection"):
            return method == self.token_endpoint_auth_method
        return False

    def check_grant_type(self, grant_type: str) -> bool:
        return grant_type in self.grant_types

    def check_requested_scopes(self, scopes: set) -> bool:
        unknown_scopes = scopes - self.scopes
        if unknown_scopes:
            log.warning("requested unknown scopes: %s", ", ".join(sorted(unknown_scopes)))
            unknown_scopes = ", ".join(sorted(unknown_scopes))
            raise InvalidScopes(scopes=unknown_scopes)
        else:
            return True

    def get_all_contract_scopes(self) -> set[str]:
        return set(chain.from_iterable(self.contract_scopes.values()))


def decode_unverified_header(token: str) -> dict[str, Any]:
    try:
        if isinstance(token, bytes):
            token = token.decode("utf-8")

        header_b64 = token.split(".")[0]

        # Add padding if missing
        header_b64 += "=" * (-len(header_b64) % 4)
        header_bytes = base64.urlsafe_b64decode(header_b64)

        return json.loads(header_bytes)
    except (UnicodeDecodeError, DecodeError, json.JSONDecodeError, ValueError, IndexError) as e:
        raise InvalidToken(token=token) from e


def decode_kty_from_alg(alg: str) -> Literal["RSA", "EC", None]:
    """Get Key Type from Token Algorithm."""
    if alg.startswith("RS"):
        return "RSA"
    if alg.startswith("ES"):
        return "EC"
    return None


class Token(rfc6749.TokenMixin):
    def __init__(self, token_string, validator: BearerTokenValidator):
        self._token = validator.decode_token(token_string)

        self.expires_in = self._token["exp"] - self._token["iat"]
        self.client_id = self.get_client_id()

        self._validator = validator

    def valid_scope(self, scope: SCOPE_TYPE) -> bool:
        required_scopes = scope_to_list(scope)
        return not self._validator.scope_insufficient(self.get_scope(), required_scopes)

    def check_scope(self, scope: SCOPE_TYPE) -> bool:
        token_scopes = set(scope_to_list(self._token.get("scope", "")))
        if any(token_scope for token_scope in token_scopes if token_scope.startswith(DEPRECATED_SCOPE_PREFIX)):
            warnings.warn(
                "using 'spinta_*' scopes is deprecated and will be removed in a future version."
                " Use 'uapi:*' scopes instead, see:"
                " https://ivpk.github.io/uapi/#section/Authorization/Scope",
                ScopeFormatDeprecationWarning,
                stacklevel=2,
            )

        if self.valid_scope(scope):
            return True

        # Scope is not valid. Raise an exception
        client_id = self.get_client_id()

        require_all_scopes = isinstance(scope, str)
        scope_list = [scope] if require_all_scopes else scope

        missing_scopes = ", ".join(
            sorted(single_scope for single_scope in scope_list if not single_scope.startswith(DEPRECATED_SCOPE_PREFIX))
        )

        if require_all_scopes:
            message = f"Missing required scopes: {missing_scopes}"
            log.error(f"client {client_id!r} is missing required scopes: %s", missing_scopes)
        else:
            message = f"Missing one of required scopes: {missing_scopes}"
            log.error(f"client {client_id!r} is missing one of required scopes: %s", missing_scopes)

        raise InsufficientScopeError(description=message)

    # No longer mandatory, but will keep it, since it is used in other places.
    def get_client_id(self) -> str:
        return self._token.get("client_id", "")

    def get_sub(self) -> str:  # User.
        return self._token.get("sub", "")

    def get_aud(self) -> str | list[str]:  # Resource server (audience).
        return self._token.get("aud", "")

    def get_jti(self) -> str:
        return self._token.get("jti", "")

    def get_iss(self) -> str:
        return self._token.get("iss", "")

    def get_exp(self) -> int | None:
        return self._token.get("exp")

    def get_iat(self) -> int | None:
        return self._token.get("iat")

    # Currently required implementations for authlib >= 1.0
    # https://gist.github.com/lepture/506bfc29b827fae87981fc58eff2393e#token-model

    def get_scope(self) -> str:
        return self._token.get("scope", "")

    def check_client(self, client) -> bool:
        return self.get_client_id() == client.id

    def get_expires_in(self) -> int:
        return self.expires_in

    def is_revoked(self) -> bool:
        return False

    def is_expired(self) -> bool:
        return time.time() > self._token["exp"]

    @staticmethod
    def _collect_available_namespaces(context: Context) -> set[str]:
        """Collects all scopes that can be used to get data from currently loaded manifest"""

        manifest = context.get("store").manifest
        model_namespaces = chain.from_iterable(
            model.get_namespaces()
            for model in commands.get_models(context, manifest).values()
            if not model.name.startswith("_")
        )

        return set(model_namespaces)

    @staticmethod
    def _get_scope_namespace(single_scope: str, scope_prefixes: list[str]) -> str:
        """Removes spinta prefixes and action suffixes, leaving only namespace part of scope"""
        for prefix in scope_prefixes:
            if single_scope.startswith(prefix):
                single_scope = single_scope.removeprefix(prefix)

        for action in Action.scope_action_values():
            if single_scope.endswith(action):
                single_scope = single_scope.removesuffix(action)

        # A custom or property scope, `Model/@{name}`, belongs to its model.
        return re.sub(r"/@[^/]+/?$", "", single_scope)

    def _get_namespace_scope_map(self, scope_prefixes: list[str]) -> dict[str, set[str]]:
        """
        Splits JWT scope into separate scopes and build a mapping of namespaces to their corresponding scopes
        """
        scope_dict = defaultdict(set)
        for scope in scope_to_list(self.get_scope()):
            if namespace := self._get_scope_namespace(scope, scope_prefixes):
                scope_dict[namespace].add(scope)

        return dict(scope_dict)

    def _get_scopes_from_model_namespaces(self, model_namespaces: set[str], scope_prefixes: list[str]) -> set[str]:
        """Returns only JWT scopes that match any namespaces from manifest"""
        scope_namespace_map = self._get_namespace_scope_map(scope_prefixes)

        return {
            scope
            for namespace, scopes in scope_namespace_map.items()
            if namespace in model_namespaces
            for scope in scopes
        }

    def check_contract_scopes(self, context: Context) -> None:
        """
        Checks if there are no extra JWT scopes from manifest namespaces comparing to contract scopes saved
        in client's file.
        """

        if not (model_namespaces := self._collect_available_namespaces(context)):
            raise NoScopesForNamespaces(namespaces=[])

        config = context.get("config")
        client = query_client(get_clients_path(config), self.get_client_id())

        contract_scopes = client.get_all_contract_scopes()
        filtered_jwt_scopes = self._get_scopes_from_model_namespaces(
            model_namespaces, [config.scope_prefix, config.scope_prefix_udts]
        )

        if not filtered_jwt_scopes:
            raise NoScopesForNamespaces(namespaces=", ".join(sorted(model_namespaces)))
        elif not contract_scopes.issuperset(filtered_jwt_scopes):
            raise InvalidExtraScopes(extra_scopes=", ".join(sorted(filtered_jwt_scopes - contract_scopes)))


class AdminToken(rfc6749.TokenMixin):
    def valid_scope(self, scope: SCOPE_TYPE, **kwargs) -> bool:
        return True

    def check_scope(self, scope: SCOPE_TYPE, **kwargs) -> bool:
        return True

    def get_sub(self) -> str:  # User.
        return "admin"

    def get_aud(self) -> str:  # Client.
        return "admin"

    def get_jti(self) -> str:
        return "admin"

    def get_client_id(self) -> str:
        return self.get_aud()

    def check_contract_scopes(self, context: Context) -> None:
        pass


@dataclasses.dataclass
class StarletteOAuth2Data:
    method: str
    uri: str
    headers: Headers
    query: QueryParams
    form: FormData


class StarletteOAuth2Payload(OAuth2Payload):
    # Implementation was taken from DjangoOAuth2Payload

    def __init__(self, data: StarletteOAuth2Data):
        self.query = data.query
        self.form = data.form

    @property
    def data(self) -> dict:
        data = {}
        data.update(self.query)
        data.update(self.form)
        return data

    @cached_property
    def datalist(self) -> dict:
        values = defaultdict(list)
        for k in self.query:
            values[k].extend(self.query.getlist(k))
        for k in self.form:
            values[k].extend(self.form.getlist(k))
        return values


class StarletteOAuth2Request(OAuth2Request):
    def __init__(self, data: StarletteOAuth2Data):
        super().__init__(method=data.method, uri=data.uri, headers=data.headers)
        self.payload = StarletteOAuth2Payload(data)
        self._data = data

    @property
    def args(self) -> QueryParams:
        return self._data.query

    @property
    def form(self) -> FormData:
        return self._data.form


def authenticate_token(protector: ResourceProtector, token: str, type_: str) -> Token:
    type_ = type_.lower()
    validator = protector.get_token_validator(type_)
    return validator.authenticate_token(token)


def get_auth_token(context: Context) -> Token:
    scope = None  # Scopes will be validated later using Token.check_scope
    request: OAuth2Request = context.get("auth.request")

    config = context.get("config")
    if config.default_auth_client and "authorization" not in request.headers:
        default_id = get_default_auth_client_id(context)
        if default_id:
            token = create_client_access_token(context, default_id)
            request.headers = request.headers.mutablecopy()
            request.headers["authorization"] = f"Bearer {token}"

    elif config.http_basic_auth:
        token = get_token_from_http_basic_auth(context, request)
        if token is not None:
            request.headers = request.headers.mutablecopy()
            request.headers["authorization"] = f"Bearer {token}"

    resource_protector = context.get("auth.resource_protector")
    try:
        token = resource_protector.validate_request(scope, request)
    except JoseError as e:
        raise HTTPException(status_code=400, detail=e.error)

    return token


def get_token_from_http_basic_auth(context: Context, request: OAuth2Request):
    if "authorization" not in request.headers:
        raise BasicAuthRequired()

    auth = request.headers["authorization"]
    if " " not in auth:
        raise BasicAuthRequired()

    method, value = request.headers["authorization"].split(None, 1)
    method = method.lower()
    if method != "basic":
        # Pass authentication to authlib.
        return

    value = base64.b64decode(value).decode()
    client, secret = value.split(":", 1)

    # Get client.
    try:
        config = context.get("config")
        client = query_client(get_clients_path(config), client, is_name=True)
    except InvalidClientError:
        raise BasicAuthRequired()

    # Check secret.
    if not client.check_client_secret(secret):
        raise BasicAuthRequired()

    return create_client_access_token(context, client)


def get_auth_request(data: StarletteOAuth2Data) -> StarletteOAuth2Request:
    return StarletteOAuth2Request(data)


def create_key_pair():
    return rsa.generate_private_key(public_exponent=65537, key_size=2048, backend=default_backend())


def load_key_from_file(config: Config, key_type: KeyType) -> dict | None:
    keypath = config.config_path / "keys" / f"{key_type.value}.json"
    if keypath.exists():
        with keypath.open() as f:
            return json.load(f)
    return None


def load_key(context: Context, key_type: KeyType, *, required: bool = True) -> RSAKey | None:
    key = None
    config = context.get("config")
    default_key = load_key_from_file(config, key_type)

    # Public key can be set via configuration.
    if key_type == KeyType.public:
        key = config.token_validation_key

    # Load key from a file.
    if key is None:
        key = default_key

    if isinstance(key, dict) and "keys" in key:
        # Left for backwards compatibility in case private/public file has multiple keys.
        keys = [k for k in key["keys"] if k.get("alg") == "RS512"]
        if keys:
            key = keys[0]
        elif key != default_key:
            key = default_key
        else:
            key = None

    if key is None:
        if required:
            raise NoTokenValidationKey(key_type=key_type.value)
        else:
            return None

    return import_key(key)


def create_client_access_token(context: Context, client: str | Client):
    private_key = load_key(context, KeyType.private)
    if isinstance(client, str):
        client = query_client(get_clients_path(context.get("config")), client)
    expires_in = int(datetime.timedelta(days=10).total_seconds())
    return create_access_token(context, private_key, client.id, expires_in, client.scopes)


class ClientCredentialsServerMetadata(AuthorizationServerMetadata):
    def validate_response_types_supported(self):
        # RFC 8414 marks this REQUIRED, but a client_credentials-only server has
        # no authorization endpoint and therefore no response types. Allow empty,
        # keep the JSON-array type check.
        response_types_supported = self.get("response_types_supported")
        if response_types_supported and not isinstance(response_types_supported, list):
            raise ValueError('"response_types_supported" MUST be JSON array')


def get_authorization_server_metadata(context: Context) -> ClientCredentialsServerMetadata:
    config = context.get("config")
    _require_auth_config(config)
    if not config.auth_server_url:
        raise RequiredConfigParam(name="auth_server_url")
    base = config.auth_server_url
    return ClientCredentialsServerMetadata(
        {
            "issuer": config.auth_server_id,
            "token_endpoint": f"{base}/auth/token",
            "introspection_endpoint": f"{base}/auth/introspect",
            "jwks_uri": f"{base}/.well-known/jwks.json",
            "grant_types_supported": ["client_credentials"],
            "response_types_supported": [],
            "token_endpoint_auth_methods_supported": ["client_secret_basic"],
            "introspection_endpoint_auth_methods_supported": ["client_secret_basic"],
        }
    )


def _require_auth_config(config) -> None:
    if not config.auth_server_id:
        raise RequiredConfigParam(name="auth_server_id")
    if not config.resource_server_id:
        raise RequiredConfigParam(name="resource_server_id")


def create_access_token(
    context: Context,
    private_key,
    client: str,
    expires_in: int = None,
    scopes: set[str] = None,
):
    config = context.get("config")
    _require_auth_config(config)

    if expires_in is None:
        expires_in = int(datetime.timedelta(minutes=10).total_seconds())

    header = {
        "typ": "JWT",
        "alg": "RS512",
    }

    iat = int(time.time())
    exp = iat + expires_in
    scopes = " ".join(sorted(scopes)) if scopes else ""
    jti = str(uuid.uuid4())
    payload = {
        "iss": config.auth_server_id,
        "sub": client,
        "aud": [config.resource_server_id],
        "client_id": client,
        "iat": iat,
        "exp": exp,
        "scope": scopes,
        "jti": jti,
    }
    return jwt.encode(header, payload, private_key, algorithms=ALLOWED_JWT_ALGORITHMS)


def get_client_file_path(path: pathlib.Path, client: str) -> pathlib.Path:
    is_uuid = is_str_uuid(client)
    client_file = path / "unknown" / f"{client}.yml"
    if is_uuid:
        client_file = get_id_path(path) / client[:2] / client[2:4] / f"{client[4:]}.yml"
    return client_file


def client_has_scope(context: Context, client: Client, scope: Scopes | str) -> bool:
    scopes = {
        get_scope_name(context, None, scope, is_udts=False),
        get_scope_name(context, None, scope, is_udts=True),
    }

    return bool(scopes & client.scopes)


def check_scope(context: Context, scope: Scopes | str) -> bool:
    config = context.get("config")
    token = context.get("auth.token")

    if isinstance(scope, Scopes):
        scope = scope.value

    return token.check_scope([f"{config.scope_prefix}{scope}", f"{config.scope_prefix_udts}:{scope}"])


def has_scope(context: Context, scope: Scopes | str, raise_error: bool = True) -> bool:
    valid_scope = False
    try:
        check_scope(context, scope)
        valid_scope = True
    except InsufficientScopeError as error:
        if raise_error:
            raise error

    return valid_scope


def get_scope_name(
    context: Context,
    node: Namespace | Model | Property | None,
    action: Action | Scopes,
    is_udts: bool = False,
) -> str:
    config = context.get("config")

    if node is None:
        name = ""
    elif isinstance(node, Namespace):
        name = node.name
    elif isinstance(node, Model):
        name = node.model_type()
    elif isinstance(node, Property):
        name = node.model.model_type() + "/@" + node.place if is_udts else node.model.model_type() + "_" + node.place
    else:
        raise Exception(f"Unknown node type {node}.")

    if is_udts:
        template = "{prefix}{name}/:{action}" if name else "{prefix}:{action}"
    else:
        template = "{prefix}{name}_{action}" if name else "{prefix}{action}"

    return name_to_scope(
        template,
        name,
        maxlen=config.scope_max_length,
        params={
            "prefix": config.scope_prefix_udts if is_udts else config.scope_prefix,
            "action": "create" if action.value == "insert" and is_udts else action.value,
        },
        is_udts=is_udts,
    )


def get_clients_list(path: pathlib.Path) -> list:
    id_path = get_id_path(path)
    validate_id_path(id_path)

    ids = []

    id_items = os.listdir(id_path)
    for id0 in id_items:
        if len(id0) != 2:
            continue

        id0_items = os.listdir(id_path / id0)
        for id1 in id0_items:
            if len(id1) != 2:
                continue

            id1_items = os.listdir(id_path / id0 / id1)
            for uuid_item in id1_items:
                if uuid_item.endswith(".yml") and len(uuid_item) == 36:
                    ids.append(f"{id0}{id1}{uuid_item[:-4]}")
    return ids


def authorized(
    context: Context,
    node: Namespace | Model | Property,
    action: Action,
    *,
    throw: bool = False,
    scope_formatter: ScopeFormatterFunc = None,
):
    config: Config = context.get("config")

    # Disable access to nodes that have lower access level than config.access
    if config.access > node.access:
        if throw:
            raise ModelNotFound(model=node.name)
        return False

    token = context.get("auth.token")

    # Unauthenticated clients can only access nodes if spinta config.access is open.
    unauthenticated = token.get_client_id() == get_default_auth_client_id(context)
    if unauthenticated and config.access < Access.open:
        if throw:
            raise AuthorizedClientsOnly()
        else:
            return False

    # Add explicit node scope
    scopes = [node]

    # Add parent node scopes
    ns = None
    if isinstance(node, Property):
        # Hidden nodes also require explicit scope.
        # XXX: `hidden` parameter should only be used for API control, not
        #      access control. See docs.
        if not node.hidden:
            scopes.append(node.model)
            scopes.append(node.model.ns)
            ns = node.model.ns
    elif isinstance(node, Model):
        scopes.append(node.ns)
        ns = node.ns
    elif isinstance(node, Namespace):
        ns = node

    # Add all parent namespace scopes too.
    if ns:
        scopes.extend(ns.parents())

    # Build scope names.
    scope_formatter = scope_formatter or config.scope_formatter
    if not isinstance(action, list | tuple):
        action = [action]
    scopes = [
        scope_formatter(context, scope, act, is_udts) for act in action for scope in scopes for is_udts in [False, True]
    ]
    # Check if client has at least one of required scopes.
    if granted_by_custom_scope(context, node, action):
        is_token_valid = True
    elif throw:
        is_token_valid = token.check_scope(scopes)
    else:
        is_token_valid = token.valid_scope(scopes)

    # Contract scopes are only checked for non-open nodes and when check_contract_scopes is enabled
    if config.check_contract_scopes and node.access < Access.open:
        token.check_contract_scopes(context)

    return is_token_valid


# Request context key: models this request reads through a custom scope (`Model/@scope`) the token grants,
# mapped to a `CustomScopeGrant`.
CUSTOM_SCOPES = "auth.custom_scopes"
CUSTOM_SCOPE_ACTIONS = (Action.GETALL, Action.SEARCH, Action.GETONE)


@dataclasses.dataclass(frozen=True)
class CustomScopeGrant:
    """What a custom scope gives: its selected property names (None for all) and its filters."""

    selected: frozenset[str] | None
    filters: list[dict]


def custom_scope_name(context: Context, model: Model, scope: str, action: Action) -> str:
    config: Config = context.get("config")
    return f"{config.scope_prefix_udts}{model.model_type()}/@{scope}/:{action.value}"


def granted_custom_scopes(context: Context, model: Model, action: Action) -> list[str]:
    """Names of the model's custom scopes the token grants for a read action."""
    if action not in CUSTOM_SCOPE_ACTIONS:
        return []
    config: Config = context.get("config")
    token = context.get("auth.token")
    return [
        name
        for name, scope in model.scopes.items()
        # A scope below the access level this Spinta serves is not served, like a property would not be.
        if config.access <= (model.access if scope.access is None else scope.access)
        and token.valid_scope(custom_scope_name(context, model, name, action))
    ]


def custom_scope_grant(context: Context, model: Model) -> CustomScopeGrant | None:
    """The custom scope this request reads `model` through, if access to it comes from one."""
    if not context.has(CUSTOM_SCOPES):
        return None
    return context.get(CUSTOM_SCOPES).get(model.model_type())


def _selects_whole(selected: frozenset[str], place: str) -> bool:
    return any(place == name or place.startswith(f"{name}.") for name in selected)


def custom_scope_selects_whole(context: Context, prop: Property) -> bool:
    """Whether the custom scope, if any, gives all of `prop` rather than only some of its nested properties."""
    grant = custom_scope_grant(context, prop.model)
    return grant is None or grant.selected is None or _selects_whole(grant.selected, prop.place)


def granted_by_custom_scope(context: Context, node: Namespace | Model | Property, action: Action) -> bool:
    """Whether the custom scope this request reads through grants `node`, for reading only."""
    actions = action if isinstance(action, list | tuple) else [action]
    model = node.model if isinstance(node, Property) else node
    if not isinstance(model, Model) or (grant := custom_scope_grant(context, model)) is None:
        return False
    # The token was checked for the request's action when the scope was applied. Reading then checks properties
    # with other read actions too (the SQL backend's getone checks `getall`), so any read action is allowed here.
    if any(act not in CUSTOM_SCOPE_ACTIONS for act in actions):
        return False
    if not isinstance(node, Property):
        return True
    if node.hidden:
        # A hidden property needs its own scope, or a scope that names it.
        return grant.selected is not None and _selects_whole(grant.selected, node.place)
    if grant.selected is None:
        return True
    # A parent is allowed as the path to its selected children; `custom_scope_selects_whole` guards reading it whole.
    return _selects_whole(grant.selected, node.place) or any(
        name.startswith(f"{node.place}.") for name in grant.selected
    )


def auth_server_keys_exists(path: pathlib.Path):
    return (path / "keys/private.json").exists() and (path / "keys/public.json").exists()


def gen_auth_server_keys(
    path: pathlib.Path,
    *,
    overwrite: bool = False,
    exist_ok: bool = False,
) -> tuple[pathlib.Path, pathlib.Path]:
    path = path / "keys"
    path.mkdir(exist_ok=True)
    os.chmod(path, OWNER_READABLE_DIR)

    files = (
        path / "private.json",
        path / "public.json",
    )

    if overwrite:
        create = True
    else:
        create = False
        for file in files:
            if file.exists():
                if not exist_ok:
                    raise KeyFileExists(f"{file} file already exists.")
            else:
                create = True

    if create:
        private_key = create_key_pair()
        public_key = private_key.public_key()

        with files[0].open("w") as f:
            result = RSAKey.import_key(private_key, {"kty": "RSA"})
            json.dump(result.as_dict(private=True), f, indent=4, ensure_ascii=False)
        os.chmod(files[0], OWNER_READABLE_FILE)

        with files[1].open("w") as f:
            result = RSAKey.import_key(public_key, {"kty": "RSA"})
            json.dump(result.as_dict(private=False), f, indent=4, ensure_ascii=False)
        os.chmod(files[1], WORLD_READABLE_FILE)

    return files


class KeyFileExists(Exception):
    pass


def client_exists(path: pathlib.Path, client: str) -> bool:
    client_file = get_client_file_path(path, client)
    if client_file.exists():
        return True
    return False


@dispatch(pathlib.Path, str)
def client_name_exists(path: pathlib.Path, client_name: str) -> bool:
    keymap_path = get_keymap_path(path)
    validate_keymap_path(keymap_path)

    keymap = _load_keymap_data(keymap_path)
    return client_name_exists(keymap, client_name)


@dispatch(dict, str)
def client_name_exists(keymap: dict, client_name: str) -> bool:
    if client_name in keymap.keys():
        return True
    return False


def create_client_file(
    path: pathlib.Path,
    name: str,
    client_id: str,
    secret: str | None = None,
    scopes: list[str] | None = None,
    backends: dict[str, dict[str, str]] | None = None,
    contract_scopes: dict[str, list[str]] | None = None,
    *,
    add_secret: bool = False,
) -> tuple[pathlib.Path, dict]:
    client_file = get_client_file_path(path, client_id)
    if client_file.exists():
        raise ClientAlreadyExists(client_id=client_file)

    keymap_path = get_keymap_path(path)
    validate_keymap_path(keymap_path)

    id_path = get_id_path(path)
    validate_id_path(id_path)

    keymap = _load_keymap_data(keymap_path)

    if client_name_exists(keymap, name):
        raise ClientWithNameAlreadyExists(client_name=name)

    os.makedirs(id_path / client_id[:2] / client_id[2:4], exist_ok=True)
    os.chmod(id_path / client_id[:2], OWNER_READABLE_DIR)
    os.chmod(id_path / client_id[:2] / client_id[2:4], OWNER_READABLE_DIR)

    secret = secret or passwords.gensecret(32)
    secret_hash = passwords.crypt(secret)

    data = write = {
        "client_id": client_id,
        "client_name": name,
        "client_secret": secret,
        "client_secret_hash": secret_hash,
        "scopes": scopes or [],
        "backends": backends or {},
        "contract_scopes": contract_scopes or {},
    }
    keymap[name] = client_id

    if not add_secret:
        write = data.copy()
        del write["client_secret"]
    yml.dump(write, client_file)
    os.chmod(client_file, OWNER_READABLE_FILE)
    yml.dump(keymap, keymap_path)
    os.chmod(keymap_path, OWNER_READABLE_FILE)

    return client_file, data


def delete_client_file(path: pathlib.Path, client_id: str):
    if client_exists(path, client_id):
        keymap_path = get_keymap_path(path)
        validate_keymap_path(keymap_path)

        remove_path = get_client_file_path(path, client_id)
        keymap = _load_keymap_data(keymap_path)
        changed = False
        keymap_values = list(keymap.values())
        keymap_keys = list(keymap.keys())
        if client_id in keymap_values:
            del keymap[keymap_keys[keymap_values.index(client_id)]]
            changed = True

        if changed:
            yml.dump(keymap, keymap_path)
        os.remove(remove_path)
        try:
            level_1 = remove_path.parent
            level_2 = remove_path.parent.parent
            level_1.rmdir()
            level_2.rmdir()
        except Exception:
            """
                Remove only empty folders
            """
    else:
        raise InvalidClientError(description="Invalid client id or secret")


def update_client_file(
    context: Context,
    path: pathlib.Path,
    client_id: str,
    name: str | None,
    secret: str | None,
    scopes: list | None,
    backends: dict[str, dict[str, str]] | None,
    contract_scopes: dict[str, list[str]] | None = None,
) -> dict:
    if client_exists(path, client_id):
        config = context.get("config")
        client = query_client(get_clients_path(config), client_id)
        keymap_path = get_keymap_path(path)
        validate_keymap_path(keymap_path)

        new_name = name if name else client.name
        new_secret_hash = passwords.crypt(secret) if secret else client.secret_hash
        new_scopes = scopes if scopes is not None else client.scopes
        new_backends = backends if backends is not None else client.backends
        new_contract_scopes = contract_scopes if contract_scopes is not None else client.contract_scopes

        client_path = get_client_file_path(path, client_id)
        keymap = _load_keymap_data(keymap_path)
        if new_name != client.name:
            if client_name_exists(keymap, new_name):
                raise ClientWithNameAlreadyExists(client_name=new_name)

        new_data = {
            "client_id": client.id,
            "client_name": new_name,
            "client_secret_hash": new_secret_hash,
            "scopes": list(new_scopes),
            "backends": new_backends,
            "contract_scopes": new_contract_scopes,
        }

        yml.dump(new_data, client_path)
        os.chmod(client_path, OWNER_READABLE_FILE)
        if keymap:
            changed = False
            # Check if client changed name
            if client.name != new_name and client.name in keymap.keys():
                del keymap[client.name]
                keymap[new_name] = client.id
                changed = True

            if changed:
                yml.dump(keymap, keymap_path)
                os.chmod(keymap_path, OWNER_READABLE_FILE)
        return new_data
    else:
        raise InvalidClientError(description="Invalid client id or secret")


def get_client_id_from_name(path: pathlib.Path, client_name: str):
    keymap_path = get_keymap_path(path)
    validate_keymap_path(keymap_path)

    keymap = _load_keymap_data(keymap_path)
    if client_name in keymap.keys():
        return keymap[client_name]
    return None


def validate_keymap_path(keymap_path: pathlib.Path):
    if not keymap_path.exists():
        raise ClientsKeymapNotFound()


def validate_id_path(id_path: pathlib.Path):
    if not id_path.exists():
        raise ClientsIdFolderNotFound()


def ensure_client_folders_exist(clients_path: pathlib.Path):
    # Ensure clients folder exist
    clients_path.mkdir(parents=True, exist_ok=True)
    os.chmod(clients_path, OWNER_READABLE_DIR)

    # Ensure clients/helpers directory
    helpers_path = get_helpers_path(clients_path)
    helpers_path.mkdir(parents=True, exist_ok=True)
    os.chmod(helpers_path, OWNER_READABLE_DIR)

    # Ensure clients/helpers/keymap.yml exists
    keymap_path = get_keymap_path(clients_path)
    keymap_path.touch(exist_ok=True)
    os.chmod(keymap_path, OWNER_READABLE_FILE)

    # Ensure clients/id directory
    id_path = get_id_path(clients_path)
    id_path.mkdir(parents=True, exist_ok=True)
    os.chmod(id_path, OWNER_READABLE_DIR)


def _keymap_file_cache_key(path: pathlib.Path, *args, **kwargs):
    """
    Creates keymap file cache key using
    keymap path and keymap file update time.
    """
    key = hashkey(path, *args, **kwargs)
    time_ = os.path.getmtime(path)
    key += tuple([time_])
    return key


def _default_client_id_cache_key(context: Context, *args, **kwargs):
    """
    Creates default client id cache key using
    client folder path, default client name and keymap update time.
    """
    key = hashkey(*args, **kwargs)
    config: Config = context.get("config")
    path = get_clients_path(config.config_path)
    client = config.default_auth_client
    keymap_path = get_keymap_path(path)
    validate_keymap_path(keymap_path)
    time_ = os.path.getmtime(keymap_path)
    key += tuple([path, client, time_])
    return key


def _client_file_cache_key(path: pathlib.Path, client: str, *args, is_name: bool = False, **kwargs):
    """
    Creates client file cache key using
    client folder path, client id and client file update time.
    """
    id_path = get_id_path(path)
    validate_id_path(id_path)

    key = hashkey(path, client, *args, **kwargs)
    if is_name:
        client_id = get_client_id_from_name(path, client)
        if client_id is None:
            raise InvalidClientError(description="Invalid client name")

        client = client_id

    client_file = get_client_file_path(path, client)
    if not client_file.exists():
        raise InvalidClientError(description="Invalid client id or secret")

    time_ = os.path.getmtime(client_file)
    key += tuple([time_])
    return key


@cached(LRUCache(KEYMAP_CACHE_SIZE_LIMIT), key=_keymap_file_cache_key)
def _load_keymap_data(keymap_path: pathlib.Path) -> dict:
    keymap = yaml.load(keymap_path)
    # This could mean keymap is empty, or keymap has bad yml structure
    if keymap is None:
        if os.stat(keymap_path).st_size == 0:
            return {}
        raise InvalidClientsKeymapStructure()
    if not isinstance(keymap, dict):
        raise InvalidClientsKeymapStructure()
    return keymap


@cached(LRUCache(DEFAULT_CLIENT_ID_CACHE_SIZE_LIMIT), key=_default_client_id_cache_key)
def get_default_auth_client_id(context: Context) -> str:
    config: Config = context.get("config")
    return get_client_id_from_name(get_clients_path(config.config_path), config.default_auth_client)


@cached(LRUCache(CLIENT_FILE_CACHE_SIZE_LIMIT), key=_client_file_cache_key, lock=Lock())
def query_client(path: pathlib.Path, client: str, is_name: bool = False) -> Client:
    if is_name:
        client_id = get_client_id_from_name(path, client)
        if client_id is None:
            raise InvalidClientError(description="Invalid client name")

        client = client_id
    client_file = get_client_file_path(path, client)

    id_path = get_id_path(path)
    validate_id_path(id_path)

    try:
        data = yaml.load(client_file)
    except FileNotFoundError:
        raise InvalidClientError(description="Client file not found. Invalid client id or secret")
    if not isinstance(data, dict):
        raise InvalidClientFileFormat(client_file=client_file.name, client_file_type=type(data))
    if not isinstance(data["scopes"], list):
        raise Exception(f"Client {client_file} scopes must be list of scopes.")
    client_id = data["client_id"]
    client_name = data["client_name"] if ("client_name" in data.keys() and data["client_name"]) else None
    client = Client(
        id_=client_id,
        name_=client_name,
        secret_hash=data["client_secret_hash"],
        scopes=data["scopes"],
        backends=data.get("backends", {}),
        contract_scopes=data.get("contract_scopes", {}),
    )
    return client
