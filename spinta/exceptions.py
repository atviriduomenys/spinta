import logging
import re
from collections.abc import Iterable
from typing import Any

log = logging.getLogger(__name__)


class UnknownValue:
    def __str__(self):
        return "[UNKNOWN]"

    __repr__ = __str__


UNKNOWN_VALUE = UnknownValue()


def resolve_context_vars(schema: dict[str, str], this: Any | None, kwargs: dict):
    """Resolve value from given kwargs and schema."""
    # Extend context by calling get_error_context command on first positional
    # argument of Node or Type type.
    if this:
        from spinta import commands

        schema = {
            **commands.get_error_context(this),
            **schema,
        }
        kwargs = {**kwargs, "this": this}

    added = set()
    context = {}
    if this:
        context["component"] = type(this).__module__ + "." + type(this).__name__
    for k, path in schema.items():
        path = path or k
        name, *names = path.split(".")
        if name not in kwargs:
            continue
        added.add(name)
        value = kwargs
        for name in [name] + names:
            if name.endswith("()"):
                name = name[:-2]
                func = True
            else:
                func = False
            if isinstance(value, dict):
                value = value.get(name)
            elif hasattr(value, name):
                value = getattr(value, name)
            else:
                value = UNKNOWN_VALUE
                break
            if func:
                value = value()
        if value is not UNKNOWN_VALUE:
            context[k] = value

    for k in set(kwargs) - added:
        v = kwargs[k]
        if not isinstance(v, int | float | str):
            v = str(v)
        context[k] = v

    # Return sorted context.
    names = [
        "component",
        "manifest",
        "schema",
        "backend",
        "dataset",
        "resource",
        "model",
        "entity",
        "property",
        "attribute",
        "type",
    ]
    names += [x for x in schema if x not in names]
    names += [x for x in kwargs if x not in names]

    def sort_key(item: tuple[str, Any]) -> tuple[int, str]:
        key = item[0]
        try:
            return names.index(key), key
        except ValueError:
            return len(names), key

    return {k: v for k, v in sorted(context.items(), key=sort_key)}


class BaseError(Exception):
    type: str = None
    status_code: int = 500
    template: str = None
    headers: dict[str, str] = {}
    context: dict[str, Any] = {}
    # `error` or `warning`. Stored as such in a `simple` document (4.10).
    severity: str = "error"

    def __init__(self, *args, **kwargs):
        if len(args) == 0:
            this = None
        elif len(args) == 1:
            this = args[0]
        else:
            this = None
            log.error("Only one positional argument is allowed, but %d was given.", len(args), stack_info=True)

        self.type = this.type if this and hasattr(this, "type") else "system"

        self.context = resolve_context_vars(self.context, this, kwargs)

    def __str__(self):
        return (
            self.message
            + "\n"
            + ("  Context:\n" if self.context else "")
            + "".join(f"    {k}: {v}\n" for k, v in self.context.items())
        )

    @property
    def message(self):
        try:
            return _render_template(self)
        except KeyError:
            log.exception("Can't render error message for %s.", self.__class__.__name__)
            return self.template


def error_response(error: BaseError):
    return {
        "type": error.type,
        "code": type(error).__name__,
        "template": error.template,
        "context": error.context,
        "message": error.message,
    }


def _render_template(error: BaseError):
    if error.type in error.context:
        context = {
            **error.context,
            "this": f"<{error.type} name={error.context[error.type]!r}>",
        }
    else:
        context = error.context
    try:
        return error.template.format(**context)
    except KeyError:
        context = context.copy()
        template_vars_re = re.compile(r"\{(\w+)")
        for match in template_vars_re.finditer(error.template):
            name = match.group(1)
            if name not in context:
                context[name] = UNKNOWN_VALUE
        return error.template.format(**context)


class MultipleErrors(Exception):
    def __init__(self, errors: Iterable[BaseError]):
        self.errors = list(errors)
        super().__init__(
            "Multiple errors:\n"
            + "".join(
                [
                    f" - {error.message}\n"
                    + "     Context:\n"
                    + "".join(f"       {k}: {v}\n" for k, v in error.context.items())
                    for error in self.errors
                ]
            )
        )


class UserError(BaseError):
    status_code = 400


class UpgradeError(BaseError):
    status_code = 500


class ConflictingValue(UserError):
    status_code = 409
    template = "Conflicting value."
    context = {
        "given": None,
        "expected": None,
    }


class UniqueConstraint(UserError):
    template = "Given value ({value}) already exists."


class InvalidOperandValue(UserError):
    template = "Invalid operand value for {operator!r} operator."


class UnknownOperator(UserError):
    template = "Unknown operator {operator!r}."


class ItemDoesNotExist(UserError):
    status_code = 404
    template = "Resource {id!r} not found."


class DatasetNotFound(UserError):
    status_code = 404
    template = "Dataset {dataset!r} not found."


class NamespaceNotFound(UserError):
    status_code = 404
    template = "Namespace {namespace!r} not found."


class ModelNotFound(UserError):
    status_code = 404
    template = "Model {model!r} not found."


class NoModelDefined(UserError):
    template = "{dimension} {name!r} must be defined on a concrete model."


class PropertyNotFound(UserError):
    status_code = 404
    template = "Property {property!r} not found."


class ParamNotFound(UserError):
    template = "Resource param {param!r} referenced by property prepare `param()` is not defined."


class ResourceSourceQueryConflict(UserError):
    template = "Query parameter {param!r} is defined both in resource source and in a resource param query()."


class QueryParamNotFound(UserError):
    template = "Value for query parameter {param!r} is not provided: {reason}."


class UnlinkedQueryParam(UserError):
    template = (
        "Resource param query() {param!r} has no default value and is not linked to any property with param() "
        "in model {model!r}. Its value can't be provided."
    )


class ParamPropertyNotAllowed(UserError):
    template = "Property {property!r} is linked to a resource param and cannot be used {reason}."


class ScopeNotFound(UserError):
    status_code = 404
    template = "Scope {scope!r} not found in model {model!r}."


class PropertiesNotFound(UserError):
    status_code = 404
    template = "Properties {properties!r} not found."


class NoItemRevision(UserError):
    template = "'_revision' must be given on rewrite operation."


class JSONError(UserError):
    template = "Invalid JSON for {this}. Original error - {error}."


class InvalidValue(UserError):
    template = "Invalid value."


class InvalidPropertyType(UserError):
    template = "Invalid property type, expected {expected}, got {type}."


class InvalidBase64String(UserError):
    status_code = 500
    template = 'Value of property "{property}" cannot be decoded because "{value}" is not valid base64 string.'


class UndefinedPropertyType(UserError):
    template = 'Parameter "type" must be defined for property "{property}", because it is not defined in base model or there is no base model.'


class ValueNotInEnum(UserError):
    template = "Given value {value} is not defined in enum."


class UndefinedEnum(UserError):
    template = "Enum {name!r} is not defined."


class EmptyStringSearch(UserError):
    template = "Empty string can't be used with `{op}`. Use `exact` parameter."


class InvalidToken(UserError):
    status_code = 401
    template = "Invalid token"
    headers = {"WWW-Authenticate": 'Bearer error="invalid_token"'}


class BasicAuthRequired(UserError):
    status_code = 401
    template = "Unauthorized"
    headers = {"WWW-Authenticate": 'Basic realm="Authentication required."'}


class AuthorizedClientsOnly(UserError):
    status_code = 401
    template = "This resource can only be accessed by an authorized client."


class MultipleRowsFound(BaseError):
    template = "Multiple ({number_of_rows}) rows were found under {this}."


class ManagedProperty(UserError):
    template = "Value of property ({property}) under {this} is managed automatically and cannot be set manually."


class InvalidManagedPropertyName(UserError):
    template = "Invalid managed property name. Expected name {name!r}, got {property!r}."


class NotFoundError(BaseError):
    template = "No results where found."
    status_code = 500


class NodeNotFound(UserError):
    template = "Node {name!r} of type {type!r} not found."


class InvalidUdtsConfig(UserError):
    template = "Invalid UDTS configuration {path!r}: {error}"


class DataServiceNotFound(UserError):
    template = "Data service {service!r} has no datasets in manifest. Available data services: {available}."


class ModelReferenceKeyNotFound(BaseError):
    template = "Model reference key {ref!r} not found in {model!r}."


class UnresolvedReference(BaseError):
    """A `ref`, `backref`, array `ref` or `base` names a model that is not in the manifest.

    Raised instead of a downgrade when `unresolved_references = error`, see
    `spinta.manifests.simple`. Its `context.ref` is the candidate model path.
    """

    template = "Model {ref!r} referenced by {type!r} property {property!r} was not found in the manifest."


class DefaultBaseNotFound(BaseError):
    """A model that has no base has no single model of the same name in the default bases (`copy -b`).

    Stored as an error of the model. The model is still written, without a base (3.1).
    """

    template = "Model {model!r} has no match in the default bases: {reason}."


class SourceNotSet(UserError):
    status_code = 404
    template = (
        "Dataset {dataset!r} resource {resource!r} source is not set. "
        "Make sure {resource!r} name parameter in {path} or environment variable {envvar} is set."
    )


class InvalidManifestFile(BaseError):
    template = "Error while parsing {eid!r} manifest entry: {error}"


class CoordinatesOutOfRange(UserError):
    template = "Given coordinates: {given!r} ar not within the `EPSG: {srid!r}` available bounds: {bounds} (west, south, east, north)."


class ManifestFileDoesNotExist(BaseError):
    template = "Manifest file {path} does not exist."


class ManifestFilePathNotGiven(BaseError):
    template = "Manifest file path should be provided in `config.yml` file."


class ManifestFileInvalidPath(BaseError):
    template = "Cannot create manifest file at {manifest_path}."


class UnknownProjectOwner(BaseError):
    template = "Unknown owner {owner}."
    context = {"owner": "this.owner"}


class UnknownProjectDataset(BaseError):
    template = "Unknown project dataset."
    context = {
        "manifest": "project.parent.name",
        "dataset": "project.dataset",
        "project": "project.name",
        "filename": "project.path",
    }


class MissingRequiredProperty(BaseError):
    template = "Property {prop!r} is required."


class FileNotFound(UserError):
    template = "File {file!r} not found."


class UnknownModelReference(BaseError):
    template = "Unknown model reference given in {param!r} parameter."


class InvalidDependencyValue(BaseError):
    template = "Dependency must be in 'object/name.property' form, got: {dependency!r}."


class MultipleModelsInDependencies(BaseError):
    template = "Dependencies are allowed only from single model, but more than one model found: {models}."


class InvalidSource(BaseError):
    template = "Invalid source. {error}"
    context = {
        "source": "source.type",
    }


class UnknownParameter(BaseError):
    template = "Unknown parameter {parameter!r}."
    context = {
        "parameter": "param",
    }


class InvalidUuidValue(UserError):
    template = "Invalid uuid value: {value}."


class InvalidRefValue(UserError):
    template = "Invalid reference value: {value}."


class InvalidLevel(UserError):
    template = 'Invalid level value "{level}".'


class InvalidParameterValue(BaseError):
    template = "Invalid parameter {parameter!r} value."


class TooManyParameters(BaseError):
    template = "Too many parameters, you can only give up to {max_params} parameters."


class FieldNotInResource(UserError):
    template = "Unknown property {property!r}."
    context = {
        "property": "prop",
    }


class UnknownContentType(UserError):
    status_code = 415
    template = "Unknown content type {content_type!r}."


class UnknownAction(UserError):
    template = "Unknown action {action!r}."


class UnknownOutputFormat(UserError):
    template = "Unknown output format {name!r}."


class UnknownRequestParameter(UserError):
    template = "Unknown request parameter {name!r}."


class OutOfScope(UserError):
    template = "{this} is out of given scope {scope!r}."
    context = {
        "scope": "scope.name",
    }


class UnhandledException(BaseError):
    status_code = 500
    template = "Unhandled exception {exception}: {error}."
    context = {
        "exception": "error.__class__.__name__",
    }


class NewItemHasIdAlready(UserError):
    template = "New item has id already set"


class NewItemHasRevisionAlready(UserError):
    template = "New item has revision already set"


class ModelSourceNotFound(UserError):
    template = "Model source {table!r} not found."


class UnavailableSubresource(UserError):
    template = "Subresources only of type Object and File are accessible"


class InvalidPostUrl(UserError):
    template = "Invalid URL for POST request"


class MultipleParentsError(Exception):
    pass


class UnknownPropertyType(UserError):
    template = "Unknown property type {type!r}."


class UnknownMethod(UserError):
    template = "Unknown method {name!r} with args {expr}."


class MissingReference(UserError):
    template = "Missing reference {ref!r} referenced from {param!r} parameter."


class UnacceptableFileName(UserError):
    template = "Path is not acceptable in filename {file!r}"


class NoAuthServer(UserError):
    template = "Authorization server is disabled, use an external authorization server."


class NoTokenValidationKey(UserError):
    template = "A token validation key is required, set it via token_validation_key configuration parameter."


class NoExternalName(UserError):
    template = "Property {property} does not have 'external' name."


class NoKeyMap(UserError):
    template = "Key map is not configured."


class UnknownKeyMap(UserError):
    template = "Keymap {keymap!r} is not found."


class BackendNotFound(UserError):
    template = "Can't find backend {name!r}."


class NoBackendConfigured(UserError):
    template = "Backend is not configured, can't proceed the request."


class UnexpectedFormulaResult(UserError):
    template = "Unexpected formula {formula} result. Expected {expected}, instead got a {received}."


class FormulaError(UserError):
    template = "Error while interpreting formula {formula}: {error}."


class UnknownBind(FormulaError):
    template = "Unknown bind {name!r}."


class RequiredConfigParam(UserError):
    template = "Configuration parameter {name!r} is required."


class IncompatibleForeignProperties(UserError):
    template = "Can't join {this} and {right}, these two properties does not have direct connection with one another."


class KeymapNotSet(UserError):
    template = "Keymap is required for {this}, but is not configured. Please make sure a key map is configured."


class NoRefPropertyForDenormProperty(UserError):
    template = "Property {ref!r} with type 'ref' or 'object' must be defined before defining property {prop!r}."


class ReferencedPropertyNotFound(PropertyNotFound):
    pass


class RemoteClientError(UserError):
    pass


class RemoteClientCredentialsNotFound(RemoteClientError):
    template = (
        "Remote client credentials not found for {name!r}. Make sure, a "
        "section [{section}] exists in {credentials} file. You can use "
        "`spinta remote add {name}` command to add it."
    )


class RemoteClientCredentialsNotGiven(RemoteClientError):
    template = "Make sure client name and secret is given in {credentials} file, [{section}] section."


class RemoteClientScopesNotGiven(RemoteClientError):
    template = "Make sure at least one scope is given for [{section}] in {credentials} file."


class DupicateProperty(UserError):
    template = "Duplicate property {name}."


class RequiredProperty(UserError):
    template = "Property ({this}) is required."


class UnableToCast(UserError):
    template = "Unable to cast {value} to {type} type."


class NotImplementedFeature(BaseError):
    template = "{feature} is not implemented yet."


class ReferencedObjectNotFound(UserError):
    template = "Referenced object {id!r} not found."


class ReferringObjectFound(UserError):
    template = "Object {id!r} is still being referenced in table {model!r}."


class CompositeUniqueConstraint(UserError):
    template = "Given values for composition of properties ({properties}) already exist."


class SourceCannotBeList(BaseError):
    template = "Source can't be a list, use prepare instead."


class InsufficientPermission(UserError):
    status_code = 403
    template = "You need to have {scope!r} in order to access this API endpoint."


class ClientWithNameAlreadyExists(UserError):
    template = "Client with name '{client_name}' already exists."


class ClientAlreadyExists(UserError):
    template = "Client '{client_id}' already exists."


class ClientValidationError(UserError):
    template = "Errors occurred while validating client request."


class UnknownRequestQuery(UserError):
    template = "Request '{request}' does not support '{query}' query."


class InvalidRequestQuery(UserError):
    template = "Query '{query}' requires '{format}' format."


class UnexpectedFormKeys(UserError):
    template = "Unexpected keys: {unknown_keys}, only keys that are allowed are: {allowed_keys}."


class RequiredFormKeyWithCondition(UserError):
    template = "'{key}' key is required when {condition}."


class InvalidFormKeyCombination(UserError):
    template = "Form only accepts one of the keys: {keys}."


class MissingFormKeys(UserError):
    template = "Form requires to have at least one of the keys: {keys}."


class InvalidInputData(UserError):
    template = "'{key}' does not accept value: '{given}', {condition}"


class InvalidResourceSource(UserError):
    template = "'{source}' is unacceptable resource source, it must be URL."


class CannotReadResource(UserError):
    status_code = 500
    template = "Cannot read given resource. Neither source nor prepare function given"


class UnknownManifestType(BaseError):
    template = "Can't find manifest component matching given type {type!r}."


class UnknownManifestTypeFromPath(BaseError):
    template = "Can't find manifest type matching given path {path!r}."


class InvalidPageParameterCount(UserError):
    template = "Parameter 'page' only accepts one of page key, size, or disable attributes."


class InvalidPushWithPageParameterCount(UserError):
    template = "Given push page property count does not match model required properties: {properties}."


class InvalidPageKey(UserError):
    template = "Given '{key}' page key is invalid."


class InfiniteLoopWithPagination(UserError):
    template = """
    Pagination values has cause infinite loop while fetching data.
    Page of size: {page_size}, first value is the same as previous page's last value, which is:
    {page_values}
    """


class TooShortPageSize(UserError):
    template = """
    Page of size: {page_size} is too small, some duplicate values do not fit in a single page.
    Which can cause either loss of data, or cause infinite loop while paginating.
    Affected row: {page_values}
    
    To fix this, please either increase page size in the manifest, or 'default_page_size' value in the configs.
    Alternatively make page's structure more complex, by adding more properties to it.
    
    When migrating from older versions to newer versions of spinta you might get this error if push state
    database is out of sync, add '--sync' tag to 'push' command to synchronize it.
    """


class TooShortPageSizeKeyRepetition(TooShortPageSize):
    def __init__(self, *args, **kwargs):
        super(TooShortPageSize, self).__init__(*args, **kwargs)
        self.template = f"""
        {self.template}
        Error has been triggered because:
        New page's key has been encountered multiple times in the previous page and it is the same for the future value.
        This will cause the same data to be fetched multiple times.
        """


class DuplicateRowWhilePaginating(BaseError):
    template = "Encountered a duplicate row with page key: '{key}'"


class InvalidArgumentInExpression(BaseError):
    template = "Invalid {arguments} arguments given to {expr} expression."


class BackendNotGiven(UserError):
    template = "Model ({this}) is operating in external mode, yet it does not have an assigned backend to it."


class GivenValueCountMissmatch(BaseError):
    template = """
    While assigning ref values {given_count} were given, but {expected_count} were expected.
    This can happen, when there are no primary keys set on ref's model, invalid ref key assignment or the keys can be nullable.
    """


class PartialTypeNotFound(BaseError):
    template = "Partial type can only be used for ref type."


class NoReferencesFound(UserError):
    template = "Property {prop_name!r} of type 'Ref' was not found."


class MultipleBackRefReferencesFound(UserError):
    template = "Model {model!r} contains multiple references to backref, please specify which one to use."


class NoBackRefReferencesFound(UserError):
    template = "Model {model!r} does not contain any suitable properties for backref."


class InvalidBackRefReferenceAmount(UserError):
    template = "Backref {backref!r} can only reference one property."


class CannotModifyBackRefProp(UserError):
    template = "It is impossible to directly set or modify Backref property."


class OneToManyBackRefNotSupported(UserError):
    template = "One to many relationship is not supported by Backref."


class SummaryWithMultipleProperties(UserError):
    template = "Summary with multiple properties is not supported."


class TooManyModelUriProperties(UserError):
    template = "Model already has {uri_prop!r} set as uri property."


class DataTypeCannotBeUsedForNesting(UserError):
    template = "Type {dtype!r} cannot be used for nesting properties."


class NestedDataTypeMismatch(UserError):
    template = "While nesting, {initial!r} type cannot be cast to {required!r} type."


class LangNotDeclared(UserError):
    template = "Language {lang!r} has not been declared."


class TooManyLangsGiven(UserError):
    template = "Too many languages given in 'content-language' header, expected only one, but were given {amount}."


class UnableToDetermineRequiredLang(UserError):
    template = "Unable to determine required language."


class CannotSelectTextAndSpecifiedLang(UserError):
    template = "Cannot select undisclosed language Text at the same time when disclosed language Text is selected."


class DuplicateRdfPrefixMissmatch(UserError):
    template = "Currently system does not support prefix missmatch. Prefix {prefix!r} has {old_value!r} and {new_value!r} values given."


class InvalidName(UserError):
    template = "Invalid {name!r} {type} code name."


class NoneValueComparison(UserError):
    template = "None values can only be compared using 'eq' or 'ne' operands, {op!r} was given."


class InvalidDenormProperty(UserError):
    template = "Cannot create Denorm property {denorm!r}, because it is part of {ref!r} refprops: {refprops}."


class RefPropTypeMissmatch(UserError):
    template = "Refprop {refprop!r} requires {required_type!r} type, but was given {given_type!r}."


class InheritPropertyValueMissmatch(UserError):
    template = "Expected {expected!r} value, but got {given!r}."


class OutOfMemoryMigrate(UserError):
    template = "Ran out of shared memory while migrating. Use 'spinta migrate --autocommit' flag, or increase 'max_locks_per_transaction'."


class ManifestObjectNotDefined(UserError):
    template = "Object {obj!r} is not defined in manifest objects list."


class InvalidIdType(UserError):
    template = "Id {id!r} of {id_type!r} type is invalid."


class NotSupportedManifestType(UserError):
    template = "This feature is only supported with {supported_type} manifests, but {manifest_name!r} is a {given_type} manifest."


class InvalidSchemaUrlPath(UserError):
    template = "Cannot directly alter model or namespace schema. Only datasets are allowed."


class ModifyOneDatasetSchema(UserError):
    template = "Schema modification requires 1 dataset to be given, but {given_amount} were given."


class DatasetNameMissmatch(UserError):
    template = "Expected {expected_dataset!r} dataset, but were given {given_dataset!r}."


class DatasetSchemaRequiresIds(UserError):
    template = """
     All given schema rows require UUID to be set in the id field.
     Schema: {this}
    """


class ModifySchemaRequiresFile(UserError):
    template = "To modify dataset's schema, you are required to attach csv type manifest."


class FileSizeTooLarge(UserError):
    template = "Given file is too large, only up to {allowed_amount} {measure} is allowed."


class SRIDNotSetForGeometry(BaseError):
    template = "{property} Geometry SRID is required, but was given None."


class KeyNotFound(UserError):
    template = "{key!r} key is not in given data dictionary keys: {dict_keys!r}."


class InvalidParamSource(UserError):
    template = "Unable to recognize {param!r} param's source {source!r} type, given: {given_type!}, expected: {expected_types!r}."


class MigrateScalarToRefTooManyKeys(UserError):
    template = """
    Migration between scalar types and Ref type is only supported when targeted Ref's model contains
    only 1 primary key (except Ref level 3 to scalar), but were given: {primary_keys}
    """


class MigrateScalarToRefTypeMissmatch(UserError):
    template = """
    Migration between scalar types and Ref requires, that mapped columns match their types.
    {details}
    """


class KeyMapGivenKeyMissmatch(UserError):
    template = """
    The encoding for the {name!r} keymap already includes the key {found_key!r}, associated with the value {value!r}. 
    You attempted to assign the new primary key {given_key!r}, which conflicts with the existing key. 
    Make sure that all keymap values are unique.
    """


class MultiplePrimaryKeyCandidatesFound(UserError):
    template = """
    While assigning foreign key for non-primary key `Ref` property, using values: {values!r}
    found multiple possible matches. This can occur when non-primary keys are not unique and there are duplicate values.
    """


class NoPrimaryKeyCandidatesFound(UserError):
    template = """
    While assigning foreign key for non-primary key `Ref` property, using values: {values!r}
    no possible matches were found. This can occur when trying to assign values that do not exist in foreign table.
    """


class ClientsMigrationRequired(UpgradeError):
    template = """
    Clients folder structure is out of date. Please migrate it using:
    'spinta upgrade', or 'spinta upgrade clients' commands.
    
    Old structure used to be:
    ../clients/???.yml
    
    New structure is:
    ../clients/helpers/keymap.yml
    ../clients/id/??/??/???.yml
    
    Where `keymap.yml` stores `client_name` and `client_id` mapping.
    """


class ClientsKeymapNotFound(UpgradeError):
    template = """
    Cannot find `../clients/helpers/keymap.yml` file.
    
    Make sure it exists.
    Consider running `spinta upgrade` or `spinta upgrade clients` commands 
    """


class ClientsIdFolderNotFound(UpgradeError):
    template = """
    Cannot find `../clients/id` folder.

    Make sure it exists.
    Consider running `spinta upgrade` or `spinta upgrade clients` commands 
    """


class InvalidClientsKeymapStructure(UpgradeError):
    template = """
    Could not load Clients `keymap.yml`.
    Structure is invalid.

    Fix it or consider running `spinta upgrade clients -f` command.
    """


class ScriptNotFound(UserError):
    template = """
    {script_type!r} script {script!r} not found.
    Available scripts: {available_scripts}.
    """


class InvalidScopes(UserError):
    template = "Request contains invalid, unknown or malformed scopes: {scopes}."


class TooManyRowLevelScopes(UserError):
    status_code = 403
    template = (
        "Token has more than one row-level scope for model {model!r}: {scopes}. "
        "Only one row-level scope per model is allowed."
    )


class NoScopesForNamespaces(UserError):
    template = "Request contains no scopes from available namespaces: {namespaces}."


class InvalidExtraScopes(UserError):
    template = "Request contains extra scopes that are not defined in contract. Extra scopes: {extra_scopes}."


class InvalidClientBackend(UserError):
    template = """Backend "{backend_name}" is not defined in the client file."""


class DaskBackendCompareNotSupported(UserError):
    template = "Dask backend does not support comparison (filter) operators in prepare formula. Found: {operators}."


class InvalidClientBackendCredentials(UserError):
    template = """Credential "{key}" is not defined in the client's file's "{backend_name}" backends variable."""


class DirectRefValueUnassignment(UserError):
    template = """
    Cannot directly set ref's _id value to None.
    You have to set ref to None, which will also remove all additional stored values related to that ref (child properties).
    """


class BackendUnavailable(BaseError):
    template = """
    Unable to access {name!r} backend, please try again later.
    """


class InvalidClientFileFormat(UserError):
    template = "File {client_file} data must be a dictionary, not a {client_file_type}."


class MissingRefModel(UserError):
    template = 'Property "{property_name}" of type "{property_type}" in the model "{model_name}" should have a model name in the `ref` column, to which it refers.'


class UnableToMapIntermediateTable(UserError):
    template = "Unable to map intermediate table ({model}) to `Array` property."


class InvalidIntermediateTableMappingRefCount(UserError):
    template = "Intermediate table can only be mapped with 2 properties (left and right), but were given {ref_count}."


class SameModelIntermediateTableMapping(UserError):
    template = """
    Intermediate table is referencing same model, need to explicitly give the mapping order.
    Set it as intermediate table's model primary key, or by explicitly setting reference properties.
    First is left property (source), second is right property (targeted value).
    """


class IntermediateTableMappingInvalidType(UserError):
    template = """
    Intermediate table requires `Ref` type columns for it's mapping.
    {property_name!r} property is of type {property_type!r}.
    """


class IntermediateTableValueTypeMissmatch(UserError):
    template = """
    Array item type needs to match intermediate table's right property type.
    Given array type: {array_type!r}, intermediate table's type: {intermediate_type!r}.
    """


class IntermediateTableRefModelMissmatch(UserError):
    template = """
    Intermediate table's left property `Ref` model needs to be the same as array's model.
    Array's model: {array_model!r}, intermediate table's left property `Ref` model: {left_model!r}.
    """


class IntermediateTableRefPropertyModelMissmatch(UserError):
    template = """
    Array's `Ref` property model does not match intermediate table's right `Ref` property model.
    Array's `Ref` model: {array_ref_model!r}, intermediate table's right property `Ref` model: {right_model!r}.
    """


class IntermediateTableMissingMappingProperty(UserError):
    template = """
    Intermediate table's {side} property cannot be None.
    """


class UnableToFindPrimaryKeysNoUniqueConstraints(UserError):
    template = """
    Unable to find primary keys for table: {table_name!r}.
    It does not contain any `UniqueConstraints` (primary keys are part of `UniqueConstraint`).
    """


class UnableToFindPrimaryKeysMultipleUniqueConstraints(UserError):
    template = """
    Unable to find primary keys for table: {table_name!r}.
    Multiple `UniqueConstrains` were found (that do not match new model's primary keys):
    {unique_constraints}
    """


class ParentNodeNotFound(UserError):
    template = """
    Nested properties are defined in '{model_name}' model, without a property that references the parent model.
    Nested properties: '{property_names}'.
    Missing property name: '{missing_property_name}'.
    """


class PropertyNotPartOfRefProps(UserError):
    template = """
    {prop!r} is not part of refprops ({refprops})
    """


class KeymapValueNotFound(UserError):
    template = """
    KeyMap ({keymap!r}) was unable to get primary key for {model_name!r} model using given values ({values!r}).
    To fix this run `keymap sync` command so that old keys are updated and new ones are added.
    
    This error can occur when trying to get primary keys for internal model, while system is running in external mode and
    keymap does not contain these specific values.
    """


class RefIdNotResolvable(UserError):
    template = """
    Unable to resolve `_id` of ref {prop!r}: referenced model {model_name!r} has no backend to look the row up in, and
    ref properties ({refprops}) are not its primary keys ({pkeys}), so its `_id` cannot be built from them.
    """


class UnableToCastColumnTypes(UserError):
    template = """
    Unable to cast {column!r} column of type {old_type!r} to type {new_type!r}.
    """


class WsdlClientError(Exception):
    pass


class SoapServiceError(Exception):
    pass


class SoapRequestBodyParseError(Exception):
    pass


class RequiredField(UserError):
    template = """
    {action!r} requires {field!r} to be given.
    """


class RedirectFeatureMissing(UpgradeError):
    template = """
    Missing redirect implementation. Consider running:
    `spinta upgrade redirect` command.
    """


class KeymapMigrationRequired(UpgradeError):
    template = """
    Keymap ({keymap!r}) is missing {migration!r} migration.
    Run this command to execute migrations:
    `spinta upgrade`.
    """


class KeymapDuplicateMapping(UserError):
    template = """
    Keymap's ({keymap!r}) {key!r} key contains {key_count} duplicate value combinations.
    This affects {affected_count} keymap entries.
    
    Make sure that synchronizing data is valid and is up to date. If it is, try rerunning keymap synchronization. If the
    issue persists, you may need to reset this key's keymap data and rerun synchronization again.
    If nothing helps contact data provider.
    
    To suppress this error, you can set `duplicate_warn_only: true` parameter in keymap configuration.
    Note: Disabling this error is strongly discouraged. This suppression option may be removed in future versions. Only
    use this feature if you are aware of possible issues."
    """


class UnexpectedAPIResponse(BaseError):
    template = """
        Unexpected status code received while calling the api for operation `{operation}`. 
        Expected '{expected_status_code}', Got: '{response_status_code}.
        Due to: {response_data}
    """


class UnexpectedAPIResponseData(BaseError):
    template = """
        Unexpected response data received while calling the api for operation `{operation}`.
        {context}.
    """


class InvalidCredentialsConfigurationException(UserError):
    template = """
        Credentials.cfg is missing required configuration credentials.
        Missing: {missing_credentials}.
    """


class AgreementSyncFailed(UserError):
    template = """
        Could not activate {failed_count} of {total_count} agreements in the Catalog.
        Agreement IDs that were not activated: {agreement_ids}.
    """
    context = {"failed_count": None, "total_count": None, "agreement_ids": None}


class AgentRelatedDataServiceDoesNotExist(UserError):
    template = """
        Data Service related to the Agent that is executing the synchronization request does not exist. 
        Please re-create and re-configure the Agent, since the synchronization can not be executed without Data Service.
    """


class UnexpectedErrorReadingData(BaseError):
    template = """Unexpected error raised while reading data. Original error: {exception}: {message}."""


class MissingPostgresqlComments(UpgradeError):
    template = """
        {table!r} does not have a comment.
        Please run `spinta upgrade postgresql_comments` to update all comments.
    """


class InvalidCustomPropertyTypeConfiguration(UserError):
    template = """
        Unable to import custom property type: {custom_property_type!r}.
        
        Using args: {args}.
    """


class UnknownConfigurationParameters(UserError):
    template = """
        {config_type} {config_object!r} configuration contains unknown parameters: {unknown_params}.
    """


class MissingConfigurationParameter(UserError):
    template = """
        {config_type} {config_object!r} configuration is missing parameter: {missing_params!r}.
    """


class UnsupportedDataTypeConfiguration(UserError):
    template = """
        DataType {data_type!r} currently does not support custom type assignment in configuration.
    """


class EnumPrepareMissing(UserError):
    template = """
        Enum {enum} is missing a required value in the prepare column.
    """


class InlineEnumWithName(UserError):
    template = (
        "Named enum {enum!r} is declared directly under property {property!r}. "
        "Either remove the name to make it an inline enum, or move it to dataset dimension."
    )


class UndeclaredUriPrefix(BaseError):
    """The prefix of a CURIE in a `uri` is not declared in the dataset or the manifest, nor known (see `KNOWN_PREFIXES`).

    `owner` names the node that has the `uri`, for example `model`, `property`, `scope 'x'`.
    """

    template = "Prefix {prefix!r} of {owner} uri {value!r} is not declared in the dataset or the manifest."
    context = {"prefix": None, "value": None, "owner": None}


class UndeclaredEliPrefix(BaseError):
    """The prefix of a CURIE in an `eli` is not declared in the dataset or the manifest, nor known (see `KNOWN_PREFIXES`).

    `owner` names the node that has the `eli`, the same way as for `UndeclaredUriPrefix`.
    """

    template = "Prefix {prefix!r} of {owner} eli {value!r} is not declared in the dataset or the manifest."
    context = {"prefix": None, "value": None, "owner": None}


class InvalidUri(BaseError):
    """A `uri` of an RDF output is not a full IRI, a CURIE (`prefix:name`) or a relative path.

    `owner` names the node that has the `uri`, the same way as for `UndeclaredUriPrefix`.
    """

    template = "Invalid URI {value!r} of {owner}: expected `prefix:name`, a full IRI or a relative path."
    context = {"value": None, "owner": None}


class InvalidIri(BaseError):
    """The IRI made from a `uri` of an RDF output has a character that Turtle does not allow in an IRI, for example a space.

    `value` is the `uri` as given, `iri` the IRI made from it, `owner` names the node that has the `uri`.
    """

    template = "IRI {iri!r} made from URI {value!r} of {owner} has characters that are not allowed in Turtle."
    context = {"iri": None, "value": None, "owner": None}


class RdfUriPrefixNotConfigured(BaseError):
    """An RDF output generates URIs, but the `uri_prefix` configuration option is empty."""

    template = (
        "Generated RDF URIs need non-empty `uri_prefix` configuration option, for example "
        "`-o uri_prefix=https://data.gov.lt/id/` or `SPINTA_URI_PREFIX=https://data.gov.lt/id/`."
    )


class SourceOrPrepareNotAllowed(UserError):
    template = """
        The source {source} was not expected. Delete it from the manifest or update the prepare function to allow it.    
    """


class PartialIncorrectProperty(BaseError):
    template = (
        "The composite property {property} is not correct. Check if all parts of the composite property are present."
    )


class ReservedPropertySourceShouldBeRemoved(BaseError):
    template = "The property {property} should not have a source value, if its model has a ref value."


class ReservedPropertyTypeShouldMatchPrimaryKey(BaseError):
    template = (
        "The property {property} should have the same type as the primary key of the model {model}. "
        "Reserved property type: {reserved_type}. Model primary key type: {primary_type}."
    )


class ReservedPropertySourceOrModelRefShouldBeSet(BaseError):
    template = (
        "The reserved property {property} should be in a model which has a ref value or it itself should have a "
        "source value. Add a ref to the model (for example ref=code), or remove the explicit _id property so "
        "that the generated primary key is used."
    )


class ReservedPropertyTypeShouldMatchBaseId(BaseError):
    template = (
        "The _id of model {model} is {model_type}, but its base model {base_model} has _id of type {base_type}. "
        "Inherited models must have the same _id type, declare _id of type {base_type} in {model}."
    )


class Base32TypeOnlyAllowedOnIdOrRevision(BaseError):
    template = "The 'base32' type is only allowed on the '_id' or '_revision' reserved property, got {property}."


class ValuesForIdCantHaveSpecialSymbols(BaseError):
    template = "The value used for _id can not have special symbols. Found {value} value on {property} property. Change _id type to Base32 or remove the special symbol."
