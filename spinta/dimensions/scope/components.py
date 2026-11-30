from typing import Any

from spinta.components import ExtraMetaData, Model
from spinta.core.enums import Access, Status, Visibility
from spinta.core.ufuncs import Env, Expr
from spinta.exceptions import PropertyNotFound, ScopeUsesUndeclaredBaseProperty
from spinta.manifests.components import Manifest
from spinta.ufuncs.propertyresolver.components import PropertyResolver


class ScopeGiven:
    access: str = None


class Scope(ExtraMetaData):
    name: str
    prepare: Expr
    access: Access = None
    level: str = None
    status: Status | None = None
    visibility: Visibility | None = None
    count: int | None = None
    eli: str | None = None
    uri: str | None = None
    title: str = None
    description: str = None
    schema = {
        "name": {"type": "string"},
        "prepare": {"type": "spyna"},
        "access": {
            "type": "string",
            "choices": Access,
            "inherit": "model.access",
            "default": "private",
        },
        "level": {"type": "string"},
        "status": {
            "type": "string",
            "choices": Status,
            "default": "develop",
        },
        "visibility": {"type": "string", "choices": Visibility, "default": "private"},
        "count": {"type": "integer"},
        "eli": {"type": "string"},
        "uri": {"type": "string"},
        "title": {"type": "string"},
        "description": {"type": "string"},
    }

    def __init__(self):
        self.given = ScopeGiven()


class ScopeLoader(Env):
    manifest: Manifest
    model: Model
    property_resolver: PropertyResolver | None

    def resolve_property(self, *args, **kwargs) -> Any:
        resolver = self._scope.get("property_resolver")
        if resolver is None:
            resolver = PropertyResolver(self.context)
            resolver = resolver.init(model=self.model, ufunc_types=False)
            self.update(property_resolver=resolver)
        try:
            return resolver.resolve_property(*args, **kwargs)
        except PropertyNotFound as error:
            # Queries read a base model's property only through the model's `inherit` property.
            base = self.model.base
            while base is not None and base.parent is not None:
                try:
                    prop = PropertyResolver(self.context).init(model=base.parent, ufunc_types=False)
                    prop = prop.resolve_property(*args, **kwargs)
                except PropertyNotFound:
                    base = base.parent.base
                    continue
                raise ScopeUsesUndeclaredBaseProperty(
                    model=self.model.name, property=prop.place, base=base.parent.name
                ) from error
            raise
