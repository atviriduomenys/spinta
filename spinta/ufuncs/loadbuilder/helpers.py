from multipledispatch import dispatch

from spinta.components import Page, PageInfo


@dispatch(PageInfo)
def page_contains_unsupported_keys(page: PageInfo):
    for prop in page.keys.values():
        if not is_page_key_type(prop.dtype):
            return True
    return False


@dispatch(Page)
def page_contains_unsupported_keys(page: Page):
    for page_by in page.by.values():
        if not is_page_key_type(page_by.prop.dtype):
            return True
    return False


def get_allowed_page_property_types():
    from spinta.types.datatype import UUID, Date, DateTime, Integer, Number, PrimaryKey, String, Time

    return Integer, Number, String, Date, DateTime, Time, PrimaryKey, UUID


def is_page_key_type(dtype) -> bool:
    from spinta.types.datatype import Money

    # A money cursor would be float or sort as text, push state has no exact numeric type
    return isinstance(dtype, get_allowed_page_property_types()) and not isinstance(dtype, Money)
