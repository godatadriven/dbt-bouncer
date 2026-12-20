"""Generic test metadata shared by model checks."""


def test_kwargs(test_meta):
    """Return the `kwargs` mapping of a test's metadata (dict or object).

    Returns:
        dict | object: The kwargs, or an empty dict if absent.

    """
    return getattr(test_meta, "kwargs", {}) or {}


def kwargs_value(kwargs, key):
    """Read ``key`` from test kwargs that may be a dict or an object.

    Returns:
        str: The value, or an empty string if absent.

    """
    if isinstance(kwargs, dict):
        return kwargs.get(key, "")
    return getattr(kwargs, key, "")


def is_enabled(test) -> bool:
    """Return whether a test runs: dbt 2.0 and Fusion keep disabled tests in `nodes`.

    Returns:
        bool: False if the test's config sets `enabled: false`.

    """
    return getattr(getattr(test, "config", None), "enabled", None) is not False


def covers_all_rows(test) -> bool:
    """Return whether a test is enabled and has no row filter.

    Returns:
        bool: Whether both dbt config and test arguments allow every row.

    """
    kwargs = test_kwargs(getattr(test, "test_metadata", None))
    return (
        is_enabled(test)
        and not getattr(getattr(test, "config", None), "where", None)
        and not kwargs_value(kwargs, "row_condition")
    )


# The quote characters dbt may wrap a column name in (`quote: true`), opening to closing.
_COLUMN_QUOTES = {'"': '"', "`": "`", "[": "]"}


def _unquoted_column(column_name: str) -> tuple[str, bool]:
    """Strip one layer of quotes from a column name, as dbt writes it with `quote: true`.

    Returns:
        tuple[str, bool]: The name without its quotes, and whether it had them.

    """
    closing_quote = _COLUMN_QUOTES.get(column_name[:1])
    if closing_quote and len(column_name) > 1 and column_name.endswith(closing_quote):
        return column_name[1:-1], True
    return column_name, False


def is_same_column(
    first_column: str, second_column: str, *, quoted: bool = False
) -> bool:
    """Return whether two column names, as tests write them, name the same column.

    Two quoted names must match exactly. Otherwise the names are compared without
    their quotes and case-insensitively, since an unquoted name's case depends on
    the platform.

    Returns:
        bool: True if both name the same column.

    """
    first_name, first_is_quoted = _unquoted_column(first_column)
    second_name, second_is_quoted = _unquoted_column(second_column)
    if (quoted or first_is_quoted) and second_is_quoted:
        return first_name == second_name
    return first_name.casefold() == second_name.casefold()
