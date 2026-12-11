"""JSON encoding and decoding for dbt-bouncer.

Every JSON read and write goes through this module so that the backend and its
options live in one place. The backend is `pydantic_core`, which is already a
dependency through Pydantic. `orjson` was dropped because of unpatched
vulnerabilities (see https://github.com/godatadriven/dbt-bouncer/issues/1239).
"""

from __future__ import annotations

import datetime as dt
import json
from typing import Any

from pydantic_core import from_json, to_json


def loads(data: bytes | str) -> Any:
    """Decode a JSON document.

    `NaN` and `Infinity` literals are rejected, as they are not valid JSON.

    Args:
        data: The JSON document.

    Returns:
        Any: The decoded value, built from plain `dict`, `list`, `str`, `int`,
            `float`, `bool` and `None`.

    Raises:
        ValueError: If `data` is not valid JSON.

    """
    try:
        return from_json(data, allow_inf_nan=False)
    except ValueError as e:
        raise ValueError(f"Invalid JSON: {e}") from e


def dumps(obj: Any, *, indent: int | None = None) -> bytes:
    """Encode a value as UTF-8 JSON.

    Enums encode as their values and dates as ISO 8601 strings. `NaN` and
    `Infinity` encode as `null`, so the output is always valid JSON.

    Args:
        obj: The value to encode.
        indent: The number of spaces to indent nested values by. `None` gives
            compact output.

    Returns:
        bytes: The encoded JSON document.

    Raises:
        ValueError: If `obj` contains a value that has no JSON form.

    """
    try:
        return to_json(obj, indent=indent, inf_nan_mode="null")
    except ValueError as e:
        raise ValueError(f"Cannot encode value as JSON: {e}") from e


def _normalise_for_sorting(value: Any) -> Any:
    """Return ``value`` with every mapping key as a string, recursively.

    Keys convert as JSON writes them (``1`` -> ``"1"``, ``None`` -> ``"null"``),
    so that keys of mixed types can sort.

    Returns:
        Any: The normalised value.

    Raises:
        TypeError: If a key is not a string, number, bool or ``None``.

    """
    if isinstance(value, dict):
        normalised = {}
        for key, item in value.items():
            if not isinstance(key, str):
                if key is not None and not isinstance(key, (bool, float, int)):
                    raise TypeError(f"JSON object keys must be scalars, got: {key!r}")
                key = json.dumps(key)
            normalised[key] = _normalise_for_sorting(item)
        return normalised
    if isinstance(value, (list, tuple)):
        return [_normalise_for_sorting(item) for item in value]
    return value


def _encode_dates(value: Any) -> str:
    """Encode dates and times as ISO 8601 strings, as YAML can produce them.

    Returns:
        str: The ISO 8601 form of ``value``.

    Raises:
        TypeError: If ``value`` is not a date or time.

    """
    if isinstance(value, (dt.date, dt.time)):
        return value.isoformat()
    raise TypeError(f"Object of type {type(value).__name__} has no JSON form")


def dumps_sorted(obj: Any) -> bytes:
    """Encode a value as compact JSON with the keys of every object sorted.

    Equal values give equal bytes, so use this when the output feeds a hash or
    a cache key. Non-string keys convert to strings and dates encode as ISO 8601
    strings. Values with no JSON form, such as ``NaN`` or ``bytes`` from a
    YAML ``!!binary`` tag, are rejected.

    Args:
        obj: The value to encode.

    Returns:
        bytes: The encoded JSON document.

    Raises:
        TypeError: If ``obj`` contains a key or a value that has no JSON form.

    """
    try:
        return json.dumps(
            _normalise_for_sorting(obj),
            allow_nan=False,
            default=_encode_dates,
            separators=(",", ":"),
            sort_keys=True,
        ).encode()
    except (TypeError, ValueError) as e:
        raise TypeError(f"Cannot encode value as JSON: {e}") from e
