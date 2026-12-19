"""Shared type aliases for dbt-bouncer."""

import re
from typing import Annotated, Any, TypeAlias

from pydantic import AfterValidator

# A resource's ``meta``/``labels`` mapping (``None`` when the config is absent).
MetaConfig: TypeAlias = dict[str, Any] | None

# A single required-key spec: a bare key name, or a ``{key: [sub-keys]}`` mapping
# that requires those sub-keys (recursively) beneath the key. This is the
# plain-data counterpart of the ``NestedDict`` model, i.e. the shape produced by
# ``NestedDict.model_dump()``.
RequiredMetaKey: TypeAlias = "str | dict[str, list[RequiredMetaKey]]"

# The missing keys reported by ``find_missing_meta_keys``. Each entry is a key
# name; nested keys are flattened into a ``>``-joined path (e.g. ``"name>first"``).
MissingMetaKeys: TypeAlias = list[str]


def validate_regex_pattern(value: str) -> str:
    """Reject a string that does not compile as a regular expression.

    Checks strip patterns before compiling them, so the stripped form is what
    is validated. The value itself is returned unchanged.

    Returns:
        str: The unchanged pattern.

    Raises:
        ValueError: If the pattern is not a valid regular expression. Pydantic
            reports it as a validation error, so an invalid pattern stops the
            run at config load rather than crashing once per resource.

    """
    try:
        re.compile(value.strip())
    except re.error as e:
        raise ValueError(f"Invalid regex pattern '{value.strip()}': {e}") from e
    return value


def validate_regex_patterns(value: str | list[str] | None) -> str | list[str] | None:
    """Validate one pattern or a list of patterns, as ``include``/``exclude`` accept.

    Returns:
        str | list[str] | None: The unchanged value.

    """
    if value is None:
        return None
    for pattern in [value] if isinstance(value, str) else value:
        validate_regex_pattern(pattern)
    return value


# A check parameter holding a regular expression. Validated when the config is
# loaded, so a typo is a config error (exit code 2) instead of a crash in every
# check run.
RegexPattern: TypeAlias = Annotated[str, AfterValidator(validate_regex_pattern)]


# Keywords whose value is a reference. ``$recursiveRef`` is Draft 2019-09.
_REF_KEYWORDS = frozenset({"$dynamicRef", "$recursiveRef", "$ref"})
# Keywords whose value is data, not a schema, so a ``$ref`` key inside is literal.
_DATA_KEYWORDS = frozenset({"const", "default", "enum", "examples"})
# Keywords whose value maps names (not keywords) to schemas.
_NAMED_SCHEMA_KEYWORDS = frozenset(
    {
        "$defs",
        "definitions",
        "dependencies",
        "dependentSchemas",
        "patternProperties",
        "properties",
    }
)


def _refs(node: Any, *, names: bool = False) -> list[str]:
    """Return every reference in a schema.

    Args:
        node: A schema, or a part of one.
        names: Whether the keys of ``node`` are names (e.g. under
            ``properties``) rather than keywords.

    Returns:
        list[str]: The ``$ref``, ``$dynamicRef`` and ``$recursiveRef`` values.

    """
    if isinstance(node, list):
        return [ref for item in node for ref in _refs(item)]
    if not isinstance(node, dict):
        return []
    found: list[str] = []
    for key, value in node.items():
        if names:
            found.extend(_refs(value))
        elif key in _REF_KEYWORDS:
            if isinstance(value, str):
                found.append(value)
        elif key not in _DATA_KEYWORDS:
            found.extend(_refs(value, names=key in _NAMED_SCHEMA_KEYWORDS))
    return found


def validate_json_schema(value: dict[str, Any]) -> dict[str, Any]:
    """Reject a JSON Schema that is invalid, or has a reference that cannot resolve.

    The draft comes from the schema's ``$schema`` keyword, and defaults to
    Draft 2020-12. An unknown ``$schema`` is rejected rather than silently
    falling back. A ``$ref`` (or ``$dynamicRef``/``$recursiveRef``) must point
    inside the schema (``#/$defs/...``, ``#anchor``), and its target must
    exist: a remote reference is never fetched, and an unresolvable one would
    otherwise fail only for the resources that have the referenced key.

    ``jsonschema`` is imported here, so a run without a JSON Schema parameter
    does not pay for the import.

    Returns:
        dict[str, Any]: The unchanged schema.

    Raises:
        ValueError: If the schema is invalid, or has a reference that does not
            start with ``#``, or a local reference that points nowhere, or an
            unknown ``$schema``. Pydantic reports it as a validation error, so the
            run stops at config load rather than failing once per resource.

    """
    from jsonschema import Draft202012Validator, validators
    from jsonschema.exceptions import SchemaError
    from referencing import Registry
    from referencing.exceptions import Unresolvable
    from referencing.jsonschema import DRAFT202012, UnknownDialect, specification_with

    from dbt_bouncer import json_utils

    # The check serializes the schema to cache its validator, so a value that
    # YAML allows but JSON does not (e.g. `!!binary`) must fail here, not per resource.
    try:
        json_utils.dumps_sorted(value)
    except TypeError as e:
        raise ValueError(f"JSON Schema must be JSON-serializable: {e}") from e
    dialect = value.get("$schema")
    if dialect is not None and not isinstance(dialect, str):
        raise ValueError(f"`$schema` must be a string, got: {dialect!r}")
    try:
        specification = (
            specification_with(dialect) if dialect is not None else DRAFT202012
        )
    except UnknownDialect as e:
        raise ValueError(f"Unknown `$schema`: {dialect!r}") from e
    validator_cls = validators.validator_for(value, default=Draft202012Validator)
    try:
        validator_cls.check_schema(value)
    except SchemaError as e:
        raise ValueError(f"Invalid JSON Schema: {e.message}") from e

    refs = _refs(value)
    if remote := [r for r in refs if not r.startswith("#")]:
        raise ValueError(
            f"Only local `$ref` values (starting with `#`) are supported, got: {', '.join(repr(r) for r in remote)}"
        )
    # Known limit: every local ref is resolved against the root schema, so a
    # `#...` ref inside a subschema with its own `$id` may be reported as
    # unresolvable. Nested `$id` is unusual in a `meta` schema. A `$ref` inside
    # an unknown keyword (an annotation such as `x-docs`) is also checked, which
    # fails closed.
    base_uri = "urn:dbt-bouncer:json-schema"
    resource = specification.create_resource(value)
    resolver = Registry().with_resource(base_uri, resource).resolver(base_uri=base_uri)
    for ref in refs:
        try:
            resolver.lookup(ref)
        except Unresolvable as e:
            raise ValueError(
                f"Unresolvable local `$ref`: {ref!r}. A `$ref` inside a subschema "
                "that has its own `$id` is not supported."
            ) from e
    return value


# A check parameter holding a JSON Schema. Validated when the config is loaded,
# like ``RegexPattern``.
JsonSchema: TypeAlias = Annotated[dict[str, Any], AfterValidator(validate_json_schema)]


def validate_relative_directory(value: str, *, placeholder: str | None = None) -> str:
    r"""Reject a directory that is not a plain relative path.

    The value is one or more directory names separated by ``/``, as in
    ``staging`` or ``sources/raw``, so that it compares part by part with the
    paths dbt records. It must not be empty, start or end with ``/``, or
    contain ``\``, an empty part (``//``), whitespace around a directory's
    name, a non-printable character, ``.`` or ``..``, or a ``{`` or ``}``
    outside ``placeholder``.

    Args:
        value: The directory to validate.
        placeholder: A placeholder (e.g. ``{source_name}``) the check replaces
            with a name, allowed anywhere in a directory's name.

    Returns:
        str: The unchanged directory.

    Raises:
        ValueError: If the directory is not a plain relative path. Pydantic
            reports it as a validation error, so the run stops at config load.

    """
    # The placeholder stands for a name, so the rules apply as if it were one.
    resolved = value.replace(placeholder, "name") if placeholder else value
    if not value:
        raise ValueError(f"Invalid directory {value!r}: it must not be empty.")
    if "\\" in resolved:
        raise ValueError(
            f"Invalid directory {value!r}: separate directories with `/`, not `\\`."
        )
    if resolved.startswith("/"):
        raise ValueError(
            f"Invalid directory {value!r}: it must be relative to the model path, so it cannot start with `/`."
        )
    if "{" in resolved or "}" in resolved:
        allowed = f" other than `{placeholder}`" if placeholder else ""
        raise ValueError(
            f"Invalid directory {value!r}: it cannot contain `{{` or `}}`{allowed}."
        )
    parts = resolved.split("/")
    if any(part != part.strip() for part in parts):
        raise ValueError(
            f"Invalid directory {value!r}: a directory name cannot start or end with whitespace."
        )
    if not all(part.isprintable() for part in parts):
        raise ValueError(
            f"Invalid directory {value!r}: it cannot contain non-printable characters (e.g. a newline, a tab or a zero-width space)."
        )
    if any(part in {"", ".", ".."} for part in parts):
        raise ValueError(
            f"Invalid directory {value!r}: it must be one or more directory names separated by `/`, with no empty part, `.` or `..`."
        )
    return value
