"""Checks related to model column definitions, types, and constraints."""

import re
from typing import Annotated

from pydantic import Field

from dbt_bouncer.check_framework.decorator import check, fail
from dbt_bouncer.check_framework.exceptions import NestedDict
from dbt_bouncer.checks.manifest.models._test_metadata import (
    covers_all_rows,
    is_same_column,
    kwargs_value,
    test_kwargs,
)
from dbt_bouncer.enums import Materialization
from dbt_bouncer.types import RegexPattern
from dbt_bouncer.utils import (
    compile_pattern,
    find_missing_meta_keys,
    get_clean_model_name,
    is_description_populated,
    require_exactly_one_of_type_pattern_or_types,
)


def _constraint_type(constraint):
    """Return a constraint's type as text, whether dbt gives it as an enum or a string.

    Returns:
        str: The constraint type, e.g. ``primary_key``.

    """
    constraint_type = getattr(constraint, "type", None)
    if hasattr(constraint_type, "value"):
        return constraint_type.value
    return str(constraint_type or "")


# The package tests that declare a key over a list of columns, by
# ``namespace.name``, and the kwarg holding the list.
_COLUMN_LIST_KEY_TESTS = {
    "dbt_expectations.expect_compound_columns_to_be_unique": "column_list",
    "dbt_utils.unique_combination_of_columns": "combination_of_columns",
}


def _single_key_column(names):
    """Return the one column a key is over, or ``None`` unless it is over exactly one.

    Returns:
        str | None: The column name, or ``None`` for anything but a list of one string.

    """
    if isinstance(names, list) and len(names) == 1 and isinstance(names[0], str):
        return names[0]
    return None


def _single_column_key_columns(model, ctx):
    """Return the columns that are, each on its own, a unique key of the model.

    A column counts when it has dbt's built-in `unique` test, a
    `dbt_utils.unique_combination_of_columns` or
    `dbt_expectations.expect_compound_columns_to_be_unique` test over it alone, or a
    `primary_key` constraint over it alone: on the model, or on the column when no
    other column has one (several column-level ones make a composite key). A disabled test or a test
    with a `where` config or a `row_condition` does not count, nor does a key over
    several columns.

    Returns:
        set[str]: The column names, as the properties file and tests spell them.

    """
    tested_keys: set[str] = set()
    for test in ctx.tests_by_attached_node.get(model.unique_id, []):
        test_metadata = getattr(test, "test_metadata", None)
        if not test_metadata or not covers_all_rows(test):
            continue
        kwargs = test_kwargs(test_metadata)
        name = getattr(test_metadata, "name", "")
        namespace = getattr(test_metadata, "namespace", None)
        if name == "unique" and namespace is None:
            column_name = kwargs_value(kwargs, "column_name") or getattr(
                test, "column_name", ""
            )
        elif column_list_kwarg := _COLUMN_LIST_KEY_TESTS.get(f"{namespace}.{name}"):
            column_name = _single_key_column(kwargs_value(kwargs, column_list_kwarg))
        else:
            continue
        if column_name:
            tested_keys.add(column_name)

    # dbt can quote a test argument while keeping the raw name in model.columns.
    key_columns = {
        name
        for name, column in (model.columns or {}).items()
        if any(
            is_same_column(name, key, quoted=getattr(column, "quote", False))
            for key in tested_keys
        )
    }
    column_primary_keys = [
        col_name
        for col_name, col in (model.columns or {}).items()
        if any(
            _constraint_type(c) == "primary_key"
            for c in getattr(col, "constraints", None) or []
        )
    ]
    if len(column_primary_keys) == 1:
        key_columns.update(column_primary_keys)
    for constraint in model.constraints or []:
        column_name = _single_key_column(getattr(constraint, "columns", None))
        if _constraint_type(constraint) == "primary_key" and column_name:
            key_columns.add(column_name)
    return key_columns


def _is_named_test(test_metadata, accepted_tests):
    """Return whether a test's metadata matches one of ``accepted_tests``.

    A name with a dot (``dbt_utils.relationships_where``) matches a test whose
    metadata records that namespace and name; a name without one
    (``relationships``) matches a test of that name with any namespace, or none.

    Returns:
        bool: Whether the test matches.

    """
    name = getattr(test_metadata, "name", "")
    namespace = getattr(test_metadata, "namespace", None)
    return name in accepted_tests or f"{namespace}.{name}" in accepted_tests


def _relationship_test_metadata(model_unique_id, ctx, accepted_tests):
    """Return the metadata of the relationship tests attached to a model.

    Returns:
        list: The test-metadata objects of the tests named in ``accepted_tests``.

    """
    relationship_tests = []
    for test in ctx.tests_by_attached_node.get(model_unique_id, []):
        test_metadata = getattr(test, "test_metadata", None)
        if test_metadata and _is_named_test(test_metadata, accepted_tests):
            relationship_tests.append(test_metadata)
    return relationship_tests


# The model name in `ref('model')`, `ref('package', 'model')` or either with a version.
_REF_MODEL_NAME_PATTERN = re.compile(
    r"""\bref\(\s*(?:['"][^'"]*['"]\s*,\s*)?['"]([^'"]+)['"]"""
)


def _relationship_column_failure(
    col_name, relationship_tests, target_column_pattern, target_model_pattern
):
    """Return why a column fails its relationships-test requirement, else ``None``.

    Returns:
        str | None: The failure reason, or ``None`` if the column passes.

    """
    failures = set()
    for test_meta in relationship_tests:
        kwargs = test_kwargs(test_meta)
        if kwargs_value(kwargs, "column_name") != col_name:
            continue
        reason = _relationship_target_failure(
            kwargs, target_column_pattern, target_model_pattern
        )
        if reason is None:
            return None
        failures.add(reason)

    return "; ".join(sorted(failures)) or "no relationships test found"


def _relationship_target_failure(kwargs, target_column_pattern, target_model_pattern):
    """Check both target patterns against a single relationship.

    Returns:
        str | None: The first mismatch, or None if both patterns match.

    """
    target_field = kwargs_value(kwargs, "field")
    target_to = kwargs_value(kwargs, "to")

    if target_column_pattern and not re.search(target_column_pattern, target_field):
        return f'target column "{target_field}" does not match pattern "{target_column_pattern}"'

    if target_model_pattern:
        ref_match = _REF_MODEL_NAME_PATTERN.search(target_to)
        target_model_name = ref_match.group(1) if ref_match else target_to
        if not re.search(target_model_pattern, target_model_name):
            return f'target model "{target_model_name}" does not match pattern "{target_model_pattern}"'

    return None


@check(code="MO054")
def check_model_column_description_populated(
    model,
    *,
    min_description_length: Annotated[int, Field(gt=0)] | None = None,
):
    """Columns declared in a model's properties file must have a populated description.

    !!! info "Rationale"

        Column-level documentation is where data consumers spend most of their time: understanding what `is_active` means, whether `amount` is in cents or pounds, or which ID to join on. Without column descriptions, analysts guess, make mistakes, and create conflicting metrics. This check ensures every column is explained, which is especially valuable for data catalogues and BI tool integrations that surface these descriptions automatically.

    This is the manifest-only analogue of `check_column_description_populated`, which requires `catalog.json`. It only evaluates columns declared in `model.columns`, i.e. columns present in the model's properties file; use the catalog check `check_columns_are_all_documented` to detect columns that exist in the warehouse but are undocumented.

    Parameters:
        min_description_length (int | None): Minimum length required for the description to be considered populated.

    Receives:
        model (ModelNode): The ModelNode object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the model path. Model paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the model path. Only model paths that match any pattern will be checked.
        language (Literal["python", "sql"] | None): Limit check to models written in the specified language.
        materialization (Literal["dynamic_table", "ephemeral", "incremental", "materialized_view", "table", "view"] | None): Limit check to models with the specified materialization.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_model_column_description_populated
              include: ^models/marts
        ```
        ```yaml
        manifest_checks:
            - name: check_model_column_description_populated
              min_description_length: 25 # Setting a stricter requirement for description length
        ```

    """
    columns = model.columns or {}
    non_complying_columns = [
        col_name
        for col_name, col in columns.items()
        if not is_description_populated(
            col.description or "", min_description_length or 4
        )
    ]

    if non_complying_columns:
        fail(
            f"`{get_clean_model_name(model.unique_id)}` has columns that do not have a populated description: {non_complying_columns}"
        )


@check(code="MO053")
def check_model_column_has_specified_test(
    model,
    ctx,
    *,
    column_name_pattern: RegexPattern,
    skip_single_column_keys: bool = False,
    test_name: str,
):
    """Columns declared in a model's properties file that match the specified regexp pattern must have a specified test.

    !!! info "Rationale"

        Naming conventions communicate expectations: a column named `is_active` implies it is boolean and never null; a column ending in `_id` implies it is a valid foreign key. Without enforcement, these implicit contracts go untested, and referential integrity issues or null values can silently corrupt downstream aggregations. This check bridges naming conventions and data quality by automatically requiring specific tests on columns that match a pattern, eliminating the manual overhead of reviewing every column individually.

    This is the manifest-only analogue of `check_column_has_specified_test`, which requires `catalog.json`. It only evaluates columns declared in `model.columns`, i.e. columns present in the model's properties file; columns that exist in the warehouse but are not documented are invisible to this check. Unlike the catalog check it has no `case_sensitive` parameter: both the column names and the tests are read from `manifest.json`, so no cross-artifact casing mismatch is possible.

    Parameters:
        column_name_pattern (str): Regex pattern to match the column name.
        skip_single_column_keys (bool): Leave out each column that is, on its own, a unique key of the model, so that a pattern such as `_key$` does not also select the model's own key. A column counts when it has dbt's built-in `unique` test, a `dbt_utils.unique_combination_of_columns` or `dbt_expectations.expect_compound_columns_to_be_unique` test over it alone, or a `primary_key` constraint over it alone: on the model, or on the column when no other column of the model has one. Any such column counts, an alternate key included (and a one-to-one model's key that is also a foreign key). A disabled test or a test with a `where` config or a `row_condition` does not count, nor does a key over several columns: their columns are usually foreign keys. Default: `False`.
        test_name (str): Name of the test to check for.

    Receives:
        model (ModelNode): The ModelNode object to check.
        tests (list[TestNode]): List of TestNode objects parsed from `manifest.json`.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the model path. Model paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the model path. Only model paths that match any pattern will be checked.
        language (Literal["python", "sql"] | None): Limit check to models written in the specified language.
        materialization (Literal["dynamic_table", "ephemeral", "incremental", "materialized_view", "table", "view"] | None): Limit check to models with the specified materialization.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_model_column_has_specified_test
              column_name_pattern: ^is_.*
              test_name: not_null
        ```
        ```yaml
        manifest_checks:
            - name: check_model_column_has_specified_test
              description: Every `_id` column but the model's own key must have a `relationships` test.
              column_name_pattern: .*_id$
              skip_single_column_keys: true
              test_name: relationships
        ```

    """
    compiled_column_name_pattern = compile_pattern(column_name_pattern.strip())
    columns = model.columns or {}
    key_columns = (
        _single_column_key_columns(model, ctx) if skip_single_column_keys else set()
    )
    columns_to_check = [
        col_name
        for col_name in columns
        if compiled_column_name_pattern.match(str(col_name)) is not None
        and col_name not in key_columns
    ]

    tested_columns = set()
    for t in ctx.tests_by_attached_node.get(model.unique_id, []):
        test_metadata = getattr(t, "test_metadata", None)
        if test_metadata and getattr(test_metadata, "name", None) == test_name:
            column_name = getattr(t, "column_name", "")
            # A column-level test exposes the documented (YAML) column name; model-level
            # tests have no `column_name`, so skip them rather than adding an empty entry.
            if column_name:
                tested_columns.add(column_name)

    non_complying_columns = [c for c in columns_to_check if c not in tested_columns]
    if non_complying_columns:
        fail(
            f"`{get_clean_model_name(model.unique_id)}` has columns that should have a `{test_name}` test: {non_complying_columns}"
        )


@check(code="MO055", validate=require_exactly_one_of_type_pattern_or_types)
def check_model_column_name_complies_to_column_type(
    model,
    *,
    column_name_pattern: RegexPattern,
    type_pattern: RegexPattern | None = None,
    types: list[str] | None = None,
):
    """Columns with the specified regexp naming pattern must have declared data types that comply to the specified regexp pattern or list of data types.

    !!! info "Rationale"

        Naming conventions that encode data types (e.g. `is_` prefix for booleans, `_date` suffix for dates, `_id` suffix for integers) are a common and effective way to make schemas self-describing. Without enforcement, these conventions drift over time: a column named `is_active` might be stored as an integer in one model and a boolean in another, causing silent cast errors downstream. This check ties naming patterns to data types, catching mismatches at CI time rather than in production queries.

    This is the manifest-only analogue of `check_column_name_complies_to_column_type`, which requires `catalog.json`. It only evaluates columns declared in `model.columns` and compares against the `data_type` declared in the properties file, not the type physically introspected from the warehouse. Columns with no declared `data_type` are skipped rather than failed — use `check_model_columns_have_types` to enforce that a type is declared.

    Note: One of `type_pattern` or `types` must be specified.

    Parameters:
        column_name_pattern (str): Regex pattern to match the column name.
        type_pattern (str | None): Regex pattern to match the data types.
        types (list[str] | None): List of data types to check.

    Receives:
        model (ModelNode): The ModelNode object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the model path. Model paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the model path. Only model paths that match any pattern will be checked.
        language (Literal["python", "sql"] | None): Limit check to models written in the specified language.
        materialization (Literal["dynamic_table", "ephemeral", "incremental", "materialized_view", "table", "view"] | None): Limit check to models with the specified materialization.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            # Columns whose names end with "_date" must be of type DATE.
            - name: check_model_column_name_complies_to_column_type
              column_name_pattern: .*_date$
              types:
                - DATE
        ```
        ```yaml
        manifest_checks:
            # Snake-case columns must not be a STRUCT type.
            - name: check_model_column_name_complies_to_column_type
              column_name_pattern: ^[a-z_]*$
              type_pattern: ^(?!STRUCT)
        ```

    """
    compiled_column_name_pattern = compile_pattern(column_name_pattern.strip())
    columns = model.columns or {}
    # Columns without a declared `data_type` are skipped: compliance cannot be
    # determined for an undeclared type (see `check_model_columns_have_types`).
    typed_columns = [
        (col_name, col.data_type) for col_name, col in columns.items() if col.data_type
    ]

    if type_pattern:
        compiled_type_pattern = compile_pattern(type_pattern.strip())
        non_complying_columns = [
            col_name
            for col_name, data_type in typed_columns
            if compiled_type_pattern.match(str(data_type)) is None
            and compiled_column_name_pattern.match(str(col_name)) is not None
        ]

        if non_complying_columns:
            fail(
                f"`{get_clean_model_name(model.unique_id)}` has columns matching `{column_name_pattern}` whose declared data type does not match `{type_pattern}`: {non_complying_columns}"
            )

    # `validate` guarantees `types` is set when `type_pattern` is not.
    elif types:  # pragma: no branch
        non_complying_columns = [
            col_name
            for col_name, data_type in typed_columns
            if data_type not in types
            and compiled_column_name_pattern.match(str(col_name)) is not None
        ]

        if non_complying_columns:
            fail(
                f"`{get_clean_model_name(model.unique_id)}` has columns matching `{column_name_pattern}` whose declared data type is not in {types}: {non_complying_columns}"
            )


@check(code="MO057")
def check_model_column_names(model, *, column_name_pattern: RegexPattern):
    """Columns declared in a model's properties file must have a name that matches the supplied regex.

    !!! info "Rationale"

        Consistent column naming is the foundation of a readable and maintainable dbt project. Inconsistent casing, abbreviations, or special characters make SQL harder to write, cause join errors, and confuse data consumers who query the warehouse directly. A single enforced naming pattern (e.g. `^[a-z_]*$` for snake_case) eliminates an entire class of stylistic bugs and ensures that columns look the same whether viewed in dbt docs, a BI tool, or a raw SQL editor.

    This is the manifest-only analogue of `check_column_names`, which requires `catalog.json`. It only evaluates columns declared in `model.columns`, i.e. columns present in the model's properties file; columns that exist in the warehouse but are undocumented are invisible to this check.

    Parameters:
        column_name_pattern (str): Regexp the column name must match.

    Receives:
        model (ModelNode): The ModelNode object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the model path. Model paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the model path. Only model paths that match any pattern will be checked.
        language (Literal["python", "sql"] | None): Limit check to models written in the specified language.
        materialization (Literal["dynamic_table", "ephemeral", "incremental", "materialized_view", "table", "view"] | None): Limit check to models with the specified materialization.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_model_column_names
              column_name_pattern: "^[a-z_]*$" # Lowercase only, underscores allowed
        ```

    """
    columns = model.columns or {}
    compiled_column_name_pattern = compile_pattern(column_name_pattern.strip())
    non_complying_columns = [
        col_name
        for col_name in columns
        if compiled_column_name_pattern.fullmatch(str(col_name)) is None
    ]

    if non_complying_columns:
        fail(
            f"`{get_clean_model_name(model.unique_id)}` has columns ({non_complying_columns}) that do not match the supplied regex: `{column_name_pattern.strip()}`."
        )


@check(code="MO056", validate=require_exactly_one_of_type_pattern_or_types)
def check_model_column_type_complies_to_column_name(
    model,
    *,
    column_name_pattern: RegexPattern,
    type_pattern: RegexPattern | None = None,
    types: list[str] | None = None,
):
    """Columns with the specified declared data type must have names that comply to the specified regexp pattern.

    !!! info "Rationale"

        This is the reverse of `check_model_column_name_complies_to_column_type`. While that check ensures columns with a given naming pattern have the correct data type, this check ensures columns with a given data type follow the correct naming convention. For example, you may want all `BOOLEAN` columns to start with `is_` or `has_`, or all `DATE` columns to end with `_date`. Enforcing this direction catches columns that have the right type but the wrong name — a gap the other check cannot cover.

    This is the manifest-only analogue of `check_column_type_complies_to_column_name`, which requires `catalog.json`. It only evaluates columns declared in `model.columns` and compares against the `data_type` declared in the properties file, not the type physically introspected from the warehouse. Columns with no declared `data_type` are skipped rather than failed — use `check_model_columns_have_types` to enforce that a type is declared.

    Note: One of `type_pattern` or `types` must be specified.

    Parameters:
        column_name_pattern (str): Regex pattern that column names must match.
        type_pattern (str | None): Regex pattern to match the data types.
        types (list[str] | None): List of data types to check.

    Receives:
        model (ModelNode): The ModelNode object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the model path. Model paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the model path. Only model paths that match any pattern will be checked.
        language (Literal["python", "sql"] | None): Limit check to models written in the specified language.
        materialization (Literal["dynamic_table", "ephemeral", "incremental", "materialized_view", "table", "view"] | None): Limit check to models with the specified materialization.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            # BOOLEAN columns must start with "is_" or "has_"
            - name: check_model_column_type_complies_to_column_name
              column_name_pattern: ^(is|has)_.*
              types:
                - BOOLEAN
        ```
        ```yaml
        manifest_checks:
            # Integer-like columns must end with "_id" or "_count"
            - name: check_model_column_type_complies_to_column_name
              column_name_pattern: .*((_id)|(_count))$
              types:
                - BIGINT
                - INTEGER
        ```

    """
    compiled_column_name_pattern = compile_pattern(column_name_pattern.strip())
    columns = model.columns or {}
    # Columns without a declared `data_type` are skipped: compliance cannot be
    # determined for an undeclared type (see `check_model_columns_have_types`).
    typed_columns = [
        (col_name, col.data_type) for col_name, col in columns.items() if col.data_type
    ]

    if type_pattern:
        compiled_type_pattern = compile_pattern(type_pattern.strip())
        non_complying_columns = [
            col_name
            for col_name, data_type in typed_columns
            if compiled_type_pattern.match(str(data_type)) is not None
            and compiled_column_name_pattern.match(str(col_name)) is None
        ]

        if non_complying_columns:
            fail(
                f"`{get_clean_model_name(model.unique_id)}` has columns with declared types matching `{type_pattern}` that don't comply with the specified naming pattern (`{column_name_pattern}`): {non_complying_columns}"
            )

    # `validate` guarantees `types` is set when `type_pattern` is not.
    elif types:  # pragma: no branch
        non_complying_columns = [
            col_name
            for col_name, data_type in typed_columns
            if data_type in types
            and compiled_column_name_pattern.match(str(col_name)) is None
        ]

        if non_complying_columns:
            fail(
                f"`{get_clean_model_name(model.unique_id)}` has columns with declared types in {types} that don't comply with the specified naming pattern (`{column_name_pattern}`): {non_complying_columns}"
            )


@check(code="MO014")
def check_model_columns_have_meta_keys(model, *, keys: NestedDict):
    """Columns defined for models must have the specified keys in the `meta` config.

    !!! info "Rationale"

        Column-level metadata such as `owner` or `pii` flags is essential for data governance, access control, and cataloguing. Without enforcement, metadata is applied inconsistently, making it difficult to identify sensitive columns or assign accountability across a large project.

    Parameters:
        keys (NestedDict): A list (that may contain sub-lists) of required keys.

    Receives:
        model (ModelNode): The ModelNode object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the model path. Model paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the model path. Only model paths that match any pattern will be checked.
        language (Literal["python", "sql"] | None): Limit check to models written in the specified language.
        materialization (Literal["dynamic_table", "ephemeral", "incremental", "materialized_view", "table", "view"] | None): Limit check to models with the specified materialization.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_model_columns_have_meta_keys
              keys:
                - owner
                - pii
        ```

    """
    columns = model.columns or {}
    failing_columns: dict[str, list[str]] = {}
    for col_name, col in columns.items():
        missing_keys = find_missing_meta_keys(
            meta_config=col.meta or {}, required_keys=keys.model_dump()
        )
        if missing_keys:
            failing_columns[col_name] = [k.replace(">>", "") for k in missing_keys]
    if failing_columns:
        fail(
            f"`{get_clean_model_name(model.unique_id)}` has columns missing required `meta` keys: {failing_columns}"
        )


@check(code="MO015")
def check_model_columns_have_relationship_tests(
    model,
    ctx,
    *,
    column_name_pattern: RegexPattern,
    skip_single_column_keys: bool = False,
    target_column_pattern: RegexPattern | None = None,
    target_model_pattern: RegexPattern | None = None,
    accepted_relationship_tests: Annotated[list[str], Field(min_length=1)] = [  # ruff: ignore[mutable-argument-default]
        "relationships"
    ],
):
    """Columns matching a regex pattern must have a `relationships` test, optionally validating the target column and model.

    !!! info "Rationale"

        Foreign-key columns that are never validated with a `relationships` test can silently contain orphaned IDs, leading to incorrect join results and data quality issues that are hard to trace. This check ensures that columns following a naming convention (e.g. `_fk`) are always backed by a referential integrity test.

    Parameters:
        column_name_pattern (str): Regex pattern to match column names that require a relationships test.
        skip_single_column_keys (bool): Leave out each column that is, on its own, a unique key of the model, so that a pattern such as `_key$` does not also select the model's own key. A column counts when it has dbt's built-in `unique` test, a `dbt_utils.unique_combination_of_columns` or `dbt_expectations.expect_compound_columns_to_be_unique` test over it alone, or a `primary_key` constraint over it alone: on the model, or on the column when no other column of the model has one. Any such column counts, an alternate key included (and a one-to-one model's key that is also a foreign key). A disabled test or a test with a `where` config or a `row_condition` does not count, nor does a key over several columns: their columns are usually foreign keys. Default: `False`.
        target_column_pattern (str | None): Regex pattern the target column (`field`) of the relationships test must match. If not provided, any target column is accepted.
        target_model_pattern (str | None): Regex pattern the target model of the relationships test must match. If not provided, any target model is accepted.
        accepted_relationship_tests (list[str]): Tests that count as a relationships test, matched on the name and namespace in their `test_metadata`. A name without a namespace (`relationships_where`) matches a test of that name whatever its namespace, including none. A name with one (`dbt_utils.relationships_where`) matches only a test whose namespace is recorded, which dbt does only when the properties file writes it (`- dbt_utils.relationships_where:`); dbt 1.x records a bare `- relationships_where:` with no namespace, even though it runs dbt_utils's test. (Unlike `accepted_uniqueness_tests` on `check_model_has_unique_test`, where a name without a namespace matches only a test with none: here it matches any, so that the default keeps counting a `relationships` test however it is written.) At least one accepted test on the column must satisfy all configured target patterns. Each counted test is read like `relationships`: its `column_name`, `to` and `field` arguments. Default: `["relationships"]`.

    Receives:
        model (ModelNode): The ModelNode object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the model path. Model paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the model path. Only model paths that match any pattern will be checked.
        language (Literal["python", "sql"] | None): Limit check to models written in the specified language.
        materialization (Literal["dynamic_table", "ephemeral", "incremental", "materialized_view", "table", "view"] | None): Limit check to models with the specified materialization.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_model_columns_have_relationship_tests
              column_name_pattern: "_fk$"
        ```
        ```yaml
        manifest_checks:
            - name: check_model_columns_have_relationship_tests
              column_name_pattern: "_fk$"
              target_column_pattern: "_pk$"
              target_model_pattern: "^dim_|^fact_"
        ```
        ```yaml
        manifest_checks:
        # Also count dbt_utils's `relationships_where` test, however the properties file writes it
            - name: check_model_columns_have_relationship_tests
              column_name_pattern: "_fk$"
              accepted_relationship_tests:
                - relationships
                - relationships_where
        ```
        ```yaml
        manifest_checks:
            - name: check_model_columns_have_relationship_tests
              description: Every `_key` column of a fact but its own key must reference a dimension.
              column_name_pattern: "_key$"
              skip_single_column_keys: true
              include: ^models/marts/facts
        ```

    """
    columns = model.columns or {}
    failing_columns: dict[str, str] = {}

    relationship_tests = _relationship_test_metadata(
        model.unique_id, ctx, accepted_relationship_tests
    )
    key_columns = (
        _single_column_key_columns(model, ctx) if skip_single_column_keys else set()
    )

    for col_name in columns:
        if not re.search(column_name_pattern, col_name) or col_name in key_columns:
            continue

        reason = _relationship_column_failure(
            col_name,
            relationship_tests,
            target_column_pattern,
            target_model_pattern,
        )
        if reason is not None:
            failing_columns[col_name] = reason

    if failing_columns:
        required_tests = (
            "`relationships` tests"
            if accepted_relationship_tests == ["relationships"]
            else f"relationships tests (any of {accepted_relationship_tests})"
        )
        fail(
            f"`{get_clean_model_name(model.unique_id)}` has columns missing required {required_tests}: {failing_columns}"
        )


@check(code="MO016")
def check_model_columns_have_types(model):
    """Columns defined for models must have a `data_type` declared.

    !!! info "Rationale"

        Declaring column data types is a prerequisite for enforced dbt contracts and enables downstream consumers to understand the expected format of each field without querying the warehouse. It also prevents type-mismatch errors in tools that consume the schema at build time.

    Receives:
        model (ModelNode): The ModelNode object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the model path. Model paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the model path. Only model paths that match any pattern will be checked.
        language (Literal["python", "sql"] | None): Limit check to models written in the specified language.
        materialization (Literal["dynamic_table", "ephemeral", "incremental", "materialized_view", "table", "view"] | None): Limit check to models with the specified materialization.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_model_columns_have_types
              include: ^models/marts
        ```

    """
    columns = model.columns or {}
    untyped_columns = [
        col_name for col_name, col in columns.items() if not col.data_type
    ]
    if untyped_columns:
        fail(
            f"`{get_clean_model_name(model.unique_id)}` has columns without a declared `data_type`: {untyped_columns}"
        )


@check(code="MO017")
def check_model_has_constraints(model, *, required_constraint_types: list[str]):
    """Table and incremental models must have the specified constraint types defined.

    !!! info "Rationale"

        Database constraints such as `primary_key` and `not_null` enforce data integrity at the warehouse level, providing a safety net that goes beyond dbt tests. Requiring them on materialised models ensures that quality guarantees survive even when dbt tests are skipped or not run on every refresh.

    Parameters:
        required_constraint_types (list[Literal["check", "custom", "foreign_key", "not_null", "primary_key", "unique"]]): List of constraint types that must be present on the model.

    Receives:
        model (ModelNode): The ModelNode object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the model path. Model paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the model path. Only model paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_model_has_constraints
              required_constraint_types:
                - primary_key
              include: ^models/marts
        ```

    """
    materialization = (
        model.config.materialized
        if model.config and hasattr(model.config, "materialized")
        else None
    )
    if materialization not in (Materialization.TABLE, Materialization.INCREMENTAL):
        return
    constraints = model.constraints or []
    actual_types: set[str] = set()
    for c in constraints:
        c_type = getattr(c, "type")  # ruff: ignore[get-attr-with-constant] - avoids ty shadowing of builtin `type`
        actual_types.add(c_type.value if hasattr(c_type, "value") else str(c_type))
    missing_types = sorted(set(required_constraint_types) - actual_types)
    if missing_types:
        fail(
            f"`{get_clean_model_name(model.unique_id)}` is missing required constraint types: {missing_types}"
        )


@check(code="MO018")
def check_model_single_primary_key(model):
    """Models must have at most one column-level primary key constraint.

    !!! info "Rationale"

        Declaring more than one column-level primary-key constraint in a dbt model is almost always a modelling mistake — it implies multiple independent identity columns, which is semantically ambiguous and can confuse downstream consumers. This check flags models with two or more column-level `primary_key` constraints so the author can consolidate them into a single-column PK or a composite constraint at model level.

    Receives:
        model (ModelNode): The ModelNode object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the model path. Model paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the model path. Only model paths that match any pattern will be checked.
        language (Literal["python", "sql"] | None): Limit check to models written in the specified language.
        materialization (Literal["dynamic_table", "ephemeral", "incremental", "materialized_view", "table", "view"] | None): Limit check to models with the specified materialization.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_model_single_primary_key
        ```

    """
    columns = model.columns or {}
    pk_columns: list[str] = []
    for col_name, col in columns.items():
        constraints = getattr(col, "constraints", None) or []
        for c in constraints:
            if _constraint_type(c) == "primary_key":
                pk_columns.append(col_name)
                break
    if len(pk_columns) > 1:
        fail(
            f"`{get_clean_model_name(model.unique_id)}` has more than one column-level primary key constraint: {pk_columns}"
        )
