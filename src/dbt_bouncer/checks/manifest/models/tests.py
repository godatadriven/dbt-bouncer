"""Checks related to model test coverage and test configuration."""

from typing import Annotated

from pydantic import Field

from dbt_bouncer.check_framework.decorator import check, fail
from dbt_bouncer.utils import get_clean_model_name


@check(code="MO040")
def check_model_has_tests_by_name(
    model,
    ctx,
    *,
    min_number_of_tests: Annotated[int, Field(gt=0)] = 1,
    test_names: list[str],
):
    """Models must have a minimum number of tests matching the specified test names.

    !!! info "Rationale"

        Some teams require every model to have specific named tests — for example `not_null` on every primary-key column, or a custom `accepted_values` test. This check lets you enumerate the test names that must be present and specify how many matching tests are required.

    Parameters:
        min_number_of_tests (int): The minimum number of tests matching `test_names` a model must have. Default: 1.
        test_names (list[str]): List of test names to count. Generic tests are matched by `test_metadata.name`; singular tests are matched by the test's `name` field.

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
            - name: check_model_has_tests_by_name
              test_names:
                - not_null
                - unique
        ```

    """
    num_matching = 0
    for test in ctx.tests_by_attached_node.get(model.unique_id, []):
        test_metadata = getattr(test, "test_metadata", None)
        if test_metadata:
            name = getattr(test_metadata, "name", None)
        else:
            name = getattr(test, "name", None)
        if name in test_names:
            num_matching += 1
    if num_matching < min_number_of_tests:
        fail(
            f"`{get_clean_model_name(model.unique_id)}` has {num_matching} test(s) matching {test_names}, fewer than the minimum {min_number_of_tests}."
        )


def _require_a_minimum_number_of_tests(
    *, min_number_of_data_tests: int, min_number_of_schema_tests: int
) -> None:
    """Reject a config where neither test minimum is set.

    Raises:
        ValueError: If both minimums are 0, which would make the check a no-op.

    """
    if min_number_of_data_tests == 0 and min_number_of_schema_tests == 0:
        raise ValueError(
            "At least one of `min_number_of_data_tests` or `min_number_of_schema_tests` must be greater than 0."
        )


@check(code="MO041", validate=_require_a_minimum_number_of_tests)
def check_model_has_tests_by_type(
    model,
    ctx,
    *,
    min_number_of_data_tests: Annotated[int, Field(ge=0)] = 0,
    min_number_of_schema_tests: Annotated[int, Field(ge=0)] = 0,
):
    """Models must have at least the specified number of schema tests and data tests.

    !!! info "Rationale"

        dbt tests come in two flavours: schema tests (generic tests declared in .yml files, backed by `test_metadata`) and data tests (singular SQL files with no `test_metadata`). Teams sometimes mandate a minimum number of each type to ensure both broad coverage (via schema tests) and custom business-rule validation (via data tests). This check lets you enforce those minimums per-model.

    Parameters:
        min_number_of_data_tests (int): The minimum number of data (singular) tests a model must have. Default: 0.
        min_number_of_schema_tests (int): The minimum number of schema (generic) tests a model must have. Default: 0.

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
            - name: check_model_has_tests_by_type
              min_number_of_schema_tests: 1
        ```
        ```yaml
        manifest_checks:
            - name: check_model_has_tests_by_type
              min_number_of_data_tests: 1
              min_number_of_schema_tests: 2
        ```

    """
    num_schema_tests = 0
    num_data_tests = 0
    for test in ctx.tests_by_attached_node.get(model.unique_id, []):
        test_metadata = getattr(test, "test_metadata", None)
        if test_metadata:
            num_schema_tests += 1
        else:
            num_data_tests += 1
    failing = []
    if num_schema_tests < min_number_of_schema_tests:
        failing.append(
            f"{num_schema_tests} schema test(s), fewer than the minimum {min_number_of_schema_tests}"
        )
    if num_data_tests < min_number_of_data_tests:
        failing.append(
            f"{num_data_tests} data test(s), fewer than the minimum {min_number_of_data_tests}"
        )
    if failing:
        fail(
            f"`{get_clean_model_name(model.unique_id)}` has "
            + "; and ".join(failing)
            + "."
        )


# dbt's defaults for a data test's config (any failing row fails the build),
# and the spellings that mean the same, with whitespace removed and lower-cased.
_ANY_ROW_ERROR_IFS = frozenset({"!=0", "<>0", ">0", ">=1"})
_COUNT_EVERY_ROW_FAIL_CALCS = frozenset({"count(*)", "count(1)"})
_FAILING_SEVERITY = "error"

# The quote characters dbt may wrap a column name in (`quote: true`), opening to closing.
_COLUMN_QUOTES = {'"': '"', "`": "`", "[": "]"}


def _test_name(test) -> tuple[str | None, str | None]:
    """Return a generic test's namespace and name, as the manifest records them.

    Returns:
        tuple[str | None, str | None]: The namespace (None for dbt's built-in tests) and the name.

    """
    test_metadata = getattr(test, "test_metadata", None)
    return (
        getattr(test_metadata, "namespace", None),
        getattr(test_metadata, "name", None),
    )


def _tested_column(test) -> str:
    """Return the column a generic test is on, as written in the properties file.

    Returns:
        str: The column name, or an empty string for a test with no column.

    """
    test_arguments = getattr(getattr(test, "test_metadata", None), "kwargs", None) or {}
    return str(
        test_arguments.get("column_name") or getattr(test, "column_name", None) or ""
    )


def _is_enabled(test) -> bool:
    """Return whether a test runs: dbt 2.0 and Fusion keep disabled tests in `nodes`.

    Returns:
        bool: False if the test's config sets `enabled: false`.

    """
    return getattr(getattr(test, "config", None), "enabled", None) is not False


def _is_positive_limit(limit) -> bool:
    """Return whether a test's `limit` is a whole number above 0.

    Returns:
        bool: True for e.g. `5` or `"5"`; False for 0, a bool, a fraction such as `5.5` or a
            value that is no number.

    """
    if isinstance(limit, bool) or (isinstance(limit, float) and not limit.is_integer()):
        return False
    try:
        return int(limit) > 0
    except (TypeError, ValueError, OverflowError):
        return False


def _unquoted_column(column_name: str) -> tuple[str, bool]:
    """Strip one layer of quotes from a column name, as dbt writes it with `quote: true`.

    Returns:
        tuple[str, bool]: The name without its quotes, and whether it had them.

    """
    closing_quote = _COLUMN_QUOTES.get(column_name[:1])
    if closing_quote and len(column_name) > 1 and column_name.endswith(closing_quote):
        return column_name[1:-1], True
    return column_name, False


def _is_same_column(first_column: str, second_column: str) -> bool:
    """Return whether two column names, as tests write them, name the same column.

    Two quoted names must match exactly. Otherwise the names are compared without
    their quotes and case-insensitively, since an unquoted name's case depends on
    the platform.

    Returns:
        bool: True if both name the same column.

    """
    first_name, first_is_quoted = _unquoted_column(first_column)
    second_name, second_is_quoted = _unquoted_column(second_column)
    if first_is_quoted and second_is_quoted:
        return first_name == second_name
    return first_name.casefold() == second_name.casefold()


def _can_fail_on_any_row(test) -> bool:
    """Return whether a test checks every row and fails the build on any failure.

    That is: enabled, no `where` filter, severity `error`, dbt's default
    `error_if` and `fail_calc` (or a spelling that means the same), and no
    `limit`, or a positive one. A positive `limit` only caps the failing rows
    dbt counts, so the test still fails when any row fails.

    Returns:
        bool: True if the test's config leaves it as strict as dbt's defaults.

    """
    test_config = getattr(test, "config", None)
    severity = getattr(test_config, "severity", None) or _FAILING_SEVERITY
    error_if = getattr(test_config, "error_if", None) or "!= 0"
    fail_calc = getattr(test_config, "fail_calc", None) or "count(*)"
    limit = getattr(test_config, "limit", None)
    return (
        _is_enabled(test)
        and not getattr(test_config, "where", None)
        and (limit is None or _is_positive_limit(limit))
        and str(severity).lower() == _FAILING_SEVERITY
        and "".join(str(error_if).split()) in _ANY_ROW_ERROR_IFS
        and "".join(str(fail_calc).split()).lower() in _COUNT_EVERY_ROW_FAIL_CALCS
    )


@check(code="MO042")
def check_model_has_unique_test(
    model,
    ctx,
    *,
    accepted_uniqueness_tests: list[str] | None = [  # ruff: ignore[mutable-argument-default]
        "dbt_expectations.expect_compound_columns_to_be_unique",
        "dbt_utils.unique_combination_of_columns",
        "unique",
    ],
    count_only_whole_model_tests: bool = False,
    require_not_null_on_single_column_key: bool = False,
):
    """Models must have a test for uniqueness of a column.

    !!! info "Rationale"

        A uniqueness test is the most fundamental data quality check — it ensures that the primary key or identifier column of a model does not contain duplicates, which would cause incorrect counts and fan-out in downstream joins. This check enforces that no model reaches production without at least one uniqueness assertion.

        dbt's `unique` test ignores NULLs, so a key column tested only with `unique` can hold any number of rows with no key, which no join will find: `require_not_null_on_single_column_key` closes that gap. A uniqueness test with a `where` filter, or one that only warns, checks part of the model or never fails the build: `count_only_whole_model_tests` stops such a test from counting.

    Parameters:
        accepted_uniqueness_tests (list[str] | None): List of tests that are accepted as uniqueness tests.
        count_only_whole_model_tests (bool): Count a uniqueness test (and, with `require_not_null_on_single_column_key`, a `not_null` test) only if it checks every row and fails the build on any failure: enabled (dbt 2.0 and Fusion keep disabled tests in the manifest), no `where` (any `where` counts as a filter, even one that cannot change the result), severity `error`, dbt's default `error_if` (`!= 0`, or `<> 0`, `> 0`, `>= 1`) and `fail_calc` (`count(*)`, or `count(1)`), and no `limit`, or a positive one. Default: `False`.
        require_not_null_on_single_column_key (bool): When every accepted uniqueness test of a model is dbt's built-in `unique`, require an enabled `not_null` test on at least one of the columns those tests are on. A model with any other accepted uniqueness test, whether on several columns (e.g. `dbt_utils.unique_combination_of_columns`) or on one (e.g. a custom test, or `dbt_expectations.expect_column_values_to_be_unique` when accepted), is not affected. Default: `False`.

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

    !!! info

        Only dbt's own `not_null` test satisfies `require_not_null_on_single_column_key`, on the column as the properties file names it: two quoted names (`quote: true`) must match exactly, any other pair is compared without quotes and case-insensitively. A `not_null` or `primary_key` constraint does not: whether dbt applies it depends on the model's contract and materialization, and many platforms do not enforce a primary key.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_model_has_unique_test
              include: ^models/marts
        ```
        ```yaml
        manifest_checks:
        # Example of allowing a custom uniqueness test
            - name: check_model_has_unique_test
              accepted_uniqueness_tests:
                - dbt_expectations.expect_compound_columns_to_be_unique # i.e. tests from packages must include package name
                - my_custom_uniqueness_test
                - unique
        ```
        ```yaml
        manifest_checks:
        # A `unique` key also needs `not_null`, and neither test may be filtered or only warn
            - name: check_model_has_unique_test
              count_only_whole_model_tests: true
              require_not_null_on_single_column_key: true
        ```

    """
    model_tests = ctx.tests_by_attached_node.get(model.unique_id, [])
    unique_tests = []
    num_not_counted = 0
    for test in model_tests:
        test_metadata = getattr(test, "test_metadata", None)
        if test_metadata and (
            (
                f"{getattr(test_metadata, 'namespace', '')}.{getattr(test_metadata, 'name', '')}"
                in (accepted_uniqueness_tests or [])
            )
            or (
                getattr(test_metadata, "namespace", None) is None
                and getattr(test_metadata, "name", "")
                in (accepted_uniqueness_tests or [])
            )
        ):
            if count_only_whole_model_tests and not _can_fail_on_any_row(test):
                num_not_counted += 1
                continue
            unique_tests.append(test)
    if not unique_tests and num_not_counted:
        fail(
            f"`{get_clean_model_name(model.unique_id)}` has no test for uniqueness of a column that checks every row and fails the build ({num_not_counted} not counted: disabled, a `where`, `limit: 0`, `severity: warn`, or a changed `error_if` or `fail_calc`)."
        )
    if not unique_tests:
        fail(
            f"`{get_clean_model_name(model.unique_id)}` does not have a test for uniqueness of a column."
        )
    if not require_not_null_on_single_column_key or any(
        _test_name(test) != (None, "unique") for test in unique_tests
    ):
        return
    not_null_columns = [
        _tested_column(test)
        for test in model_tests
        if _test_name(test) == (None, "not_null")
        and _is_enabled(test)
        and (not count_only_whole_model_tests or _can_fail_on_any_row(test))
    ]
    key_columns = sorted({_tested_column(test) for test in unique_tests} - {""})
    if not key_columns:
        fail(
            f"`{get_clean_model_name(model.unique_id)}` tests uniqueness only with `unique` tests that name no column, so no `not_null` test can match them."
        )
    if not any(
        _is_same_column(key_column, not_null_column)
        for key_column in key_columns
        for not_null_column in not_null_columns
        if not_null_column
    ):
        # A `not_null` test can exist but be set aside, so say what it must do to count.
        requirement = (
            " that checks every row and fails the build"
            if count_only_whole_model_tests
            else ""
        )
        fail(
            f"`{get_clean_model_name(model.unique_id)}` tests {key_columns} only with `unique`, which ignores NULLs, and has no `not_null` test on any of them{requirement}."
        )


@check(code="MO043")
def check_model_has_unit_tests(
    model, ctx, *, min_number_of_unit_tests: Annotated[int, Field(gt=0)] = 1
):
    """Models must have more than the specified number of unit tests.

    !!! info "Rationale"

        Unit tests validate a model's transformation logic with controlled, mock inputs rather than real warehouse data. Requiring them on critical models (e.g. marts) ensures that complex SQL logic is verified independently of data volume or state, catching regressions before they affect downstream consumers.

    Parameters:
        min_number_of_unit_tests (int | None): The minimum number of unit tests that a model must have.

    Receives:
        manifest_obj (ManifestObject): The ManifestObject object parsed from `manifest.json`.
        model (ModelNode): The ModelNode object to check.
        unit_tests (list[UnitTests]): List of UnitTests objects parsed from `manifest.json`.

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
            - name: check_model_has_unit_tests
              include: ^models/marts
        ```
        ```yaml
        manifest_checks:
            - name: check_model_has_unit_tests
              min_number_of_unit_tests: 2
        ```

    """
    num_unit_tests = len(ctx.unit_tests_by_depends_on_node.get(model.unique_id, []))
    if num_unit_tests < min_number_of_unit_tests:
        display_name = get_clean_model_name(model.unique_id)
        fail(
            f"`{display_name}` has {num_unit_tests} unit tests, this is less than the minimum of {min_number_of_unit_tests}."
        )


@check(code="MO044")
def check_model_test_coverage(
    ctx, *, min_model_test_coverage_pct: Annotated[float, Field(ge=0, le=100)] = 100
):
    """Set the minimum percentage of models that have at least one test.

    !!! info "Rationale"

        Rather than requiring every model to be tested immediately, this check lets teams set a realistic coverage target and enforce it progressively. It prevents test coverage from silently declining as new, untested models are added to the project, creating a ratchet towards comprehensive testing.

    Parameters:
        min_model_test_coverage_pct (float): The minimum percentage of models that must have at least one test.

    Receives:
        models (list[ModelNode]): List of ModelNode objects parsed from `manifest.json`.
        tests (list[TestNode]): List of TestNode objects parsed from `manifest.json`.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    !!! info

        A project with no models passes, as there is nothing left untested.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_model_test_coverage
              min_model_test_coverage_pct: 90
        ```

    """
    num_models = len(ctx.models)
    if num_models == 0:
        # No models means nothing is left untested, so coverage is vacuously
        # complete. Returning early also avoids dividing by zero.
        return

    # Build set of model IDs that have at least one test
    tested_model_ids = {
        node
        for test in ctx.tests
        if test.depends_on
        for node in (getattr(test.depends_on, "nodes", []) or [])
    }
    model_ids = {m.unique_id for m in ctx.models}
    num_models_with_tests = len(model_ids & tested_model_ids)
    model_test_coverage_pct = (num_models_with_tests / num_models) * 100

    if model_test_coverage_pct < min_model_test_coverage_pct:
        fail(
            f"Only {model_test_coverage_pct}% of models have at least one test, this is less than the permitted minimum of {min_model_test_coverage_pct}%."
        )
