import re
from functools import lru_cache
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, ClassVar

from pydantic import Field

from dbt_bouncer.check_framework.decorator import check, fail
from dbt_bouncer.check_framework.exceptions import NestedDict
from dbt_bouncer.enums import Criteria, MacroPropertiesLayout
from dbt_bouncer.types import JsonSchema, RegexPattern
from dbt_bouncer.utils import (
    clean_path_str,
    compile_pattern,
    find_meta_keys_criteria_failure,
    find_meta_schema_failure,
    find_per_directory_properties_file_failure,
    find_per_resource_properties_file_failure,
    is_description_populated,
)

if TYPE_CHECKING:
    from jinja2 import Environment


@lru_cache(maxsize=1)
def _get_jinja_environment() -> "Environment":
    """Build the Jinja environment used to parse macro source.

    Deferred and cached: jinja2 adds ~25ms to import time but is only needed
    by the checks that parse a macro's signature.

    Returns:
        Environment: A Jinja environment that tolerates dbt's custom tags.

    """
    from jinja2 import Environment
    from jinja2_simple_tags import StandaloneTag

    class TagExtension(StandaloneTag):
        tags: ClassVar = {  # ty: ignore[invalid-attribute-override]
            "do",
            "endmaterialization",
            "endtest",
            "materialization",
            "test",
        }

    # `loopcontrols` provides `{% break %}` and `{% continue %}`. dbt enables it,
    # so macros may use them; without it parsing such a macro raises.
    return Environment(
        autoescape=True, extensions=[TagExtension, "jinja2.ext.loopcontrols"]
    )


def _parse_macro_argument_names(macro_sql: str) -> list[str]:
    """Return the argument names declared in a macro's Jinja signature.

    Handles "true" macros, materializations (which have no arguments), and
    generic tests. Shared by `check_macro_arguments_description_populated`,
    `check_macro_arguments_type_populated` and
    `check_macro_max_number_of_arguments` so all agree on what counts as an
    argument.

    Args:
        macro_sql: The raw Jinja source of the macro.

    Returns:
        The declared argument names, in order.

    """
    from jinja2 import nodes

    environment = _get_jinja_environment()
    ast = environment.parse(macro_sql)

    if hasattr(ast.body[0], "args"):
        # Assume macro is a "true" macro
        return [a.name for a in getattr(ast.body[0], "args", [])]

    if "materialization" in [
        x.value.value
        for x in ast.body[0].nodes[0].kwargs  # ty: ignore[unresolved-attribute]
        if isinstance(x.value, nodes.Const)
    ]:
        # Materializations don't have arguments
        return []

    # Macro is a test. Extract the argument names from the test signature
    # (`{% test name(arg_1, arg_2, ...) %}`) rather than walking the macro
    # body. Walking the body is fragile: it breaks for tests whose body is a
    # single macro call or contains a `{% set %}` statement, which parses to a
    # `jinja2.nodes.Assign` node with no `.nodes` attribute (see issue #927).
    signature_call = ast.body[0].nodes[0]  # ty: ignore[unresolved-attribute]
    # With autoescape enabled the signature is wrapped in an `escape(...)`
    # call; unwrap it to reach the test's own call node.
    if not (signature_call.args and isinstance(signature_call.args[0], nodes.Call)):
        # `{% test name %}` with no parentheses declares no arguments (dbt
        # rejects this form). Without this guard the test name itself would be
        # returned as an argument.
        return []
    signature_call = signature_call.args[0]
    # Parsed as a call, the signature puts an argument with a default
    # (`max_value=10`) among the call's keyword arguments, which follow the
    # others as they do in the signature.
    return [a.name for a in signature_call.args if isinstance(a, nodes.Name)] + [
        keyword.key for keyword in signature_call.kwargs
    ]


@check(code="MA001")
def check_macro_arguments_description_populated(
    macro, *, min_description_length: Annotated[int, Field(gt=0)] | None = None
):
    """Macro arguments must have a populated description.

    !!! info "Rationale"

        Macros are reusable across the entire dbt project, yet their arguments are often poorly documented. Without argument descriptions, developers must read the macro's Jinja source to understand what each parameter does, which slows adoption and increases the risk of misuse — especially for macros shared across teams or packages.

    Parameters:
        min_description_length (int | None): Minimum length required for the description to be considered populated.

    Receives:
        macro (Macros): The Macros object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the macro path. Macro paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the macro path. Only macro paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_macro_arguments_description_populated
        ```
        ```yaml
        # Only "common" macros need to have their arguments populated
        manifest_checks:
            - name: check_macro_arguments_description_populated
              include: ^macros/common
        ```
        ```yaml
        manifest_checks:
            - name: check_macro_arguments_description_populated
              min_description_length: 25 # Setting a stricter requirement for description length
        ```

    """
    macro_arguments = _parse_macro_argument_names(macro.macro_sql)

    # macro_arguments: List of args parsed from macro SQL
    # macro.arguments: List of args manually added to the properties file

    non_complying_args = []
    if macro.arguments:
        for arg in macro_arguments:
            macro_doc_raw = [x for x in macro.arguments if x.name == arg]
            if macro_doc_raw == [] or (
                arg not in [x.name for x in macro.arguments]
                or not is_description_populated(
                    str(macro_doc_raw[0].description or ""), min_description_length or 4
                )
            ):
                non_complying_args.append(arg)

    if non_complying_args != []:
        fail(
            f"Macro `{macro.name}` does not have a populated description for the following argument(s): {non_complying_args}."
        )


@check(code="MA012")
def check_macro_arguments_type_populated(macro):
    """Macro arguments must have a populated type.

    Each argument in the macro's signature, those with a default included, must be listed in the properties file with a non-empty `type`. As for `check_macro_arguments_description_populated`, a macro that lists no arguments in the manifest is not checked, and an argument listed but absent from the signature is ignored. Whether the type is one dbt accepts is left to dbt, which warns about an invalid type when `validate_macro_args` is enabled.

    !!! info "Rationale"

        An argument's type tells a caller what to pass: a relation, a column name, a list of strings. dbt shows it in the documentation site and, with the `validate_macro_args` flag (on by default in dbt 1.12), checks the documented arguments against the macro's signature and warns about a type it does not recognise. An argument documented without a type escapes that check and leaves the caller guessing, and a description, which `check_macro_arguments_description_populated` requires, is no substitute: it is free text that dbt cannot validate.

    Receives:
        macro (Macros): The Macros object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the macro path. Macro paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the macro path. Only macro paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_macro_arguments_type_populated
        ```
        ```yaml
        # Only "common" macros need to have the types of their arguments populated
        manifest_checks:
            - name: check_macro_arguments_type_populated
              include: ^macros/common
        ```

    """
    if not macro.arguments:
        return

    # As in `check_macro_arguments_description_populated`, the first entry for
    # an argument documented twice is the one judged.
    documented_types: dict[str, str] = {}
    for argument in macro.arguments:
        documented_types.setdefault(argument.name, str(argument.type or ""))
    non_complying_args = [
        arg
        for arg in _parse_macro_argument_names(macro.macro_sql)
        if not documented_types.get(arg, "").strip()
    ]

    if non_complying_args:
        fail(
            f"Macro `{macro.name}` does not have a populated type for the following argument(s): {non_complying_args}."
        )


@check(code="MA002")
def check_macro_code_does_not_contain_regexp_pattern(
    macro, *, regexp_pattern: RegexPattern
):
    """The raw code for a macro must not match the specified regexp pattern.

    !!! info "Rationale"

        Teams often settle on preferred SQL patterns — using `COALESCE` instead of `IFNULL`, or avoiding hardcoded warehouse-specific functions — but these conventions are easy to forget in macros that are written less frequently than models. This check provides a lightweight way to enforce banned patterns and flag code that uses deprecated or non-portable SQL constructs before they propagate across the project.

    Parameters:
        regexp_pattern (str): The regexp pattern that should not be matched by the macro code.

    Receives:
        macro (Macros): The Macros object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the macro path. Macro paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the macro path. Only macro paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            # Prefer `coalesce` over `ifnull`: [https://docs.sqlfluff.com/en/stable/rules.html#sqlfluff.rules.sphinx.Rule_CV02](https://docs.sqlfluff.com/en/stable/rules.html#sqlfluff.rules.sphinx.Rule_CV02)
            - name: check_macro_code_does_not_contain_regexp_pattern
              regexp_pattern: .*[i][f][n][u][l][l].*
        ```

    """
    compiled_pattern = compile_pattern(regexp_pattern.strip(), flags=re.DOTALL)
    if compiled_pattern.match(macro.macro_sql) is not None:
        fail(
            f"Macro `{macro.name}` contains a banned string: `{regexp_pattern.strip()}`."
        )


@check(code="MA003")
def check_macro_description_populated(
    macro, *, min_description_length: Annotated[int, Field(gt=0)] | None = None
):
    """Macros must have a populated description.

    !!! info "Rationale"

        Macros are reusable Jinja functions that can be called throughout a dbt project, but unlike models they are not rendered into the dbt documentation site unless explicitly described. Without a description, engineers must read the macro source to understand its purpose and usage, slowing onboarding and increasing the risk of misuse or duplication.

    Parameters:
        min_description_length (int | None): Minimum length required for the description to be considered populated.

    Receives:
        macro (Macros): The Macros object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the macro path. Macro paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the macro path. Only macro paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_macro_description_populated
        ```
        ```yaml
        # Only "common" macros need to have a populated description
        manifest_checks:
            - name: check_macro_description_populated
              include: ^macros/common
        ```

    """
    if not is_description_populated(
        str(macro.description or ""), min_description_length or 4
    ):
        fail(f"`{macro.name}` does not have a populated description.")


@check(code="MA004")
def check_macro_has_meta_keys(
    macro, *, criteria: Criteria = Criteria.ALL, keys: NestedDict
):
    """The `meta` config for macros must have the specified keys.

    !!! info "Rationale"

        The `meta` config is a flexible, project-defined dictionary used to track ownership, maturity levels, PII classification, and other governance attributes. Requiring specific keys ensures that these attributes are consistently populated across all macros, enabling automated reporting, data cataloguing, and access-control workflows that depend on them.

    Parameters:
        criteria (Literal["all", "any", "one"]): Whether the resource must have all, any, or exactly one of the specified keys. Default: `all`.
        keys (NestedDict): A list (that may contain sub-lists) of required keys.

    Receives:
        macro (Macros): The Macros object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the macro path. Macro paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the macro path. Only macro paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_macro_has_meta_keys
              keys:
                - maturity
                - owner
        ```

    """
    failure = find_meta_keys_criteria_failure(macro.meta, keys.model_dump(), criteria)
    if failure:
        fail(f"`{macro.name}` {failure}")


# Cache keyed by id(manifest_obj). Safe within a single bouncer run because the
# manifest object is long-lived; id reuse after GC is theoretically possible but
# not a practical concern here.
_USED_MACROS_CACHE: dict[int, set[str]] = {}


def _dispatches_to_own_name(macro: Any) -> bool:
    """Whether a macro calls a dispatched implementation of its own name.

    dbt's dispatch convention names implementations `<prefix>__<name>`, e.g.
    `default__generate_schema_name` or `duckdb__apply_grants`. A macro that
    depends on such an implementation of its own name is overriding a dbt
    built-in, and is therefore invoked by dbt itself rather than by another
    resource in the manifest.

    Args:
        macro: The macro object to inspect.

    Returns:
        True if the macro overrides a dispatched built-in.

    """
    depends_on = getattr(macro, "depends_on", None)
    if depends_on is None or not hasattr(depends_on, "macros"):
        return False

    suffix = f"__{macro.name}"
    for unique_id in depends_on.macros:
        # `unique_id` is `macro.<package_name>.<macro_name>`.
        dispatched_name = unique_id.rsplit(".", 1)[-1]
        # `!= suffix` rejects an empty dispatch prefix.
        if dispatched_name.endswith(suffix) and dispatched_name != suffix:
            return True
    return False


def _get_used_macros(manifest_obj: Any) -> set[str]:
    obj_id = id(manifest_obj)
    if obj_id not in _USED_MACROS_CACHE:
        used_macros = set()
        manifest_data = getattr(manifest_obj, "manifest", manifest_obj)
        for collection_name in [
            "nodes",
            "macros",
            "sources",
            "exposures",
            "metrics",
            "semantic_models",
            "unit_tests",
        ]:
            collection = getattr(manifest_data, collection_name, {})
            for item in collection.values():
                if hasattr(item, "depends_on") and hasattr(item.depends_on, "macros"):
                    used_macros.update(item.depends_on.macros)

        # Add macros that override default dbt macros. dbt < 2.0 records the
        # dispatch edge on the built-in itself (`macro.dbt.<name>` depends on
        # `macro.dbt.default__<name>`), so the overridable names can be read
        # straight off the `dbt` package.
        overridable_dbt_macros = set()
        macros_collection = getattr(manifest_data, "macros", {})
        for item in macros_collection.values():
            if (
                getattr(item, "package_name", "") == "dbt"
                and hasattr(item, "depends_on")
                and hasattr(item.depends_on, "macros")
                and f"macro.dbt.default__{item.name}" in item.depends_on.macros
            ):
                overridable_dbt_macros.add(item.name)

        # dbt 2.0 omits `depends_on` for macros in the built-in `dbt` and
        # adapter packages, leaving `overridable_dbt_macros` empty, so also
        # detect an override from its own dispatch edge.
        for item in macros_collection.values():
            if item.name in overridable_dbt_macros or _dispatches_to_own_name(item):
                used_macros.add(item.unique_id)

        _USED_MACROS_CACHE[obj_id] = used_macros
    return _USED_MACROS_CACHE[obj_id]


@check(code="MA005")
def check_macro_is_used(macro, ctx):
    """Macros must be invoked by at least one other resource.

    !!! info "Rationale"

        Similar to orphaned models, macros are often written for a specific purpose and later abandoned, leaving behind technical debt and confusion. This check parses the manifest to find macros that are defined in the project but are never actually invoked by any model, test, or other macro. Keeps the macro directory lean and reduces the cognitive load for developers trying to understand the codebase.

    !!! warning "Generate your manifest with `dbt compile`, not `dbt parse`, on dbt 2.0"

        This check reads the macro-to-macro dependency graph (`depends_on.macros`). On dbt 2.0 (Fusion) a `dbt parse` run records no macro-to-macro dependencies at all, so any macro that is only ever invoked by another macro is reported as unused. Generate the manifest with `dbt compile` instead. Manifests from dbt 1.x are unaffected: `dbt parse` records the full macro graph there.

    Receives:
        macro (Macros): The Macros object to check.
        ctx (CheckContext): The check context containing the manifest.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the macro path. Macro paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the macro path. Only macro paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_macro_is_used
        ```

    """
    used_macros = _get_used_macros(ctx.manifest_obj)
    if macro.unique_id not in used_macros:
        fail(
            f"Macro `{macro.unique_id}` is not invoked by any model, test, or other macro."
        )


@check(code="MA006")
def check_macro_max_number_of_arguments(
    macro, *, max_number_of_arguments: Annotated[int, Field(gt=0)] = 4
):
    """Macros may not have more than the specified number of arguments.

    !!! info "Rationale"

        A macro with many arguments is usually a code smell — it often signals that the macro is doing several jobs at once, or that a group of related arguments should be collapsed into a single dictionary or config object. Long argument lists are harder to call correctly, harder to document, and more prone to positional-argument mistakes. Capping the argument count nudges teams toward smaller, single-responsibility macros with clearer interfaces.

    Parameters:
        max_number_of_arguments (int): The maximum number of permitted arguments.

    Receives:
        macro (Macros): The Macros object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the macro path. Macro paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the macro path. Only macro paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_macro_max_number_of_arguments
        ```
        ```yaml
        manifest_checks:
            - name: check_macro_max_number_of_arguments
              max_number_of_arguments: 4
        ```

    """
    actual_number_of_arguments = len(_parse_macro_argument_names(macro.macro_sql))

    if actual_number_of_arguments > max_number_of_arguments:
        fail(
            f"Macro `{macro.name}` has {actual_number_of_arguments} arguments, this is more than the maximum permitted number of arguments ({max_number_of_arguments})."
        )


@check(code="MA007")
def check_macro_max_number_of_lines(
    macro, *, max_number_of_lines: Annotated[int, Field(gt=0)] = 100
):
    """Macros may not have more than the specified number of lines.

    !!! info "Rationale"

        Long macros are a code smell — they are harder to test, document, and review. Keeping macros concise encourages single-responsibility design and makes it easier to spot logic errors. Teams that enforce a line limit are nudged to decompose complex macros into smaller, composable units that are individually testable.

    Parameters:
        max_number_of_lines (int): The maximum number of permitted lines.

    Receives:
        macro (Macros): The Macros object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the macro path. Macro paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the macro path. Only macro paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_macro_max_number_of_lines
        ```
        ```yaml
        manifest_checks:
            - name: check_macro_max_number_of_lines
              max_number_of_lines: 100
        ```

    """
    actual_number_of_lines = macro.macro_sql.count("\n") + 1

    if actual_number_of_lines > max_number_of_lines:
        fail(
            f"Macro `{macro.name}` has {actual_number_of_lines} lines, this is more than the maximum permitted number of lines ({max_number_of_lines})."
        )


@check(code="MA011")
def check_macro_meta_matches_schema(macro, *, json_schema: JsonSchema):
    """The `meta` config for macros must match the specified JSON Schema.

    !!! info "Rationale"

        `check_macro_has_meta_keys` makes sure that keys exist, but not what their values look like. A JSON Schema also checks the values, so that an owner, a maturity level or a review date has the same form in every macro, and tools that read `meta` can rely on it.

    Parameters:
        json_schema (JsonSchema): A JSON Schema that the `meta` config must match. `meta` is always an object, so `type: object` is not needed. The `dbt-bouncer` key (used for `skip_checks`) is left out before the check runs. The draft is Draft 2020-12, unless the schema's `$schema` keyword names another one. Use `required` to require keys. `format` is asserted: `date`, `ipv4` and `uuid` work without extra packages, `email` only checks for an `@` (use `pattern` for more), and formats such as `date-time` and `uri` pass unless `jsonschema`'s optional format packages are installed. Only local `$ref` values, such as `#/$defs/owner`, are supported, and not inside a subschema that has its own `$id`.

    Receives:
        macro (Macros): The Macros object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the macro path. Macro paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the macro path. Only macro paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_macro_meta_matches_schema
              json_schema:
                properties:
                  maturity:
                    enum:
                      - high
                      - medium
                      - low
                  owner:
                    type: string
                required:
                  - owner
        ```

    """
    failure = find_meta_schema_failure(macro.meta, json_schema)
    if failure:
        fail(f"`{macro.name}` {failure}")


@check(code="MA008")
def check_macro_name_matches_file_name(macro):
    """Macros names must be the same as the file they are contained in.

    Generic tests are also macros, however to document these tests the "name" value must be preceded with "test_".

    !!! info "Rationale"

        When a macro name does not match its file name, developers searching the codebase for a macro by name will land in the wrong file, wasting time and creating confusion. Enforcing consistent naming makes macros immediately locatable by file path and helps static analysis tools resolve macro references reliably.

    Receives:
        macro (Macros): The Macros object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the macro path. Macro paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the macro path. Only macro paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_macro_name_matches_file_name
        ```

    """
    file_path = Path(clean_path_str(macro.original_file_path))
    file_stem = file_path.stem

    if macro.name.startswith("test_"):
        if macro.name[5:] != file_stem:
            fail(
                f"Macro `{macro.unique_id}` is not in a file named `{macro.name[5:]}.sql`."
            )
    else:
        if macro.name != file_stem:
            fail(f"Macro `{macro.name}` is not in a file of the same name.")


@check(code="MA009")
def check_macro_names(macro, *, macro_name_pattern: RegexPattern):
    """Macros must have a name that matches the supplied regex.

    !!! info "Rationale"

        Consistent macro naming conventions — such as requiring a shared prefix or suffix — make it immediately obvious which macros belong to the project versus packages, and help distinguish utility macros from test helpers or overrides. Enforcing a naming pattern prevents ad-hoc names that make the codebase harder to navigate and search.

    Parameters:
        macro_name_pattern (str): Regexp the macro name must match.

    Receives:
        macro (Macros): The Macros object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the macro path. Macro paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the macro path. Only macro paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_macro_names
              include: ^macros/finance
              macro_name_pattern: ^finance_
        ```

    """
    compiled_pattern = compile_pattern(macro_name_pattern.strip())
    if compiled_pattern.match(str(macro.name)) is None:
        fail(
            f"`{macro.name}` does not match the supplied regex `{macro_name_pattern.strip()}`."
        )


@check(code="MA010")
def check_macro_property_file_location(
    macro, *, layout: MacroPropertiesLayout = MacroPropertiesLayout.PER_DIRECTORY
):
    """Macro properties files must follow the configured layout.

    !!! info "Rationale"

        Property files are only easy to find if their location is predictable. Two conventions are common. `per_directory` follows [dbt's project structure guidance](https://docs.getdbt.com/best-practices/how-we-structure/5-the-rest-of-the-project#how-we-use-the-other-folders): one `_macros.yml` for the macros directly in `macros/`, and one file per sub-directory named after it (e.g. `_utils__macros.yml`). `per_macro` gives each macro file its own properties file beside it (e.g. `macros/utils/cents_to_dollars.yml` for `macros/utils/cents_to_dollars.sql`), which keeps diffs small and avoids merge conflicts when several people edit different macros at once. Either works; mixing them within a project does not.

    !!! note "The `per_macro` layout"

        The properties file is named after the macro's `.sql` file, not after the macro. The two can differ: dbt stores a generic test written as `{% test not_empty %}` in `tests/generic/not_empty.sql` as the macro `test_not_empty`, and its properties file is `tests/generic/not_empty.yml`. When one `.sql` file defines several macros, they are all documented in the one `.yml` named after that file, and a macro documented in another file's properties file (`date_spine.yml` documenting a macro from `utils.sql`) fails.

    Parameters:
        layout (Literal["per_directory", "per_macro"]): The properties file layout to enforce. `per_directory` requires `_macros.yml` for a macro directly in the root directory, and otherwise a file that starts with an underscore, contains `_<sub>_<directories>` and ends with `__macros.yml`; generic tests under `tests/` are not checked. `per_macro` requires the properties file to be the macro's own file with `.sql` replaced by `.yml`, generic tests included: named after the file, not the macro, and in the same directory. Both the name and the directory are checked, as no other check compares a macro's directory with its properties file's. Only `.yml` is accepted, not `.yaml`. Default: `per_directory`.

    Receives:
        macro (Macros): The Macros object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the macro path. Macro paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the macro path. Only macro paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_macro_property_file_location
        ```
        ```yaml
        manifest_checks:
            - name: check_macro_property_file_location
              layout: per_macro
        ```

    """
    if macro.patch_path is None:
        fail(f"Macro `{macro.name}` is not defined in a `.yml` properties file.")
    clean_patch_path = clean_path_str(macro.patch_path)
    if not clean_patch_path:
        fail(f"Macro `{macro.name}` has an invalid patch path.")

    if layout == MacroPropertiesLayout.PER_MACRO:
        failure = find_per_resource_properties_file_failure(
            resource_label=macro.name,
            original_file_path=macro.original_file_path,
            patch_path=clean_patch_path,
        )
    elif Path(clean_path_str(macro.original_file_path)).parts[0] == "tests":
        # Do not check generic tests (which are also macros)
        failure = None
    else:
        failure = find_per_directory_properties_file_failure(
            resource_label=macro.name,
            original_file_path=macro.original_file_path,
            properties_yml_name=Path(clean_patch_path).name,
            resource_type_plural="macros",
        )
    if failure:
        fail(failure)
