from pathlib import PurePosixPath
from typing import Annotated

from pydantic import Field

from dbt_bouncer.check_framework.decorator import check, fail
from dbt_bouncer.check_framework.exceptions import NestedDict
from dbt_bouncer.enums import Criteria, SeedPropertiesLayout
from dbt_bouncer.types import JsonSchema, RegexPattern
from dbt_bouncer.utils import (
    clean_path_str,
    compile_pattern,
    find_meta_keys_criteria_failure,
    find_meta_schema_failure,
    find_per_directory_properties_file_failure,
    find_per_resource_properties_file_failure,
    get_clean_model_name,
    is_description_populated,
)


@check(code="SE001")
def check_seed_column_names(seed, *, seed_column_name_pattern: RegexPattern):
    """Seed columns must have names that match the supplied regex.

    !!! info "Rationale"

        Seeds are loaded directly into the warehouse from CSV files, and their column names become part of the project's data contract. Inconsistent casing or naming conventions (e.g. mixing camelCase and snake_case) causes friction when joining seed data with other models and makes the project harder to maintain. Enforcing a naming pattern keeps seed columns consistent with the rest of the project.

    Parameters:
        seed_column_name_pattern (str): Regexp the column name must match.

    Receives:
        seed (SeedNode): The SeedNode object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the seed path. Seed paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the seed path. Only seed paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_seed_column_names
              seed_column_name_pattern: ^[a-z_]+$  # Lowercase with underscores only
        ```

    """
    compiled_pattern = compile_pattern(seed_column_name_pattern.strip())
    seed_columns = seed.columns or {}
    non_complying_columns = [
        col_name
        for col_name in seed_columns
        if compiled_pattern.match(str(col_name)) is None
    ]

    if non_complying_columns:
        fail(
            f"`{get_clean_model_name(seed.unique_id)}` has columns that do not match the supplied regex `{seed_column_name_pattern.strip()}`: {non_complying_columns}"
        )


@check(code="SE002")
def check_seed_columns_have_types(seed):
    """Columns defined for seeds must have a `data_type` declared.

    !!! info "Rationale"

        Without explicit `data_type` declarations, dbt seeds rely on the warehouse to infer column types from the CSV data, which can lead to unexpected type coercions (e.g. numeric IDs loaded as strings, dates loaded as text). Declaring types explicitly ensures the seed loads with the expected schema and prevents subtle data quality issues downstream.

    Receives:
        seed (SeedNode): The SeedNode object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the seed path. Seed paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the seed path. Only seed paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_seed_columns_have_types
        ```

    """
    columns = seed.columns or {}
    untyped_columns = [
        col_name for col_name, col in columns.items() if not col.data_type
    ]
    if untyped_columns:
        fail(
            f"`{get_clean_model_name(seed.unique_id)}` has columns without a declared `data_type`: {untyped_columns}"
        )


@check(code="SE003")
def check_seed_description_populated(
    seed, *, min_description_length: Annotated[int, Field(gt=0)] | None = None
):
    """Seeds must have a populated description.

    !!! info "Rationale"

        Seeds represent static reference or lookup data that is loaded into the warehouse from version-controlled CSV files. Without descriptions, it is unclear what a seed contains, why it exists, and when it was last validated — making it difficult for new team members to assess whether data they find in the warehouse is the right dataset to use.

    Parameters:
        min_description_length (int | None): Minimum length required for the description to be considered populated.

    Receives:
        seed (SeedNode): The SeedNode object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the seed path. Seed paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the seed path. Only seed paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_seed_description_populated
        ```
        ```yaml
        manifest_checks:
            - name: check_seed_description_populated
              min_description_length: 25 # Setting a stricter requirement for description length
        ```

    """
    if not is_description_populated(
        seed.description or "", min_description_length or 4
    ):
        fail(
            f"`{get_clean_model_name(seed.unique_id)}` does not have a populated description."
        )


@check(code="SE004")
def check_seed_has_meta_keys(
    seed, *, criteria: Criteria = Criteria.ALL, keys: NestedDict
):
    """The `meta` config for seeds must have the specified keys.

    !!! info "Rationale"

        The `meta` config is a flexible, project-defined dictionary used to track ownership, maturity levels, PII classification, and other governance attributes. Requiring specific keys ensures that these attributes are consistently populated across all seeds, enabling automated reporting, data cataloguing, and access-control workflows that depend on them.

    Parameters:
        criteria (Literal["all", "any", "one"]): Whether the resource must have all, any, or exactly one of the specified keys. Default: `all`.
        keys (NestedDict): A list (that may contain sub-lists) of required keys.

    Receives:
        seed (SeedNode): The SeedNode object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the seed path. Seed paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the seed path. Only seed paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_seed_has_meta_keys
              keys:
                - maturity
                - owner
        ```

    """
    failure = find_meta_keys_criteria_failure(seed.meta, keys.model_dump(), criteria)
    if failure:
        display_name = get_clean_model_name(seed.unique_id)
        fail(f"`{display_name}` {failure}")


@check(code="SE005")
def check_seed_has_unit_tests(
    seed, ctx, *, min_number_of_unit_tests: Annotated[int, Field(gt=0)] = 1
):
    """Seeds must have more than the specified number of unit tests.

    !!! info "Rationale"

        Seeds contain static data that is loaded directly into the warehouse, and their transformations (via the `ref()` function in downstream models) need to be verifiable. Unit tests on seeds validate that the downstream logic correctly handles the reference data — catching issues like missing mappings, unexpected nulls, or edge-case values before they reach production.

    Parameters:
        min_number_of_unit_tests (int | None): The minimum number of unit tests that a seed must have.

    Receives:
        manifest_obj (ManifestObject): The ManifestObject object parsed from `manifest.json`.
        seed (SeedNode): The SeedNode object to check.
        unit_tests (list[UnitTests]): List of UnitTests objects parsed from `manifest.json`.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the seed path. Seed paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the seed path. Only seed paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_seed_has_unit_tests
              include: ^seeds/core
        ```
        ```yaml
        manifest_checks:
            - name: check_seed_has_unit_tests
              min_number_of_unit_tests: 2
        ```

    """
    num_unit_tests = len(ctx.unit_tests_by_depends_on_node.get(seed.unique_id, []))
    if num_unit_tests < min_number_of_unit_tests:
        fail(
            f"`{get_clean_model_name(seed.unique_id)}` has {num_unit_tests} unit tests, this is less than the minimum of {min_number_of_unit_tests}."
        )


@check(code="SE007")
def check_seed_meta_matches_schema(seed, *, json_schema: JsonSchema):
    """The `meta` config for seeds must match the specified JSON Schema.

    !!! info "Rationale"

        `check_seed_has_meta_keys` makes sure that keys exist, but not what their values look like. A JSON Schema also checks the values, so that an owner, a maturity level or a review date has the same form in every seed, and tools that read `meta` can rely on it.

    Parameters:
        json_schema (JsonSchema): A JSON Schema that the `meta` config must match. `meta` is always an object, so `type: object` is not needed. The `dbt-bouncer` key (used for `skip_checks`) is left out before the check runs. The draft is Draft 2020-12, unless the schema's `$schema` keyword names another one. Use `required` to require keys. `format` is asserted: `date`, `ipv4` and `uuid` work without extra packages, `email` only checks for an `@` (use `pattern` for more), and formats such as `date-time` and `uri` pass unless `jsonschema`'s optional format packages are installed. Only local `$ref` values, such as `#/$defs/owner`, are supported, and not inside a subschema that has its own `$id`.

    Receives:
        seed (SeedNode): The SeedNode object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the seed path. Seed paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the seed path. Only seed paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_seed_meta_matches_schema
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
    failure = find_meta_schema_failure(seed.meta, json_schema)
    if failure:
        fail(f"`{get_clean_model_name(seed.unique_id)}` {failure}")


@check(code="SE006")
def check_seed_names(seed, *, seed_name_pattern: RegexPattern):
    """Seed must have a name that matches the supplied regex.

    !!! info "Rationale"

        Seed naming conventions help analysts and engineers quickly identify reference data in the warehouse and distinguish seeds from models or sources. A consistent prefix or pattern (e.g. `ref_` or `raw_`) makes it clear what type of data an object contains and prevents naming collisions between seeds and other resources in the project.

    Parameters:
        seed_name_pattern (str): Regexp the seed name must match.

    Receives:
        seed (SeedNode): The SeedNode object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the seed path. Seed paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the seed path. Only seed paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_seed_names
              include: ^seeds
              seed_name_pattern: ^raw_
        ```

    """
    compiled_pattern = compile_pattern(seed_name_pattern.strip())
    if compiled_pattern.match(str(seed.name)) is None:
        fail(
            f"`{get_clean_model_name(seed.unique_id)}` does not match the supplied regex `{seed_name_pattern.strip()}`."
        )


@check(code="SE008")
def check_seed_property_file_location(
    seed, *, layout: SeedPropertiesLayout = SeedPropertiesLayout.PER_DIRECTORY
):
    """Seed properties files must follow the configured layout.

    !!! info "Rationale"

        Property files are only easy to find if their location is predictable. Two conventions are common. `per_directory` names one file per directory after the directory it documents, as `check_macro_property_file_location` and `check_model_property_file_location` do for macros and models: `_seeds.yml` for the seeds directly in `seeds/`, `_<directory>__seeds.yml` (e.g. `_lookups__seeds.yml`) for those in a sub-directory. `per_seed` gives each seed its own properties file beside its CSV file (e.g. `seeds/lookups/country_codes.yml` for `seeds/lookups/country_codes.csv`), which keeps diffs small and avoids merge conflicts when several people edit different seeds at once. Either works; mixing them within a project does not.

    !!! note

        [dbt's project structure guidance](https://docs.getdbt.com/best-practices/how-we-structure/5-the-rest-of-the-project) names no properties file for seeds; `per_directory` carries over its convention for macros (`_macros.yml`) and models (`_<directory>__models.yml`). As in `check_macro_property_file_location`, the first directory of the seed's path is taken to be the seed path, whatever its name, and the properties file's directory is not compared.

    Parameters:
        layout (Literal["per_directory", "per_seed"]): The properties file layout to enforce. `per_directory` requires `_seeds.yml` for a seed directly in the seed path, and otherwise a file that starts with an underscore, contains `_<sub>_<directories>` and ends with `__seeds.yml`. `per_seed` requires the properties file to be the seed's own file with `.csv` replaced by `.yml`: named after the seed and in the same directory. Both the name and the directory are checked, as no other check compares a seed's directory with its properties file's. A file named after one seed that also documents others fails for those others. Only `.yml` is accepted, not `.yaml`. Default: `per_directory`.

    Receives:
        seed (SeedNode): The SeedNode object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the seed path. Seed paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the seed path. Only seed paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_seed_property_file_location
        ```
        ```yaml
        manifest_checks:
            - name: check_seed_property_file_location
              layout: per_seed
        ```

    """
    seed_name = get_clean_model_name(seed.unique_id)
    if seed.patch_path is None:
        fail(f"Seed `{seed_name}` is not defined in a `.yml` properties file.")
    clean_patch_path = clean_path_str(seed.patch_path)
    if not clean_patch_path:
        fail(f"Seed `{seed_name}` has an invalid patch path.")

    if layout == SeedPropertiesLayout.PER_SEED:
        failure = find_per_resource_properties_file_failure(
            resource_label=seed_name,
            original_file_path=seed.original_file_path,
            patch_path=clean_patch_path,
        )
    else:
        failure = find_per_directory_properties_file_failure(
            resource_label=seed_name,
            original_file_path=seed.original_file_path,
            properties_yml_name=PurePosixPath(clean_patch_path).name,
            resource_type_plural="seeds",
        )
    if failure:
        fail(failure)
