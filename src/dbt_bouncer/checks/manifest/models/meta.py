"""Checks related to model meta configuration."""

from dbt_bouncer.check_framework.decorator import check, fail
from dbt_bouncer.check_framework.exceptions import NestedDict
from dbt_bouncer.enums import Criteria
from dbt_bouncer.types import JsonSchema
from dbt_bouncer.utils import (
    find_meta_keys_criteria_failure,
    find_meta_schema_failure,
    find_missing_meta_keys,
    get_clean_model_name,
)


@check(code="MO036")
def check_model_has_labels_keys(model, *, keys: NestedDict):
    """The `labels` config for models must have the specified keys.

    !!! info "Rationale"

        Labels are key-value pairs attached to warehouse resources (e.g. BigQuery table labels) that drive cost attribution, governance workflows, and access control. Requiring specific label keys ensures that ownership and environment metadata are consistently populated across all models, enabling automated billing reports and policy enforcement that depend on those labels being present.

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
            - name: check_model_has_labels_keys
              keys:
                - env
                - team
        ```

    """
    labels = getattr(model.config, "labels", None) or {}
    missing_keys = find_missing_meta_keys(
        meta_config=labels, required_keys=keys.model_dump()
    )
    if missing_keys:
        display_name = get_clean_model_name(model.unique_id)
        fail(
            f"`{display_name}` is missing the following keys from the `labels` config: {[x.replace('>>', '') for x in missing_keys]}"
        )


@check(code="MO037")
def check_model_has_meta_keys(
    model, *, criteria: Criteria = Criteria.ALL, keys: NestedDict
):
    """The `meta` config for models must have the specified keys.

    !!! info "Rationale"

        The `meta` config is a flexible, project-defined dictionary used to track ownership, maturity levels, PII classification, and other governance attributes. Requiring specific keys ensures that these attributes are consistently populated across all models, enabling automated reporting, data cataloguing, and access-control workflows that depend on them.

    Parameters:
        criteria (Literal["all", "any", "one"]): Whether the resource must have all, any, or exactly one of the specified keys. Default: `all`.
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
            - name: check_model_has_meta_keys
              keys:
                - maturity
                - owner
        ```

    """
    failure = find_meta_keys_criteria_failure(model.meta, keys.model_dump(), criteria)
    if failure:
        display_name = get_clean_model_name(model.unique_id)
        fail(f"`{display_name}` {failure}")


@check(code="MO060")
def check_model_meta_matches_schema(model, *, json_schema: JsonSchema):
    """The `meta` config for models must match the specified JSON Schema.

    !!! info "Rationale"

        `check_model_has_meta_keys` makes sure that keys exist, but not what their values look like. A JSON Schema also checks the values, so that an owner, a maturity level or a review date has the same form in every model, and tools that read `meta` can rely on it.

    Parameters:
        json_schema (JsonSchema): A JSON Schema that the `meta` config must match. `meta` is always an object, so `type: object` is not needed. The `dbt-bouncer` key (used for `skip_checks`) is left out before the check runs. The draft is Draft 2020-12, unless the schema's `$schema` keyword names another one. Use `required` to require keys. `format` is asserted: `date`, `ipv4` and `uuid` work without extra packages, `email` only checks for an `@` (use `pattern` for more), and formats such as `date-time` and `uri` pass unless `jsonschema`'s optional format packages are installed. Only local `$ref` values, such as `#/$defs/owner`, are supported, and not inside a subschema that has its own `$id`.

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
            - name: check_model_meta_matches_schema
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
    failure = find_meta_schema_failure(model.meta, json_schema)
    if failure:
        fail(f"`{get_clean_model_name(model.unique_id)}` {failure}")
