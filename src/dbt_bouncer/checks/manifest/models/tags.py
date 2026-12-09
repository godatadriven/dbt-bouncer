"""Checks related to model tags."""

from collections.abc import Collection, Iterable
from typing import Annotated, Any

from pydantic import Field

from dbt_bouncer.check_framework.decorator import check, fail
from dbt_bouncer.enums import Criteria
from dbt_bouncer.utils import get_clean_model_name

# A tag key mapped to one allowed value or a non-empty list of allowed values.
DatabricksTagValues = str | Annotated[list[str], Field(min_length=1)]


def _criteria_satisfied(
    criteria: Criteria, required: Iterable[str], present: Collection[str]
) -> bool:
    """Evaluate `criteria` for the `required` items against the `present` items.

    Returns:
        bool: Whether `criteria` is satisfied.

    """
    required = list(required)
    matched = sum(item in present for item in required)
    # A new `Criteria` member raises `KeyError` here rather than passing silently.
    return {
        Criteria.ALL: matched == len(required),
        Criteria.ANY: matched >= 1,
        Criteria.ONE: matched == 1,
    }[criteria]


def _disallowed_databricks_tag_values(
    reference: dict[str, DatabricksTagValues], model_tags: dict[str, Any]
) -> dict[str, Any]:
    """Find the model's tag values that are not allowed.

    Only keys that are present on the model are evaluated: key presence is
    governed by `criteria` separately.

    Returns:
        dict[str, Any]: The disallowed values, keyed by tag key.

    """
    disallowed = {}
    for key, allowed in reference.items():
        if key not in model_tags:
            continue
        allowed_values = [allowed] if isinstance(allowed, str) else allowed
        actual = model_tags[key]
        actual_values = actual if isinstance(actual, list) else [actual]
        if any(value not in allowed_values for value in actual_values):
            disallowed[key] = actual
    return disallowed


@check(code="MO061")
def check_model_has_databricks_tags(
    model,
    *,
    criteria: Criteria = Criteria.ALL,
    databricks_tags: Annotated[list[str], Field(min_length=1)]
    | Annotated[dict[str, DatabricksTagValues], Field(min_length=1)],
):
    """Models must have the specified Databricks tags (`databricks_tags`).

    Only applicable when using the Databricks adapter, as `databricks_tags` is a Databricks-specific model config. See the [dbt-databricks configs](https://docs.getdbt.com/reference/resource-configs/databricks-configs).

    !!! info "Rationale"

        `databricks_tags` are applied as governed tags in Unity Catalog (e.g. `{"data_classification": "pii"}`), where they drive masking and access. Unlike dbt's own `tags` (values only), `databricks_tags` can be a flat list of values or a dict of key-value pairs. Restricting which tags, and which values per key, are allowed keeps tag usage consistent and auditable across the project.

    Parameters:
        criteria (Literal["all", "any", "one"]): Whether the model must have any, all, or exactly one of the specified tags (list form) or tag keys (dict form). Default: `all`.
        databricks_tags (list[str] | dict[str, str | list[str]]): Either a list of tags, each matched against both the keys and the values of the model's `databricks_tags`, or a dict that maps a tag key to an allowed value or list of allowed values (e.g. `pii: [name, email]`). In dict form, the model's `databricks_tags` must be key-value pairs, and the value of every listed key present on the model must be one of the allowed values.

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
            # List form: each tag is matched against keys and values alike.
            - name: check_model_has_databricks_tags
              databricks_tags:
                - pii
                - gdpr
            # Dict form: at least one key must be present, and each present
            # key must have one of its allowed values.
            - name: check_model_has_databricks_tags
              criteria: any
              databricks_tags:
                data_classification:
                  - public
                  - internal
                pii:
                  - name
                  - email
        ```

    """
    model_tags = getattr(model.config, "databricks_tags", None) or {}
    if isinstance(model_tags, str):
        model_tags = [model_tags]
    display_name = get_clean_model_name(model.unique_id)

    if isinstance(databricks_tags, list):
        if isinstance(model_tags, dict):
            present = {*model_tags.keys()}
            for value in model_tags.values():
                present.update(value if isinstance(value, list) else [value])
        else:
            present = set(model_tags)
        if not _criteria_satisfied(criteria, databricks_tags, present):
            fail(
                f"`{display_name}` does not satisfy criteria `{criteria}` for the required databricks_tags: {databricks_tags}."
            )
        return

    if not isinstance(model_tags, dict):
        fail(
            f"`{display_name}` must define databricks_tags as key-value pairs, found: {model_tags}."
        )
    if not _criteria_satisfied(criteria, databricks_tags.keys(), model_tags.keys()):
        fail(
            f"`{display_name}` does not satisfy criteria `{criteria}` for the required databricks_tags keys: {list(databricks_tags)}."
        )
    disallowed = _disallowed_databricks_tag_values(databricks_tags, model_tags)
    if disallowed:
        allowed = {key: databricks_tags[key] for key in disallowed}
        fail(
            f"`{display_name}` has databricks_tags values that are not allowed: {disallowed}. Allowed values: {allowed}."
        )


@check(code="MO039")
def check_model_has_tags(model, *, criteria: Criteria = Criteria.ALL, tags: list[str]):
    """Models must have the specified tags.

    !!! info "Rationale"

        Tags are used to group models for selective execution (e.g. `dbt run --select tag:daily`), documentation filtering, and governance tracking. Requiring models in specific directories to carry certain tags ensures that scheduling and operational workflows that depend on those tags remain reliable as the project evolves.

    Parameters:
        criteria (Literal["all", "any", "one"]): Whether the model must have any, all, or exactly one of the specified tags. Default: `all`.
        tags (list[str]): List of tags to check for.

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
            - name: check_model_has_tags
              tags:
                - tag_1
                - tag_2
        ```

    """
    resource_tags = model.tags or []
    display_name = get_clean_model_name(model.unique_id)
    match criteria:
        case Criteria.ANY:
            if not any(tag in resource_tags for tag in tags):
                fail(
                    f"`{display_name}` does not have any of the required tags: {tags}."
                )
        case Criteria.ALL:
            missing_tags = [tag for tag in tags if tag not in resource_tags]
            if missing_tags:
                fail(f"`{display_name}` is missing required tags: {missing_tags}.")
        case Criteria.ONE if sum(tag in resource_tags for tag in tags) != 1:
            fail(
                f"`{display_name}` must have exactly one of the required tags: {tags}."
            )
