"""Checks related to model tags."""

from dbt_bouncer.check_framework.decorator import check, fail
from dbt_bouncer.enums import Criteria
from dbt_bouncer.utils import get_clean_model_name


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


@check(code="MO061")
def check_model_has_databricks_tags(
    model,
    *,
    criteria: Criteria = Criteria.ALL,
    databricks_tags: list[str] | dict[str, str | list[str]],
):
    """Models must have the specified Databricks tags (`databricks_tags`). Only applicable when using the Databricks adapter, as `databricks_tags` is a Databricks-specific model config. See https://docs.getdbt.com/reference/resource-configs/databricks-configs.

    !!! info "Rationale"

        `databricks_tags` are applied as governed tags in Unity Catalog (e.g. `{"data_classification": "pii"}`), where they drive masking and access. Unlike dbt's own `tags` (values only), `databricks_tags` can be a flat list of values or a dict of key-value pairs. Restricting which tags — and which values per key — are allowed keeps tag usage consistent and auditable across the project.

    Parameters:
        criteria (Literal["all", "any", "one"]): Same semantics as `check_model_has_tags`, applied to both the tag keys and, in dict form, the allowed values per key. Default: `all`.
        databricks_tags (list[str] | dict[str, str | list[str]]): A list of tags the model must carry — matched against both keys and values of the model's `databricks_tags` — or a dict mapping a tag key to an allowed value or list of allowed values (e.g. `pii: [name, email]`).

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
            # flat tags, matched against keys and values alike
            - name: check_model_has_databricks_tags
              databricks_tags:
                - pii
                - gdpr
            # key-value: keys must be present and their values must satisfy
            # the same criteria against the allowed values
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
    tags_on_model = getattr(model.config, "databricks_tags", None) or {}
    display_name = get_clean_model_name(model.unique_id)

    if isinstance(tags_on_model, str):
        tags_on_model = [tags_on_model]
    if isinstance(tags_on_model, dict):
        present_items = list(tags_on_model.keys()) + [
            v for v in tags_on_model.values() if not isinstance(v, list)
        ] + [v for val in tags_on_model.values() if isinstance(val, list) for v in val]
        as_dict = tags_on_model
    else:
        present_items = list(tags_on_model)
        as_dict = None

    reference_is_dict = isinstance(databricks_tags, dict)
    reference_items = (
        list(databricks_tags.keys()) if reference_is_dict else list(databricks_tags)
    )

    def matches(present: list, reference: list) -> bool:
        if criteria == Criteria.ANY:
            return any(item in present for item in reference)
        if criteria == Criteria.ALL:
            return all(item in present for item in reference)
        if criteria == Criteria.ONE:
            return sum(item in present for item in reference) == 1
        return False

    if not matches(present_items, reference_items):
        fail(
            f"`{display_name}` does not satisfy criteria `{criteria}` for the required databricks_tags: {reference_items}."
        )

    if reference_is_dict and as_dict is not None:
        bad_values = {}
        for key, allowed in databricks_tags.items():
            allowed_values = [allowed] if isinstance(allowed, str) else list(allowed)
            actual = as_dict.get(key)
            actual_values = actual if isinstance(actual, list) else [actual]
            if not matches(actual_values, allowed_values):
                bad_values[key] = {"actual": actual, "allowed": allowed_values}
        if bad_values:
            fail(
                f"`{display_name}` has databricks_tags values that do not satisfy criteria `{criteria}`: {bad_values}."
            )
