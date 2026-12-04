from typing import Annotated

from pydantic import Field

from dbt_bouncer.check_framework.decorator import check, fail
from dbt_bouncer.check_framework.exceptions import NestedDict
from dbt_bouncer.enums import Criteria
from dbt_bouncer.types import JsonSchema, RegexPattern
from dbt_bouncer.utils import (
    compile_pattern,
    find_meta_keys_criteria_failure,
    find_meta_schema_failure,
    get_clean_model_name,
    is_description_populated,
)


@check(code="SN001")
def check_snapshot_description_populated(
    snapshot, *, min_description_length: Annotated[int, Field(gt=0)] | None = None
):
    """Snapshots must have a populated description.

    !!! info "Rationale"

        Snapshots capture slowly-changing dimension (SCD) history and represent some of the most business-critical data in a dbt project. Without descriptions, it is unclear what entity a snapshot tracks, what the key fields represent, or how frequently it is refreshed — information that is essential for analysts interpreting historical data and for engineers maintaining the snapshot strategy.

    Parameters:
        min_description_length (int | None): Minimum length required for the description to be considered populated.

    Receives:
        snapshot (SnapshotNode): The SnapshotNode object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the snapshot path. Snapshot paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the snapshot path. Only snapshot paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_snapshot_description_populated
        ```
        ```yaml
        manifest_checks:
            - name: check_snapshot_description_populated
              min_description_length: 25 # Setting a stricter requirement for description length
        ```

    """
    if not is_description_populated(
        snapshot.description or "", min_description_length or 4
    ):
        fail(
            f"`{get_clean_model_name(snapshot.unique_id)}` does not have a populated description."
        )


@check(code="SN002")
def check_snapshot_has_meta_keys(
    snapshot, *, criteria: Criteria = Criteria.ALL, keys: NestedDict
):
    """The `meta` config for snapshots must have the specified keys.

    !!! info "Rationale"

        The `meta` config is a flexible, project-defined dictionary used to track ownership, maturity levels, PII classification, and other governance attributes. Requiring specific keys ensures that these attributes are consistently populated across all snapshots, enabling automated reporting, data cataloguing, and access-control workflows that depend on them.

    Parameters:
        criteria (Literal["all", "any", "one"]): Whether the resource must have all, any, or exactly one of the specified keys. Default: `all`.
        keys (NestedDict): A list (that may contain sub-lists) of required keys.

    Receives:
        snapshot (SnapshotNode): The SnapshotNode object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the snapshot path. Snapshot paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the snapshot path. Only snapshot paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_snapshot_has_meta_keys
              keys:
                - maturity
                - owner
        ```

    """
    failure = find_meta_keys_criteria_failure(
        snapshot.meta or {}, keys.model_dump(), criteria
    )
    if failure:
        display_name = get_clean_model_name(snapshot.unique_id)
        fail(f"`{display_name}` {failure}")


@check(code="SN003")
def check_snapshot_has_tags(
    snapshot, *, criteria: Criteria = Criteria.ALL, tags: list[str]
):
    """Snapshots must have the specified tags.

    !!! info "Rationale"

        Tags on snapshots enable selective execution (e.g. `dbt snapshot --select tag:nightly`) and make it possible to apply governance policies to specific groups of snapshots. Without enforced tagging, snapshots can be inadvertently skipped in scheduled runs or included in the wrong execution contexts, leading to stale historical data.

    Parameters:
        criteria (Literal["all", "any", "one"]): Whether the snapshot must have any, all, or exactly one of the specified tags. Default: `all`.
        tags (list[str]): List of tags to check for.

    Receives:
        snapshot (SnapshotNode): The SnapshotNode object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the snapshot path. Snapshot paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the snapshot path. Only snapshot paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_snapshot_has_tags
              tags:
                - tag_1
                - tag_2
        ```

    """
    resource_tags = snapshot.tags or []
    match criteria:
        case Criteria.ANY:
            if not any(tag in resource_tags for tag in tags):
                fail(
                    f"`{snapshot.name}` does not have any of the required tags: {tags}."
                )
        case Criteria.ALL:
            missing_tags = [tag for tag in tags if tag not in resource_tags]
            if missing_tags:
                fail(f"`{snapshot.name}` is missing required tags: {missing_tags}.")
        case Criteria.ONE if sum(tag in resource_tags for tag in tags) != 1:
            fail(
                f"`{snapshot.name}` must have exactly one of the required tags: {tags}."
            )


@check(code="SN004")
def check_snapshot_has_unique_key(snapshot):
    """Snapshots must have a `unique_key` configured.

    !!! info "Rationale"

        The `unique_key` configuration is essential for snapshot correctness — dbt uses it to identify existing rows when deciding whether to insert a new record or close an old one. Without a `unique_key`, dbt cannot reliably track which rows have changed, leading to duplicate history records or missed updates that silently corrupt the slowly-changing dimension table.

    Receives:
        snapshot (SnapshotNode): The SnapshotNode object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the snapshot path. Snapshot paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the snapshot path. Only snapshot paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_snapshot_has_unique_key
        ```

    """
    config = snapshot.config
    if not (config and getattr(config, "unique_key", None)):
        fail(
            f"`{get_clean_model_name(snapshot.unique_id)}` does not have a `unique_key` configured."
        )


@check(code="SN007")
def check_snapshot_meta_matches_schema(snapshot, *, json_schema: JsonSchema):
    """The `meta` config for snapshots must match the specified JSON Schema.

    !!! info "Rationale"

        `check_snapshot_has_meta_keys` makes sure that keys exist, but not what their values look like. A JSON Schema also checks the values, so that an owner, a maturity level or a review date has the same form in every snapshot, and tools that read `meta` can rely on it.

    Parameters:
        json_schema (JsonSchema): A JSON Schema that the `meta` config must match. `meta` is always an object, so `type: object` is not needed. The `dbt-bouncer` key (used for `skip_checks`) is left out before the check runs. The draft is Draft 2020-12, unless the schema's `$schema` keyword names another one. Use `required` to require keys. `format` is asserted: `date`, `ipv4` and `uuid` work without extra packages, `email` only checks for an `@` (use `pattern` for more), and formats such as `date-time` and `uri` pass unless `jsonschema`'s optional format packages are installed. Only local `$ref` values, such as `#/$defs/owner`, are supported, and not inside a subschema that has its own `$id`.

    Receives:
        snapshot (SnapshotNode): The SnapshotNode object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the snapshot path. Snapshot paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the snapshot path. Only snapshot paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_snapshot_meta_matches_schema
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
    failure = find_meta_schema_failure(snapshot.meta, json_schema)
    if failure:
        fail(f"`{get_clean_model_name(snapshot.unique_id)}` {failure}")


@check(code="SN005")
def check_snapshot_names(snapshot, *, snapshot_name_pattern: RegexPattern):
    """Snapshots must have a name that matches the supplied regex.

    !!! info "Rationale"

        A consistent naming convention for snapshots (e.g. a domain prefix like `erp_` or a suffix like `_snapshot`) makes it immediately obvious in the warehouse that a table is a point-in-time history capture rather than a regular dimension or fact. Without naming conventions, snapshots can be confused with other tables, leading to incorrect use or accidental truncation.

    Parameters:
        snapshot_name_pattern (str): Regexp the snapshot name must match.

    Receives:
        snapshot (SnapshotNode): The SnapshotNode object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the snapshot path. Snapshot paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the snapshot path. Only snapshot paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_snapshot_names
              include: ^snapshots/erp
              snapshot_name_pattern: ^erp
        ```

    """
    compiled_pattern = compile_pattern(snapshot_name_pattern.strip())
    if compiled_pattern.match(str(snapshot.name)) is None:
        fail(
            f"`{snapshot.name}` does not match the supplied regex `{snapshot_name_pattern.strip()}`."
        )


@check(code="SN006")
def check_snapshot_strategy(
    snapshot,
    *,
    allowed_strategies: list[str] = ["check", "timestamp"],  # ruff: ignore[mutable-argument-default]
):
    """Snapshots must use an allowed strategy and have the required strategy-specific configuration.

    !!! info "Rationale"

        The snapshot strategy determines how dbt detects row changes. Using an unsupported or misconfigured strategy can lead to incorrect history capture: the `timestamp` strategy requires an `updated_at` column to detect changes, and the `check` strategy requires `check_cols` to define which columns to monitor. Enforcing both the allowed strategies and their required fields prevents silent data quality issues in slowly-changing dimension tables.

    Parameters:
        allowed_strategies (list[str]): List of permitted snapshot strategies. Default: `["check", "timestamp"]`.

    Receives:
        snapshot (SnapshotNode): The SnapshotNode object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the snapshot path. Snapshot paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the snapshot path. Only snapshot paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_snapshot_strategy
        ```
        ```yaml
        manifest_checks:
            - name: check_snapshot_strategy
              allowed_strategies:
                - timestamp # Only allow the timestamp strategy
        ```

    """
    config = snapshot.config
    strategy = getattr(config, "strategy", None) if config else None
    if strategy not in allowed_strategies:
        fail(
            f"`{get_clean_model_name(snapshot.unique_id)}` has strategy `{strategy}`, which is not one of the allowed strategies: {allowed_strategies}."
        )
    if strategy == "timestamp" and not getattr(config, "updated_at", None):
        fail(
            f"`{get_clean_model_name(snapshot.unique_id)}` uses the `timestamp` strategy but has no `updated_at` configured."
        )
    if strategy == "check" and not getattr(config, "check_cols", None):
        fail(
            f"`{get_clean_model_name(snapshot.unique_id)}` uses the `check` strategy but has no `check_cols` configured."
        )
