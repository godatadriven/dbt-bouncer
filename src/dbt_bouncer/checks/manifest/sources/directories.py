"""Checks related to source directory and file locations."""

from pathlib import Path, PurePosixPath
from typing import Annotated, TypeAlias

from pydantic import AfterValidator

from dbt_bouncer.check_framework.decorator import check, fail
from dbt_bouncer.types import RegexPattern, validate_relative_directory
from dbt_bouncer.utils import clean_path_str, compile_pattern

# Replaced by the source's name in `check_source_has_own_properties_file`'s `directory`.
SOURCE_NAME_PLACEHOLDER = "{source_name}"


def _validate_source_properties_directory(value: str) -> str:
    """Validate a directory that may name the source with `{source_name}`.

    Returns:
        str: The unchanged directory.

    """
    return validate_relative_directory(value, placeholder=SOURCE_NAME_PLACEHOLDER)


def _validate_source_properties_root(value: str) -> str:
    """Validate a plain directory, with a hint when it holds `{source_name}`.

    Returns:
        str: The unchanged directory.

    Raises:
        ValueError: If the directory holds `{source_name}`, which only
            `check_source_has_own_properties_file` replaces.

    """
    if SOURCE_NAME_PLACEHOLDER in value:
        raise ValueError(
            f"Invalid directory {value!r}: this check's directory is a root such as `sources`; `{SOURCE_NAME_PLACEHOLDER}` is for check_source_has_own_properties_file."
        )
    return validate_relative_directory(value)


# A directory relative to a model path that source properties files may be in
# or below (e.g. `staging`, `sources/raw`). Validated when the config is loaded.
SourcePropertiesRoot: TypeAlias = Annotated[
    str, AfterValidator(_validate_source_properties_root)
]

# A directory relative to a model path, in which `{source_name}` stands for the
# source's name (e.g. `staging/{source_name}`). Validated when the config is loaded.
SourcePropertiesDirectory: TypeAlias = Annotated[
    str, AfterValidator(_validate_source_properties_directory)
]


@check(code="SO002")
def check_source_file_name(source, *, file_name_pattern: RegexPattern):
    r"""Sources must have a file name that matches the supplied regex.

    !!! info "Rationale"

        Consistent file naming conventions (e.g. `_stripe__sources.yml`) make it easy to identify a source's purpose at a glance. Enforcing naming patterns in CI prevents deviations that accumulate over time and make the project harder to navigate.

    Parameters:
        file_name_pattern (str): Regexp the file name must match. Please account for the `.yml` extension.

    Receives:
        source (SourceNode): The SourceNode object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the source path (i.e the .yml file where the source is configured). Source paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the source path (i.e the .yml file where the source is configured). Only source paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_source_file_name
              description: Sources must have a file name that starts with an underscore and ends with `__sources.yml`.
              file_name_pattern: ^_.*__sources\.yml$
        ```

    """
    compiled = compile_pattern(file_name_pattern.strip())
    file_name = Path(clean_path_str(source.original_file_path)).name
    display = f"{source.source_name}.{source.name}"
    if compiled.match(file_name) is None:
        fail(
            f"`{display}` is in a file (`{file_name}`) that does not match the supplied regex `{file_name_pattern.strip()}`."
        )


@check(code="SO019")
def check_source_has_own_properties_file(
    source, *, directory: SourcePropertiesDirectory = "staging/{source_name}"
):
    """Each source must be declared in a properties file of its own, named after it.

    By default the properties file must be `<model path>/staging/<source_name>/_<source_name>__sources.yml`:
    in a directory named after the source, directly below `staging/`, and named after the source
    itself (its `source_name`, not its tables), with the extension `.yml`. The model path is the
    first directory of the file's path, whatever its name (`models`, `transformations`), as for
    `check_source_property_file_location`; a model path of several directories is not supported.

    `directory` moves the file: with `directory: sources/{source_name}` it must be
    `<model path>/sources/<source_name>/_<source_name>__sources.yml`. Without `{source_name}`, every
    source's file is in the one directory (`directory: sources` requires
    `<model path>/sources/_<source_name>__sources.yml`), still a file of its own. The file's name is
    always `_<source_name>__sources.yml`.

    `directory` here is the exact directory the file must be in. In
    `check_source_property_file_location` it is a root the file may be in or below, so the same value
    gives different layouts in the two checks. A project that keeps its sources in
    `<model path>/sources/<source_name>/` sets `directory: sources/{source_name}` here and
    `directory: sources` there.

    So no two sources share a file, and under one model path no source is split across two files
    (dbt accepts the same source name in several). `check_source_property_file_location` names the
    file after its directory rather than the source, and only requires the directory's name to be
    contained in the file's name, so `models/staging/st/_stripe__sources.yml` and
    `models/staging/_stripe__sources.yml` pass it.

    !!! info "Rationale"

        [dbt's project structure guide](https://docs.getdbt.com/best-practices/how-we-structure/2-staging) keeps each source in its own directory under `staging/`, with a `_<source>__sources.yml` file. Holding every source to exactly that file means a source's tables, tests and freshness are always in one known place: a new source added to an existing source's file, a source whose tables have drifted into a second file, or a file named after something other than its source is caught in CI. `directory` lets a project keep its sources elsewhere, such as in `sources/<source_name>/` or flat in one directory, with the same guarantee.

    Parameters:
        directory (str): The directory the properties file must be in, relative to the model path, with directories separated by `/`. `{source_name}` is replaced by the source's name. Default: `staging/{source_name}`.

    Receives:
        source (SourceNode): The SourceNode object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the source path (i.e the .yml file where the source is configured). Source paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the source path (i.e the .yml file where the source is configured). Only source paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_source_has_own_properties_file
        ```
        ```yaml
        manifest_checks:
            - name: check_source_has_own_properties_file
              directory: sources/{source_name}
        ```

    """
    declared_in = PurePosixPath(clean_path_str(source.original_file_path))
    source_name = source.source_name
    expected = PurePosixPath(
        directory.replace(SOURCE_NAME_PLACEHOLDER, source_name),
        f"_{source_name}__sources.yml",
    )

    # The first part is taken to be the model path and is not compared.
    if declared_in.parts[1:] != expected.parts:
        fail(
            f"`{source_name}.{source.name}` is declared in `{declared_in.as_posix()}`, not in `<model path>/{expected.as_posix()}`, a properties file of its own."
        )


@check(code="SO003")
def check_source_property_file_location(
    source, *, directory: SourcePropertiesRoot = "staging"
):
    """Source properties files must follow the guidance provided by dbt [here](https://docs.getdbt.com/best-practices/how-we-structure/1-guide-overview).

    By default the properties file must:

    - be located in a `staging/` directory directly below a model path, or in one of its subdirectories (e.g. `models/staging/stripe/`),
    - start with an underscore,
    - contain the name of each subdirectory below `staging/`, each prefixed with an underscore (e.g. `_stripe`). A file directly in `staging/` has no subdirectory, so this rule does not apply to it,
    - end with `__sources.yml`.

    For example, `models/staging/stripe/_stripe__sources.yml` passes, while `models/marts/stripe/_stripe__sources.yml` fails because it is outside `models/staging/`. Any model path set in `model-paths` works, not only `models`.

    `directory` replaces `staging` in these rules: with `directory: sources`, `models/sources/stripe/_stripe__sources.yml` passes and `models/staging/stripe/_stripe__sources.yml` fails.

    `directory` here is a root: the file may be in it or in any directory below it. In `check_source_has_own_properties_file` it is the exact directory, with `{source_name}` replaced by the source's name, so the same value gives different layouts in the two checks. A project that keeps its sources in `<model path>/sources/<source_name>/` sets `directory: sources` here and `directory: sources/{source_name}` there.

    !!! info "Rationale"

        [dbt's official project structure guide](https://docs.getdbt.com/best-practices/how-we-structure/1-guide-overview) recommends placing source properties files in the staging layer alongside the models that consume them, named after the source subdirectory (e.g. `_stripe__sources.yml`). Following this convention makes it immediately obvious where to find a source's configuration, prevents properties files from being scattered across arbitrary directories, and ensures that new team members can navigate the project without guesswork. This check codifies the convention so it is enforced automatically rather than relied upon by convention alone.

    Parameters:
        directory (str): The directory, relative to the model path, that source properties files must be in or below, with directories separated by `/` (e.g. `sources`, `sources/raw`). Default: `staging`.

    Receives:
        source (SourceNode): The SourceNode object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the source path (i.e the .yml file where the source is configured). Source paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the source path (i.e the .yml file where the source is configured). Only source paths that match any pattern will be checked.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_source_property_file_location
        ```
        ```yaml
        manifest_checks:
            - name: check_source_property_file_location
              directory: sources
        ```

    """
    original_path = Path(clean_path_str(source.original_file_path))
    display = f"{source.source_name}.{source.name}"
    directory_parts = PurePosixPath(directory).parts
    # The model path, then `directory`; the file's own directories follow.
    subdir_start = 1 + len(directory_parts)

    # dbt only reads source YAML from `model-paths`, so the first part is always
    # the model path. It is not checked, so any `model-paths` value works.
    if not (
        len(original_path.parts) > subdir_start
        and original_path.parts[1:subdir_start] == directory_parts
    ):
        # With no parent directory, parts[0] is the file name, not a model path.
        model_path = (
            original_path.parts[0] if len(original_path.parts) > 1 else "<model path>"
        )
        fail(
            f"The properties file for `{display}` (`{original_path.as_posix()}`) is not located in `{model_path}/{directory}/`."
        )

    subdir_parts = original_path.parent.parts[subdir_start:]
    expected_substring = "_" + "_".join(subdir_parts) if subdir_parts else ""
    properties_yml_name = original_path.name

    if not properties_yml_name.startswith("_"):
        fail(
            f"The properties file for `{display}` (`{properties_yml_name}`) does not start with an underscore."
        )
    if expected_substring not in properties_yml_name:
        fail(
            f"The properties file for `{display}` (`{properties_yml_name}`) does not contain the expected substring (`{expected_substring}`)."
        )
    if not properties_yml_name.endswith("__sources.yml"):
        fail(
            f"The properties file for `{display}` (`{properties_yml_name}`) does not end with `__sources.yml`."
        )
