"""Re-usable functions for dbt-bouncer."""

from __future__ import annotations

import contextlib
import hashlib
import importlib
import importlib.util
import inspect
import logging
import os
import pkgutil
import re
import sys
import time
import typing
from collections.abc import Mapping
from functools import lru_cache
from importlib.metadata import entry_points
from pathlib import Path, PurePath, PurePosixPath
from typing import TYPE_CHECKING, Any

from dbt_bouncer.enums import CheckCategory, Criteria
from dbt_bouncer.exceptions import DbtBouncerConfigError

if TYPE_CHECKING:
    from jsonschema.exceptions import ValidationError
    from jsonschema.protocols import Validator
    from semver import Version

    from dbt_bouncer.check_framework.base import BaseCheck
    from dbt_bouncer.types import MetaConfig, MissingMetaKeys, RequiredMetaKey


def clean_path_str(path: str) -> str:
    """Clean a path string by replacing double backslashes with a forward slash.

    Returns:
        str: Cleaned path string.

    """
    return path.replace("\\", "/") if path is not None else ""


def build_github_comment_body(
    failed_checks: list[list[str]], show_all_failures: bool
) -> str:
    """Build the markdown body of the PR comment that lists failed checks.

    Each row of `failed_checks` is `[check name, file, severity, failure message]`.

    Returns:
        str: The markdown comment body.

    """
    md_formatted_comment = make_markdown_table(
        [
            ["Check name", "File", "Severity", "Failure message"],
            *sorted(failed_checks if show_all_failures else failed_checks[:25]),
        ],
    )

    # Would like to be more specific and include the job ID, but it's not exposed as an environment variable: https://github.com/actions/runner/issues/324
    md_formatted_comment = f"## **Failed `dbt-bouncer`** checks\n\n{md_formatted_comment}\n\nSent from this [GitHub Action workflow run](https://github.com/{os.environ.get('GITHUB_REPOSITORY', None)}/actions/runs/{os.environ.get('GITHUB_RUN_ID', None)})."
    if len(failed_checks) > 25 and not show_all_failures:
        md_formatted_comment += f"\n\n**Note:** Only the first 25 failed checks (of {len(failed_checks)}) are shown."

    logging.debug(f"{md_formatted_comment=}")
    return md_formatted_comment


def create_github_comment_file(
    failed_checks: list[list[str]], show_all_failures: bool
) -> None:
    """Create `github-comment.md` in the current working directory.

    Each row of `failed_checks` is `[check name, file, severity, failure message]`.
    The file is written relative to the working directory, so it works on any CI
    runner. The GitHub Action runs the container with `--workdir /app`, the
    repository mount, so there the file lands in the workspace too.
    """
    comment_file = Path.cwd() / "github-comment.md"
    logging.info(f"Writing comment for GitHub to {comment_file}...")
    with Path.open(comment_file, "w", encoding="utf-8") as f:
        f.write(build_github_comment_body(failed_checks, show_all_failures))


def get_nested_value(
    d: dict[str, Any], keys: list[str], default: Any | None = None
) -> Any:
    """Retrieve a value from a nested dictionary using a list of keys.

    This function safely traverses a dictionary structure, allowing access to
    deeply nested values. If any key in the `keys` list does not exist at
    its respective level, the function returns the specified default value.

    Args:
        d: The dictionary to traverse.
        keys: A list of strings representing the sequence of keys to follow
              to reach the desired nested value.
        default: The value to return if any key in the `keys` list is not
                 found at its corresponding level, or if an intermediate
                 value is not a dictionary. Defaults to None.

    Returns:
        The value found at the specified nested path, or the `default` value
        if any part of the path is invalid or not found.

    """
    current_level = d
    for key in keys:
        if isinstance(current_level, dict):
            current_level = current_level.get(key, default)
            if current_level is default and key != keys[-1]:
                return default
        else:
            return default
    return current_level


def require_exactly_one_of_type_pattern_or_types(
    *, type_pattern: str | None, types: list[str] | None, **_: Any
) -> None:
    """Require exactly one of `type_pattern` or `types`.

    Shared ``@check(validate=...)`` rule for the column name/type compliance
    checks, which match column types either by regex or by an explicit list.

    Raises:
        ValueError: If neither or both are supplied.

    """
    if not (type_pattern or types):
        raise ValueError("Either 'type_pattern' or 'types' must be supplied.")
    if type_pattern is not None and types is not None:
        raise ValueError("Only one of 'type_pattern' or 'types' can be supplied.")


def resource_in_path(check: BaseCheck, resource: Any) -> bool:
    """Validate that a check is applicable to a specific resource path.

    Returns:
        bool: Whether the check is applicable to the resource.

    """
    if not object_in_path(check.include, resource.original_file_path):
        return False
    return not object_excluded_by_path(check.exclude, resource.original_file_path)


def find_meta_keys_criteria_failure(
    meta_config: MetaConfig,
    required_keys: list[Any],
    criteria: Criteria,
    config_label: str = "meta",
) -> str | None:
    """Evaluate required keys against a presence criteria.

    A top-level entry in ``required_keys`` is satisfied when checking it alone
    yields no missing keys (nested specs must be fully present).

    Returns:
        str | None: A failure-message fragment (without the resource name), or
            None when the criteria is met.

    """
    if criteria == Criteria.ALL:
        missing = find_missing_meta_keys(
            meta_config=meta_config, required_keys=required_keys
        )
        if missing:
            return f"is missing the following keys from the `{config_label}` config: {[x.replace('>>', '') for x in missing]}"
        return None

    satisfied = [
        entry
        for entry in required_keys
        if not find_missing_meta_keys(meta_config=meta_config, required_keys=[entry])
    ]
    if criteria == Criteria.ANY and not satisfied:
        return f"does not have any of the required keys in the `{config_label}` config: {required_keys}"
    if criteria == Criteria.ONE and len(satisfied) != 1:
        return f"must have exactly one of the required keys in the `{config_label}` config: {required_keys}"
    return None


@lru_cache(maxsize=32)
def _meta_schema_validator(schema_json: bytes) -> Validator:
    """Build (once per distinct schema) the validator for ``find_meta_schema_failure``.

    Returns:
        Validator: A validator for the schema, with ``format`` asserted.

    """
    from jsonschema import Draft202012Validator, FormatChecker, validators

    from dbt_bouncer import json_utils

    schema = json_utils.loads(schema_json)
    validator_cls = validators.validator_for(schema, default=Draft202012Validator)
    return validator_cls(schema, format_checker=FormatChecker())


def find_meta_schema_failure(
    meta_config: MetaConfig, schema: dict[str, Any]
) -> str | None:
    """Validate a ``meta`` mapping against a JSON Schema.

    ``format`` is asserted, not only annotated, so ``format: date`` rejects
    ``2026-02-30``. Formats that need an optional package (e.g. ``date-time``,
    ``uri``) pass when that package is not installed.

    Args:
        meta_config: The resource's ``meta``. ``None`` is treated as ``{}``.
            The ``dbt-bouncer`` key (dbt-bouncer's own config, such as
            ``skip_checks``) is left out, so a closed schema need not list it.
        schema: The JSON Schema, already validated by ``JsonSchema``.

    Returns:
        str | None: A failure-message fragment (without the resource name)
            listing every error sorted by path, or None when ``meta`` matches.

    """
    from dbt_bouncer import json_utils

    validator = _meta_schema_validator(json_utils.dumps_sorted(schema))
    errors = sorted(
        validator.iter_errors(
            {k: v for k, v in (meta_config or {}).items() if k != "dbt-bouncer"}
        ),
        # Compare array indexes as numbers, so `[2]` sorts before `[10]`.
        key=lambda e: [
            (0, p, "") if isinstance(p, int) else (1, 0, str(p))
            for p in e.absolute_path
        ],
    )
    if not errors:
        return None
    return "does not match the `meta` schema: " + "; ".join(
        _describe_schema_error(e) for e in errors
    )


def _describe_schema_error(error: ValidationError) -> str:
    """Describe one schema error, adding the closest branch for ``anyOf``/``oneOf``.

    Returns:
        str: ``<json path>: <message>``, plus ``(best match: ...)`` when the
            error has sub-errors.

    """
    from jsonschema.exceptions import best_match

    message = f"{error.json_path}: {error.message}"
    if error.context and (best := best_match(error.context)):
        message += f" (best match: {best.message})"
    return message


def find_missing_meta_keys(
    meta_config: MetaConfig,
    required_keys: list[RequiredMetaKey],
) -> MissingMetaKeys:
    """Find required keys missing from a meta/labels config.

    Args:
        meta_config: The actual meta (or labels) mapping. A non-dict value
            (``None``, etc.) is treated as an empty mapping.
        required_keys: A list whose elements are either a ``str`` (a key that
            must be present at this level) or a ``dict[str, list]`` (a key that
            must be present and whose value must recursively contain the listed
            sub-keys).

    Returns:
        MissingMetaKeys: Missing keys. Nested keys are joined with ``>`` (e.g.
            ``"name>first"``).

    """
    meta = meta_config if isinstance(meta_config, dict) else {}
    required = required_keys if isinstance(required_keys, list) else [required_keys]
    missing: list[str] = []
    for requirement in required:
        if isinstance(requirement, dict):
            for key, sub in requirement.items():
                if key not in meta:
                    missing.append(str(key))
                else:
                    sub_reqs = sub if isinstance(sub, list) else [sub]
                    missing.extend(
                        f"{key}>{m}"
                        for m in find_missing_meta_keys(meta[key], sub_reqs)
                    )
        elif requirement not in meta:
            missing.append(str(requirement))
    return missing


def find_per_directory_properties_file_failure(
    *,
    resource_label: str,
    original_file_path: str,
    properties_yml_name: str,
    resource_type_plural: str,
) -> str | None:
    """Find how a properties file breaks the one-file-per-directory naming convention.

    A resource directly in its root directory (e.g. `macros/` or `seeds/`) must be
    documented in `_<resource_type_plural>.yml`. One in a sub-directory must be
    documented in a file that starts with an underscore, contains `_<sub>_<dirs>`
    and ends with `__<resource_type_plural>.yml` (e.g. `_utils__macros.yml` for
    `macros/utils/`). The first part of `original_file_path` is taken to be the root
    directory, whatever its name.

    Args:
        resource_label: How the resource is named in the failure message.
        original_file_path: The resource's own file, relative to the project.
        properties_yml_name: The file name (no directory) of its properties file.
        resource_type_plural: The resource type as used in the file name (e.g. `macros`).

    Returns:
        str | None: A failure message, or `None` if the file follows the convention.

    """
    original_path = PurePosixPath(clean_path_str(original_file_path))
    subdir_parts = original_path.parent.parts[1:]
    if not subdir_parts:
        expected_name = f"_{resource_type_plural}.yml"
        if properties_yml_name != expected_name:
            return f"The properties file for `{resource_label}` (`{properties_yml_name}`) should be `{expected_name}`."
        return None

    expected_substr = "_" + "_".join(subdir_parts)
    expected_suffix = f"__{resource_type_plural}.yml"
    if not properties_yml_name.startswith("_"):
        return f"The properties file for `{resource_label}` (`{properties_yml_name}`) does not start with an underscore."
    if expected_substr not in properties_yml_name:
        return f"The properties file for `{resource_label}` (`{properties_yml_name}`) does not contain the expected substring (`{expected_substr}`)."
    if not properties_yml_name.endswith(expected_suffix):
        return f"The properties file for `{resource_label}` (`{properties_yml_name}`) does not end with `{expected_suffix}`."
    return None


def find_per_resource_properties_file_failure(
    *, resource_label: str, original_file_path: str, patch_path: str
) -> str | None:
    """Find how a properties file breaks the one-file-per-resource convention.

    The properties file must be the resource's own file with its extension replaced
    by `.yml` (`macros/utils/cents_to_dollars.sql` is documented in
    `macros/utils/cents_to_dollars.yml`): named after the resource's file and in
    the same directory.

    Args:
        resource_label: How the resource is named in the failure message.
        original_file_path: The resource's own file, relative to the project.
        patch_path: The resource's `patch_path`, with or without dbt's
            `<package>://` prefix.

    Returns:
        str | None: A failure message, or `None` if the file follows the convention.

    """
    # dbt prefixes patch_path with the package name (`my_package://macros/...`),
    # which original_file_path does not carry.
    patch_path_str = clean_path_str(patch_path)
    _, sep, path_in_package = patch_path_str.partition("://")
    documented_in = PurePosixPath(path_in_package if sep else patch_path_str)
    own_file = clean_path_str(original_file_path)
    if not own_file:
        return f"`{resource_label}` has no file of its own in the manifest, so its properties file can't be placed."
    expected = PurePosixPath(own_file).with_suffix(".yml")
    if documented_in.as_posix() != expected.as_posix():
        return f"`{resource_label}` is documented in `{documented_in.as_posix()}`, not in `{expected.as_posix()}` (its own file with `.yml`)."
    return None


_SEPARATOR = ">"
_ESCAPED_SEPARATOR = "\\>"


def flatten(
    structure: Any,
    key: str = "",
    path: str = "",
    flattened: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Take a dict of arbitrary depth that may contain lists and return a non-nested dict of all pathways.

    Returns:
        dict[str, Any]: Flattened dict.

    """
    if flattened is None:
        flattened = {}
    if not isinstance(structure, (dict, list)):
        flattened[((path + _SEPARATOR) if path else "") + key] = structure
    elif isinstance(structure, list):
        for i, item in enumerate(structure):
            flatten(item, f"{i}", f"{path}{_SEPARATOR}{key}", flattened)
    else:
        for new_key, value in structure.items():
            # Escape backslashes and the separator in string keys to prevent path corruption
            escaped_key = (
                new_key.replace("\\", "\\\\").replace(_SEPARATOR, _ESCAPED_SEPARATOR)
                if isinstance(new_key, str)
                else new_key
            )
            flatten(value, escaped_key, f"{path}{_SEPARATOR}{key}", flattened)
    return flattened


def _reject_class_based_check(cls: type, source: str) -> None:
    """Raise if ``cls`` is a hand-written ``BaseCheck`` subclass, not one built by ``@check``.

    The ``@check`` decorator always assigns ``iterate_over`` directly onto the
    class it generates (``cls.iterate_over = iterate_over`` in
    ``check_framework/decorator.py``) -- even when the value is ``None``, for
    a context-only check. A class written by hand and subclassed from
    ``BaseCheck`` never has ``iterate_over`` in its own ``__dict__``, since it
    only ever inherits the ``ClassVar`` default from the base class. That
    presence-in-``__dict__`` check is therefore a reliable way to tell a
    legacy, hand-written check apart from a decorator-generated one, even
    though ``getattr(cls, "iterate_over", ...)`` alone cannot (both can
    legitimately be ``None``).

    Non-``BaseCheck`` classes (e.g. lightweight stand-ins used in tests) are
    left alone -- this guard only concerns itself with the class-based check
    framework that was removed in v4.

    Args:
        cls: The discovered class to check.
        source: A human-readable origin for ``cls`` (a module's dotted name,
            or a file path) included in the error message.

    Raises:
        DbtBouncerConfigError: If ``cls`` was not produced by the ``@check``
            decorator.

    """
    from dbt_bouncer.check_framework.base import BaseCheck

    if issubclass(cls, BaseCheck) and "iterate_over" not in cls.__dict__:
        raise DbtBouncerConfigError(
            f"`{cls.__name__}` in `{source}` is a hand-written class-based check. "
            "Class-based checks were removed in dbt-bouncer v4; define it with the "
            "`@check` decorator instead "
            "(see `dbt_bouncer.check_framework.decorator.check`)."
        )


def _extract_checks_from_module(
    module: Any,
    module_name: str,
    check_objects: list[type[BaseCheck]],
    *,
    materialise: bool = True,
) -> None:
    """Extract Check* classes from a loaded module.

    Inspects the given module and appends any class whose name starts with
    "Check" and is defined within the specified module (not imported from
    elsewhere) to the provided check_objects list.

    Args:
        module: The loaded module object to inspect.
        module_name: The fully qualified name of the module (used to filter
            out imported classes).
        check_objects: A list to which discovered check classes will be
            appended.
        materialise: Build the module's deferred checks first, so that every
            check is found. ``get_check_objects_for_names`` passes ``False``
            because it wants only the checks it built.

    """
    if materialise:
        from dbt_bouncer.check_framework.decorator import materialise_deferred_checks

        materialise_deferred_checks(module)
    for name, obj in inspect.getmembers(module):
        if (
            inspect.isclass(obj)
            and name.startswith("Check")
            and obj.__module__ == module_name
        ):
            _reject_class_based_check(
                obj, getattr(module, "__file__", None) or module_name
            )
            check_objects.append(obj)


def _load_custom_checks(
    custom_checks_dir: Path, check_objects: list[type[BaseCheck]]
) -> None:
    """Load custom check classes from a directory.

    Scans the specified directory for Python files in subdirectories
    (e.g., `custom_checks_dir/category/check_file.py`) and loads any
    Check* classes defined in them.

    Each file is loaded as a uniquely named module to avoid conflicts with
    internal checks or other custom checks.

    Args:
        custom_checks_dir: Path to the directory containing custom checks.
        check_objects: A list to which discovered check classes will be
            appended.

    Raises:
        DbtBouncerConfigError: If a custom check file fails to import.

    """
    logging.debug(f"{custom_checks_dir=}")
    if custom_checks_dir.exists():
        custom_check_files = [
            f for f in custom_checks_dir.glob("*/*.py") if f.is_file()
        ]
        logging.debug(f"{custom_check_files=}")

        # Files placed directly in the top level are not discovered by the
        # `*/*.py` glob. Warn the user so these files are not silently ignored.
        top_level = [f for f in custom_checks_dir.glob("*.py") if f.is_file()]
        if top_level:
            top_level_names = [str(f) for f in top_level]
            logging.warning(
                f"Found Python file(s) directly in the custom checks directory "
                f"that were not loaded: {top_level_names}. A custom check file "
                f"must be in a subdirectory (for example "
                f"`{custom_checks_dir}/models/my_check.py`) to be discovered."
            )

        for check_file in custom_check_files:
            # Use a unique module name to avoid conflicts. The name is stored in
            # the conf cache, so it must be the same in every process: built-in
            # `hash()` of a str is salted per process.
            path_digest = hashlib.sha256(str(check_file).encode()).hexdigest()[:16]
            unique_module_name = f"custom_check_{check_file.stem}_{path_digest}"

            try:
                spec = importlib.util.spec_from_file_location(
                    unique_module_name, check_file
                )
                if spec and spec.loader:
                    module = importlib.util.module_from_spec(spec)
                    sys.modules[unique_module_name] = module
                    spec.loader.exec_module(module)

                    _extract_checks_from_module(
                        module, unique_module_name, check_objects
                    )
            # User code runs at import, so it can raise any exception type.
            except Exception as e:
                # A configured custom check that cannot import must fail the run.
                # A silent skip keeps the run green while the check never loads.
                logging.debug("Custom check load traceback:", exc_info=True)
                raise DbtBouncerConfigError(
                    f"Failed to load custom check file `{check_file}`: {e}. "
                    "A custom check that cannot be imported must not be skipped "
                    "silently."
                ) from e
    else:
        logging.warning(
            f"Custom checks directory `{custom_checks_dir}` does not exist."
        )


_ENTRY_POINT_GROUP = "dbt_bouncer.checks"


@lru_cache(maxsize=1)
def _check_entry_points() -> tuple[Any, ...]:
    """Return the ``dbt_bouncer.checks`` entry points, scanned once per process.

    ``entry_points()`` re-reads the metadata of every installed distribution on
    each call, and three separate call sites need it during a single run. The
    installed set cannot change while the process runs, so the scan is cached.

    Returns:
        tuple[Any, ...]: The entry points in the ``dbt_bouncer.checks`` group.

    """
    return tuple(entry_points(group=_ENTRY_POINT_GROUP))


@lru_cache(maxsize=1)
def _check_entry_point_names() -> tuple[str, ...]:
    """Return the sorted names of the ``dbt_bouncer.checks`` entry points.

    Returns:
        tuple[str, ...]: Sorted entry point names, used in cache-key digests.

    """
    return tuple(sorted(ep.name for ep in _check_entry_points()))


def _load_entry_point_checks(check_objects: list[type[BaseCheck]]) -> None:
    """Load check classes from installed packages via entry points.

    Scans the ``dbt_bouncer.checks`` entry point group. Each entry point
    can resolve to:

    - A module containing Check* classes (inspected directly)
    - A Check* class (added directly)
    - A package (recursively walked via pkgutil to find Check* classes
      in submodules)

    Args:
        check_objects: A list to which discovered check classes will be
            appended.

    """
    eps = _check_entry_points()
    for ep in eps:
        # dbt-bouncer registers its own check packages in this group; loading
        # them here would import every internal check module, defeating the
        # targeted-import fast path. Internal checks are discovered via the
        # filesystem scan / module map instead.
        if ep.module == "dbt_bouncer.checks" or ep.module.startswith(
            "dbt_bouncer.checks."
        ):
            logging.debug(f"Skipping internal entry point `{ep.name}`.")
            continue
        try:
            target = ep.load()

            if inspect.isclass(target) and target.__name__.startswith("Check"):
                _reject_class_based_check(target, target.__module__)
                check_objects.append(target)
            elif inspect.ismodule(target):
                # Check if it's a package (has __path__) — walk submodules
                if hasattr(target, "__path__"):
                    for _importer, modname, _ispkg in pkgutil.walk_packages(
                        target.__path__, prefix=f"{target.__name__}."
                    ):
                        try:
                            submodule = importlib.import_module(modname)
                            _extract_checks_from_module(
                                submodule, modname, check_objects
                            )
                        except ImportError:
                            logging.warning(
                                f"Failed to import submodule `{modname}` "
                                f"from entry point `{ep.name}`."
                            )
                            logging.debug("Submodule import traceback:", exc_info=True)
                else:
                    # Plain module — inspect directly
                    _extract_checks_from_module(target, target.__name__, check_objects)
            else:
                logging.warning(
                    f"Entry point `{ep.name}` resolved to "
                    f"{type(target).__name__}, expected a module, package, "
                    "or Check class. Skipping."
                )
        except (AttributeError, ImportError, ModuleNotFoundError) as e:
            logging.warning(
                f"Failed to load entry point `{ep.name}`: {e}. "
                "This plugin will be skipped."
            )
            logging.debug("Entry point load traceback:", exc_info=True)


_CATEGORY_TO_SUBDIR: dict[str, str] = {c.value: c.directory for c in CheckCategory}

_SUBDIR_TO_CATEGORY: dict[str, str] = {v: k for k, v in _CATEGORY_TO_SUBDIR.items()}


def _build_check_module_map() -> dict[str, dict[str, str]]:
    """Build a mapping of check_name -> {module, category} by scanning check modules.

    This is the expensive operation that we cache to disk. It imports every
    check module to discover check classes and their names.

    Returns:
        dict[str, dict[str, str]]: Mapping like
            ``{"check_model_names": {"module": "dbt_bouncer.checks.manifest.models.naming", "category": "manifest_checks"}}``.

    """
    from dbt_bouncer.check_framework.decorator import materialise_deferred_checks

    checks_dir = Path(__file__).parent / "checks"
    mapping: dict[str, dict[str, str]] = {}

    for check_file in (f for f in checks_dir.glob("**/*.py") if f.is_file()):
        index = check_file.parts.index("checks")
        module_name = ".".join(
            ["dbt_bouncer", "checks", *check_file.parts[index + 1 :]]
        )[:-3]

        # Determine category from path
        relative_parts = check_file.relative_to(checks_dir).parts
        category = (
            _SUBDIR_TO_CATEGORY.get(relative_parts[0], "") if relative_parts else ""
        )

        try:
            module = importlib.import_module(module_name)
        except ImportError:
            continue
        materialise_deferred_checks(module)

        for name, obj in inspect.getmembers(module):
            if (
                inspect.isclass(obj)
                and name.startswith("Check")
                and obj.__module__ == module_name
            ):
                # Extract the Literal name value
                name_field = obj.model_fields.get("name")
                if name_field is not None:
                    args = typing.get_args(name_field.annotation)
                    if args:
                        mapping[args[0]] = {
                            "module": module_name,
                            "category": category,
                        }
                code_val = getattr(obj, "code", None)
                if code_val is not None:
                    mapping[code_val] = {
                        "module": module_name,
                        "category": category,
                    }

    return mapping


def _hash_py_tree(h: hashlib._Hash, root: Path) -> None:
    """Update ``h`` with relative paths and mtimes of all ``.py`` files under ``root``.

    Args:
        h: A hash object (e.g. ``hashlib.sha256()``) updated in place.
        root: Directory to scan.

    """
    py_files = sorted(f for f in root.glob("**/*.py") if f.is_file())
    for f in py_files:
        h.update(str(f.relative_to(root)).encode())
        h.update(str(f.stat().st_mtime_ns).encode())


@lru_cache(maxsize=1)
def _internal_checks_digest() -> bytes:
    """Return a digest of the packaged ``checks/`` tree.

    Cached for the lifetime of the interpreter — internal check files do not
    change during a single dbt-bouncer invocation, so this avoids re-globbing
    the tree on every cache-key computation. Tests that simulate edits to the
    tree must call ``_internal_checks_digest.cache_clear()`` between runs.

    Returns:
        bytes: The 32-byte SHA-256 digest of the tree.

    """
    h = hashlib.sha256()
    _hash_py_tree(h, Path(__file__).parent / "checks")
    return h.digest()


def _compute_cache_fingerprint(
    version_str: str, custom_checks_dir: Path | None = None
) -> str:
    """Compute a short hash incorporating the version, check files, and entry points.

    The hash covers:
    - The dbt-bouncer version string.
    - Sorted relative paths and modification times of internal ``.py`` files
      in the packaged ``checks/`` directory. This catches editable installs
      where developers add a new check but the version string stays at
      ``"0.0.0"``.
    - Sorted relative paths and modification times of ``.py`` files in
      *custom_checks_dir* (if provided).
    - Sorted entry point names from the ``dbt_bouncer.checks`` group.

    Returns:
        str: An 8-character hex digest suitable for use in a cache filename.

    """
    h = hashlib.sha256(version_str.encode())

    h.update(_internal_checks_digest())

    if custom_checks_dir is not None and custom_checks_dir.exists():
        _hash_py_tree(h, custom_checks_dir)

    for name in _check_entry_point_names():
        h.update(name.encode())

    return h.hexdigest()[:8]


def compute_conf_cache_key(
    version_str: str,
    config_file_contents: Mapping[str, Any],
    check_categories: list[str],
    custom_checks_dir: Path | None = None,
) -> str:
    """Compute a hash key for the validated bouncer-config cache.

    The key invalidates whenever something that could influence the resulting
    ``DbtBouncerConfBase`` instance changes: the package version, packaged
    check files, custom-check files, installed entry points, the raw config
    contents, the configured categories, or env vars that feed into Pydantic
    ``default_factory`` callables on ``DbtBouncerConfBase``.

    Today the only such env var is ``DBT_PROJECT_DIR`` (read by
    ``DbtBouncerConfBase.dbt_artifacts_dir``'s ``default_factory``). If a new
    base field gains an env-var-driven default, add it to the hash below or
    cached results will silently diverge from a fresh validation.

    Returns:
        str: 16-character hex digest used to name the cache file.

    """
    from dbt_bouncer import json_utils

    h = hashlib.sha256(version_str.encode())

    h.update(_internal_checks_digest())

    if custom_checks_dir is not None and custom_checks_dir.exists():
        _hash_py_tree(h, custom_checks_dir)

    for name in _check_entry_point_names():
        h.update(name.encode())

    h.update(json_utils.dumps_sorted(config_file_contents))

    for cat in sorted(check_categories):
        h.update(cat.encode())

    # DBT_PROJECT_DIR feeds DbtBouncerConfBase.dbt_artifacts_dir default_factory.
    h.update((os.environ.get("DBT_PROJECT_DIR") or "").encode())

    return h.hexdigest()[:16]


def get_cache_dir() -> Path:
    """Return the on-disk cache directory used by dbt-bouncer.

    Returns:
        Path: The ``DBT_BOUNCER_CACHE_DIR`` env var if it is set, otherwise
            ``~/.cache/dbt-bouncer/``.

    """
    override = os.environ.get("DBT_BOUNCER_CACHE_DIR")
    if override:
        return Path(override)
    return Path.home() / ".cache" / "dbt-bouncer"


def get_check_module_map(
    custom_checks_dir: Path | None = None,
) -> dict[str, dict[str, str]]:
    """Get the check name -> module mapping, using disk cache.

    The cache is keyed by the dbt-bouncer version, custom check file paths,
    and installed entry point names. Changes to any of these invalidate the
    cache.

    Args:
        custom_checks_dir: Optional path to a directory containing custom
            checks. Included in the cache fingerprint so that adding or
            removing custom check files triggers a rebuild.

    Returns:
        dict[str, dict[str, str]]: The cached mapping.

    """
    from dbt_bouncer import json_utils
    from dbt_bouncer.version import version

    ver = version()
    fingerprint = _compute_cache_fingerprint(ver, custom_checks_dir)
    cache_dir = get_cache_dir()
    cache_file = cache_dir / f"check_registry_{ver}_{fingerprint}.json"

    if cache_file.exists():
        try:
            return json_utils.loads(cache_file.read_bytes())
        except (OSError, ValueError):
            logging.debug("Check registry cache corrupted, rebuilding.", exc_info=True)

    mapping = _build_check_module_map()

    try:
        cache_dir.mkdir(parents=True, exist_ok=True)
        tmp_file = cache_dir / f".{cache_file.name}.{os.getpid()}.tmp"
        tmp_file.write_bytes(json_utils.dumps(mapping))
        tmp_file.replace(cache_file)
        prune_expired_cache_files(cache_dir, "check_registry_*.json", keep=cache_file)
    except OSError:
        pass  # Can't write cache (e.g. read-only filesystem), continue without it

    return mapping


# A cache file not written for this long is deleted on the next cache write.
_CACHE_MAX_AGE_SECONDS = 30 * 24 * 60 * 60


def prune_expired_cache_files(cache_dir: Path, pattern: str, keep: Path) -> None:
    """Delete files in ``cache_dir`` matching ``pattern`` that are past the maximum age.

    Why: each config edit (``conf_*.json``), and each custom-check edit or
    editable-install change (``check_registry_*.json``), writes a new cache file
    and leaves the old one behind, never read again.

    Pruning is by age only, not by dbt-bouncer version or fingerprint. Two
    projects that pin different versions, or use different custom-check
    directories, share this directory, and a prune of every other file would
    make each one delete the other's files on every run.

    Args:
        cache_dir: Directory holding the cache files.
        pattern: Glob pattern for the cache files to consider.
        keep: The freshly-written cache file to retain.

    """
    cutoff = time.time() - _CACHE_MAX_AGE_SECONDS
    for f in cache_dir.glob(pattern):
        if f == keep:
            continue
        # Another process can delete the file between the glob and the stat.
        with contextlib.suppress(OSError):
            if f.stat().st_mtime < cutoff:
                f.unlink()


def get_check_objects_for_names(
    check_names: frozenset[str],
    custom_checks_dir: Path | None = None,
) -> list[type[BaseCheck]]:
    """Get check classes for a specific set of check names.

    Uses a disk-cached name-to-module mapping to import only the modules that
    contain the requested checks, avoiding the cost of importing all check
    modules.

    Falls back to the full ``get_check_objects()`` scan if the cache is
    unavailable or a requested name is not in the cache.

    Args:
        check_names: The set of check names to load (e.g.
            ``{"check_model_names", "check_model_description_populated"}``).
        custom_checks_dir: Path to a directory containing custom checks.

    Returns:
        list[type[BaseCheck]]: List of check classes for the requested names.

    """
    module_map = get_check_module_map(custom_checks_dir)

    # Check if all requested names are in the cache
    missing = check_names - module_map.keys()
    if missing:
        logging.debug(
            f"Check names not in cache: {missing}. Falling back to full scan."
        )
        return get_check_objects(custom_checks_dir)

    # Import only the needed modules
    needed_modules: set[str] = {module_map[n]["module"] for n in check_names}
    check_objects: list[type[BaseCheck]] = []

    from dbt_bouncer.check_framework.decorator import (
        build_only,
        materialise_deferred_checks,
    )

    for module_name in sorted(needed_modules):
        try:
            # Build only the requested checks. A check module holds many checks,
            # and building each class is the main cost of loading the config.
            with build_only(check_names):
                module = importlib.import_module(module_name)
            # The module can come from an earlier import that deferred these checks.
            materialise_deferred_checks(module, check_names)
            _extract_checks_from_module(
                module, module_name, check_objects, materialise=False
            )
        except ImportError:
            logging.warning(f"Failed to import check module: {module_name}")
            logging.debug("Check module import traceback:", exc_info=True)

    # Also load custom checks and entry points
    if custom_checks_dir is not None:
        _load_custom_checks(Path(custom_checks_dir), check_objects)
    _load_entry_point_checks(check_objects)

    # Deduplicate
    seen: set[type] = set()
    unique: list[type[BaseCheck]] = []
    for cls in check_objects:
        if cls not in seen:
            seen.add(cls)
            unique.append(cls)

    logging.debug(
        f"Loaded {len(unique)} check classes for {len(check_names)} configured checks."
    )
    return unique


@lru_cache
def get_check_objects(
    custom_checks_dir: Path | None = None,
    check_categories: frozenset[str] | None = None,
) -> list[type[BaseCheck]]:
    """Get list of Check* classes.

    This function dynamically discovers and loads check classes from three
    sources:

    1. Internal checks located in the ``checks`` directory of the package.
    2. Custom checks located in the specified ``custom_checks_dir`` (if
       provided).
    3. Entry-point checks from installed packages registered under the
       ``dbt_bouncer.checks`` entry point group.

    It filters for classes that:
    - Start with "Check".
    - Are defined within the loaded module (not imported).

    Results are deduplicated so a class discovered via multiple paths
    appears only once.

    The result is cached using `@lru_cache` to avoid redundant file scanning
    and module loading on subsequent calls. Import errors in individual files
    are logged as warnings and do not stop execution.

    Args:
        custom_checks_dir: Path to a directory containing custom checks.
        check_categories: Optional frozenset of category names (e.g.
            ``"catalog_checks"``, ``"manifest_checks"``,
            ``"run_results_checks"``) to limit which subdirectories are
            scanned.  When ``None``, all subdirectories are scanned.

    Returns:
        list[type[BaseCheck]]: List of Check* classes.

    """
    check_objects: list[type[BaseCheck]] = []

    # 1. Load internal checks
    checks_dir = Path(__file__).parent / "checks"

    if check_categories is not None:
        # Only scan the subdirectories that correspond to configured categories
        subdirs = [
            checks_dir / _CATEGORY_TO_SUBDIR[cat]
            for cat in check_categories
            if cat in _CATEGORY_TO_SUBDIR
        ]
        check_files: list[Path] = []
        for subdir in subdirs:
            check_files.extend(f for f in subdir.glob("**/*.py") if f.is_file())
        # Always include top-level .py files (in case checks live at the root)
        check_files.extend(f for f in checks_dir.glob("*.py") if f.is_file())
    else:
        check_files = [f for f in checks_dir.glob("**/*.py") if f.is_file()]
    for check_file in check_files:
        index = check_file.parts.index("checks")
        module_name = ".".join(
            ["dbt_bouncer", "checks"] + list(check_file.parts[index + 1 :])  # ruff: ignore[collection-literal-concatenation]
        )[:-3]  # Remove .py suffix
        try:
            module = importlib.import_module(module_name)
            _extract_checks_from_module(module, module_name, check_objects)
        except ImportError:
            logging.warning(f"Failed to import internal check module: {module_name}")
            logging.debug("Import traceback:", exc_info=True)

    # 2. Load custom checks (if any)
    if custom_checks_dir is not None:
        _load_custom_checks(Path(custom_checks_dir), check_objects)

    # 3. Load entry-point checks (third-party plugins)
    _load_entry_point_checks(check_objects)

    # Deduplicate (same class could be found via internal scan + entry points)
    seen: set[type] = set()
    unique_checks: list[type[BaseCheck]] = []
    for cls in check_objects:
        if cls not in seen:
            seen.add(cls)
            unique_checks.append(cls)
    check_objects = unique_checks

    logging.debug(f"Loaded {len(check_objects)} `Check*` classes.")

    return check_objects


@lru_cache
def get_check_registry(
    custom_checks_dir: Path | None = None,
) -> dict[str, type[BaseCheck]]:
    """Return a registry mapping check names to their classes.

    The name used as key is the ``name`` Literal field value on each check class
    (e.g. ``"check_model_access"`` → ``CheckModelAccess``). This enables O(1)
    lookup and is used for validation and error-message generation.

    Args:
        custom_checks_dir: Path to a directory containing custom checks.

    Returns:
        dict[str, type[BaseCheck]]: Mapping of check name → class.

    """
    registry: dict[str, type[BaseCheck]] = {}
    for cls in get_check_objects(custom_checks_dir):
        # Each check class has a `name: Literal["check_..."]` field annotation.
        # Pydantic stores the Literal type in the annotation; extract the value
        # via typing.get_args since `model_fields["name"].default` is PydanticUndefined.
        name_field = cls.model_fields.get("name")
        if name_field is not None:
            args = typing.get_args(name_field.annotation)
            if args:
                registry[args[0]] = cls
        code_val = getattr(cls, "code", None)
        if code_val is not None:
            registry[code_val] = cls
    return registry


def lookup_check_class(
    check: str,
    custom_checks_dir: Path | None = None,
) -> type[BaseCheck] | None:
    """Resolve a single check by name or rule code without loading all checks.

    Uses the disk-cached check module map to import only the single module
    owning ``check``. Falls back to the full registry when ``check`` is not in
    the built-in map (e.g. custom checks, third-party entry points, or typos).

    Args:
        check: Check name (e.g. ``"check_model_names"``) or rule code
            (e.g. ``"MO038"``).
        custom_checks_dir: Optional directory containing custom checks.

    Returns:
        type[BaseCheck] | None: The matching check class, or ``None`` if unknown.

    """
    module_map = get_check_module_map(custom_checks_dir)
    if check in module_map:
        for cls in get_check_objects_for_names(
            frozenset({check}), custom_checks_dir=custom_checks_dir
        ):
            name_field = cls.model_fields.get("name")
            name_args = typing.get_args(name_field.annotation) if name_field else ()
            if (name_args and name_args[0] == check) or getattr(
                cls, "code", None
            ) == check:
                return cls
    return get_check_registry(custom_checks_dir).get(check)


def get_clean_model_name(unique_id: str) -> str:
    """`name` for versioned models does not include the version. This function returns the model name concatenated to the version.

    Args:
        unique_id (str): From dbt's artifacts.

    Returns:
        str: The model name including the version number (if present).

    """
    return "_".join(unique_id.split(".")[2:])


def get_model_for_catalog_node(
    catalog_node: Any, models_by_id: dict[str, Any]
) -> Any | None:
    """Return the dbt model matching a catalog node, or None if it is not a model.

    Args:
        catalog_node (CatalogNodeEntry): The catalog node whose `unique_id` is looked up.
        models_by_id (dict[str, Any]): Mapping of model `unique_id` to model object.

    Returns:
        Any | None: The matching model object if the catalog node corresponds to a dbt model, otherwise None.

    """
    model = models_by_id.get(catalog_node.unique_id)
    return model if model is not None and model.resource_type == "model" else None


@lru_cache
def get_package_version_number(version_string: str) -> Version:
    """Dbt Cloud no longer uses version numbers that comply with semantic versioning, e.g. "2024.11.06+2a3d725".
    This function is used to convert the version number to a version object that can be used to compare versions.

    Args:
        version_string (str): The version number to convert.

    Returns:
            Version: The version object.

    """  # ruff: ignore[missing-blank-line-after-summary]
    from packaging.version import Version as PyPIVersion
    from semver import Version

    p = PyPIVersion(version_string)

    return Version(*p.release)


def is_description_populated(description: str, min_description_length: int) -> bool:
    """Check if a description is populated.

    Args:
        description (str): Description.
        min_description_length (int): Minimum length of the description.

    Returns:
        bool: Whether a description is validly populated.

    """
    return len(
        description.strip()
    ) >= min_description_length and description.strip().lower() not in (
        "none",
        "null",
        "n/a",
    )


def load_config_from_yaml(config_file: Path) -> Mapping[str, Any]:
    """Safely load a YAML file to a dict object.

    Returns:
        Mapping[str, Any]: Dict object.

    Raises:
        DbtBouncerConfigError: If the config file does not exist, is not valid
            YAML, or does not contain a mapping at the top level.

    """
    config_path = Path().cwd() / config_file
    logging.debug(f"Loading config from {config_path}...")
    if (
        not config_path.exists()
    ):  # Shouldn't be needed as Typer should have already checked this
        raise DbtBouncerConfigError(f"No config file found at {config_path}.")

    import yaml

    try:
        with Path.open(config_path, "r", encoding="utf-8") as f:
            conf = yaml.load(f, Loader=yaml.CSafeLoader)  # type: ignore[possibly-missing-attribute]
    except yaml.YAMLError as e:
        raise DbtBouncerConfigError(
            f"Config file `{config_file}` is not valid YAML: {e}"
        ) from e

    ensure_config_is_mapping(conf, config_file)
    logging.info(f"Loaded config from {config_file}...")

    return conf


def ensure_config_is_mapping(conf: Any, config_file: PurePath) -> None:
    """Reject config file contents that are not a key/value mapping.

    An empty file loads as ``None`` and a file holding a bare list or scalar
    loads as that value; neither can be validated as a config, so fail with a
    config error instead of a ``TypeError`` further down.

    Raises:
        DbtBouncerConfigError: If ``conf`` is not a mapping.

    """
    if conf is None:
        raise DbtBouncerConfigError(
            f"Config file `{config_file}` is empty. Add at least one of `catalog_checks`, `info_schema_checks`, `manifest_checks` or `run_results_checks`, or run `dbt-bouncer init` to create one."
        )
    if not isinstance(conf, Mapping):
        raise DbtBouncerConfigError(
            f"Config file `{config_file}` must contain a mapping of keys to values at the top level, got a {type(conf).__name__}."
        )


def make_markdown_table(array: list[list[str]]) -> str:
    """Transform a list of lists into a markdown table. The first element is the header row.

    Returns:
        str: Resulting markdown table.

    """
    nl = "\n"

    markdown = nl
    markdown += f"| {' | '.join(array[0])} |"

    markdown += nl
    markdown += f"| {' | '.join([':---'] * len(array[0]))} |"

    markdown += nl
    for entry in array[1:]:
        # A pipe or newline in a cell (e.g. a regex in a failure message) would break the row.
        cells = [cell.replace("|", "\\|").replace("\n", " ") for cell in entry]
        markdown += f"| {' | '.join(cells)} |{nl}"

    return markdown


@lru_cache(maxsize=256)
def compile_pattern(pattern: str, flags: int = 0) -> re.Pattern[str]:
    """Compile and cache a regex pattern.

    Args:
        pattern: The regex pattern string to compile.
        flags: Optional regex flags (e.g. re.DOTALL).

    Returns:
        re.Pattern[str]: The compiled pattern.

    Raises:
        re.error: If the pattern is invalid.

    """
    try:
        return re.compile(pattern, flags)
    except re.error as e:
        raise re.error(f"Invalid regex pattern '{pattern}': {e}") from e


def object_in_path(include_pattern: str | list[str] | None, path: str) -> bool:
    """Determine if an object is included in the specified path pattern(s).

    If no pattern is specified (``None`` or an empty list) then all objects are
    included. When a list of patterns is given, the object is considered a match
    if it matches ANY of the patterns (OR semantics).

    Returns:
        bool: True if the object is included in the path pattern(s), False otherwise.

    """
    if include_pattern is None:
        return True
    patterns = (
        [include_pattern] if isinstance(include_pattern, str) else include_pattern
    )
    if not patterns:  # An empty list is treated as no filter.
        return True
    cleaned_path = clean_path_str(path)
    return any(
        compile_pattern(pattern.strip()).match(cleaned_path) is not None
        for pattern in patterns
    )


def object_excluded_by_path(exclude_pattern: str | list[str] | None, path: str) -> bool:
    """Determine whether a path is excluded by the given pattern(s).

    This is the exclude-side counterpart to ``object_in_path``. The semantics of
    an absent filter are deliberately inverted: where ``object_in_path`` treats
    ``None`` or an empty list as "match everything", here an absent exclude
    filter (``None`` or an empty list) excludes nothing.

    Returns:
        bool: True if the path matches any exclude pattern, False otherwise.

    """
    if exclude_pattern is None or exclude_pattern == []:
        return False
    return object_in_path(exclude_pattern, path)
