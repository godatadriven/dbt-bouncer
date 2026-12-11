"""Fast artifact parser using pydantic_core JSON + lightweight proxy classes.

Bypasses heavy Pydantic validation by wrapping raw JSON dicts in proxy
objects that support attribute access, .value (Pydantic enum compat),
and dict/list operations.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, NamedTuple

from dbt_bouncer import json_utils
from dbt_bouncer.artifact_parsers.info_schema import InfoSchema, info_schema_dir
from dbt_bouncer.exceptions import DbtBouncerArtifactError
from dbt_bouncer.utils import clean_path_str, get_package_version_number

if TYPE_CHECKING:
    from pathlib import Path

    from dbt_bouncer.configuration_file.parser import DbtBouncerConfBase


class ProxyStr(str):
    """String subclass with .value for Pydantic enum compatibility."""

    @property
    def value(self) -> str:
        """The string value (mimics Pydantic enum .value access).

        Returns:
            str: The underlying string value.

        """
        return str(self)


class DictProxy(dict):
    """Dict subclass with attribute access and lazy proxy wrapping."""

    def __getattr__(self, name: str) -> Any:
        """Look up *name* as a dict key, falling back to underscore-stripped alias.

        Missing keys return ``None`` to match the Pydantic default behaviour
        where optional fields default to ``None``.

        Returns:
            Any: Proxy-wrapped value, or ``None`` if the key is absent.

        """
        try:
            return _wrap_value(dict.__getitem__(self, name))
        except KeyError:
            # Trailing underscore alias (e.g. schema_ -> schema)
            stripped = name.rstrip("_")
            if stripped != name:
                try:
                    return _wrap_value(dict.__getitem__(self, stripped))
                except KeyError:
                    pass
        # Missing keys return None (matches Pydantic optional field defaults)
        return None

    def __getitem__(self, key: Any) -> Any:
        """Return a proxy-wrapped value for *key*.

        Returns:
            Any: Proxy-wrapped value.

        """
        return _wrap_value(dict.__getitem__(self, key))

    def items(self) -> Any:
        """Yield (key, wrapped_value) pairs.

        Yields:
            tuple[str, Any]: Key and proxy-wrapped value.

        """
        for k, v in dict.items(self):
            yield k, _wrap_value(v)

    def values(self) -> Any:
        """Yield proxy-wrapped values.

        Yields:
            Any: Proxy-wrapped value.

        """
        for v in dict.values(self):
            yield _wrap_value(v)

    def get(self, key: Any, default: Any = None) -> Any:
        """Get a wrapped value by key, or *default* if missing.

        Returns:
            Any: Proxy-wrapped value or *default*.

        """
        try:
            return _wrap_value(dict.__getitem__(self, key))
        except KeyError:
            return default


class ListProxy(list):
    """List subclass with lazy proxy wrapping of elements."""

    def __getitem__(self, key: Any) -> Any:  # type: ignore[invalid-method-override]
        """Return proxy-wrapped element(s) at *key*.

        Returns:
            Any: Proxy-wrapped element or list of elements.

        """
        val = list.__getitem__(self, key)
        if isinstance(key, slice):
            return [_wrap_value(v) for v in val]
        return _wrap_value(val)

    def __iter__(self) -> Any:
        """Yield proxy-wrapped elements.

        Yields:
            Any: Proxy-wrapped element.

        """
        for item in list.__iter__(self):
            yield _wrap_value(item)


# Exact-type dispatch table for `_wrap_value`. JSON decoding only produces plain
# `dict`/`list`/`str` (plus primitives), and the proxy classes are deliberately
# absent, so an already-wrapped value falls straight through.
_WRAPPERS: dict[type, Any] = {dict: DictProxy, list: ListProxy, str: ProxyStr}


def _wrap_value(value: Any) -> Any:
    """Wrap dicts/lists in proxies, strings in ProxyStr. Primitives pass through.

    This is the hottest function in the codebase -- hundreds of thousands of calls
    per run -- so it dispatches on the value's exact type: one dict lookup instead
    of up to six ``isinstance`` calls.

    Returns:
        Any: Proxy-wrapped value or primitive as-is.

    """
    wrapper = _WRAPPERS.get(value.__class__)
    return value if wrapper is None else wrapper(value)


def _make_wrapper(
    unique_id: str, original_file_path: str, **kwargs: Any
) -> SimpleNamespace:
    """Create a lightweight resource wrapper compatible with DbtBouncer* wrappers.

    Returns:
        SimpleNamespace: Wrapper with unique_id, original_file_path, and resource attrs.

    """
    return SimpleNamespace(
        original_file_path=original_file_path,
        unique_id=unique_id,
        **kwargs,
    )


def wrap_dict(data: dict[str, Any]) -> DictProxy:
    """Wrap a plain dict as a DictProxy with attribute access.

    Returns:
        DictProxy: The wrapped dict with attribute access support.

    """
    return DictProxy(data)


class ParsedArtifacts(NamedTuple):
    """Parsed dbt artifacts returned by :func:`parse_dbt_artifacts`."""

    manifest_obj: SimpleNamespace
    exposures: list[DictProxy]
    macros: list[DictProxy]
    models: list[SimpleNamespace]
    seeds: list[SimpleNamespace]
    semantic_models: list[SimpleNamespace]
    snapshots: list[SimpleNamespace]
    sources: list[SimpleNamespace]
    tests: list[SimpleNamespace]
    unit_tests: list[DictProxy]
    catalog_nodes: list[SimpleNamespace]
    catalog_sources: list[SimpleNamespace]
    info_schema: InfoSchema | None
    run_results: list[SimpleNamespace]


def _load_json_artifact(path: Path) -> dict[str, Any]:
    """Read and decode a dbt JSON artifact.

    Returns:
        dict[str, Any]: The decoded artifact.

    Raises:
        DbtBouncerArtifactError: If the file cannot be read, is not valid JSON
            (e.g. truncated by an interrupted dbt run), or is not a JSON object.

    """
    try:
        data = json_utils.loads(path.read_bytes())
    except (OSError, ValueError) as e:
        raise DbtBouncerArtifactError(
            f"Could not read `{path}`: {e}. The file may be truncated or corrupt; regenerate it with dbt."
        ) from e
    if not isinstance(data, dict):
        raise DbtBouncerArtifactError(
            f"`{path}` is not a dbt artifact: expected a JSON object, got {type(data).__name__}."
        )
    return data


def parse_dbt_artifacts(
    bouncer_config: DbtBouncerConfBase,
    dbt_artifacts_dir: Path,
) -> ParsedArtifacts:
    """Parse all dbt artifacts using pydantic_core JSON + proxy, bypassing Pydantic validation.

    Returns:
        ParsedArtifacts: Named tuple of lightweight proxy objects.

    Raises:
        DbtBouncerArtifactError: If the dbt version is below the minimum supported
            version, or a required artifact file does not exist, cannot be
            decoded, or lacks the manifest's `metadata.dbt_version`.

    """
    # --- Manifest ---
    manifest_path = dbt_artifacts_dir / "manifest.json"
    if not manifest_path.exists():
        raise DbtBouncerArtifactError(f"No manifest.json found at {manifest_path}.")

    manifest_dict = _load_json_artifact(manifest_path)

    dbt_version = (manifest_dict.get("metadata") or {}).get("dbt_version")
    if not isinstance(dbt_version, str):
        raise DbtBouncerArtifactError(
            f"`{manifest_path}` has no `metadata.dbt_version`, so it is not a dbt manifest."
        )
    try:
        dbt_version_number = get_package_version_number(dbt_version)
    except ValueError as e:  # `packaging.version.InvalidVersion` is a ValueError.
        raise DbtBouncerArtifactError(
            f"`{manifest_path}` has a `metadata.dbt_version` that is not a version "
            f"number: `{dbt_version}`."
        ) from e
    if not dbt_version_number >= get_package_version_number("1.10.0"):
        raise DbtBouncerArtifactError(
            f"The supplied `manifest.json` was generated with dbt version {dbt_version}, "
            "this is below the minimum supported version of 1.10.0."
        )

    manifest_proxy = DictProxy(manifest_dict)
    manifest_obj = SimpleNamespace(manifest=manifest_proxy)

    target_package = (
        bouncer_config.package_name or manifest_dict["metadata"]["project_name"]
    )

    # Extract resources from manifest
    project_exposures: list[DictProxy] = [
        DictProxy(v)
        for _, v in manifest_dict.get("exposures", {}).items()
        if v.get("package_name") == target_package
    ]

    project_macros: list[DictProxy] = [
        DictProxy(v)
        for _, v in manifest_dict.get("macros", {}).items()
        if v.get("package_name") == target_package
    ]

    project_models: list[SimpleNamespace] = []
    project_seeds: list[SimpleNamespace] = []
    project_snapshots: list[SimpleNamespace] = []
    project_tests: list[SimpleNamespace] = []

    for k, v in manifest_dict.get("nodes", {}).items():
        if v.get("package_name") != target_package:
            continue
        ofp = clean_path_str(v.get("original_file_path", ""))
        match v.get("resource_type"):
            case "model":
                project_models.append(
                    _make_wrapper(
                        unique_id=k, original_file_path=ofp, model=DictProxy(v)
                    )
                )
            case "seed":
                project_seeds.append(
                    _make_wrapper(
                        unique_id=k, original_file_path=ofp, seed=DictProxy(v)
                    )
                )
            case "snapshot":
                project_snapshots.append(
                    _make_wrapper(
                        unique_id=k, original_file_path=ofp, snapshot=DictProxy(v)
                    )
                )
            case "test":
                project_tests.append(
                    _make_wrapper(
                        unique_id=k, original_file_path=ofp, test=DictProxy(v)
                    )
                )

    project_semantic_models: list[SimpleNamespace] = [
        _make_wrapper(
            unique_id=k,
            original_file_path=clean_path_str(v.get("original_file_path", "")),
            semantic_model=DictProxy(v),
        )
        for k, v in manifest_dict.get("semantic_models", {}).items()
        if v.get("package_name") == target_package
    ]

    project_sources: list[SimpleNamespace] = [
        _make_wrapper(
            unique_id=k,
            original_file_path=clean_path_str(v.get("original_file_path", "")),
            source=DictProxy(v),
        )
        for k, v in manifest_dict.get("sources", {}).items()
        if v.get("package_name") == target_package
    ]

    # Unit tests
    project_unit_tests: list[DictProxy] = [
        DictProxy(v)
        for _, v in manifest_dict.get("unit_tests", {}).items()
        if v.get("package_name") == target_package
    ]

    # --- Catalog ---
    if (
        hasattr(bouncer_config, "catalog_checks")
        and bouncer_config.catalog_checks != []
    ):
        catalog_path = dbt_artifacts_dir / "catalog.json"
        if not catalog_path.exists():
            # dbt 2.0 removed `--write-catalog` from `dbt build`, so a pipeline that
            # only runs `dbt build` now reaches this branch. Name the commands that do
            # write a catalog rather than only reporting the missing path.
            raise DbtBouncerArtifactError(
                f"No catalog.json found at {catalog_path}. "
                "Generate one with `dbt compile --write-catalog` on dbt 2.0, or with "
                "`dbt docs generate` on dbt 1.x. On dbt 2.0 the Apache-2.0 `dbt-oss` "
                "distribution writes no catalog.json; use the `dbt` distribution."
            )

        catalog_dict = _load_json_artifact(catalog_path)
        catalog_nodes_raw = catalog_dict.get("nodes") or {}
        catalog_sources_raw = catalog_dict.get("sources") or {}
        if not catalog_nodes_raw and not catalog_sources_raw:
            raise DbtBouncerArtifactError(
                f"`{catalog_path}` contains 0 nodes and 0 sources. "
                "Introspection requires models to be built before generating the catalog "
                "(e.g. `dbt build` before `dbt compile --write-catalog` on dbt 2.0, or before "
                "`dbt docs generate` on dbt 1.x)."
            )

        nodes_dict = manifest_dict.get("nodes", {})
        sources_dict = manifest_dict.get("sources", {})

        project_catalog_nodes: list[SimpleNamespace] = [
            _make_wrapper(
                unique_id=k,
                original_file_path=clean_path_str(nodes_dict[k]["original_file_path"])
                if k in nodes_dict
                else "",
                catalog_node=DictProxy(v),
            )
            for k, v in catalog_dict.get("nodes", {}).items()
            if k.split(".")[1] == target_package
        ]
        project_catalog_sources: list[SimpleNamespace] = [
            _make_wrapper(
                unique_id=k,
                original_file_path=clean_path_str(sources_dict[k]["original_file_path"])
                if k in sources_dict
                else "",
                catalog_source=DictProxy(v),
            )
            for k, v in catalog_dict.get("sources", {}).items()
            if k.split(".")[1] == target_package
        ]
    else:
        project_catalog_nodes = []
        project_catalog_sources = []

    # --- Run Results ---
    if (
        hasattr(bouncer_config, "run_results_checks")
        and bouncer_config.run_results_checks != []
    ):
        rr_path = dbt_artifacts_dir / "run_results.json"
        if not rr_path.exists():
            raise DbtBouncerArtifactError(f"No run_results.json found at {rr_path}.")

        rr_dict = _load_json_artifact(rr_path)
        nodes_dict = manifest_dict.get("nodes", {})
        exposures_dict = manifest_dict.get("exposures", {})
        unit_tests_dict = manifest_dict.get("unit_tests", {})

        project_run_results: list[SimpleNamespace] = []
        for r in rr_dict.get("results", []):
            uid = r.get("unique_id", "")
            if uid.split(".")[1] != target_package:
                continue
            # Resolve original_file_path from manifest
            if uid in nodes_dict:
                ofp = clean_path_str(nodes_dict[uid].get("original_file_path", ""))
            elif uid.startswith("exposure.") and uid in exposures_dict:
                ofp = clean_path_str(exposures_dict[uid].get("original_file_path", ""))
            elif uid in unit_tests_dict:
                ofp = clean_path_str(unit_tests_dict[uid].get("original_file_path", ""))
            else:
                ofp = ""
            project_run_results.append(
                _make_wrapper(
                    unique_id=uid,
                    original_file_path=ofp,
                    run_result=DictProxy(r),
                )
            )
    else:
        project_run_results = []

    # --- Information Schema (dbt 2.0+) ---
    info_schema: InfoSchema | None = None
    if (
        hasattr(bouncer_config, "info_schema_checks")
        and bouncer_config.info_schema_checks != []
    ):
        info_schema = InfoSchema.from_directory(info_schema_dir(dbt_artifacts_dir))

    # Log parsed counts
    _log_artifact_summary(
        bouncer_config=bouncer_config,
        target_package=target_package,
        project_exposures=project_exposures,
        project_macros=project_macros,
        project_models=project_models,
        project_seeds=project_seeds,
        project_semantic_models=project_semantic_models,
        project_snapshots=project_snapshots,
        project_sources=project_sources,
        project_tests=project_tests,
        project_unit_tests=project_unit_tests,
        project_catalog_nodes=project_catalog_nodes,
        project_catalog_sources=project_catalog_sources,
        info_schema=info_schema,
        project_run_results=project_run_results,
    )

    return ParsedArtifacts(
        manifest_obj=manifest_obj,
        exposures=project_exposures,
        macros=project_macros,
        models=project_models,
        seeds=project_seeds,
        semantic_models=project_semantic_models,
        snapshots=project_snapshots,
        sources=project_sources,
        tests=project_tests,
        unit_tests=project_unit_tests,
        catalog_nodes=project_catalog_nodes,
        catalog_sources=project_catalog_sources,
        info_schema=info_schema,
        run_results=project_run_results,
    )


def _log_artifact_summary(
    bouncer_config: DbtBouncerConfBase,
    target_package: str,
    project_exposures: list[Any],
    project_macros: list[Any],
    project_models: list[Any],
    project_seeds: list[Any],
    project_semantic_models: list[Any],
    project_snapshots: list[Any],
    project_sources: list[Any],
    project_tests: list[Any],
    project_unit_tests: list[Any],
    project_catalog_nodes: list[Any],
    project_catalog_sources: list[Any],
    info_schema: InfoSchema | None,
    project_run_results: list[Any],
) -> None:
    """Log a summary table of parsed artifacts."""
    from rich import box
    from rich.console import Console
    from rich.table import Table

    table = Table(
        title=f"[bold cyan]Parsed artifacts for '{target_package}'[/bold cyan]",
        show_header=True,
        header_style="bold cyan",
        box=box.ROUNDED,
        border_style="cyan",
    )
    table.add_column("Artifact", justify="left", style="dim")
    table.add_column("Category", justify="left", style="bright_white")
    table.add_column("Count", justify="right", style="bold green")

    table.add_row("manifest.json", "Exposures", str(len(project_exposures)))
    table.add_row("", "Macros", str(len(project_macros)))
    table.add_row("", "Nodes", str(len(project_models)))
    table.add_row("", "Seeds", str(len(project_seeds)))
    table.add_row("", "Semantic Models", str(len(project_semantic_models)))
    table.add_row("", "Snapshots", str(len(project_snapshots)))
    table.add_row("", "Sources", str(len(project_sources)))
    table.add_row("", "Tests", str(len(project_tests)))
    table.add_row("", "Unit Tests", str(len(project_unit_tests)))

    if (
        hasattr(bouncer_config, "catalog_checks")
        and bouncer_config.catalog_checks != []
    ):
        table.add_row("catalog.json", "Nodes", str(len(project_catalog_nodes)))
        table.add_row("", "Sources", str(len(project_catalog_sources)))

    if info_schema is not None:
        table.add_row("info_schema/v1", "Tables", str(len(info_schema.table_files)))

    if (
        hasattr(bouncer_config, "run_results_checks")
        and bouncer_config.run_results_checks != []
    ):
        table.add_row("run_results.json", "Results", str(len(project_run_results)))

    Console().print(table)
