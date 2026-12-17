"""Unit tests for artifact parsing module."""

import re
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from dbt_bouncer import json_utils
from dbt_bouncer.artifact_parsers.parser import (
    DictProxy,
    ListProxy,
    ProxyStr,
    _wrap_value,
    parse_dbt_artifacts,
    wrap_dict,
)
from dbt_bouncer.exceptions import DbtBouncerArtifactError


# Covers the full span of supported artifact formats: the two frozen fixtures that
# are no longer rebuilt (dbt_110, dbt_111) through to the actively built ones
# (dbt_112, dbt_20). The frozen ones guard against a parser change silently
# breaking older manifests, which nothing else would catch.
@pytest.fixture(
    params=["dbt_110", "dbt_111", "dbt_112", "dbt_20"],
    ids=["dbt_core_110", "dbt_core_111", "dbt_core_112", "dbt_20"],
)
def dbt_artifacts_dir(request) -> Path:
    return Path(f"tests/fixtures/{request.param}/target")


def test_parse_manifest_artifact_table_output(capsys, dbt_artifacts_dir):
    """Test that parse_dbt_artifacts outputs a table format."""
    # Load a test manifest
    bouncer_config = MagicMock()
    bouncer_config.package_name = "dbt_bouncer_test_project"
    bouncer_config.catalog_checks = []
    bouncer_config.info_schema_checks = []
    bouncer_config.run_results_checks = []

    # Parse all artifacts (this will trigger the table print in parser.py)
    parse_dbt_artifacts(bouncer_config, dbt_artifacts_dir)

    out = capsys.readouterr().out

    # Check that the output contains the table header and title
    assert "Parsed artifacts" in out
    assert "Category" in out
    assert "Count" in out

    # Check that the output contains expected categories
    assert "Exposures" in out
    assert "Macros" in out
    assert "Nodes" in out
    assert "Seeds" in out
    assert "Semantic Models" in out
    assert "Snapshots" in out
    assert "Sources" in out
    assert "Tests" in out
    assert "Unit Tests" in out


def test_parse_manifest_artifact_table_format(capsys, dbt_artifacts_dir):
    """Test that the table format is properly structured."""
    # Load a test manifest
    bouncer_config = MagicMock()
    bouncer_config.package_name = "dbt_bouncer_test_project"
    bouncer_config.catalog_checks = []
    bouncer_config.info_schema_checks = []
    bouncer_config.run_results_checks = []

    # Parse all artifacts
    parse_dbt_artifacts(bouncer_config, dbt_artifacts_dir)

    out = capsys.readouterr().out

    # Check that it contains table separators (Unicode or ASCII fallback)
    assert "---" in out or "━" in out or "─" in out

    # Check that counts are present and numeric. Rich may render the column
    # separator as either "│" (Unicode) or "|" (ASCII fallback on legacy
    # Windows consoles), so accept either.
    category_lines = re.findall(
        r"(Exposures|Macros|Nodes|Seeds|Semantic Models|Snapshots|Sources|Tests|Unit Tests).*?[│|]\s+(\d+)",
        out,
    )
    assert len(category_lines) == 9, (
        f"Expected 9 categories, found {len(category_lines)}"
    )

    # Verify all counts are numeric
    for category, count in category_lines:
        assert count.isdigit(), f"Count for {category} is not numeric: {count}"


def test_parse_missing_catalog_names_the_generating_commands(tmp_path):
    """A missing catalog.json must tell the user which dbt command writes one."""
    manifest = Path("tests/fixtures/dbt_20/target/manifest.json")
    (tmp_path / "manifest.json").write_bytes(manifest.read_bytes())

    bouncer_config = MagicMock()
    bouncer_config.package_name = "dbt_bouncer_test_project"
    bouncer_config.catalog_checks = [MagicMock()]
    bouncer_config.info_schema_checks = []
    bouncer_config.run_results_checks = []

    with pytest.raises(DbtBouncerArtifactError) as excinfo:
        parse_dbt_artifacts(bouncer_config, tmp_path)

    message = str(excinfo.value)
    assert "No catalog.json found" in message
    # dbt 2.0 moved --write-catalog off `dbt build`, so the remedy differs per line.
    assert "dbt compile --write-catalog" in message
    assert "dbt docs generate" in message
    assert "dbt-oss" in message


def test_parse_empty_catalog_raises_artifact_error(tmp_path):
    """An empty catalog.json (0 nodes, 0 sources) raises an artifact error."""
    manifest = Path("tests/fixtures/dbt_20/target/manifest.json")
    (tmp_path / "manifest.json").write_bytes(manifest.read_bytes())
    (tmp_path / "catalog.json").write_bytes(b'{"nodes": {}, "sources": {}}')

    bouncer_config = MagicMock()
    bouncer_config.package_name = "dbt_bouncer_test_project"
    bouncer_config.catalog_checks = [MagicMock()]
    bouncer_config.info_schema_checks = []
    bouncer_config.run_results_checks = []

    with pytest.raises(DbtBouncerArtifactError) as excinfo:
        parse_dbt_artifacts(bouncer_config, tmp_path)

    message = str(excinfo.value)
    assert "contains 0 nodes and 0 sources" in message
    assert "dbt compile --write-catalog" in message
    assert "dbt docs generate" in message


def _run_results_bouncer_config() -> MagicMock:
    """Return a config mock that only requests run results checks.

    Returns:
        MagicMock: The bouncer config.

    """
    bouncer_config = MagicMock()
    bouncer_config.package_name = "my_project"
    bouncer_config.catalog_checks = []
    bouncer_config.info_schema_checks = []
    bouncer_config.run_results_checks = [MagicMock()]
    return bouncer_config


def _write_minimal_manifest(directory: Path) -> None:
    """Write a manifest with one exposure and one unit test in `my_project`."""
    (directory / "manifest.json").write_bytes(
        json_utils.dumps(
            {
                "exposures": {
                    "exposure.my_project.dashboard": {
                        "original_file_path": "models/exposures.yml",
                        "package_name": "my_project",
                    },
                },
                "metadata": {"dbt_version": "1.10.0", "project_name": "my_project"},
                "unit_tests": {
                    "unit_test.my_project.orders.test_orders": {
                        "original_file_path": "models/orders.yml",
                        "package_name": "my_project",
                    },
                },
            }
        )
    )


def test_parse_missing_run_results_raises_artifact_error(tmp_path):
    """Requesting run results checks without a run_results.json raises an artifact error."""
    _write_minimal_manifest(tmp_path)

    with pytest.raises(DbtBouncerArtifactError, match=r"No run_results\.json found"):
        parse_dbt_artifacts(_run_results_bouncer_config(), tmp_path)


def test_parse_run_results_resolves_file_paths_per_resource_type(tmp_path):
    """Run results resolve paths from exposures and unit tests, and skip other packages."""
    _write_minimal_manifest(tmp_path)
    (tmp_path / "run_results.json").write_bytes(
        json_utils.dumps(
            {
                "results": [
                    {"unique_id": "exposure.my_project.dashboard"},
                    {"unique_id": "model.other_project.orders"},
                    {"unique_id": "test.my_project.not_in_manifest"},
                    {"unique_id": "unit_test.my_project.orders.test_orders"},
                ]
            }
        )
    )

    parsed = parse_dbt_artifacts(_run_results_bouncer_config(), tmp_path)

    assert {r.unique_id: r.original_file_path for r in parsed.run_results} == {
        "exposure.my_project.dashboard": "models/exposures.yml",
        "test.my_project.not_in_manifest": "",
        "unit_test.my_project.orders.test_orders": "models/orders.yml",
    }


def _manifest_with_group_owner(owner: dict) -> dict:
    """Return the test project's manifest with a single group using `owner`.

    Args:
        owner: The `owner` mapping to attach to the group.

    Returns:
        The manifest dict, ready for `wrap_dict`.

    """
    manifest = json_utils.loads(Path("dbt_project/target/manifest.json").read_bytes())
    manifest["groups"] = {
        "group.dbt_bouncer_test_project.analytics_engineering": {
            "name": "analytics_engineering",
            "resource_type": "group",
            "package_name": "dbt_bouncer_test_project",
            "path": "models/",
            "original_file_path": "models/schema.yml",
            "unique_id": "group.dbt_bouncer_test_project.analytics_engineering",
            "owner": owner,
        }
    }
    return manifest


@pytest.mark.parametrize(
    ("email", "expected"),
    [
        (
            ["user1@example.com", "user2@example.com", "user3@example.com"],
            ["user1@example.com", "user2@example.com", "user3@example.com"],
        ),
        ("single@example.com", "single@example.com"),
    ],
    ids=["list", "string"],
)
def test_group_owner_email_accepts_list_or_string(email, expected):
    """A group owner email parses whether the manifest holds a list or a string."""
    manifest = _manifest_with_group_owner(
        {"name": "Analytics Engineering Team", "email": email}
    )

    parsed_manifest = wrap_dict(manifest)

    assert (
        parsed_manifest.groups[
            "group.dbt_bouncer_test_project.analytics_engineering"
        ].owner.email
        == expected
    )


def _bouncer_config(*, catalog: bool = False, run_results: bool = False):
    bouncer_config = MagicMock()
    bouncer_config.package_name = "dbt_bouncer_test_project"
    bouncer_config.catalog_checks = [MagicMock()] if catalog else []
    bouncer_config.info_schema_checks = []
    bouncer_config.run_results_checks = [MagicMock()] if run_results else []
    return bouncer_config


@pytest.mark.parametrize(
    ("contents", "match"),
    [
        pytest.param(b'{"metadata": {"dbt_ver', "may be truncated", id="truncated"),
        pytest.param(b"", "may be truncated", id="empty"),
        pytest.param(b"[1, 2]", "expected a JSON object, got list", id="not_object"),
        pytest.param(b"{}", "no `metadata.dbt_version`", id="no_metadata"),
        pytest.param(
            b'{"metadata": {"dbt_version": "garbage"}}',
            "not a version number: `garbage`",
            id="unparseable_version",
        ),
    ],
)
def test_parse_unusable_manifest_raises_artifact_error(tmp_path, contents, match):
    """A corrupt manifest is an artifact error (exit 3), not a traceback."""
    (tmp_path / "manifest.json").write_bytes(contents)

    with pytest.raises(DbtBouncerArtifactError, match=match):
        parse_dbt_artifacts(_bouncer_config(), tmp_path)


@pytest.mark.parametrize(
    ("file_name", "flags"),
    [
        pytest.param("catalog.json", {"catalog": True}, id="catalog"),
        pytest.param("run_results.json", {"run_results": True}, id="run_results"),
    ],
)
def test_parse_truncated_secondary_artifact_raises_artifact_error(
    tmp_path, file_name, flags
):
    """Catalog and run results are decoded with the same guard as the manifest."""
    manifest = Path("tests/fixtures/dbt_112/target/manifest.json")
    (tmp_path / "manifest.json").write_bytes(manifest.read_bytes())
    (tmp_path / file_name).write_bytes(b'{"nodes": {')

    with pytest.raises(DbtBouncerArtifactError, match=re.escape(file_name)):
        parse_dbt_artifacts(_bouncer_config(**flags), tmp_path)


_JSON_KEY = st.from_regex(r"[a-z][a-z0-9_]{0,10}", fullmatch=True)
_JSON_LEAF = (
    st.none()
    | st.booleans()
    | st.integers(min_value=-1000, max_value=1000)
    | st.text(max_size=15)
)
_JSON_VALUE = st.recursive(
    _JSON_LEAF,
    lambda children: (
        st.lists(children, max_size=4)
        | st.dictionaries(_JSON_KEY, children, max_size=4)
    ),
    max_leaves=15,
)


class TestProxyProperties:
    """Property-based tests for DictProxy, ListProxy, ProxyStr, and _wrap_value."""

    @settings(max_examples=50)
    @given(val=_JSON_VALUE)
    def test_wrap_value_idempotence_and_proxy_types(self, val):
        """_wrap_value is idempotent and wraps dict/list/str into their exact proxy subclasses."""
        wrapped = _wrap_value(val)
        wrapped_twice = _wrap_value(wrapped)
        assert wrapped_twice == wrapped
        assert type(wrapped_twice) is type(wrapped)

        match val:
            case dict():
                assert isinstance(wrapped, DictProxy)
            case list():
                assert isinstance(wrapped, ListProxy)
                assert list(wrapped) == val
                assert wrapped[:] == val
                for idx, expected_item in enumerate(val):
                    assert wrapped[idx] == expected_item
                if val:
                    assert wrapped[-1] == val[-1]
            case str():
                assert isinstance(wrapped, ProxyStr)
                assert wrapped.value == val == str(wrapped)

    @settings(max_examples=50)
    @given(d=st.dictionaries(_JSON_KEY, _JSON_VALUE, max_size=6))
    def test_dict_proxy_mapping_equivalence_and_attribute_access(self, d):
        """DictProxy preserves mapping semantics, attribute access, and trailing-underscore aliases."""
        proxy = wrap_dict(d)
        assert len(proxy) == len(d)
        assert list(proxy.keys()) == list(d.keys())
        assert dict(proxy.items()) == d
        assert list(proxy.values()) == list(d.values())

        for k, v in d.items():
            assert proxy[k] == v
            assert proxy.get(k) == v
            if isinstance(v, str):
                assert isinstance(proxy[k], ProxyStr)
                assert proxy[k].value == v
            if not hasattr(DictProxy, k):
                assert getattr(proxy, k) == v
                alias = f"{k}_"
                if (
                    not k.endswith("_")
                    and alias not in d
                    and not hasattr(DictProxy, alias)
                ):
                    assert getattr(proxy, alias) == v

        assert proxy.__getattr__("__definitely_absent_key__") is None
        assert proxy.get("__definitely_absent_key__", "fallback") == "fallback"


def test_parse_catalog_filters_nodes_on_package_segment(tmp_path):
    """Versioned models are kept, and another package's nodes are dropped.

    A versioned unique_id is `model.<package>.<name>.v<N>`, so the package is
    the second segment, not the second-to-last.
    """
    target_dir = Path("dbt_project") / "target"
    (tmp_path / "manifest.json").write_bytes(
        (target_dir / "manifest.json").read_bytes()
    )
    catalog = json_utils.loads((target_dir / "catalog.json").read_bytes())
    versioned_id = "model.dbt_bouncer_test_project.customers.v1"
    assert versioned_id in catalog["nodes"]
    # A versioned model in another package, named after this project.
    foreign_id = "model.other_package.dbt_bouncer_test_project.v1"
    catalog["nodes"][foreign_id] = catalog["nodes"][versioned_id]
    (tmp_path / "catalog.json").write_bytes(json_utils.dumps(catalog))

    parsed = parse_dbt_artifacts(_bouncer_config(catalog=True), tmp_path)

    unique_ids = {node.unique_id for node in parsed.catalog_nodes}
    assert versioned_id in unique_ids
    assert foreign_id not in unique_ids
    assert len(unique_ids) == len(catalog["nodes"]) - 1
