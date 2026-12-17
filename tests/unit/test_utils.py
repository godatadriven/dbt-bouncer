import os
from types import ModuleType, SimpleNamespace
from typing import Any, Literal
from unittest import mock
from unittest.mock import MagicMock, patch

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from dbt_bouncer.check_framework.base import BaseCheck
from dbt_bouncer.enums import Criteria
from dbt_bouncer.exceptions import DbtBouncerConfigError
from dbt_bouncer.utils import (
    _ESCAPED_SEPARATOR,
    _SEPARATOR,
    clean_path_str,
    create_github_comment_file,
    find_meta_keys_criteria_failure,
    find_missing_meta_keys,
    flatten,
    get_clean_model_name,
    get_model_for_catalog_node,
    get_package_version_number,
    make_markdown_table,
    object_excluded_by_path,
    object_in_path,
)


def test_create_github_comment_file(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)

    with mock.patch.dict(os.environ, clear=True):
        failed_checks = [
            ["check_model_description_populated", "models/a.sql", "error", "message_1"],
            ["check_model_description_populated", "models/b.sql", "warn", "message_2"],
        ]
        create_github_comment_file(failed_checks, show_all_failures=False)
        assert (
            (tmp_path / "github-comment.md").read_text()
            == "## **Failed `dbt-bouncer`** checks\n\n\n| Check name | File | Severity | Failure message |\n| :--- | :--- | :--- | :--- |\n| check_model_description_populated | models/a.sql | error | message_1 |\n| check_model_description_populated | models/b.sql | warn | message_2 |\n\n\nSent from this [GitHub Action workflow run](https://github.com/None/actions/runs/None)."
        )


def test_create_github_comment_file_show_all_failures_false(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)

    with mock.patch.dict(os.environ, clear=True):
        failed_checks = [
            [
                "check_model_description_populated",
                f"models/m_{i}.sql",
                "error",
                f"message_{i}",
            ]
            for i in range(1, 31)
        ]
        create_github_comment_file(failed_checks, show_all_failures=False)
        assert len((tmp_path / "github-comment.md").read_text().split("\n")) == 35


def test_create_github_comment_file_show_all_failures_true(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)

    with mock.patch.dict(os.environ, clear=True):
        failed_checks = [
            [
                "check_model_description_populated",
                f"models/m_{i}.sql",
                "error",
                f"message_{i}",
            ]
            for i in range(1, 31)
        ]
        create_github_comment_file(failed_checks, show_all_failures=True)
        assert len((tmp_path / "github-comment.md").read_text().split("\n")) == 38


def test_create_github_comment_file_in_github_actions(monkeypatch, tmp_path):
    """On a GitHub runner the comment is still written to the working directory."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("GITHUB_REPOSITORY", "owner/repo")
    monkeypatch.setenv("GITHUB_RUN_ID", "123")

    create_github_comment_file(
        [["check_model_description_populated", "models/a.sql", "error", "message_1"]],
        show_all_failures=False,
    )

    written = (tmp_path / "github-comment.md").read_text()
    assert "https://github.com/owner/repo/actions/runs/123" in written


def test_create_github_comment_file_escapes_pipes_and_newlines(monkeypatch, tmp_path):
    """A pipe or newline in a cell does not break the markdown table row."""
    monkeypatch.chdir(tmp_path)

    create_github_comment_file(
        [
            [
                "check_model_names",
                "models/a.sql",
                "error",
                "Must match `^(stg|int)_`.\nSee docs.",
            ]
        ],
        show_all_failures=False,
    )

    written = (tmp_path / "github-comment.md").read_text()
    assert (
        "| check_model_names | models/a.sql | error | Must match `^(stg\\|int)_`. See docs. |"
        in written
    )


def test_compile_pattern_invalid_regex_names_the_pattern():
    """An invalid regex re-raises with the offending pattern in the message."""
    import re

    from dbt_bouncer.utils import compile_pattern

    with pytest.raises(re.error, match=r"Invalid regex pattern '\(unclosed'"):
        compile_pattern("(unclosed")


@pytest.mark.parametrize(
    ("unique_id", "expected_model_name"),
    [
        ("model.my_project.my_model", "my_model"),
        ("model.my_project.my_model.v1", "my_model_v1"),
    ],
)
def test_get_clean_model_name(unique_id, expected_model_name):
    assert get_clean_model_name(unique_id) == expected_model_name


@pytest.mark.parametrize(
    ("catalog_unique_id", "models_by_id", "expected_unique_id"),
    [
        # Catalog node resolves to a model.
        (
            "model.my_project.my_model",
            {
                "model.my_project.my_model": SimpleNamespace(
                    unique_id="model.my_project.my_model", resource_type="model"
                )
            },
            "model.my_project.my_model",
        ),
        # Catalog node has no matching entry.
        (
            "model.my_project.missing",
            {
                "model.my_project.my_model": SimpleNamespace(
                    unique_id="model.my_project.my_model", resource_type="model"
                )
            },
            None,
        ),
        # Matching entry exists but is not a model (e.g. a seed).
        (
            "seed.my_project.my_seed",
            {
                "seed.my_project.my_seed": SimpleNamespace(
                    unique_id="seed.my_project.my_seed", resource_type="seed"
                )
            },
            None,
        ),
        # Empty lookup dict resolves to None.
        (
            "model.my_project.my_model",
            {},
            None,
        ),
    ],
)
def test_get_model_for_catalog_node(
    catalog_unique_id, models_by_id, expected_unique_id
):
    catalog_node = SimpleNamespace(unique_id=catalog_unique_id)
    result = get_model_for_catalog_node(catalog_node, models_by_id)
    if expected_unique_id is None:
        assert result is None
    else:
        assert result is not None
        assert result.unique_id == expected_unique_id


@pytest.mark.parametrize(
    ("data_in", "data_out"),
    [
        (
            {"a": 1, "b": 2},
            {">>a": 1, ">>b": 2},
        ),
        (
            {"a": 1, "b": {"c": 3, "d": 4}},
            {">>a": 1, ">>b>c": 3, ">>b>d": 4},
        ),
        (
            {"a": 1, "b": [{"c": 3, "d": 4}]},
            {">>a": 1, ">>b>0>c": 3, ">>b>0>d": 4},
        ),
    ],
)
def test_flatten(data_in, data_out):
    assert flatten(data_in) == data_out


@pytest.mark.parametrize(
    ("meta_config", "required_keys", "expected_missing"),
    [
        # Plain key presence / absence.
        ({"owner": "Bob"}, ["owner"], []),
        ({}, ["owner"], ["owner"]),
        # A key present with any value (including falsy ones) counts as present:
        # presence, not truthiness, is what matters.
        ({"owner": None}, ["owner"], []),
        ({"owner": ""}, ["owner"], []),
        ({"owner": []}, ["owner"], []),
        ({"owner": {}}, ["owner"], []),
        ({"owner": {"name": "Bob"}}, ["owner"], []),
        ({"owner": list(range(11))}, ["owner"], []),
        # A digit-only key name is matched literally (previously the list-index
        # stripping regex mangled it).
        ({"2023": "v"}, ["2023"], []),
        # A key whose name contains the path separator is matched literally
        # (previously escaping was asymmetric between the two sides).
        ({"env>prod": "v"}, ["env>prod"], []),
        # A non-dict config (e.g. absent meta -> None) is treated as empty
        # rather than raising.
        (None, ["owner"], ["owner"]),
        # Nested requirements.
        (
            {"name": {"first": "Bob", "last": "Bobbington"}},
            [{"name": ["first", "last"]}],
            [],
        ),
        (
            {"name": {"last": "Bobbington"}},
            [{"name": ["first", "last"]}],
            ["name>first"],
        ),
        # Ordering of multiple missing keys is preserved.
        ({}, ["owner", "maturity"], ["owner", "maturity"]),
        # Deeply nested missing keys are reported with a `>`-joined path.
        (
            {"contact": {}},
            [{"contact": ["email", "slack"]}, "owner"],
            ["contact>email", "contact>slack", "owner"],
        ),
    ],
)
def test_find_missing_meta_keys(meta_config, required_keys, expected_missing):
    assert find_missing_meta_keys(meta_config, required_keys) == expected_missing


@pytest.mark.parametrize(
    ("meta", "criteria", "fails"),
    [
        ({"owner": "x"}, Criteria.ALL, True),  # maturity missing
        ({"owner": "x"}, Criteria.ANY, False),  # one key present
        ({}, Criteria.ANY, True),  # none present
        ({"owner": "x"}, Criteria.ONE, False),  # exactly one
        ({}, Criteria.ONE, True),  # none present
        ({"owner": "x", "maturity": "high"}, Criteria.ONE, True),  # two present
    ],
)
def test_find_meta_keys_criteria_failure(meta, criteria, fails):
    result = find_meta_keys_criteria_failure(meta, ["maturity", "owner"], criteria)
    assert (result is not None) == fails


@pytest.mark.parametrize(
    ("version_a", "version_b", "expectation"),
    [
        ("1.6.0", "1.6.0", True),
        ("1.6.1", "1.6.0", True),
        ("1.5.9", "1.6.0", False),
        ("2024.11.06+2a3d725", "1.6.0", True),
    ],
)
def test_get_package_version_number(version_a, version_b, expectation):
    assert (
        get_package_version_number(version_a) >= get_package_version_number(version_b)
    ) == expectation


@pytest.mark.parametrize(
    ("data_in", "data_out"),
    [
        (
            [
                [
                    "col_1",
                ],
                [
                    "a",
                ],
                [
                    "b",
                ],
            ],
            """
| col_1 |
| :--- |
| a |
| b |
""",
        ),
        (
            [
                [
                    "col_1",
                    "col_2",
                ],
                [
                    "a",
                    "1",
                ],
                [
                    "b",
                    "2",
                ],
            ],
            """
| col_1 | col_2 |
| :--- | :--- |
| a | 1 |
| b | 2 |
""",
        ),
        (
            [
                [
                    "col_1",
                    "col_2",
                    "col_3",
                ],
                [
                    "a",
                    "1",
                ],
                [
                    "b",
                    "2",
                ],
                [
                    "c",
                    "3",
                ],
            ],
            """
| col_1 | col_2 | col_3 |
| :--- | :--- | :--- |
| a | 1 |
| b | 2 |
| c | 3 |
""",
        ),
    ],
)
def test_make_markdown_table(data_in, data_out):
    assert make_markdown_table(data_in) == data_out


@pytest.mark.parametrize(
    ("include_pattern", "path", "output"),
    [
        ("^staging", "staging/model_1.sql", True),
        ("^staging", "staging\\model_1.sql", True),  # Windows path format
        (None, "staging/model_1.sql", True),
        ("^staging", "model_1.sql", False),
        ("^staging", "intermediate/model_1.sql", False),
        # A list of patterns matches if ANY pattern matches (OR semantics).
        (["^staging", "^intermediate"], "staging/model_1.sql", True),
        (["^staging", "^intermediate"], "intermediate/model_1.sql", True),
        (["^staging", "^intermediate"], "marts/model_1.sql", False),
        (["^staging"], "staging/model_1.sql", True),
        (["^staging"], "marts/model_1.sql", False),
        # An empty list is treated as no filter (matches everything).
        ([], "staging/model_1.sql", True),
    ],
)
def test_object_in_path(include_pattern, path, output):
    assert object_in_path(include_pattern, path) == output


@pytest.mark.parametrize(
    ("exclude_pattern", "path", "output"),
    [
        # A matching pattern excludes the path.
        ("^staging", "staging/model_1.sql", True),
        (["^staging", "^intermediate"], "intermediate/model_1.sql", True),
        # A non-matching pattern does not exclude the path.
        ("^staging", "marts/model_1.sql", False),
        (["^staging", "^intermediate"], "marts/model_1.sql", False),
        # No exclude filter (None or empty list) excludes nothing -- this is the
        # key asymmetry with object_in_path, where None/empty means "match all".
        (None, "staging/model_1.sql", False),
        ([], "staging/model_1.sql", False),
    ],
)
def test_object_excluded_by_path(exclude_pattern, path, output):
    assert object_excluded_by_path(exclude_pattern, path) == output


# --- Tests for _extract_checks_from_module ---


class TestExtractChecksFromModule:
    """Tests for the _extract_checks_from_module helper function."""

    def test_extracts_check_classes(self):
        """Test that Check* classes are extracted from a module."""
        import types

        from dbt_bouncer.utils import _extract_checks_from_module

        # Create a mock module with a Check class
        mock_module = types.ModuleType("test_module")
        mock_module.__name__ = "test_module"

        class CheckExample:
            pass

        CheckExample.__module__ = "test_module"
        mock_module.CheckExample = CheckExample  # type: ignore[attr-defined]

        check_objects: list[Any] = []
        _extract_checks_from_module(mock_module, "test_module", check_objects)

        assert len(check_objects) == 1
        assert check_objects[0] is CheckExample

    def test_ignores_non_check_classes(self):
        """Test that non-Check* classes are ignored."""
        import types

        from dbt_bouncer.utils import _extract_checks_from_module

        mock_module = types.ModuleType("test_module")

        class SomeHelper:
            pass

        SomeHelper.__module__ = "test_module"
        mock_module.SomeHelper = SomeHelper  # type: ignore[attr-defined]

        check_objects: list[Any] = []
        _extract_checks_from_module(mock_module, "test_module", check_objects)

        assert len(check_objects) == 0

    def test_ignores_imported_check_classes(self):
        """Test that Check* classes imported from other modules are ignored."""
        import types

        from dbt_bouncer.utils import _extract_checks_from_module

        mock_module = types.ModuleType("test_module")

        class CheckImported:
            pass

        # Simulate an imported class by setting a different __module__
        CheckImported.__module__ = "other_module"
        mock_module.CheckImported = CheckImported  # type: ignore[attr-defined]

        check_objects: list[Any] = []
        _extract_checks_from_module(mock_module, "test_module", check_objects)

        assert len(check_objects) == 0

    def test_rejects_hand_written_base_check_subclass(self):
        """A hand-written ``BaseCheck`` subclass (never passed through ``@check``) raises."""
        import types

        from dbt_bouncer.utils import _extract_checks_from_module

        class CheckLegacyStyle(BaseCheck):
            """Pre-decorator, class-based check.

            Declares ``model`` via a plain annotation instead of going
            through ``@check``, so no ``iterate_over`` ClassVar is ever set
            directly on this class -- only inherited from ``BaseCheck``.
            """

            name: str = "check_legacy_style"
            model: Any = None

        CheckLegacyStyle.__module__ = "test_module"
        mock_module = types.ModuleType("test_module")
        mock_module.CheckLegacyStyle = CheckLegacyStyle  # type: ignore[attr-defined]

        check_objects: list[Any] = []
        with pytest.raises(DbtBouncerConfigError) as exc_info:
            _extract_checks_from_module(mock_module, "test_module", check_objects)

        message = str(exc_info.value)
        assert "CheckLegacyStyle" in message
        assert "test_module" in message
        assert "v4" in message
        assert "@check" in message
        assert check_objects == []

    def test_allows_decorator_generated_context_only_check(self):
        """A ``@check``-decorated, context-only check must NOT trip the guard.

        This is the regression case: the discriminator must key off
        ``iterate_over`` being set in ``__dict__`` at all, not off its value,
        since a legitimate context-only check also has ``iterate_over is
        None``.
        """
        import types

        from dbt_bouncer.check_framework.decorator import check
        from dbt_bouncer.utils import _extract_checks_from_module

        @check
        def check_context_only_example(ctx) -> None:
            """Run globally, exercising the context-only dispatch path."""

        cls = check_context_only_example
        cls.__module__ = "test_module"
        mock_module = types.ModuleType("test_module")
        setattr(mock_module, cls.__name__, cls)

        check_objects: list[Any] = []
        _extract_checks_from_module(mock_module, "test_module", check_objects)

        assert check_objects == [cls]


# --- Tests for _load_custom_checks ---


class TestLoadCustomChecks:
    """Tests for the _load_custom_checks helper function."""

    def test_loads_custom_check_from_directory(self, tmp_path):
        """Test loading a custom check from a directory."""
        from dbt_bouncer.utils import _load_custom_checks

        # Create directory structure: custom_checks/manifest/check_custom.py
        custom_dir = tmp_path / "custom_checks"
        manifest_dir = custom_dir / "manifest"
        manifest_dir.mkdir(parents=True)

        check_file = manifest_dir / "check_custom.py"
        check_file.write_text(
            """
class CheckCustomExample:
    pass
"""
        )

        check_objects: list[Any] = []
        _load_custom_checks(custom_dir, check_objects)

        assert len(check_objects) == 1
        assert check_objects[0].__name__ == "CheckCustomExample"

    def test_module_name_is_stable_across_processes(self, monkeypatch, tmp_path):
        """The module name must not use `hash()`, which is salted per process.

        The conf cache stores the module name. A name that changes in each
        process means the cache never hits when `custom_checks_dir` is set.
        """
        import builtins
        import itertools

        from dbt_bouncer.utils import _load_custom_checks

        manifest_dir = tmp_path / "custom_checks" / "manifest"
        manifest_dir.mkdir(parents=True)
        (manifest_dir / "check_custom.py").write_text(
            "class CheckCustomExample:\n    pass\n"
        )

        # Simulate a new process: every `hash()` call returns a new value.
        salted = itertools.count(1)
        monkeypatch.setattr(builtins, "hash", lambda _: next(salted), raising=True)

        module_names = []
        for _ in range(2):
            check_objects: list[Any] = []
            _load_custom_checks(tmp_path / "custom_checks", check_objects)
            module_names.append(check_objects[0].__module__)

        assert module_names[0] == module_names[1]
        assert module_names[0].startswith("custom_check_check_custom_")

    def test_raises_on_invalid_check_file(self, tmp_path):
        """Test that a DbtBouncerConfigError is raised when a custom check file fails to import."""
        from dbt_bouncer.utils import _load_custom_checks

        custom_dir = tmp_path / "custom_checks"
        manifest_dir = custom_dir / "manifest"
        manifest_dir.mkdir(parents=True)

        check_file = manifest_dir / "check_broken.py"
        check_file.write_text("this is not valid python syntax !!!")

        check_objects: list[Any] = []
        # A configured custom check that cannot import must fail the run.
        with pytest.raises(DbtBouncerConfigError, match=r"check_broken\.py"):
            _load_custom_checks(custom_dir, check_objects)

    def test_raises_on_any_exception_in_check_file(self, tmp_path):
        """Any exception at import of a custom check file is a config error."""
        from dbt_bouncer.utils import _load_custom_checks

        manifest_dir = tmp_path / "custom_checks" / "manifest"
        manifest_dir.mkdir(parents=True)
        (manifest_dir / "check_name_error.py").write_text("undefined_name\n")

        with pytest.raises(DbtBouncerConfigError, match=r"check_name_error\.py"):
            _load_custom_checks(tmp_path / "custom_checks", [])

    def test_raises_on_broken_import_in_check_file(self, tmp_path):
        """Test that a DbtBouncerConfigError is raised when a custom check file has a broken import."""
        from dbt_bouncer.utils import _load_custom_checks

        custom_dir = tmp_path / "custom_checks"
        manifest_dir = custom_dir / "manifest"
        manifest_dir.mkdir(parents=True)

        check_file = manifest_dir / "check_bad_import.py"
        check_file.write_text("import a_module_that_does_not_exist\n")

        check_objects: list[Any] = []
        with pytest.raises(DbtBouncerConfigError, match=r"check_bad_import\.py"):
            _load_custom_checks(custom_dir, check_objects)

    def test_warns_on_top_level_check_file(self, tmp_path, caplog):
        """Test that a top-level .py file warns and is not loaded, while a subdirectory check still loads."""
        import logging

        from dbt_bouncer.utils import _load_custom_checks

        custom_dir = tmp_path / "custom_checks"
        manifest_dir = custom_dir / "manifest"
        manifest_dir.mkdir(parents=True)

        # Valid check in a subdirectory — must be loaded.
        subdir_check = manifest_dir / "check_custom.py"
        subdir_check.write_text(
            """
class CheckCustomExample:
    pass
"""
        )

        # Misplaced check at the top level — must be skipped with a warning.
        top_level_check = custom_dir / "check_top_level.py"
        top_level_check.write_text(
            """
class CheckTopLevelExample:
    pass
"""
        )

        check_objects: list[Any] = []
        with caplog.at_level(logging.WARNING):
            _load_custom_checks(custom_dir, check_objects)

        # The subdirectory check is loaded; the top-level check is not.
        loaded_names = [obj.__name__ for obj in check_objects]
        assert loaded_names == ["CheckCustomExample"]

        # A warning names the skipped top-level file.
        assert any("check_top_level.py" in msg for msg in caplog.messages)
        assert any("subdirectory" in msg for msg in caplog.messages)

    def test_warns_on_nonexistent_directory(self, tmp_path, caplog):
        """Test that a warning is logged when the custom check directory does not exist."""
        import logging

        from dbt_bouncer.utils import _load_custom_checks

        nonexistent_dir = tmp_path / "does_not_exist"

        check_objects: list[Any] = []
        with caplog.at_level(logging.WARNING):
            _load_custom_checks(nonexistent_dir, check_objects)

        assert "does not exist" in caplog.text


def test_flatten_key_with_separator():
    """Keys containing the path separator are escaped and distinguished from nested paths."""
    flat_nested = flatten({"a": {"b": 1}})
    flat_with_sep = flatten({"a>b": 1})

    # A key containing > must not produce the same flat key as a nested dict
    assert flat_with_sep != flat_nested

    # The separator in the key is escaped; the path separator is not
    expected_key = f"{_SEPARATOR}{_SEPARATOR}a{_ESCAPED_SEPARATOR}b"
    separator_key = f"{_SEPARATOR}{_SEPARATOR}a{_SEPARATOR}b"

    assert expected_key in flat_with_sep
    assert separator_key not in flat_with_sep
    assert separator_key in flat_nested
    assert flatten({"a\\": {"b": 1}}) != flat_with_sep


# -- Helpers for entry point tests --


class CheckEntryPointFake(BaseCheck):
    """Fake check for entry point testing."""

    name: Literal["check_entry_point_fake"]

    def execute(self) -> None:
        """No-op execute for testing."""


# These entry-point tests exercise discovery mechanics (module walk, package
# walk, direct-class registration), not the class-based-check guard, so mark
# this stand-in the same way the `@check` decorator would (a context-only
# check, hence `None`) to keep it out of that guard's way.
CheckEntryPointFake.iterate_over = None


def _make_fake_ep(
    name: str, target: object, module: str = "fake_plugin.checks"
) -> MagicMock:
    """Create a fake entry point that loads to the given target.

    Returns:
        A MagicMock mimicking an importlib.metadata entry point.

    """
    ep = MagicMock()
    ep.name = name
    ep.module = module
    ep.load.return_value = target
    return ep


# -- Entry point tests --


def test_load_entry_point_checks_discovers_from_module():
    """Entry point pointing to a module discovers Check* classes."""
    from dbt_bouncer.utils import _load_entry_point_checks

    fake_module = ModuleType("fake_plugin.checks")
    fake_module.CheckEntryPointFake = CheckEntryPointFake  # type: ignore[attr-defined]
    original_module = CheckEntryPointFake.__module__
    CheckEntryPointFake.__module__ = "fake_plugin.checks"

    ep = _make_fake_ep("fake_plugin", fake_module)
    check_objects: list[type[BaseCheck]] = []
    with patch("dbt_bouncer.utils.entry_points", return_value=[ep]):
        _load_entry_point_checks(check_objects)

    CheckEntryPointFake.__module__ = original_module
    assert CheckEntryPointFake in check_objects


def test_load_entry_point_checks_discovers_single_class():
    """Entry point pointing directly to a class is added."""
    from dbt_bouncer.utils import _load_entry_point_checks

    ep = _make_fake_ep("direct_class", CheckEntryPointFake)
    check_objects: list[type[BaseCheck]] = []
    with patch("dbt_bouncer.utils.entry_points", return_value=[ep]):
        _load_entry_point_checks(check_objects)

    assert CheckEntryPointFake in check_objects


def test_load_entry_point_checks_skips_internal_entry_points():
    """The package's own registrations are skipped without being loaded."""
    from dbt_bouncer.utils import _load_entry_point_checks

    eps = [
        _make_fake_ep("catalog", None, module="dbt_bouncer.checks.catalog"),
        _make_fake_ep("info_schema", None, module="dbt_bouncer.checks.info_schema"),
        _make_fake_ep("manifest", None, module="dbt_bouncer.checks.manifest"),
        _make_fake_ep("run_results", None, module="dbt_bouncer.checks.run_results"),
    ]
    check_objects: list[type[BaseCheck]] = []
    with patch("dbt_bouncer.utils.entry_points", return_value=eps):
        _load_entry_point_checks(check_objects)

    for ep in eps:
        ep.load.assert_not_called()
    assert check_objects == []


def test_load_entry_point_checks_handles_import_error():
    """Entry points that fail to load are skipped with a warning."""
    from dbt_bouncer.utils import _load_entry_point_checks

    ep = _make_fake_ep("broken_plugin", None)
    ep.load.side_effect = ImportError("no such module")

    check_objects: list[type[BaseCheck]] = []
    with patch("dbt_bouncer.utils.entry_points", return_value=[ep]):
        _load_entry_point_checks(check_objects)

    assert check_objects == []


def test_load_entry_point_checks_walks_packages():
    """Entry point pointing to a package recursively discovers submodule checks."""
    from dbt_bouncer.utils import _load_entry_point_checks

    # Simulate a package with a submodule containing a check class
    fake_package = ModuleType("fake_pkg")
    fake_package.__path__ = ["/fake/path"]  # type: ignore[attr-defined]
    fake_package.__name__ = "fake_pkg"

    fake_submodule = ModuleType("fake_pkg.sub")
    fake_submodule.CheckEntryPointFake = CheckEntryPointFake  # type: ignore[attr-defined]
    original_module = CheckEntryPointFake.__module__
    CheckEntryPointFake.__module__ = "fake_pkg.sub"

    def mock_walk(_path, **_kwargs):
        yield (None, "fake_pkg.sub", False)

    check_objects: list[type[BaseCheck]] = []
    with (
        patch(
            "dbt_bouncer.utils.entry_points",
            return_value=[_make_fake_ep("fake_pkg", fake_package)],
        ),
        patch("dbt_bouncer.utils.pkgutil.walk_packages", side_effect=mock_walk),
        patch("importlib.import_module", return_value=fake_submodule),
    ):
        _load_entry_point_checks(check_objects)

    CheckEntryPointFake.__module__ = original_module
    assert CheckEntryPointFake in check_objects


def test_get_check_objects_includes_entry_points():
    """get_check_objects() integrates entry point checks."""
    from dbt_bouncer.utils import get_check_objects

    fake_module = ModuleType("ep_plugin.checks")
    fake_module.CheckEntryPointFake = CheckEntryPointFake  # type: ignore[attr-defined]
    original_module = CheckEntryPointFake.__module__
    CheckEntryPointFake.__module__ = "ep_plugin.checks"

    ep = _make_fake_ep("ep_plugin", fake_module)
    get_check_objects.cache_clear()

    with patch("dbt_bouncer.utils.entry_points", return_value=[ep]):
        results = get_check_objects()

    CheckEntryPointFake.__module__ = original_module
    get_check_objects.cache_clear()
    assert CheckEntryPointFake in results


def test_get_check_objects_deduplicates():
    """Same class from multiple sources appears only once."""
    from dbt_bouncer.utils import get_check_objects

    fake_module = ModuleType("dedup_plugin.checks")
    fake_module.CheckEntryPointFake = CheckEntryPointFake  # type: ignore[attr-defined]
    original_module = CheckEntryPointFake.__module__
    CheckEntryPointFake.__module__ = "dedup_plugin.checks"

    # Create two entry points that both resolve to the same class
    ep1 = _make_fake_ep("plugin1", fake_module)
    ep2 = _make_fake_ep("plugin2", fake_module)
    get_check_objects.cache_clear()

    with patch("dbt_bouncer.utils.entry_points", return_value=[ep1, ep2]):
        results = get_check_objects()

    CheckEntryPointFake.__module__ = original_module
    get_check_objects.cache_clear()
    count = sum(1 for cls in results if cls is CheckEntryPointFake)
    assert count == 1


def test_compute_cache_fingerprint_changes_when_internal_checks_change():
    """Touching a file under the packaged ``checks/`` directory must change the fingerprint.

    Regression: previously the fingerprint only covered version, custom-checks
    dir, and entry points. In editable installs the version is "0.0.0", so
    adding a new internal check left the disk cache stale forever and forced
    the slow full-scan fallback on every run.
    """
    import os
    import time
    from pathlib import Path

    from dbt_bouncer.utils import _compute_cache_fingerprint, _internal_checks_digest

    checks_dir = Path("src/dbt_bouncer/checks")
    sentinel = next(f for f in checks_dir.glob("**/*.py") if f.is_file())
    original_mtime = sentinel.stat().st_mtime

    try:
        _internal_checks_digest.cache_clear()
        fp_before = _compute_cache_fingerprint("0.0.0")
        os.utime(sentinel, (time.time(), time.time() + 5))
        _internal_checks_digest.cache_clear()
        fp_after = _compute_cache_fingerprint("0.0.0")
        assert fp_before != fp_after
    finally:
        os.utime(sentinel, (original_mtime, original_mtime))
        _internal_checks_digest.cache_clear()


@pytest.mark.parametrize("custom_checks", [False, True])
def test_get_check_module_map_prunes_only_expired_registry_files(
    custom_checks, monkeypatch, tmp_path
):
    """A cache write deletes expired ``check_registry_*.json`` files, with or without custom checks.

    Recent registry files from another version or custom-check directory stay,
    so two projects that share the cache directory do not delete each other's
    files on every run.
    """
    import time

    from dbt_bouncer import utils

    cache_dir = tmp_path / "cache"
    cache_dir.mkdir()
    monkeypatch.setenv("DBT_BOUNCER_CACHE_DIR", str(cache_dir))
    monkeypatch.setattr(utils, "_build_check_module_map", dict)
    custom_checks_dir = tmp_path / "my_checks" if custom_checks else None
    if custom_checks_dir is not None:
        custom_checks_dir.mkdir()

    expired_mtime = time.time() - utils._CACHE_MAX_AGE_SECONDS - 60
    expired = cache_dir / "check_registry_1.2.3_aaaaaaaa.json"
    recent_other = cache_dir / "check_registry_1.2.3_bbbbbbbb.json"
    for f in (expired, recent_other):
        f.write_bytes(b"{}")
    os.utime(expired, (expired_mtime, expired_mtime))

    utils.get_check_module_map(custom_checks_dir)

    assert not expired.exists()
    assert recent_other.exists()
    assert len(list(cache_dir.glob("check_registry_*.json"))) == 2


_TRICKY_KEYS = st.one_of(
    st.sampled_from(["a", "b", "a>b", "a\\", "a\\>b", ">", "\\", "0", "1"]),
    st.text(max_size=6),
)
_FLATTEN_SCALAR = st.none() | st.booleans() | st.integers(min_value=-10, max_value=10)
_FLATTEN_DICT_STRATEGY = st.dictionaries(
    _TRICKY_KEYS,
    st.recursive(
        _FLATTEN_SCALAR,
        lambda children: st.dictionaries(
            _TRICKY_KEYS, children, min_size=1, max_size=3
        ),
        max_leaves=8,
    ),
    min_size=1,
    max_size=3,
)

_META_KEY = st.sampled_from(["contact", "email", "maturity", "owner", "pii", "team"])
_REQUIRED_META_ENTRY = st.one_of(
    _META_KEY,
    st.dictionaries(
        _META_KEY,
        st.lists(_META_KEY, min_size=1, max_size=2, unique=True),
        min_size=1,
        max_size=1,
    ),
)
_META_VALUE = st.one_of(
    st.none(),
    st.text(max_size=5),
    st.dictionaries(_META_KEY, st.text(max_size=5), max_size=3),
)
_PATH_REGEX = st.sampled_from(
    [
        "^models",
        "^models/staging",
        "^models/marts",
        "^seeds",
        r".*\.sql$",
        "stg_",
    ]
)
_REL_PATH = st.sampled_from(
    [
        "models/staging/stg_orders.sql",
        "models/marts/fct_orders.sql",
        "seeds/raw_customers.csv",
        "macros/utils.sql",
    ]
)


def _merge_meta(base: dict[str, Any], extra: dict[str, Any]) -> dict[str, Any]:
    merged = dict(base)
    for k, v in extra.items():
        if k not in merged or (not isinstance(merged[k], dict) and isinstance(v, dict)):
            merged[k] = v
        elif isinstance(merged[k], dict) and isinstance(v, dict):
            merged[k] = {**merged[k], **v}
    return merged


class TestUtilsProperties:
    """Property-based tests for dbt_bouncer.utils helpers."""

    @settings(max_examples=50)
    @given(d1=_FLATTEN_DICT_STRATEGY, d2=_FLATTEN_DICT_STRATEGY)
    def test_flatten_injectivity_and_collision_freedom(
        self, d1: dict[str, Any], d2: dict[str, Any]
    ):
        """Distinct nested non-empty dictionaries never collide when flattened."""
        flat1 = flatten(d1)
        flat2 = flatten(d2)
        assert len(flat1) >= 1
        assert all(isinstance(k, str) and k.startswith(_SEPARATOR) for k in flat1)
        if d1 != d2:
            assert flat1 != flat2

    @settings(max_examples=50)
    @given(
        meta_sub=st.dictionaries(_META_KEY, _META_VALUE, max_size=4),
        meta_extra=st.dictionaries(_META_KEY, _META_VALUE, max_size=4),
        required_keys=st.lists(_REQUIRED_META_ENTRY, min_size=1, max_size=4),
    )
    def test_find_missing_meta_keys_monotonicity_and_criteria_subsumption(
        self,
        meta_sub: dict[str, Any],
        meta_extra: dict[str, Any],
        required_keys: list[Any],
    ):
        """Adding keys to meta monotonically increases satisfied requirements, and ALL/ONE criteria subsume ANY."""
        meta_super = _merge_meta(meta_sub, meta_extra)
        missing_sub = set(find_missing_meta_keys(meta_sub, required_keys))
        missing_super = set(find_missing_meta_keys(meta_super, required_keys))

        # Every missing path in meta_super was already missing in meta_sub (either directly
        # or under a missing parent key that was not yet expanded).
        for m in missing_super:
            assert m in missing_sub or any(
                m.startswith(f"{parent}>") for parent in missing_sub
            )

        # Satisfied requirements only grow when adding keys to meta.
        satisfied_sub = [
            idx
            for idx, entry in enumerate(required_keys)
            if not find_missing_meta_keys(meta_sub, [entry])
        ]
        satisfied_super = [
            idx
            for idx, entry in enumerate(required_keys)
            if not find_missing_meta_keys(meta_super, [entry])
        ]
        assert set(satisfied_sub) <= set(satisfied_super)

        all_ok = (
            find_meta_keys_criteria_failure(meta_sub, required_keys, Criteria.ALL)
            is None
        )
        one_ok = (
            find_meta_keys_criteria_failure(meta_sub, required_keys, Criteria.ONE)
            is None
        )
        any_ok = (
            find_meta_keys_criteria_failure(meta_sub, required_keys, Criteria.ANY)
            is None
        )

        if all_ok:
            assert any_ok
            assert (
                find_meta_keys_criteria_failure(meta_super, required_keys, Criteria.ALL)
                is None
            )
        if one_ok:
            assert any_ok
        if any_ok:
            assert (
                find_meta_keys_criteria_failure(meta_super, required_keys, Criteria.ANY)
                is None
            )
        if len(required_keys) == 1:
            assert all_ok == one_ok == any_ok

    @settings(max_examples=50)
    @given(
        raw_path=st.text(max_size=30),
        rel_path=_REL_PATH,
        p1=st.lists(_PATH_REGEX, min_size=1, max_size=3),
        p2=st.lists(_PATH_REGEX, min_size=1, max_size=3),
    )
    def test_path_matching_laws(
        self, raw_path: str, rel_path: str, p1: list[str], p2: list[str]
    ):
        """Path helpers obey normalisation idempotence, separator invariance, and union/duality laws."""
        cleaned = clean_path_str(raw_path)
        assert "\\" not in cleaned
        assert clean_path_str(cleaned) == cleaned

        win_path = rel_path.replace("/", "\\")
        assert object_in_path(p1, rel_path) == object_in_path(p1, win_path)
        assert object_excluded_by_path(p1, rel_path) == object_excluded_by_path(
            p1, win_path
        )

        assert object_in_path(p1 + p2, rel_path) == (
            object_in_path(p1, rel_path) or object_in_path(p2, rel_path)
        )
        assert object_excluded_by_path(p1, rel_path) == object_in_path(p1, rel_path)
        assert object_in_path(None, rel_path) is True
        assert object_in_path([], rel_path) is True
        assert object_excluded_by_path(None, rel_path) is False
        assert object_excluded_by_path([], rel_path) is False

    @settings(max_examples=50)
    @given(
        data=st.recursive(
            st.none() | st.booleans() | st.integers(-50, 50) | st.text(max_size=6),
            lambda children: st.dictionaries(
                st.sampled_from(["a", "b", "c", "d"]), children, max_size=3
            ),
            max_leaves=10,
        ),
        keys=st.lists(st.sampled_from(["a", "b", "c", "d"]), min_size=1, max_size=4),
        leaf=st.integers(-100, 100) | st.text(max_size=8),
    )
    def test_get_nested_value_matches_reference_walk_and_round_trips(
        self, data: Any, keys: list[str], leaf: Any
    ):
        """get_nested_value matches a reference dict walk and round-trips freshly nested paths."""
        from dbt_bouncer.utils import get_nested_value

        sentinel = object()
        expected: Any = data
        for key in keys:
            if isinstance(expected, dict) and key in expected:
                expected = expected[key]
            else:
                expected = sentinel
                break

        assert get_nested_value(data, keys, sentinel) is expected

        # Round-trip: inserting `leaf` at `keys` always retrieves `leaf`.
        built: Any = leaf
        for key in reversed(keys):
            built = {key: built}
        assert get_nested_value(built, keys, sentinel) == leaf

    @settings(max_examples=50)
    @given(
        candidate=st.one_of(
            st.sampled_from(
                [
                    "check_model_names",
                    "MO038",
                    "check_source_names",
                    "SO008",
                    "check_column_names",
                    "CO003",
                    "check_run_results_max_execution_time",
                    "RR001",
                ]
            ),
            st.text(min_size=1, max_size=20),
        )
    )
    def test_lookup_check_class_matches_full_registry(self, candidate: str):
        """Fast targeted check lookup always agrees with the full check registry."""
        from dbt_bouncer.utils import get_check_registry, lookup_check_class

        assert lookup_check_class(candidate) is get_check_registry().get(candidate)


def test_prune_expired_cache_files_deletes_only_old_matching_files(tmp_path):
    """Only files that match the pattern and are past the maximum age are deleted."""
    import time

    from dbt_bouncer.utils import (
        _CACHE_MAX_AGE_SECONDS,
        prune_expired_cache_files,
    )

    expired_mtime = time.time() - _CACHE_MAX_AGE_SECONDS - 60
    expired = tmp_path / "conf_0.0.0_aaaaaaaaaaaaaaaa.json"
    expired_other_version = tmp_path / "conf_1.2.3_bbbbbbbbbbbbbbbb.json"
    expired_keep = tmp_path / "conf_0.0.0_cccccccccccccccc.json"
    expired_registry = tmp_path / "check_registry_0.0.0_dddddddd.json"
    recent = tmp_path / "conf_0.0.0_eeeeeeeeeeeeeeee.json"
    # A recent file from another version stays: another project can use it.
    recent_other_version = tmp_path / "conf_1.2.3_ffffffffffffffff.json"
    for f in (
        expired,
        expired_other_version,
        expired_keep,
        expired_registry,
        recent,
        recent_other_version,
    ):
        f.write_bytes(b"{}")
    for f in (expired, expired_other_version, expired_keep, expired_registry):
        os.utime(f, (expired_mtime, expired_mtime))

    prune_expired_cache_files(tmp_path, "conf_*.json", keep=expired_keep)

    assert not expired.exists()
    assert not expired_other_version.exists()
    assert expired_keep.exists()
    assert expired_registry.exists()
    assert recent.exists()
    assert recent_other_version.exists()


def test_get_cache_dir_honours_env_var(monkeypatch, tmp_path):
    """``DBT_BOUNCER_CACHE_DIR`` replaces the default cache location."""
    from pathlib import Path

    from dbt_bouncer.utils import get_cache_dir

    monkeypatch.setenv("DBT_BOUNCER_CACHE_DIR", str(tmp_path))
    assert get_cache_dir() == tmp_path

    monkeypatch.delenv("DBT_BOUNCER_CACHE_DIR")
    assert get_cache_dir() == Path.home() / ".cache" / "dbt-bouncer"


def test_lookup_check_class_falls_back_on_stale_module_map(monkeypatch):
    """If the cached module map points to a module lacking the check, fall back to the registry."""
    import dbt_bouncer.utils as utils_mod

    monkeypatch.setattr(
        utils_mod,
        "get_check_module_map",
        lambda _dir=None: {
            "check_stale_entry": {
                "module": "dbt_bouncer.checks.manifest.models.naming",
                "category": "manifest_checks",
            }
        },
    )
    monkeypatch.setattr(
        utils_mod,
        "get_check_objects_for_names",
        lambda *_args, **_kwargs: [],
    )
    assert utils_mod.lookup_check_class("check_stale_entry") is None


_GOVERNANCE_SCHEMA = {
    "type": "object",
    "required": ["owner", "status"],
    "properties": {
        "owner": {"type": "string", "pattern": "^@[a-z]+$"},
        "status": {"enum": ["beta", "verified"]},
        "reviewed": {"type": "string", "format": "date"},
    },
}


@pytest.mark.parametrize(
    ("meta", "schema"),
    [
        pytest.param(
            {"owner": "@finance", "status": "beta", "reviewed": "2026-11-30"},
            _GOVERNANCE_SCHEMA,
            id="matches",
        ),
        pytest.param(None, {"type": "object"}, id="meta_none_no_required"),
        pytest.param(
            {"owner": {"name": "finance"}},
            {
                "$defs": {"team": {"type": "object", "required": ["name"]}},
                "properties": {"owner": {"$ref": "#/$defs/team"}},
            },
            id="local_ref_matches",
        ),
    ],
)
def test_find_meta_schema_failure_passes(meta, schema):
    from dbt_bouncer.utils import find_meta_schema_failure

    assert find_meta_schema_failure(meta, schema) is None


@pytest.mark.parametrize(
    ("meta", "schema", "expected"),
    [
        pytest.param(
            {"owner": "@finance", "status": "stale"},
            _GOVERNANCE_SCHEMA,
            "$.status: 'stale' is not one of ['beta', 'verified']",
            id="enum",
        ),
        pytest.param(
            {"owner": "finance", "status": "beta"},
            _GOVERNANCE_SCHEMA,
            "$.owner: 'finance' does not match '^@[a-z]+$'",
            id="pattern",
        ),
        pytest.param(
            {"owner": "@finance", "status": "beta", "reviewed": "2026-02-30"},
            _GOVERNANCE_SCHEMA,
            "$.reviewed: '2026-02-30' is not a 'date'",
            id="format_date_is_asserted",
        ),
        pytest.param(
            {"owner": "@finance"},
            _GOVERNANCE_SCHEMA,
            "$: 'status' is a required property",
            id="required",
        ),
        pytest.param(
            None,
            _GOVERNANCE_SCHEMA,
            "$: 'owner' is a required property",
            id="meta_none_is_empty",
        ),
        pytest.param(
            {"owner": "@finance", "status": "beta", "extra": 1},
            {**_GOVERNANCE_SCHEMA, "additionalProperties": False},
            "Additional properties are not allowed ('extra' was unexpected)",
            id="additional_properties",
        ),
        pytest.param(
            {"owner": {}},
            {
                "$defs": {"team": {"type": "object", "required": ["name"]}},
                "properties": {"owner": {"$ref": "#/$defs/team"}},
            },
            "$.owner: 'name' is a required property",
            id="local_ref_applies",
        ),
        pytest.param(
            {"n": 1},
            {
                "$schema": "http://json-schema.org/draft-07/schema#",
                "properties": {"n": {"exclusiveMinimum": 1}},
            },
            "$.n: 1 is less than or equal to the minimum of 1",
            id="draft_7_from_dollar_schema",
        ),
    ],
)
def test_find_meta_schema_failure_fails(meta, schema, expected):
    from dbt_bouncer.utils import find_meta_schema_failure

    failure = find_meta_schema_failure(meta, schema)
    assert failure is not None
    assert failure.startswith("does not match the `meta` schema: ")
    assert expected in failure


def test_find_meta_schema_failure_explains_any_of():
    from dbt_bouncer.utils import find_meta_schema_failure

    failure = find_meta_schema_failure(
        {"owner": 1},
        {
            "properties": {
                "owner": {
                    "anyOf": [
                        {"type": "string"},
                        {"type": "object", "required": ["name"]},
                    ]
                }
            }
        },
    )
    assert failure == (
        "does not match the `meta` schema: "
        "$.owner: 1 is not valid under any of the given schemas "
        "(best match: 1 is not of type 'string')"
    )


def test_find_meta_schema_failure_lists_every_error_sorted_by_path():
    from dbt_bouncer.utils import find_meta_schema_failure

    failure = find_meta_schema_failure(
        {"owner": "finance", "status": "stale"}, _GOVERNANCE_SCHEMA
    )
    assert failure == (
        "does not match the `meta` schema: "
        "$.owner: 'finance' does not match '^@[a-z]+$'; "
        "$.status: 'stale' is not one of ['beta', 'verified']"
    )


def test_validate_json_schema_accepts_a_valid_schema():
    from dbt_bouncer.types import validate_json_schema

    assert validate_json_schema(_GOVERNANCE_SCHEMA) is _GOVERNANCE_SCHEMA


@pytest.mark.parametrize(
    ("schema", "match"),
    [
        pytest.param({"type": "strng"}, "Invalid JSON Schema", id="invalid_type"),
        pytest.param(
            {"properties": {"x": {"$ref": "https://example.com/s.json"}}},
            r"Only local `\$ref` values .* 'https://example.com/s.json'",
            id="remote_ref",
        ),
        pytest.param(
            {"$defs": {"a": {"items": [{"$ref": "other.json#/a"}]}}},
            r"'other.json#/a'",
            id="relative_ref_nested_in_list",
        ),
        pytest.param(
            {"properties": {"maturity": {"$ref": "#/$defs/missing"}}},
            r"Unresolvable local `\$ref`: '#/\$defs/missing'",
            id="dangling_local_ref",
        ),
        pytest.param(
            {"properties": {"tier": {"const": b"hi"}}},
            "JSON Schema must be JSON-serializable",
            id="not_json_serializable",
        ),
        pytest.param(
            {"$schema": ["x"]},
            r"`\$schema` must be a string",
            id="non_string_dollar_schema",
        ),
        pytest.param(
            {
                "$schema": "http://json-schema.org/draft-07/schema#",
                "dependencies": {"enum": {"$ref": "https://example.com/s.json"}},
            },
            r"'https://example.com/s.json'",
            id="remote_ref_under_draft_7_dependencies",
        ),
        pytest.param(
            {"$schema": "https://example.com/nope", "type": "object"},
            r"Unknown `\$schema`: 'https://example.com/nope'",
            id="unknown_dollar_schema",
        ),
        pytest.param(
            {"properties": {"o": {"$dynamicRef": "https://example.com/s.json"}}},
            r"'https://example.com/s.json'",
            id="remote_dynamic_ref",
        ),
        pytest.param(
            {"properties": {"enum": {"$ref": "https://example.com/s.json"}}},
            r"'https://example.com/s.json'",
            id="remote_ref_under_a_property_named_like_a_keyword",
        ),
    ],
)
def test_validate_json_schema_rejects(schema, match):
    from dbt_bouncer.types import validate_json_schema

    with pytest.raises(ValueError, match=match):
        validate_json_schema(schema)


@pytest.mark.parametrize(
    "schema",
    [
        pytest.param({"const": {"$ref": "https://example.com/s.json"}}, id="const"),
        pytest.param({"enum": [{"$ref": "https://example.com/s.json"}]}, id="enum"),
        pytest.param({"default": {"$ref": "https://example.com/s.json"}}, id="default"),
        pytest.param(
            {"examples": [{"$ref": "https://example.com/s.json"}]}, id="examples"
        ),
    ],
)
def test_validate_json_schema_ignores_ref_shaped_data(schema):
    """A `$ref` key inside a data keyword is a literal value, not a reference."""
    from dbt_bouncer.types import validate_json_schema

    assert validate_json_schema(schema) is schema


def test_validate_json_schema_ignores_non_string_ref():
    """A non-string `$ref` in an annotation keyword is not a reference."""
    from dbt_bouncer.types import validate_json_schema

    schema = {"x-docs": {"$ref": 1}}
    assert validate_json_schema(schema) is schema


def test_find_meta_schema_failure_accepts_non_string_schema_keys():
    """YAML can produce an int key (`1:`) below the top level of the schema."""
    from dbt_bouncer.utils import find_meta_schema_failure

    assert (
        find_meta_schema_failure(
            {"owner": "x"}, {"properties": {1: {"type": "string"}}}
        )
        is None
    )


def test_validate_json_schema_accepts_resolvable_local_refs():
    from dbt_bouncer.types import validate_json_schema

    schema = {
        "$defs": {
            "a/b": {},
            "meta": {"$dynamicAnchor": "meta"},
            "team": {"$anchor": "team", "type": "string"},
        },
        "properties": {
            "anchor": {"$ref": "#team"},
            "dynamic": {"$dynamicRef": "#meta"},
            "escaped": {"$ref": "#/$defs/a~1b"},
            "pointer": {"$ref": "#/$defs/team"},
            "root": {"$ref": "#"},
        },
    }
    assert validate_json_schema(schema) is schema


def test_find_meta_schema_failure_sorts_array_indexes_as_numbers():
    from dbt_bouncer.utils import find_meta_schema_failure

    failure = find_meta_schema_failure(
        {"xs": [1] * 11}, {"properties": {"xs": {"items": {"type": "string"}}}}
    )
    assert failure is not None
    paths = [part.split(":")[0] for part in failure.split(": ", 1)[1].split("; ")]
    assert paths == [f"$.xs[{i}]" for i in range(11)]


def test_find_meta_schema_failure_ignores_the_dbt_bouncer_key():
    """`meta.dbt-bouncer` holds dbt-bouncer's own config (`skip_checks`), not data."""
    from dbt_bouncer.utils import find_meta_schema_failure

    meta = {
        "dbt-bouncer": {"skip_checks": ["check_model_description_populated"]},
        "owner": "finance",
    }
    schema = {
        "additionalProperties": False,
        "properties": {"owner": {"type": "string"}},
        "required": ["owner"],
    }
    assert find_meta_schema_failure(meta, schema) is None
