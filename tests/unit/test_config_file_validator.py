import os
import tempfile
import tomllib
from contextlib import nullcontext as does_not_raise
from pathlib import Path
from typing import Any
from unittest import mock

import pytest
import tomli_w
import typer
import yaml
from hypothesis import given, settings
from hypothesis import strategies as st
from pydantic import PydanticUserError
from typer.main import get_command
from typer.testing import CliRunner

from dbt_bouncer.configuration_file.parser import DbtBouncerConfBase, _get_category
from dbt_bouncer.configuration_file.validator import (
    _get_stub_namespace,
    apply_deprecated_check_name_aliases,
    get_config_file_path,
    load_config_file_contents,
    validate_conf,
)
from dbt_bouncer.enums import ConfigFileSource, ExitCode
from dbt_bouncer.exceptions import DbtBouncerConfigError
from dbt_bouncer.main import app
from dbt_bouncer.utils import get_check_registry


def test_get_file_config_path_commandline(tmp_path):
    config_file = tmp_path / "my_dbt_bouncer.yml"
    config_file.write_text("test: 1")
    config_file_path = get_config_file_path(
        config_file=str(config_file),
        config_file_source=ConfigFileSource.COMMANDLINE,
    )

    assert config_file_path.replace("\\", "/") == config_file.as_posix().replace(
        "\\", "/"
    )


def test_get_file_config_path_default(tmp_path):
    config_file = tmp_path / "dbt_bouncer.yml"
    config_file.write_text("test: 1")
    config_file_path = get_config_file_path(
        config_file=str(config_file),
        config_file_source=ConfigFileSource.DEFAULT,
    )
    assert config_file_path == config_file


def test_get_file_config_path_env_var(tmp_path):
    config_file = tmp_path / "dbt_bouncer.yml"
    config_file.write_text("test: 1")

    with mock.patch.dict(os.environ, clear=True) and pytest.MonkeyPatch.context() as mp:
        custom_config_file = tmp_path / "my_custom_config_file.yml"
        custom_config_file.write_text("test: 2")
        mp.setenv("DBT_BOUNCER_CONFIG_FILE", str(custom_config_file))

        config_file_path = get_config_file_path(
            config_file=str(config_file),
            config_file_source=ConfigFileSource.DEFAULT,
        )

    assert config_file_path == custom_config_file


def test_get_file_config_path_env_var_missing_file_raises(monkeypatch, tmp_path):
    """A missing file named by the env var is a config error, not a traceback."""
    monkeypatch.setenv("DBT_BOUNCER_CONFIG_FILE", str(tmp_path / "missing.yml"))

    with pytest.raises(
        DbtBouncerConfigError,
        match=r"Config file not found: .*missing\.yml .*DBT_BOUNCER_CONFIG_FILE",
    ):
        get_config_file_path(
            config_file="dbt-bouncer.yml",
            config_file_source=ConfigFileSource.DEFAULT,
        )


_CONFIG_SOURCES = ["cli", "env", "yml", "yaml", "toml", "pyproject"]


@settings(max_examples=64)
@given(present=st.sets(st.sampled_from(_CONFIG_SOURCES)))
def test_get_config_file_path_precedence_cascade(present: set[str]):
    """get_config_file_path strictly resolves the highest-priority configuration source available."""
    with tempfile.TemporaryDirectory() as tmp_dir:
        tmp_path = Path(tmp_dir)

        cli_file = tmp_path / "custom_cli_config.yml"
        if "cli" in present:
            cli_file.write_text("cli: 1")

        env_val = str(tmp_path / "env_config.yml") if "env" in present else None
        if env_val:
            Path(env_val).write_text("env: 1")

        if "yml" in present:
            (tmp_path / "dbt-bouncer.yml").write_text("yml: 1")
        if "yaml" in present:
            (tmp_path / "dbt-bouncer.yaml").write_text("yaml: 1")
        if "toml" in present:
            (tmp_path / "dbt-bouncer.toml").write_text("toml = 1")
        if "pyproject" in present:
            (tmp_path / "pyproject.toml").write_text("[tool.dbt-bouncer]\n")

        with mock.patch("pathlib.Path.cwd", return_value=tmp_path):
            env_dict = {"DBT_BOUNCER_CONFIG_FILE": env_val} if env_val else {}
            with mock.patch.dict(os.environ, env_dict, clear=True):
                if "cli" in present:
                    result = get_config_file_path(
                        cli_file, ConfigFileSource.COMMANDLINE
                    )
                    assert result == cli_file
                elif not present:
                    with pytest.raises(DbtBouncerConfigError):
                        get_config_file_path(
                            Path("dbt-bouncer.yml"), ConfigFileSource.DEFAULT
                        )
                else:
                    result = get_config_file_path(
                        Path("dbt-bouncer.yml"), ConfigFileSource.DEFAULT
                    )
                    if "env" in present:
                        assert str(result) == env_val
                    elif "yml" in present:
                        assert result == tmp_path / "dbt-bouncer.yml"
                    elif "yaml" in present:
                        assert result == tmp_path / "dbt-bouncer.yaml"
                    elif "toml" in present:
                        assert result == tmp_path / "dbt-bouncer.toml"
                    elif "pyproject" in present:
                        assert result == tmp_path / "pyproject.toml"


DBT_BOUNCER_TOML_SAMPLE_CONFIG = """\
dbt_artifacts_dir = "dbt_project/target"

[[manifest_checks]]
name = "check_model_has_unique_test"

[[manifest_checks]]
include = "^staging"
model_name_pattern = "^stg_"
name = "check_model_names"
"""

PYPROJECT_TOML_SAMPLE_CONFIG = """\
[tool.dbt-bouncer]
dbt_artifacts_dir = "dbt_project/target"

[[tool.dbt-bouncer.manifest_checks]]
name = "check_model_has_unique_test"

[[tool.dbt-bouncer.manifest_checks]]
include = "^staging"
model_name_pattern = "^stg_"
name = "check_model_names"
"""

PYPROJECT_TOML_MISSPELLED_CONFIG = """\
[tool.dbt-bouncer-misspelled]
dbt_artifacts_dir = "dbt_project/target"
"""


def test_get_file_config_path_pyproject_toml(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)

    pyproject_file = tmp_path / "pyproject.toml"
    pyproject_file.write_text(PYPROJECT_TOML_SAMPLE_CONFIG)

    config_file_path = get_config_file_path(
        config_file="dbt_bouncer.yml",
        config_file_source=ConfigFileSource.DEFAULT,
    )

    assert config_file_path == pyproject_file


def test_get_file_config_path_pyproject_toml_recursive(monkeypatch, tmp_path):
    Path.mkdir(tmp_path / "test")
    monkeypatch.chdir(tmp_path / "test")

    pyproject_file = tmp_path / "pyproject.toml"
    pyproject_file.write_text(PYPROJECT_TOML_SAMPLE_CONFIG)

    config_file_path = get_config_file_path(
        config_file="dbt_bouncer.yml",
        config_file_source=ConfigFileSource.DEFAULT,
    )
    assert config_file_path == pyproject_file


def test_get_file_config_path_dbt_bouncer_toml(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)

    toml_file = tmp_path / "dbt-bouncer.toml"
    toml_file.write_text(DBT_BOUNCER_TOML_SAMPLE_CONFIG)

    config_file_path = get_config_file_path(
        config_file="dbt_bouncer.yml",
        config_file_source=ConfigFileSource.DEFAULT,
    )

    assert config_file_path == toml_file


def test_get_file_config_path_yml_preferred_over_toml(monkeypatch, tmp_path):
    """dbt-bouncer.yml should take priority over dbt-bouncer.toml."""
    monkeypatch.chdir(tmp_path)

    yml_file = tmp_path / "dbt-bouncer.yml"
    yml_file.write_text("manifest_checks: []")
    toml_file = tmp_path / "dbt-bouncer.toml"
    toml_file.write_text(DBT_BOUNCER_TOML_SAMPLE_CONFIG)

    config_file_path = get_config_file_path(
        config_file=str(yml_file),
        config_file_source=ConfigFileSource.DEFAULT,
    )

    assert config_file_path == yml_file


def test_get_file_config_path_dbt_bouncer_yaml(monkeypatch, tmp_path):
    """A `dbt-bouncer.yaml` file in the cwd should be auto-discovered."""
    monkeypatch.chdir(tmp_path)

    yaml_file = tmp_path / "dbt-bouncer.yaml"
    yaml_file.write_text("manifest_checks: []")

    config_file_path = get_config_file_path(
        config_file="dbt-bouncer.yml",
        config_file_source=ConfigFileSource.DEFAULT,
    )

    assert config_file_path == yaml_file


def test_get_file_config_path_yml_preferred_over_yaml(monkeypatch, tmp_path):
    """dbt-bouncer.yml should take priority over dbt-bouncer.yaml."""
    monkeypatch.chdir(tmp_path)

    yml_file = tmp_path / "dbt-bouncer.yml"
    yml_file.write_text("manifest_checks: []")
    yaml_file = tmp_path / "dbt-bouncer.yaml"
    yaml_file.write_text("manifest_checks: []")

    config_file_path = get_config_file_path(
        config_file="dbt-bouncer.yml",
        config_file_source=ConfigFileSource.DEFAULT,
    )

    assert config_file_path == yml_file


def test_get_file_config_path_yaml_preferred_over_toml(monkeypatch, tmp_path):
    """dbt-bouncer.yaml should take priority over dbt-bouncer.toml."""
    monkeypatch.chdir(tmp_path)

    yaml_file = tmp_path / "dbt-bouncer.yaml"
    yaml_file.write_text("manifest_checks: []")
    toml_file = tmp_path / "dbt-bouncer.toml"
    toml_file.write_text(DBT_BOUNCER_TOML_SAMPLE_CONFIG)

    config_file_path = get_config_file_path(
        config_file="dbt-bouncer.yml",
        config_file_source=ConfigFileSource.DEFAULT,
    )

    assert config_file_path == yaml_file


def test_load_config_file_contents_dbt_bouncer_toml(tmp_path):
    toml_file = tmp_path / "dbt-bouncer.toml"
    toml_file.write_text(DBT_BOUNCER_TOML_SAMPLE_CONFIG)

    contents = load_config_file_contents(config_file_path=toml_file)

    assert contents["dbt_artifacts_dir"] == "dbt_project/target"
    assert len(contents["manifest_checks"]) == 2
    assert contents["manifest_checks"][0]["name"] == "check_model_has_unique_test"


def test_load_config_file_contents_create_default_config_file(
    monkeypatch,
    tmp_path,
):
    monkeypatch.chdir(tmp_path)

    pyproject_file = tmp_path / "pyproject.toml"
    pyproject_file.write_text(PYPROJECT_TOML_MISSPELLED_CONFIG)

    with pytest.MonkeyPatch.context() as mp:
        mp.setenv("CREATE_DBT_BOUNCER_CONFIG_FILE", "true")

        contents = load_config_file_contents(
            config_file_path=pyproject_file, allow_default_config_file_creation=True
        )
        assert list(contents.keys()) == [
            "manifest_checks",
        ]


def test_load_config_file_contents_pyproject_toml_no_bouncer_section(
    monkeypatch,
    tmp_path,
):
    monkeypatch.chdir(tmp_path)

    pyproject_file = tmp_path / "pyproject.toml"
    pyproject_file.write_text(PYPROJECT_TOML_MISSPELLED_CONFIG)

    with pytest.raises(DbtBouncerConfigError):
        load_config_file_contents(
            config_file_path=tmp_path / "pyproject.toml",
            allow_default_config_file_creation=False,
        )


def test_validate_conf_target_default_value(monkeypatch):
    monkeypatch.delenv("DBT_PROJECT_DIR", raising=False)
    ctx = typer.Context(
        get_command(app),
        obj={
            "config_file_path": "",
            "custom_checks_dir": None,
        },
    )

    with ctx:
        bouncer_config = validate_conf(
            check_categories=["manifest_checks"],
            config_file_contents={
                "manifest_checks": [
                    {"name": "check_model_has_unique_test"},
                    {"name": "check_exposure_based_on_view"},
                ]
            },
        )

    assert bouncer_config.dbt_artifacts_dir == "./target"


def test_validate_conf_target_env_var():
    ctx = typer.Context(
        get_command(app),
        obj={
            "config_file_path": "",
            "custom_checks_dir": None,
        },
    )

    with ctx, pytest.MonkeyPatch.context() as mp:
        mp.setenv("DBT_PROJECT_DIR", "my_dbt_project_dir")
        bouncer_config = validate_conf(
            check_categories=["manifest_checks"],
            config_file_contents={
                "manifest_checks": [
                    {"name": "check_model_has_unique_test"},
                    {"name": "check_exposure_based_on_view"},
                ]
            },
        )

    assert bouncer_config.dbt_artifacts_dir == "my_dbt_project_dir/target"


def test_validate_conf_target_override(monkeypatch):
    monkeypatch.delenv("DBT_PROJECT_DIR", raising=False)
    ctx = typer.Context(
        get_command(app),
        obj={
            "config_file_path": "",
            "custom_checks_dir": None,
        },
    )

    with ctx:
        bouncer_config = validate_conf(
            check_categories=["manifest_checks"],
            config_file_contents={
                "dbt_artifacts_dir": "somewhere_over_there/target",
                "manifest_checks": [
                    {"name": "check_model_has_unique_test"},
                    {"name": "check_exposure_based_on_view"},
                ],
            },
        )

    assert bouncer_config.dbt_artifacts_dir == "somewhere_over_there/target"


invalid_confs = [
    (
        f,
        pytest.raises(Exception),  # ruff: ignore[pytest-raises-too-broad]
    )
    for f in Path("./tests/unit/config_files/invalid").glob("*.yml")
]


@pytest.mark.parametrize(
    ("f", "expectation"),
    invalid_confs,
    ids=[f.stem for f, _ in invalid_confs],
)
def test_validate_conf_invalid(f, expectation):
    with Path.open(f, "r", encoding="utf-8") as fp:
        conf = yaml.safe_load(fp)

    ctx = typer.Context(
        get_command(app),
        obj={
            "config_file_path": "",
            "custom_checks_dir": None,
        },
    )

    with ctx as _, expectation as _:
        result = validate_conf(
            check_categories=[x for x in conf if x.endswith("_checks")],
            config_file_contents=conf,
        )
        assert isinstance(result.exception, (RuntimeError, PydanticUserError))


def test_validate_conf_incorrect_name():
    ctx = typer.Context(
        get_command(app),
        obj={
            "config_file_path": "",
            "custom_checks_dir": None,
        },
    )

    with ctx, pytest.raises(Exception) as excinfo:  # ruff: ignore[pytest-raises-too-broad]
        validate_conf(
            check_categories=["manifest_checks"],
            config_file_contents={
                "manifest_checks": [{"name": "check_model_has_unique_tst"}]
            },
        )

    assert (
        str(excinfo.value)
        == "1. Check 'check_model_has_unique_tst' does not match any of the expected checks. Did you mean 'check_model_has_unique_test'?"
    )


def test_validate_conf_incorrect_names():
    ctx = typer.Context(
        get_command(app),
        obj={
            "config_file_path": "",
            "custom_checks_dir": None,
        },
    )

    with ctx, pytest.raises(Exception) as excinfo:  # ruff: ignore[pytest-raises-too-broad]
        validate_conf(
            check_categories=["manifest_checks"],
            config_file_contents={
                "manifest_checks": [
                    {"name": "check_model_has_unique_tst"},
                    {"name": "check_exposure_based_on_viw"},
                ]
            },
        )

    assert (
        str(excinfo.value)
        == """1. Check 'check_model_has_unique_tst' does not match any of the expected checks. Did you mean 'check_model_has_unique_test'?
2. Check 'check_exposure_based_on_viw' does not match any of the expected checks. Did you mean 'check_exposure_based_on_view'?"""
    )


@pytest.mark.parametrize(
    "manifest_checks",
    [
        pytest.param(
            [{"name": "check_column_names", "column_name_pattern": "x"}],
            id="only_misplaced_check",
        ),
        pytest.param(
            [
                {"name": "check_model_description_populated"},
                {"name": "check_column_names", "column_name_pattern": "x"},
            ],
            id="next_to_a_valid_check",
        ),
        pytest.param(
            [{"code": "CA009", "column_name_pattern": "x"}],
            id="rule_code",
        ),
    ],
)
def test_validate_conf_check_in_wrong_category(manifest_checks):
    """A check under another category's key is a config error naming the right key.

    Before, a category holding only misplaced checks skipped validation and the run
    crashed later with an ``AttributeError``.
    """
    with pytest.raises(DbtBouncerConfigError) as excinfo:
        validate_conf(
            check_categories=["manifest_checks"],
            config_file_contents={"manifest_checks": manifest_checks},
        )

    assert str(excinfo.value) == (
        "1. `check_column_names` is a `catalog_checks` check, but it is configured "
        "under `manifest_checks`. Move it to `catalog_checks`."
    )
    assert excinfo.value.details[0]["loc"] == (
        "manifest_checks",
        len(manifest_checks) - 1,
        "name",
    )


def test_validate_conf_invalid_parameter_type():
    """A wrong parameter type surfaces Pydantic's detail rather than an empty error."""
    ctx = typer.Context(
        get_command(app),
        obj={
            "config_file_path": "",
            "custom_checks_dir": None,
        },
    )

    with ctx, pytest.raises(DbtBouncerConfigError) as excinfo:
        validate_conf(
            check_categories=["manifest_checks"],
            config_file_contents={
                "manifest_checks": [
                    {
                        "name": "check_model_names",
                        "model_name_pattern": ["not-a-string"],
                    }
                ]
            },
        )

    message = str(excinfo.value)
    assert message.startswith("1. ")
    assert "manifest_checks" in message
    assert "model_name_pattern" in message
    assert "Input should be a valid string" in message


valid_confs = [
    (
        f,
        does_not_raise(),
    )
    for f in Path("./tests/unit/config_files/valid").glob("*.yml")
]


@pytest.mark.parametrize(
    ("f", "expectation"),
    valid_confs,
    ids=[f.stem for f, _ in valid_confs],
)
def test_validate_conf_valid(f, expectation):
    with Path.open(f, "r", encoding="utf-8") as fp:
        conf = yaml.safe_load(fp)

    ctx = typer.Context(
        get_command(app),
        obj={
            "config_file_path": "",
            "custom_checks_dir": None,
        },
    )

    with ctx, expectation:
        validate_conf(
            check_categories=[x for x in conf if x.endswith("_checks")],
            config_file_contents=conf,
        )


valid_toml_confs = [
    (
        f,
        does_not_raise(),
    )
    for f in Path("./tests/unit/config_files/valid").glob("*.toml")
]


@pytest.mark.parametrize(
    ("f", "expectation"),
    valid_toml_confs,
    ids=[f.stem for f, _ in valid_toml_confs],
)
def test_validate_conf_valid_toml(f, expectation):
    with Path.open(f, "rb") as fp:
        conf = tomllib.load(fp)

    ctx = typer.Context(
        get_command(app),
        obj={
            "config_file_path": "",
            "custom_checks_dir": None,
        },
    )

    with ctx, expectation:
        validate_conf(
            check_categories=[x for x in conf if x.endswith("_checks")],
            config_file_contents=conf,
        )


def test_lint_config_file_valid(tmp_path):
    """Test lint_config_file with a valid config."""
    from dbt_bouncer.configuration_file.validator import lint_config_file

    config = {
        "manifest_checks": [
            {"name": "check_model_description_populated"},
        ],
    }
    config_file = tmp_path / "dbt-bouncer.yml"
    with Path.open(config_file, "w", encoding="utf-8") as f:
        yaml.dump(config, f)

    issues = lint_config_file(config_file)
    assert issues == []


def test_lint_config_file_deprecated_check_name_is_not_an_error(tmp_path, caplog):
    """A deprecated check name lints clean and logs a deprecation warning."""
    from dbt_bouncer.configuration_file.validator import lint_config_file

    config = {
        "manifest_checks": [
            {
                "name": "check_model_description_contains_regex_pattern",
                "regexp_pattern": ".*",
            },
        ],
    }
    config_file = tmp_path / "dbt-bouncer.yml"
    with Path.open(config_file, "w", encoding="utf-8") as f:
        yaml.dump(config, f)

    issues = lint_config_file(config_file)
    assert issues == []
    assert "deprecated" in caplog.text


def test_lint_config_file_reports_the_line_of_each_check(tmp_path):
    """An issue carries the line of its check in the file, not its list index."""
    from dbt_bouncer.configuration_file.validator import lint_config_file

    config_file = tmp_path / "dbt-bouncer.yml"
    config_file.write_text(
        "# A comment\n"  # line 1
        "dbt_artifacts_dir: target\n"  # line 2
        "\n"  # line 3
        "manifest_checks:\n"  # line 4
        "  - name: check_model_names\n"  # line 5
        "    model_name_pattern: ^stg_\n"  # line 6
        "  - name: check_model_does_not_exist\n"  # line 7
        "  - description: no name\n"  # line 8
        "  - just a string\n"  # line 9
        "  - name: [check_model_names]\n"  # line 10
        "run_results_checks: not a list\n"  # line 11
    )

    lines_by_message = {
        issue["message"].split(".")[0]: issue["line"]
        for issue in lint_config_file(config_file)
    }

    assert lines_by_message == {
        "'run_results_checks' must be a list, got str": 11,
        "Check 'name' must be a string, got list": 10,
        "Check is missing required 'name' or 'code' field": 8,
        "Check must be a dictionary, got str": 9,
        "Unknown check name 'check_model_does_not_exist'": 7,
    }


def test_lint_config_file_missing_name(tmp_path):
    """Test lint_config_file with missing name field."""
    from dbt_bouncer.configuration_file.validator import lint_config_file

    config = {
        "manifest_checks": [
            {"description": "Missing name field"},
        ],
    }
    config_file = tmp_path / "dbt-bouncer.yml"
    with Path.open(config_file, "w", encoding="utf-8") as f:
        yaml.dump(config, f)

    issues = lint_config_file(config_file)
    assert len(issues) == 1
    assert issues[0]["message"] == "Check is missing required 'name' or 'code' field"
    assert issues[0]["severity"] == "error"


@pytest.mark.parametrize(
    "check_entry",
    [
        pytest.param({"name": ""}, id="empty_name"),
        pytest.param({"name": None}, id="null_name"),
        pytest.param({"code": ""}, id="empty_code"),
        pytest.param({"code": None}, id="null_code"),
    ],
)
def test_lint_config_file_blank_name_or_code(check_entry, tmp_path):
    """Test lint_config_file reports blank name/code rather than raising."""
    from dbt_bouncer.configuration_file.validator import lint_config_file

    config = {"manifest_checks": [check_entry]}
    config_file = tmp_path / "dbt-bouncer.yml"
    with Path.open(config_file, "w", encoding="utf-8") as f:
        yaml.dump(config, f)

    issues = lint_config_file(config_file)
    assert len(issues) == 1
    assert issues[0]["message"] == "Check is missing required 'name' or 'code' field"
    assert issues[0]["severity"] == "error"


@pytest.mark.parametrize(
    ("check_entry", "expected_type"),
    [
        pytest.param({"name": ["check_model_names"]}, "list", id="list_name"),
        pytest.param({"name": {"a": "b"}}, "dict", id="dict_name"),
        pytest.param({"name": 123}, "int", id="int_name"),
        pytest.param({"code": ["MO001"]}, "list", id="list_code"),
    ],
)
def test_lint_config_file_non_string_name(check_entry, expected_type, tmp_path):
    """A non-string name is reported by type, not stringified and fuzzy-matched.

    Stringifying first produced messages like "Unknown check name
    '['check_model_names']'. Did you mean 'check_model_names'?", which points at
    a name the user never wrote.
    """
    from dbt_bouncer.configuration_file.validator import lint_config_file

    config = {"manifest_checks": [check_entry]}
    config_file = tmp_path / "dbt-bouncer.yml"
    with Path.open(config_file, "w", encoding="utf-8") as f:
        yaml.dump(config, f)

    issues = lint_config_file(config_file)
    assert len(issues) == 1
    assert issues[0]["message"] == f"Check 'name' must be a string, got {expected_type}"
    assert issues[0]["severity"] == "error"


def test_lint_config_file_misspelt_name_still_suggests(tmp_path):
    """A genuine typo still gets a nearest-match suggestion."""
    from dbt_bouncer.configuration_file.validator import lint_config_file

    config = {"manifest_checks": [{"name": "check_model_nams"}]}
    config_file = tmp_path / "dbt-bouncer.yml"
    with Path.open(config_file, "w", encoding="utf-8") as f:
        yaml.dump(config, f)

    issues = lint_config_file(config_file)
    assert len(issues) == 1
    assert issues[0]["message"] == (
        "Unknown check name 'check_model_nams'. Did you mean 'check_model_names'?"
    )


def test_lint_config_file_yaml_syntax_error(tmp_path):
    """Test lint_config_file with YAML syntax error."""
    from dbt_bouncer.configuration_file.validator import lint_config_file

    config_file = tmp_path / "dbt-bouncer.yml"
    with Path.open(config_file, "w", encoding="utf-8") as f:
        f.write("manifest_checks:\n  - name: test\n    invalid yaml: [}")

    issues = lint_config_file(config_file)
    assert len(issues) == 1
    assert "YAML syntax error" in issues[0]["message"]
    assert issues[0]["severity"] == "error"


def test_lint_config_file_unexpected_exception(monkeypatch, tmp_path):
    """Test lint_config_file logs and reports unexpected exceptions instead of swallowing them."""
    from dbt_bouncer.configuration_file.validator import lint_config_file

    config_file = tmp_path / "dbt-bouncer.yml"
    config_file.write_text("manifest_checks:\n  - name: check_model_has_description\n")

    monkeypatch.setattr(
        Path,
        "read_text",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            PermissionError("access denied")
        ),
    )

    issues = lint_config_file(config_file)
    assert len(issues) == 1
    assert "Unexpected error during config parsing" in issues[0]["message"]
    assert "access denied" in issues[0]["message"]
    assert issues[0]["severity"] == "error"


def test_lint_config_file_not_list(tmp_path):
    """Test lint_config_file when check category is not a list."""
    from dbt_bouncer.configuration_file.validator import lint_config_file

    config = {
        "manifest_checks": "not a list",
    }
    config_file = tmp_path / "dbt-bouncer.yml"
    with Path.open(config_file, "w", encoding="utf-8") as f:
        yaml.dump(config, f)

    issues = lint_config_file(config_file)
    assert len(issues) == 1
    assert "must be a list" in issues[0]["message"]


def test_lint_config_file_empty(tmp_path):
    """Test lint_config_file with empty config."""
    from dbt_bouncer.configuration_file.validator import lint_config_file

    config_file = tmp_path / "dbt-bouncer.yml"
    config_file.write_text("")

    issues = lint_config_file(config_file)
    assert len(issues) == 1
    assert issues[0]["message"] == "Config file is empty"


def test_lint_config_file_not_yaml(tmp_path):
    """Test lint_config_file with non-YAML file."""
    from dbt_bouncer.configuration_file.validator import lint_config_file

    config_file = tmp_path / "dbt-bouncer.txt"
    config_file.write_text("not yaml")

    issues = lint_config_file(config_file)
    assert issues == []


def test_lint_config_file_multiple_issues(tmp_path):
    """Test lint_config_file with multiple issues."""
    from dbt_bouncer.configuration_file.validator import lint_config_file

    config = {
        "manifest_checks": [
            {"description": "Missing name 1"},
            {"name": "check_model_description_populated"},
            {"description": "Missing name 2"},
        ],
    }
    config_file = tmp_path / "dbt-bouncer.yml"
    with Path.open(config_file, "w", encoding="utf-8") as f:
        yaml.dump(config, f)

    issues = lint_config_file(config_file)
    assert len(issues) == 2


def test_get_stub_namespace_nested_dict_is_real_class():
    """NestedDict must be the real class, not Any — it is used in config fields."""
    from dbt_bouncer.check_framework.exceptions import NestedDict

    ns = _get_stub_namespace()
    assert ns["NestedDict"] is NestedDict


def test_get_stub_namespace_artifact_types_are_any():
    """All types except NestedDict should be Any stubs."""
    ns = _get_stub_namespace()
    for key, value in ns.items():
        if key != "NestedDict":
            assert value is Any, f"{key} should be Any but is {value}"


def test_validate_conf_with_stub_namespace(monkeypatch):
    """Config validation must succeed using stub types (no real artifact imports needed)."""
    monkeypatch.delenv("DBT_PROJECT_DIR", raising=False)
    ctx = typer.Context(
        get_command(app),
        obj={
            "config_file_path": "",
            "custom_checks_dir": None,
        },
    )

    with ctx:
        bouncer_config = validate_conf(
            check_categories=["manifest_checks"],
            config_file_contents={
                "manifest_checks": [
                    {"name": "check_model_has_unique_test"},
                    {"name": "check_exposure_based_on_view"},
                ]
            },
        )

    assert bouncer_config.dbt_artifacts_dir == "./target"


@pytest.fixture
def isolated_cache_dir(tmp_path, monkeypatch):
    """Point the validated-conf cache at a temp directory for the test.

    Returns:
        Path: The temp directory used as the cache root.

    """
    import dbt_bouncer.utils as utils_mod

    monkeypatch.setattr(utils_mod, "get_cache_dir", lambda: tmp_path)
    monkeypatch.delenv("DBT_BOUNCER_DISABLE_CONF_CACHE", raising=False)
    return tmp_path


def test_validate_conf_writes_cache_file_on_cold_path(isolated_cache_dir):
    """First validate_conf call writes a JSON cache file for the resolved conf."""
    ctx = typer.Context(
        get_command(app),
        obj={"config_file_path": "", "custom_checks_dir": None},
    )
    config = {"manifest_checks": [{"name": "check_model_has_unique_test"}]}
    with ctx:
        validate_conf(
            check_categories=["manifest_checks"],
            config_file_contents=config,
        )

    assert len(list(isolated_cache_dir.glob("conf_*.json"))) == 1


def test_validate_conf_warm_path_matches_cold(isolated_cache_dir):  # ruff: ignore[unused-function-argument]
    """A warm validate_conf returns a config equivalent to the cold-path one."""
    config = {
        "manifest_checks": [
            {"name": "check_model_has_unique_test"},
            {"name": "check_exposure_based_on_view"},
        ]
    }
    ctx = typer.Context(
        get_command(app),
        obj={"config_file_path": "", "custom_checks_dir": None},
    )
    with ctx:
        cold = validate_conf(
            check_categories=["manifest_checks"],
            config_file_contents=dict(config),
        )
        warm = validate_conf(
            check_categories=["manifest_checks"],
            config_file_contents=dict(config),
        )

    assert [type(c).__qualname__ for c in warm.manifest_checks] == [
        type(c).__qualname__ for c in cold.manifest_checks
    ]
    assert [c.name for c in warm.manifest_checks] == [
        c.name for c in cold.manifest_checks
    ]
    assert warm.dbt_artifacts_dir == cold.dbt_artifacts_dir


def test_validate_conf_warm_path_rehydrates_nested_dict_field(isolated_cache_dir):  # ruff: ignore[unused-function-argument]
    """Warm-cache load must re-coerce RootModel fields (e.g. NestedDict).

    The warm path uses ``model_construct`` to skip Pydantic's lazy schema
    generation (~2-3ms per check class), then explicitly wraps RootModel
    fields back into typed instances. Without that wrap step, ``keys`` would
    remain a raw ``list`` after JSON round-tripping and break any check that
    called ``.model_dump()`` on it.
    """
    from dbt_bouncer.check_framework.exceptions import NestedDict

    config = {
        "manifest_checks": [
            {"name": "check_model_has_meta_keys", "keys": ["maturity", "owner"]},
        ]
    }
    ctx = typer.Context(
        get_command(app),
        obj={"config_file_path": "", "custom_checks_dir": None},
    )
    with ctx:
        validate_conf(  # cold path: populates the cache
            check_categories=["manifest_checks"],
            config_file_contents=dict(config),
        )
        warm = validate_conf(
            check_categories=["manifest_checks"],
            config_file_contents=dict(config),
        )

    keys = warm.manifest_checks[0].keys
    assert isinstance(keys, NestedDict)
    assert keys.model_dump() == ["maturity", "owner"]


def test_construct_cached_check_does_not_call_model_validate(monkeypatch):
    """``_construct_cached_check`` must not call ``cls.model_validate``.

    This is the perf guarantee the warm cache load depends on:
    ``model_validate`` triggers Pydantic schema generation (~2-3ms per check
    class) which dominated warm-load cost before this optimisation. Failing
    this test means the warm path has regressed.
    """
    from dbt_bouncer.checks.manifest.models.code import CheckModelMaxNumberOfLines
    from dbt_bouncer.configuration_file.validator import _construct_cached_check

    def boom(*_args, **_kwargs):
        raise AssertionError("model_validate must not be called on the warm path")

    monkeypatch.setattr(CheckModelMaxNumberOfLines, "model_validate", boom)

    instance = _construct_cached_check(
        CheckModelMaxNumberOfLines, {"name": "check_model_max_number_of_lines"}
    )
    assert instance.name == "check_model_max_number_of_lines"


def test_construct_cached_check_rewraps_nested_dict_field():
    """RootModel-typed fields must be re-wrapped after ``model_construct``."""
    from dbt_bouncer.check_framework.exceptions import NestedDict
    from dbt_bouncer.checks.manifest.models.meta import CheckModelHasMetaKeys
    from dbt_bouncer.configuration_file.validator import _construct_cached_check

    instance = _construct_cached_check(
        CheckModelHasMetaKeys,
        {"name": "check_model_has_meta_keys", "keys": ["maturity"]},
    )

    assert isinstance(instance.keys, NestedDict)
    assert instance.keys.model_dump() == ["maturity"]


def test_construct_cached_check_converts_enum_fields():
    """Enum fields must be enum members after ``model_construct``, as on a cold run."""
    from dbt_bouncer.checks.manifest.models.code import (
        CheckModelMaterializationPermitted,
    )
    from dbt_bouncer.configuration_file.validator import _construct_cached_check
    from dbt_bouncer.enums import CheckSeverity, Materialization

    instance = _construct_cached_check(
        CheckModelMaterializationPermitted,
        {
            "name": "check_model_materialization_permitted",
            "materialization": "table",
            "permitted_materializations": ["view", "ephemeral"],
            "severity": "warn",
        },
    )

    assert instance.materialization is Materialization.TABLE
    assert instance.permitted_materializations == [
        Materialization.VIEW,
        Materialization.EPHEMERAL,
    ]
    assert all(
        isinstance(m, Materialization) for m in instance.permitted_materializations
    )
    assert instance.severity is CheckSeverity.WARN


def test_construct_cached_check_keeps_none_enum_field():
    """An optional enum field that is ``None`` in the cache stays ``None``."""
    from dbt_bouncer.checks.manifest.models.code import CheckModelMaxNumberOfLines
    from dbt_bouncer.configuration_file.validator import _construct_cached_check

    instance = _construct_cached_check(
        CheckModelMaxNumberOfLines,
        {"name": "check_model_max_number_of_lines", "materialization": None},
    )

    assert instance.materialization is None


def test_construct_cached_check_does_not_mutate_input():
    """The ``data`` dict passed in must not be mutated.

    The caller (``_load_cached_conf``) hands us ``item["data"]`` from the
    deserialised cache payload. Mutating it would surprise any future caller
    that expects ``item["data"]`` to remain raw JSON values.
    """
    from dbt_bouncer.checks.manifest.models.meta import CheckModelHasMetaKeys
    from dbt_bouncer.configuration_file.validator import _construct_cached_check

    original = {"name": "check_model_has_meta_keys", "keys": ["maturity"]}
    snapshot = {"name": original["name"], "keys": list(original["keys"])}

    _construct_cached_check(CheckModelHasMetaKeys, original)

    assert original == snapshot


def test_validate_conf_disable_env_var_skips_cache(isolated_cache_dir, monkeypatch):
    """DBT_BOUNCER_DISABLE_CONF_CACHE=1 must skip both read and write paths."""
    monkeypatch.setenv("DBT_BOUNCER_DISABLE_CONF_CACHE", "1")
    ctx = typer.Context(
        get_command(app),
        obj={"config_file_path": "", "custom_checks_dir": None},
    )
    with ctx:
        validate_conf(
            check_categories=["manifest_checks"],
            config_file_contents={
                "manifest_checks": [{"name": "check_model_has_unique_test"}]
            },
        )

    assert list(isolated_cache_dir.glob("conf_*.json")) == []


def test_validate_conf_invalid_cache_falls_back_to_cold_path(isolated_cache_dir):
    """A corrupt or wrong-version cache file is ignored, not raised."""
    from dbt_bouncer import json_utils
    from dbt_bouncer.utils import compute_conf_cache_key
    from dbt_bouncer.version import version

    config = {"manifest_checks": [{"name": "check_model_has_unique_test"}]}
    ver = version()
    key = compute_conf_cache_key(ver, config, ["manifest_checks"])
    cache_file = isolated_cache_dir / f"conf_{ver}_{key}.json"
    cache_file.write_bytes(json_utils.dumps({"v": 999, "garbage": True}))

    ctx = typer.Context(
        get_command(app),
        obj={"config_file_path": "", "custom_checks_dir": None},
    )
    with ctx:
        bouncer_config = validate_conf(
            check_categories=["manifest_checks"],
            config_file_contents=dict(config),
        )

    assert len(bouncer_config.manifest_checks) == 1
    assert bouncer_config.manifest_checks[0].name == "check_model_has_unique_test"


def test_validate_conf_invalid_enum_in_cache_falls_back_to_cold_path(
    isolated_cache_dir,
):
    """A cached enum value that is no longer valid is ignored, not raised."""
    from dbt_bouncer.enums import Materialization

    config = {
        "manifest_checks": [
            {
                "name": "check_model_materialization_permitted",
                "permitted_materializations": ["view"],
            }
        ]
    }
    ctx = typer.Context(
        get_command(app),
        obj={"config_file_path": "", "custom_checks_dir": None},
    )
    with ctx:
        validate_conf(
            check_categories=["manifest_checks"],
            config_file_contents=dict(config),
        )
        (cache_file,) = isolated_cache_dir.glob("conf_*.json")
        cache_file.write_text(
            cache_file.read_text().replace('"view"', '"not_a_materialization"')
        )
        bouncer_config = validate_conf(
            check_categories=["manifest_checks"],
            config_file_contents=dict(config),
        )

    assert bouncer_config.manifest_checks[0].permitted_materializations == [
        Materialization.VIEW
    ]


CUSTOM_CHECK_SOURCE = '''\
"""Trivial custom check used to exercise the conf cache + custom_checks_dir path."""

from dbt_bouncer.check_framework.decorator import check


@check
def check_custom_noop(model) -> None:  # pragma: no cover - never executed in cache tests
    """No-op check for tests."""
'''


def _write_custom_checks_dir(root: "Path") -> "Path":
    """Materialise a minimal valid custom checks directory under ``root``.

    Returns:
        Path: The directory containing the custom check.

    """
    custom_dir = root / "custom_checks"
    (custom_dir / "manifest").mkdir(parents=True, exist_ok=True)
    (custom_dir / "manifest" / "check_custom_noop.py").write_text(CUSTOM_CHECK_SOURCE)
    return custom_dir


def test_validate_conf_warm_path_with_custom_checks_dir(isolated_cache_dir, tmp_path):  # ruff: ignore[unused-function-argument]
    """Cold + warm runs against a custom_checks_dir must agree.

    Exercises both ``compute_conf_cache_key``'s custom-dir mtime hashing and
    the cached-class lookup for non-``dbt_bouncer.checks.*`` modules.
    """
    custom_dir = _write_custom_checks_dir(tmp_path)
    config = {"manifest_checks": [{"name": "check_custom_noop"}]}

    ctx = typer.Context(
        get_command(app),
        obj={"config_file_path": "", "custom_checks_dir": str(custom_dir)},
    )
    with ctx:
        cold = validate_conf(
            check_categories=["manifest_checks"],
            config_file_contents=dict(config),
            custom_checks_dir=custom_dir,
        )
        warm = validate_conf(
            check_categories=["manifest_checks"],
            config_file_contents=dict(config),
            custom_checks_dir=custom_dir,
        )

    assert len(cold.manifest_checks) == 1
    assert len(warm.manifest_checks) == 1
    assert (
        type(warm.manifest_checks[0]).__qualname__
        == type(cold.manifest_checks[0]).__qualname__
        == "CheckCustomNoop"
    )
    assert warm.manifest_checks[0].name == cold.manifest_checks[0].name


def test_compute_conf_cache_key_includes_custom_checks_dir(tmp_path):
    """Editing a file under custom_checks_dir must invalidate the conf cache key."""
    import os
    import time

    from dbt_bouncer.utils import compute_conf_cache_key

    custom_dir = _write_custom_checks_dir(tmp_path)
    config = {"manifest_checks": [{"name": "check_custom_noop"}]}

    key_before = compute_conf_cache_key(
        "0.0.0", config, ["manifest_checks"], custom_checks_dir=custom_dir
    )
    target = custom_dir / "manifest" / "check_custom_noop.py"
    os.utime(target, (time.time(), time.time() + 5))
    key_after = compute_conf_cache_key(
        "0.0.0", config, ["manifest_checks"], custom_checks_dir=custom_dir
    )

    assert key_before != key_after


def test_deprecated_regex_check_name_is_aliased(caplog):
    contents = {
        "manifest_checks": [
            {
                "name": "check_model_description_contains_regex_pattern",
                "regexp_pattern": ".*x.*",
            }
        ]
    }
    result = apply_deprecated_check_name_aliases(contents)
    assert (
        result["manifest_checks"][0]["name"]
        == "check_model_description_contains_regexp_pattern"
    )
    assert "deprecated" in caplog.text


def test_validate_conf_deprecated_regex_check_name_still_runs(caplog):
    """A config using the old check name validates and runs the renamed check."""
    ctx = typer.Context(
        get_command(app),
        obj={
            "config_file_path": "",
            "custom_checks_dir": None,
        },
    )

    with ctx:
        conf = validate_conf(
            check_categories=["manifest_checks"],
            config_file_contents={
                "manifest_checks": [
                    {
                        "name": "check_model_description_contains_regex_pattern",
                        "regexp_pattern": ".*pattern_to_match.*",
                    }
                ]
            },
        )

    assert conf.manifest_checks[0].name == (
        "check_model_description_contains_regexp_pattern"
    )
    assert "deprecated" in caplog.text


def test_validate_conf_extra_top_level_key_suggestion():
    """An unknown top-level key gets a did-you-mean suggestion."""
    ctx = typer.Context(
        get_command(app),
        obj={
            "config_file_path": "",
            "custom_checks_dir": None,
        },
    )

    with ctx, pytest.raises(DbtBouncerConfigError) as excinfo:
        validate_conf(
            check_categories=["manifest_checks"],
            config_file_contents={
                "severtiy": "warn",
                "manifest_checks": [{"name": "check_model_description_populated"}],
            },
        )

    assert "severtiy: Extra inputs are not permitted. Did you mean 'severity'?" in str(
        excinfo.value
    )


def test_validate_conf_extra_check_key_suggestion():
    """An unknown check parameter gets a did-you-mean suggestion."""
    ctx = typer.Context(
        get_command(app),
        obj={
            "config_file_path": "",
            "custom_checks_dir": None,
        },
    )

    with ctx, pytest.raises(DbtBouncerConfigError) as excinfo:
        validate_conf(
            check_categories=["manifest_checks"],
            config_file_contents={
                "manifest_checks": [
                    {
                        "name": "check_model_names",
                        "model_name_patern": "^stg_",
                    }
                ]
            },
        )

    assert (
        "model_name_patern: Extra inputs are not permitted. "
        "Did you mean 'model_name_pattern'?"
    ) in str(excinfo.value)


def test_validate_conf_error_details_carry_loc():
    """Structured details on the raised error carry the Pydantic loc tuples."""
    ctx = typer.Context(
        get_command(app),
        obj={
            "config_file_path": "",
            "custom_checks_dir": None,
        },
    )

    with ctx, pytest.raises(DbtBouncerConfigError) as excinfo:
        validate_conf(
            check_categories=["manifest_checks"],
            config_file_contents={
                "severtiy": "warn",
                "manifest_checks": [{"name": "check_model_description_populated"}],
            },
        )

    details = excinfo.value.details
    assert details is not None
    assert details[0]["loc"] == ("severtiy",)


def test_suggest_closest_returns_empty_for_distant_key():
    """No suggestion is offered when nothing is within the distance cap."""
    from dbt_bouncer.configuration_file.validator import _suggest_closest

    assert _suggest_closest("severtiy", ["severity"]) != ""
    assert _suggest_closest("completely_unrelated", ["severity", "include"]) == ""
    assert _suggest_closest("anything", []) == ""


def test_resolve_loc_line(tmp_path):
    """Loc tuples resolve to the line of the deepest matching YAML key."""
    from dbt_bouncer.configuration_file.validator import _resolve_loc_line

    config_file = tmp_path / "dbt-bouncer.yml"
    config_file.write_text(
        "severtiy: warn\n"
        "manifest_checks:\n"
        "  - name: check_model_names\n"
        "    model_name_patern: ^stg_\n"
    )

    assert _resolve_loc_line(config_file, ("severtiy",)) == 1
    assert (
        _resolve_loc_line(
            config_file,
            ("manifest_checks", 0, "check_model_names", "model_name_patern"),
        )
        == 4
    )
    # The union tag is not a YAML key, so the walk stops at the check item.
    assert (
        _resolve_loc_line(
            config_file,
            ("manifest_checks", 0, "check_model_names", "model_name_pattern"),
        )
        == 3
    )
    # Unresolvable inputs fall back to line 1.
    assert _resolve_loc_line(config_file, ("manifest_checks", 99)) == 2
    assert _resolve_loc_line(tmp_path / "dbt-bouncer.toml", ("severtiy",)) == 1


def test_lint_config_file_deep_valid(tmp_path):
    """A config that passes full validation yields no issues."""
    from dbt_bouncer.configuration_file.validator import lint_config_file_deep

    config_file = tmp_path / "dbt-bouncer.yml"
    config_file.write_text(
        "manifest_checks:\n  - name: check_model_description_populated\n"
    )

    assert lint_config_file_deep(config_file) == []


def test_lint_config_file_deep_reports_line_and_suggestion(tmp_path):
    """Full validation issues carry resolved line numbers and suggestions."""
    from dbt_bouncer.configuration_file.validator import lint_config_file_deep

    config_file = tmp_path / "dbt-bouncer.yml"
    config_file.write_text(
        "severtiy: warn\n"
        "manifest_checks:\n"
        "  - name: check_model_description_populated\n"
    )

    issues = lint_config_file_deep(config_file)

    assert len(issues) == 1
    assert issues[0]["line"] == 1
    assert "Did you mean 'severity'?" in issues[0]["message"]


def test_lint_config_file_deep_toml(tmp_path):
    """TOML configs are fully validated, with issues reported at line 1."""
    from dbt_bouncer.configuration_file.validator import lint_config_file_deep

    config_file = tmp_path / "dbt-bouncer.toml"
    config_file.write_text(
        'severtiy = "warn"\n'
        "[[manifest_checks]]\n"
        'name = "check_model_description_populated"\n'
    )

    issues = lint_config_file_deep(config_file)

    assert len(issues) == 1
    assert issues[0]["line"] == 1
    assert "severtiy" in issues[0]["message"]


@pytest.mark.parametrize(
    ("file_name", "contents", "match"),
    [
        pytest.param("dbt-bouncer.yml", "", "is empty", id="empty_yaml"),
        pytest.param(
            "dbt-bouncer.yml", "# only a comment\n", "is empty", id="comment_only_yaml"
        ),
        pytest.param(
            "dbt-bouncer.yml",
            "- name: check_model_names\n",
            "must contain a mapping",
            id="yaml_list",
        ),
        pytest.param(
            "dbt-bouncer.yml",
            "manifest_checks:\n  - name: [\n",
            "is not valid YAML",
            id="yaml_syntax_error",
        ),
        pytest.param(
            "dbt-bouncer.toml",
            "[[manifest_checks]\nname = 1\n",
            "is not valid TOML",
            id="toml_syntax_error",
        ),
    ],
)
def test_load_config_file_contents_rejects_unusable_file(
    tmp_path, file_name, contents, match
):
    """A config file that cannot be loaded raises a config error, not a traceback."""
    config_file = tmp_path / file_name
    config_file.write_text(contents)

    with pytest.raises(DbtBouncerConfigError, match=match):
        load_config_file_contents(config_file_path=config_file)


@pytest.mark.parametrize(
    "config",
    [
        pytest.param(
            {
                "manifest_checks": [
                    {"name": "check_model_description_populated", "include": "[bad"}
                ]
            },
            id="check_include",
        ),
        pytest.param(
            {
                "manifest_checks": [
                    {
                        "name": "check_model_description_populated",
                        "exclude": ["^models/ok", "(bad"],
                    }
                ]
            },
            id="check_exclude_list",
        ),
        pytest.param(
            {
                "include": "[bad",
                "manifest_checks": [{"name": "check_model_description_populated"}],
            },
            id="global_include",
        ),
        pytest.param(
            {
                "manifest_checks": [
                    {"name": "check_model_names", "model_name_pattern": "^stg_("}
                ]
            },
            id="check_param",
        ),
    ],
)
def test_validate_conf_rejects_invalid_regex(config, monkeypatch):
    """Invalid regexes are config errors at load time, like invalid selectors."""
    monkeypatch.setenv("DBT_BOUNCER_DISABLE_CONF_CACHE", "1")

    with pytest.raises(DbtBouncerConfigError, match="Invalid regex pattern"):
        validate_conf(check_categories=["manifest_checks"], config_file_contents=config)


_CONFIG_LEAF = st.none() | st.booleans() | st.integers() | st.text(max_size=12)
_CONFIG_RECURSIVE = st.recursive(
    _CONFIG_LEAF,
    lambda c: (
        st.lists(c, max_size=4) | st.dictionaries(st.text(max_size=8), c, max_size=4)
    ),
    max_leaves=20,
)
_ARBITRARY_CONFIG_STRATEGY = st.fixed_dictionaries(
    {},
    optional={
        "catalog_checks": _CONFIG_RECURSIVE,
        "include": st.text(max_size=16),
        "manifest_checks": _CONFIG_RECURSIVE,
        "run_results_checks": _CONFIG_RECURSIVE,
        "severity": st.sampled_from(["error", "warn", "bogus"]),
    },
)


@settings(max_examples=64, deadline=None)
@given(_ARBITRARY_CONFIG_STRATEGY)
def test_validate_conf_never_crashes(raw: dict[str, Any]):
    """Config 'total function' test: validate_conf returns or raises DbtBouncerConfigError with a loc."""
    exc: DbtBouncerConfigError | None = None
    with mock.patch.dict(os.environ, {"DBT_BOUNCER_DISABLE_CONF_CACHE": "1"}):
        try:
            conf = validate_conf(raw)
            assert conf is not None
        except DbtBouncerConfigError as e:
            exc = e

    if exc is not None:
        assert exc.details is not None
        assert len(exc.details) > 0
        for d in exc.details:
            assert "loc" in d
            assert isinstance(d["loc"], tuple)


@settings(max_examples=40, deadline=None)
@given(_ARBITRARY_CONFIG_STRATEGY)
def test_validate_cli_never_crashes(raw: dict[str, Any]):
    """The validate CLI exits cleanly without crashing for any generated config."""
    with (
        tempfile.TemporaryDirectory() as tmp_dir,
        mock.patch.dict(os.environ, {"DBT_BOUNCER_DISABLE_CONF_CACHE": "1"}),
    ):
        config_file = Path(tmp_dir) / "dbt-bouncer.yml"
        config_file.write_text(yaml.safe_dump(raw), encoding="utf-8")

        result = CliRunner().invoke(
            app, ["validate", "--config-file", str(config_file)]
        )
        assert result.exit_code in (ExitCode.SUCCESS, ExitCode.CHECK_ERRORS)
        assert result.exception is None or isinstance(result.exception, SystemExit)


_INVALID_REGEX_PATTERNS = [
    "[unclosed",
    "(unclosed",
    "*bad_quantifier",
    "[a-",
    "(?P<",
    "\\",
]

_WRONG_TYPED_PARAM_VALUES = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(),
    st.floats(allow_nan=False, allow_infinity=False),
    st.sampled_from(_INVALID_REGEX_PATTERNS),
    st.lists(st.integers(), max_size=3),
    st.dictionaries(st.text(max_size=5), st.integers(), max_size=2),
)

_REGISTRY = get_check_registry()
_MANIFEST_CHECK_NAMES = sorted(
    name for name, cls in _REGISTRY.items() if _get_category(cls) == "manifest"
)
_CATALOG_CHECK_NAMES = sorted(
    name for name, cls in _REGISTRY.items() if _get_category(cls) == "catalog"
)
_RUN_RESULTS_CHECK_NAMES = sorted(
    name for name, cls in _REGISTRY.items() if _get_category(cls) == "run_results"
)

_MANIFEST_CHECK_ENTRY = st.fixed_dictionaries(
    {"name": st.sampled_from(_MANIFEST_CHECK_NAMES)},
    optional={
        "exclude": st.one_of(
            st.sampled_from(_INVALID_REGEX_PATTERNS), _WRONG_TYPED_PARAM_VALUES
        ),
        "include": st.one_of(
            st.sampled_from(_INVALID_REGEX_PATTERNS), _WRONG_TYPED_PARAM_VALUES
        ),
        "model_name_pattern": _WRONG_TYPED_PARAM_VALUES,
        "severity": _WRONG_TYPED_PARAM_VALUES,
    },
)

_CATALOG_CHECK_ENTRY = st.fixed_dictionaries(
    {"name": st.sampled_from(_CATALOG_CHECK_NAMES)},
    optional={
        "column_name_pattern": _WRONG_TYPED_PARAM_VALUES,
        "exclude": st.one_of(
            st.sampled_from(_INVALID_REGEX_PATTERNS), _WRONG_TYPED_PARAM_VALUES
        ),
        "include": st.one_of(
            st.sampled_from(_INVALID_REGEX_PATTERNS), _WRONG_TYPED_PARAM_VALUES
        ),
        "severity": _WRONG_TYPED_PARAM_VALUES,
    },
)

_RUN_RESULTS_CHECK_ENTRY = st.fixed_dictionaries(
    {"name": st.sampled_from(_RUN_RESULTS_CHECK_NAMES)},
    optional={
        "exclude": st.one_of(
            st.sampled_from(_INVALID_REGEX_PATTERNS), _WRONG_TYPED_PARAM_VALUES
        ),
        "include": st.one_of(
            st.sampled_from(_INVALID_REGEX_PATTERNS), _WRONG_TYPED_PARAM_VALUES
        ),
        "max_execution_time": _WRONG_TYPED_PARAM_VALUES,
        "severity": _WRONG_TYPED_PARAM_VALUES,
    },
)

_REAL_CHECKS_WRONG_PARAMS_STRATEGY = st.fixed_dictionaries(
    {},
    optional={
        "catalog_checks": st.lists(_CATALOG_CHECK_ENTRY, max_size=2),
        "exclude": st.one_of(
            st.sampled_from(_INVALID_REGEX_PATTERNS), _WRONG_TYPED_PARAM_VALUES
        ),
        "include": st.one_of(
            st.sampled_from(_INVALID_REGEX_PATTERNS), _WRONG_TYPED_PARAM_VALUES
        ),
        "manifest_checks": st.lists(_MANIFEST_CHECK_ENTRY, max_size=2),
        "run_results_checks": st.lists(_RUN_RESULTS_CHECK_ENTRY, max_size=2),
        "severity": _WRONG_TYPED_PARAM_VALUES,
    },
)


@settings(max_examples=50, deadline=None)
@given(_REAL_CHECKS_WRONG_PARAMS_STRATEGY)
def test_validate_conf_real_checks_wrong_typed_params_never_crashes(
    raw: dict[str, Any],
):
    """Real check names with wrong-typed parameters either pass or raise DbtBouncerConfigError with loc."""
    exc: DbtBouncerConfigError | None = None
    with mock.patch.dict(os.environ, {"DBT_BOUNCER_DISABLE_CONF_CACHE": "1"}):
        try:
            conf = validate_conf(raw)
            assert conf is not None
        except DbtBouncerConfigError as e:
            exc = e

    if exc is not None:
        assert exc.details is not None
        assert len(exc.details) > 0
        assert all("loc" in d and isinstance(d["loc"], tuple) for d in exc.details)


_INVALID_REGEX_STRATEGY = st.one_of(
    st.fixed_dictionaries(
        {
            "include": st.sampled_from(_INVALID_REGEX_PATTERNS),
            "manifest_checks": st.just([{"name": "check_model_description_populated"}]),
        }
    ),
    st.fixed_dictionaries(
        {
            "exclude": st.sampled_from(_INVALID_REGEX_PATTERNS),
            "manifest_checks": st.just([{"name": "check_model_description_populated"}]),
        }
    ),
    st.fixed_dictionaries(
        {
            "manifest_checks": st.lists(
                st.fixed_dictionaries(
                    {
                        "name": st.sampled_from(_MANIFEST_CHECK_NAMES),
                        "include": st.sampled_from(_INVALID_REGEX_PATTERNS),
                    }
                ),
                min_size=1,
                max_size=2,
            ),
        }
    ),
    st.fixed_dictionaries(
        {
            "manifest_checks": st.lists(
                st.fixed_dictionaries(
                    {
                        "name": st.sampled_from(_MANIFEST_CHECK_NAMES),
                        "exclude": st.lists(
                            st.sampled_from(_INVALID_REGEX_PATTERNS),
                            min_size=1,
                            max_size=2,
                        ),
                    }
                ),
                min_size=1,
                max_size=2,
            ),
        }
    ),
)


@settings(max_examples=30, deadline=None)
@given(_INVALID_REGEX_STRATEGY)
def test_invalid_regex_include_exclude_maps_to_exit_code_2(raw: dict[str, Any]):
    """Invalid regexes for include/exclude fail validation with loc and map to exit code 2 (CONFIG_ERROR)."""
    with (
        mock.patch.dict(os.environ, {"DBT_BOUNCER_DISABLE_CONF_CACHE": "1"}),
        pytest.raises(DbtBouncerConfigError) as exc_info,
    ):
        validate_conf(raw)

    assert exc_info.value.details is not None
    assert any(
        d.get("loc") and d["loc"][-1] in ("include", "exclude")
        for d in exc_info.value.details
    )

    with (
        tempfile.TemporaryDirectory() as tmp_dir,
        mock.patch.dict(os.environ, {"DBT_BOUNCER_DISABLE_CONF_CACHE": "1"}),
    ):
        config_file = Path(tmp_dir) / "dbt-bouncer.yml"
        config_file.write_text(yaml.safe_dump(raw), encoding="utf-8")

        result_run = CliRunner().invoke(app, ["run", "--config-file", str(config_file)])
        assert result_run.exit_code == ExitCode.CONFIG_ERROR

        result_val = CliRunner().invoke(
            app, ["validate", "--config-file", str(config_file)]
        )
        assert result_val.exit_code == ExitCode.CHECK_ERRORS


_VALID_REGEX_PATTERNS = st.sampled_from(
    [
        ".*_test$",
        "^dim_",
        "^fct_",
        "^int_",
        "^models",
        "^staging/.*",
        "^stg_",
    ]
)

_VALID_SELECTORS = st.sampled_from(
    [
        "name:stg_customers",
        "package:dbt_utils",
        "path:models/staging",
        "tag:hourly",
        "tag:nightly",
    ]
)

_COMMON_CHECK_PARAMS = {
    "description": st.sampled_from(["CI check", "Check convention", "Team standard"]),
    "exclude": st.one_of(
        _VALID_REGEX_PATTERNS,
        st.lists(_VALID_REGEX_PATTERNS, min_size=1, max_size=2),
    ),
    "include": st.one_of(
        _VALID_REGEX_PATTERNS,
        st.lists(_VALID_REGEX_PATTERNS, min_size=1, max_size=2),
    ),
    "severity": st.sampled_from(["error", "warn"]),
}

_EQUIVALENCE_MANIFEST_CHECK = st.one_of(
    st.fixed_dictionaries(
        {"name": st.just("check_model_description_populated")},
        optional={
            "min_description_length": st.integers(min_value=1, max_value=50),
            **_COMMON_CHECK_PARAMS,
        },
    ),
    st.fixed_dictionaries(
        {"name": st.just("check_model_has_unique_test")},
        optional=_COMMON_CHECK_PARAMS,
    ),
    st.fixed_dictionaries(
        {
            "name": st.just("check_model_materialization_permitted"),
            "permitted_materializations": st.lists(
                st.sampled_from(["ephemeral", "incremental", "table", "view"]),
                min_size=1,
                max_size=3,
                unique=True,
            ),
        },
        optional=_COMMON_CHECK_PARAMS,
    ),
    st.fixed_dictionaries(
        {
            "model_name_pattern": _VALID_REGEX_PATTERNS,
            "name": st.just("check_model_names"),
        },
        optional=_COMMON_CHECK_PARAMS,
    ),
    st.fixed_dictionaries(
        {
            "name": st.just("check_model_has_tags"),
            "tags": st.lists(
                st.sampled_from(["daily", "hourly", "nightly"]), min_size=1, max_size=2
            ),
        },
        optional={"criteria": st.sampled_from(["all", "any"]), **_COMMON_CHECK_PARAMS},
    ),
    st.fixed_dictionaries(
        {
            "keys": st.lists(
                st.sampled_from(
                    [
                        "maturity",
                        "owner",
                        {"contact": ["email", "slack"]},
                    ]
                ),
                min_size=1,
                max_size=2,
            ),
            "name": st.just("check_model_has_meta_keys"),
        },
        optional={"criteria": st.sampled_from(["all", "any"]), **_COMMON_CHECK_PARAMS},
    ),
    st.fixed_dictionaries(
        {
            "include": _VALID_REGEX_PATTERNS,
            "name": st.just("check_model_directories"),
            "permitted_sub_directories": st.lists(
                st.sampled_from(["intermediate", "marts", "staging"]),
                min_size=1,
                max_size=2,
            ),
        },
        optional={k: v for k, v in _COMMON_CHECK_PARAMS.items() if k != "include"},
    ),
    st.fixed_dictionaries(
        {"name": st.just("check_exposure_based_on_view")},
        optional=_COMMON_CHECK_PARAMS,
    ),
)

_EQUIVALENCE_CATALOG_CHECK = st.one_of(
    st.fixed_dictionaries(
        {"name": st.just("check_column_description_populated")},
        optional={
            "min_description_length": st.integers(min_value=1, max_value=50),
            **_COMMON_CHECK_PARAMS,
        },
    ),
    st.fixed_dictionaries(
        {"name": st.just("check_source_columns_are_all_documented")},
        optional={"case_sensitive": st.booleans(), **_COMMON_CHECK_PARAMS},
    ),
    st.fixed_dictionaries(
        {"name": st.just("check_seed_columns_are_all_documented")},
        optional={"case_sensitive": st.booleans(), **_COMMON_CHECK_PARAMS},
    ),
    st.fixed_dictionaries(
        {
            "max_bytes": st.integers(min_value=1000, max_value=100_000),
            "name": st.just("check_seed_max_bytes"),
        },
        optional={
            "byte_stat_keys": st.lists(
                st.sampled_from(["bytes", "size"]), min_size=1, max_size=2
            ),
            **_COMMON_CHECK_PARAMS,
        },
    ),
    st.fixed_dictionaries(
        {
            "max_row_count": st.integers(min_value=100, max_value=100_000),
            "name": st.just("check_seed_max_row_count"),
        },
        optional={
            "row_stat_keys": st.lists(
                st.sampled_from(["row_count", "rows"]), min_size=1, max_size=2
            ),
            **_COMMON_CHECK_PARAMS,
        },
    ),
)

_EQUIVALENCE_RUN_RESULTS_CHECK = st.one_of(
    st.fixed_dictionaries(
        {
            "max_execution_time_seconds": st.floats(
                allow_infinity=False, allow_nan=False, min_value=0.5, max_value=300.0
            ),
            "name": st.just("check_run_results_max_execution_time"),
        },
        optional=_COMMON_CHECK_PARAMS,
    ),
    st.fixed_dictionaries(
        {
            "max_gigabytes_billed": st.floats(
                allow_infinity=False, allow_nan=False, min_value=0.5, max_value=50.0
            ),
            "name": st.just("check_run_results_max_gigabytes_billed"),
        },
        optional=_COMMON_CHECK_PARAMS,
    ),
)

_VALID_CONFIG_EQUIVALENCE_STRATEGY = st.fixed_dictionaries(
    {},
    optional={
        "catalog_checks": st.lists(_EQUIVALENCE_CATALOG_CHECK, max_size=2),
        "dbt_artifacts_dir": st.sampled_from(
            ["build/target", "dbt_project/target", "target"]
        ),
        "exclude": _VALID_REGEX_PATTERNS,
        "include": _VALID_REGEX_PATTERNS,
        "manifest_checks": st.lists(_EQUIVALENCE_MANIFEST_CHECK, max_size=3),
        "package_name": st.sampled_from(["analytics", "dbt_utils", "my_pkg"]),
        "run_results_checks": st.lists(_EQUIVALENCE_RUN_RESULTS_CHECK, max_size=2),
        "selector": _VALID_SELECTORS,
        "severity": st.sampled_from(["error", "warn"]),
    },
)


@settings(max_examples=50, deadline=None)
@given(_VALID_CONFIG_EQUIVALENCE_STRATEGY)
def test_config_equivalence_yaml_toml_pyproject(config: dict[str, Any]):
    """YAML ≡ TOML ≡ pyproject equivalence.

    Generate a valid config, serialise it three ways, and assert the validated
    objects are equal on the cold validation path.
    """
    with (
        tempfile.TemporaryDirectory() as tmp_dir,
        mock.patch.dict(os.environ, {"DBT_BOUNCER_DISABLE_CONF_CACHE": "1"}),
    ):
        tmp_path = Path(tmp_dir)
        yaml_file = tmp_path / "dbt-bouncer.yml"
        toml_file = tmp_path / "dbt-bouncer.toml"
        pyproject_file = tmp_path / "pyproject.toml"

        yaml_file.write_text(yaml.safe_dump(config, sort_keys=False))
        toml_file.write_text(tomli_w.dumps(config))
        pyproject_file.write_text(tomli_w.dumps({"tool": {"dbt-bouncer": config}}))

        loaded_yaml = load_config_file_contents(yaml_file)
        loaded_toml = load_config_file_contents(toml_file)
        loaded_pyproject = load_config_file_contents(pyproject_file)

        assert loaded_yaml == loaded_toml == loaded_pyproject

        validated_yaml = validate_conf(config_file_contents=loaded_yaml)
        validated_toml = validate_conf(config_file_contents=loaded_toml)
        validated_pyproject = validate_conf(config_file_contents=loaded_pyproject)

        assert isinstance(validated_yaml, DbtBouncerConfBase)
        assert validated_yaml == validated_toml == validated_pyproject


def _field_types(check: Any) -> dict[str, Any]:
    """Map each field of ``check`` to its type, or the item types for a list.

    Returns:
        dict[str, Any]: The field types.

    """
    types_by_field: dict[str, Any] = {}
    for name in type(check).model_fields:
        value = getattr(check, name)
        if isinstance(value, list):
            types_by_field[name] = [type(item) for item in value]
        else:
            types_by_field[name] = type(value)
    return types_by_field


@settings(max_examples=50, deadline=None)
@given(_VALID_CONFIG_EQUIVALENCE_STRATEGY)
def test_config_warm_cache_roundtrip_equivalence(config: dict[str, Any]):
    """Cold validation followed by a warm disk-cache load yields an equal config object."""
    from dbt_bouncer.check_framework.exceptions import NestedDict

    env_without_disable = {
        k: v for k, v in os.environ.items() if k != "DBT_BOUNCER_DISABLE_CONF_CACHE"
    }
    with (
        tempfile.TemporaryDirectory() as tmp_dir,
        mock.patch("dbt_bouncer.utils.get_cache_dir", return_value=Path(tmp_dir)),
        mock.patch.dict(os.environ, env_without_disable, clear=True),
    ):
        cold = validate_conf(config_file_contents=dict(config))
        warm = validate_conf(config_file_contents=dict(config))

        assert warm == cold
        # `==` cannot see a StrEnum that came back as a plain string, so also
        # compare the type of every check field, and of every item in a list.
        for category in ("manifest_checks", "run_results_checks"):
            for warm_check, cold_check in zip(
                getattr(warm, category, []), getattr(cold, category, []), strict=True
            ):
                assert _field_types(warm_check) == _field_types(cold_check)
        assert len(list(Path(tmp_dir).glob("conf_*.json"))) == 1
        for check_obj in getattr(warm, "manifest_checks", []):
            if check_obj.name == "check_model_has_meta_keys":
                assert isinstance(check_obj.keys, NestedDict)


def test_load_config_file_contents_rejects_unsupported_suffix(tmp_path):
    """A config file that is not TOML or YAML raises a config error."""
    config_file = tmp_path / "dbt-bouncer.json"
    config_file.write_text("{}")

    with pytest.raises(DbtBouncerConfigError, match=r"Got \.json"):
        load_config_file_contents(config_file_path=config_file)


def test_lint_config_file_yaml_error_without_problem_mark(monkeypatch, tmp_path):
    """A YAML error with no source mark is reported against line 1."""
    from dbt_bouncer.configuration_file import validator

    config_file = tmp_path / "dbt-bouncer.yml"
    config_file.write_text("manifest_checks: []\n")

    def _raise(*_args, **_kwargs):
        raise yaml.YAMLError("no mark here")

    monkeypatch.setattr(validator.yaml, "load", _raise)

    issues = validator.lint_config_file(config_file)

    assert issues == [
        {"line": 1, "message": "YAML syntax error: no mark here", "severity": "error"}
    ]


def test_lint_config_file_not_mapping(tmp_path):
    """A YAML file whose top level is a list is reported, not crashed on."""
    from dbt_bouncer.configuration_file.validator import lint_config_file

    config_file = tmp_path / "dbt-bouncer.yml"
    config_file.write_text("- name: check_model_names\n")

    issues = lint_config_file(config_file)

    assert len(issues) == 1
    assert issues[0]["message"] == "Config file must contain a mapping, got list"


def test_resolve_loc_line_invalid_yaml_and_scalar_walk(tmp_path):
    """Unparseable YAML resolves to line 1; walking past a scalar stops the walk."""
    from dbt_bouncer.configuration_file.validator import _resolve_loc_line

    broken_file = tmp_path / "broken.yml"
    broken_file.write_text("manifest_checks: [\n")
    assert _resolve_loc_line(broken_file, ("manifest_checks",)) == 1

    config_file = tmp_path / "dbt-bouncer.yml"
    config_file.write_text("manifest_checks: []\nseverity: warn\n")
    # `severity` is a scalar, so the trailing part cannot descend any further.
    assert _resolve_loc_line(config_file, ("severity", "child")) == 2


def test_lint_config_file_deep_unloadable_file(tmp_path):
    """A file that cannot be loaded is reported as a single line-1 issue."""
    from dbt_bouncer.configuration_file.validator import lint_config_file_deep

    config_file = tmp_path / "dbt-bouncer.json"
    config_file.write_text("{}")

    issues = lint_config_file_deep(config_file)

    assert len(issues) == 1
    assert issues[0]["line"] == 1
    assert "Got .json" in issues[0]["message"]


def test_lint_config_file_deep_resolves_custom_checks_dir(monkeypatch, tmp_path):
    """`custom_checks_dir` is resolved relative to the config file's directory."""
    from dbt_bouncer.configuration_file import validator

    config_file = tmp_path / "dbt-bouncer.yml"
    config_file.write_text(
        "custom_checks_dir: my_checks\n"
        "manifest_checks:\n"
        "  - name: check_model_description_populated\n"
    )
    captured: dict[str, Any] = {}

    def _fake_validate_conf(**kwargs):
        captured.update(kwargs)

    monkeypatch.setattr(validator, "validate_conf", _fake_validate_conf)

    assert validator.lint_config_file_deep(config_file) == []
    assert captured["custom_checks_dir"] == tmp_path / "my_checks"


def test_lint_config_file_deep_unexpected_exception(caplog, monkeypatch, tmp_path):
    """An unexpected validation error is logged and reported, not raised."""
    from dbt_bouncer.configuration_file import validator

    config_file = tmp_path / "dbt-bouncer.yml"
    config_file.write_text(
        "manifest_checks:\n  - name: check_model_description_populated\n"
    )

    def _raise(**_kwargs):
        raise RuntimeError("boom")

    monkeypatch.setattr(validator, "validate_conf", _raise)

    issues = validator.lint_config_file_deep(config_file)

    assert issues == [
        {
            "line": 1,
            "message": "Unexpected error during config validation: boom",
            "severity": "error",
        }
    ]
    assert "Unexpected error during config validation: boom" in caplog.text


def test_mentions_type_finds_nested_annotations():
    """A RootModel or Enum nested in a union or a list annotation is found."""
    from enum import Enum

    from pydantic import RootModel

    from dbt_bouncer.check_framework.exceptions import NestedDict
    from dbt_bouncer.configuration_file.validator import _mentions_type
    from dbt_bouncer.enums import Materialization

    assert _mentions_type(int | NestedDict, RootModel)
    assert not _mentions_type(int | str, RootModel)
    assert _mentions_type(list[Materialization] | None, Enum)
    assert not _mentions_type(list[str] | None, Enum)


@pytest.mark.parametrize(
    "already_wrapped",
    [
        pytest.param(False, id="none"),
        pytest.param(True, id="already_wrapped"),
    ],
)
def test_construct_cached_check_leaves_none_and_wrapped_fields(already_wrapped):
    """RootModel fields that are None or already wrapped are passed through."""
    from dbt_bouncer.check_framework.exceptions import NestedDict
    from dbt_bouncer.checks.manifest.models.meta import CheckModelHasMetaKeys
    from dbt_bouncer.configuration_file.validator import _construct_cached_check

    value = NestedDict.model_validate(["maturity"]) if already_wrapped else None
    instance = _construct_cached_check(
        CheckModelHasMetaKeys, {"name": "check_model_has_meta_keys", "keys": value}
    )

    assert instance.keys is value


def test_resolve_rule_code_entry_edge_cases():
    """Unknown keys resolve to nothing; classes without name or code add neither."""
    from pydantic import BaseModel

    from dbt_bouncer.configuration_file.validator import _resolve_rule_code_entry

    class _NoNameNoCode(BaseModel):
        pass

    class _UnparametrisedName(BaseModel):
        name: str = "check_x"

    registry: dict[str, Any] = {
        "XX001": _NoNameNoCode,
        "XX002": _UnparametrisedName,
    }

    assert _resolve_rule_code_entry({}, "XX999", registry) == set()

    entry: dict[str, Any] = {}
    assert _resolve_rule_code_entry(entry, "XX001", registry) == set()
    assert _resolve_rule_code_entry(entry, "XX002", registry) == set()
    assert entry == {}


def test_build_conf_class_fallback_imports_info_schema_checks():
    """With no configured names, the fallback imports the info schema checks."""
    from dbt_bouncer.configuration_file.validator import _build_conf_class

    conf_class = _build_conf_class(["info_schema_checks"], set(), None)

    assert "info_schema_checks" in conf_class.model_fields


@pytest.mark.parametrize(
    "loc",
    [
        pytest.param(("manifest_checks", 0), id="two_part_loc"),
        pytest.param(
            ("manifest_checks", 0, "check_not_registered", "bad_key"),
            id="unregistered_check",
        ),
    ],
)
def test_extra_forbidden_detail_without_candidates(loc):
    """No suggestion is offered when no candidate keys can be determined."""
    from dbt_bouncer.configuration_file.validator import _extra_forbidden_detail

    detail = _extra_forbidden_detail(
        {"msg": "Extra inputs are not permitted"},
        loc,
        "location",
        DbtBouncerConfBase,
        {},
    )

    assert detail == {
        "loc": loc,
        "message": "location: Extra inputs are not permitted",
    }


def test_validate_conf_no_arguments_returns_default_conf(isolated_cache_dir):  # ruff: ignore[unused-function-argument]
    """Calling `validate_conf()` with nothing yields a default config."""
    conf = validate_conf()

    assert isinstance(conf, DbtBouncerConfBase)


@pytest.mark.parametrize(
    "kwargs",
    [
        pytest.param({"check_categories": ["manifest_checks"]}, id="categories_list"),
        pytest.param({"config_file_contents": ["not", "a", "mapping"]}, id="contents"),
    ],
)
def test_validate_conf_rejects_non_mapping(kwargs):
    """A non-mapping config raises a config error with structured details."""
    with pytest.raises(DbtBouncerConfigError, match="Config must be a mapping") as e:
        validate_conf(**kwargs)

    assert e.value.details == [{"loc": (), "message": "Config must be a mapping"}]


def test_validate_conf_caches_ints_beyond_64_bits(isolated_cache_dir):
    """An int beyond 64 bits is hashed and cached, then read back unchanged."""
    config = {
        "manifest_checks": [
            {"name": "check_model_max_number_of_lines", "max_number_of_lines": 2**70}
        ]
    }

    validate_conf(config_file_contents=config)
    assert len(list(isolated_cache_dir.glob("conf_*.json"))) == 1

    conf = validate_conf(config_file_contents=config)
    assert conf.manifest_checks[0].max_number_of_lines == 2**70


def test_validate_conf_skips_cache_when_key_unserialisable(isolated_cache_dir):
    """A value with no JSON form skips the cache instead of failing."""
    conf = validate_conf(
        config_file_contents={
            "manifest_checks": [
                {
                    "name": "check_model_has_unique_test",
                    # YAML `!!binary` loads as bytes, which has no JSON form.
                    "description": b"binary",
                }
            ]
        }
    )

    assert conf.manifest_checks[0].description == "binary"
    assert list(isolated_cache_dir.glob("conf_*.json")) == []


def test_lint_config_file_reuses_registry_and_accepts_registry_only_check(
    tmp_path, monkeypatch
):
    """lint_config_file loads the full registry once for multiple misses and accepts plugin checks."""
    import dbt_bouncer.configuration_file.validator as validator_mod

    cfg = tmp_path / "dbt-bouncer.yml"
    cfg.write_text(
        "manifest_checks:\n"
        "  - name: check_plugin_only\n"
        "  - name: check_typo_one\n"
        "  - name: check_typo_two\n"
    )

    registry_calls = 0

    def counting_registry():
        nonlocal registry_calls
        registry_calls += 1
        return {"check_plugin_only": object, "check_model_names": object}

    monkeypatch.setattr(validator_mod, "get_check_registry", counting_registry)

    issues = validator_mod.lint_config_file(cfg)

    assert registry_calls == 1
    assert len(issues) == 2
    assert "check_typo_one" in issues[0]["message"]
    assert "check_typo_two" in issues[1]["message"]


@pytest.mark.parametrize(
    ("json_schema", "match"),
    [
        pytest.param({"type": "strng"}, "Invalid JSON Schema", id="invalid_schema"),
        pytest.param(
            {"properties": {"owner": {"$ref": "https://example.com/owner.json"}}},
            "Only local `\\$ref` values",
            id="remote_ref",
        ),
        pytest.param(
            {"properties": {"owner": {"$ref": "#/$defs/missing"}}},
            "Unresolvable local `\\$ref`",
            id="dangling_local_ref",
        ),
    ],
)
def test_validate_conf_rejects_invalid_json_schema(json_schema, match, monkeypatch):
    """An invalid `json_schema` is a config error at load time, like an invalid regex."""
    monkeypatch.setenv("DBT_BOUNCER_DISABLE_CONF_CACHE", "1")

    with pytest.raises(DbtBouncerConfigError, match=match):
        validate_conf(
            check_categories=["manifest_checks"],
            config_file_contents={
                "manifest_checks": [
                    {
                        "name": "check_model_meta_matches_schema",
                        "json_schema": json_schema,
                    }
                ]
            },
        )
