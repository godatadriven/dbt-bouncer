"""Unit tests for dbt_bouncer.cli.run.utils."""

from pathlib import Path, PurePath
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

from dbt_bouncer import json_utils
from dbt_bouncer.cli.run.utils import (
    _build_context,
    _pr_comment_key,
    _resolve_output_format,
    detect_config_file_source,
)
from dbt_bouncer.enums import ConfigFileName, ConfigFileSource, ExitCode, OutputFormat
from dbt_bouncer.main import app
from dbt_bouncer.regression import build_baseline


class TestDetectConfigFileSource:
    """Tests for detect_config_file_source."""

    def test_none_returns_default(self):
        """None config_file should return DEFAULT."""
        assert detect_config_file_source(None) == ConfigFileSource.DEFAULT

    def test_default_yml_returns_default(self):
        """The default YML path should return DEFAULT."""
        assert (
            detect_config_file_source(Path(ConfigFileName.DBT_BOUNCER_YML))
            == ConfigFileSource.DEFAULT
        )

    def test_default_yaml_returns_default(self):
        """The default YAML path should return DEFAULT."""
        assert (
            detect_config_file_source(Path(ConfigFileName.DBT_BOUNCER_YAML))
            == ConfigFileSource.DEFAULT
        )

    def test_default_toml_returns_default(self):
        """The default TOML path should return DEFAULT."""
        assert (
            detect_config_file_source(Path(ConfigFileName.DBT_BOUNCER_TOML))
            == ConfigFileSource.DEFAULT
        )

    def test_custom_path_returns_commandline(self):
        """A non-default path should return COMMANDLINE."""
        assert (
            detect_config_file_source(Path("custom-bouncer.yml"))
            == ConfigFileSource.COMMANDLINE
        )

    def test_nested_custom_path_returns_commandline(self):
        """A nested custom path should return COMMANDLINE."""
        assert (
            detect_config_file_source(Path("config/my-bouncer.toml"))
            == ConfigFileSource.COMMANDLINE
        )

    @pytest.mark.parametrize(
        ("config_file", "expected"),
        [
            (Path("dbt-bouncer.yml"), ConfigFileSource.DEFAULT),
            (Path("dbt-bouncer.yaml"), ConfigFileSource.DEFAULT),
            (Path("dbt-bouncer.toml"), ConfigFileSource.DEFAULT),
            (Path("my-config.yml"), ConfigFileSource.COMMANDLINE),
            (None, ConfigFileSource.DEFAULT),
        ],
        ids=["default-yml", "default-yaml", "default-toml", "custom", "none"],
    )
    def test_parametrized(self, config_file: Path | None, expected: ConfigFileSource):
        """Parametrized coverage of all branches."""
        assert detect_config_file_source(config_file) == expected


class TestBuildContext:
    """Tests for _build_context."""

    @patch("dbt_bouncer.artifact_parsers.parser.parse_dbt_artifacts")
    def test_returns_bouncer_context(self, mock_parse: MagicMock):
        """_build_context should return a BouncerContext with all fields populated."""
        from dbt_bouncer.context import BouncerContext

        mock_parse.return_value = SimpleNamespace(
            catalog_nodes=[],
            catalog_sources=[],
            exposures=[],
            info_schema=None,
            macros=[],
            manifest_obj=MagicMock(),
            models=[],
            run_results=[],
            seeds=[],
            semantic_models=[],
            snapshots=[],
            sources=[],
            tests=[],
            unit_tests=[],
        )
        bouncer_config = MagicMock()

        ctx = _build_context(
            bouncer_config=bouncer_config,
            check_categories=["manifest_checks"],
            create_pr_comment_file=False,
            dbt_artifacts_dir=Path("target"),
            output_file=None,
            output_format="json",
            output_only_failures=False,
        )

        assert isinstance(ctx, BouncerContext)
        assert ctx.check_categories == ["manifest_checks"]
        assert ctx.create_pr_comment_file is False
        assert ctx.dry_run is False
        assert ctx.output_format == "json"
        assert ctx.output_only_failures is False
        assert ctx.show_all_failures is False
        mock_parse.assert_called_once_with(
            bouncer_config=bouncer_config, dbt_artifacts_dir=Path("target")
        )

    @patch("dbt_bouncer.artifact_parsers.parser.parse_dbt_artifacts")
    def test_dry_run_passed_through(self, mock_parse: MagicMock):
        """dry_run flag should be forwarded to the context."""
        mock_parse.return_value = SimpleNamespace(
            catalog_nodes=[],
            catalog_sources=[],
            exposures=[],
            info_schema=None,
            macros=[],
            manifest_obj=MagicMock(),
            models=[],
            run_results=[],
            seeds=[],
            semantic_models=[],
            snapshots=[],
            sources=[],
            tests=[],
            unit_tests=[],
        )

        ctx = _build_context(
            bouncer_config=MagicMock(),
            check_categories=[],
            create_pr_comment_file=False,
            dbt_artifacts_dir=Path("target"),
            dry_run=True,
            output_file=Path("out.json"),
            output_format="json",
            output_only_failures=True,
            show_all_failures=True,
        )

        assert ctx.dry_run is True
        assert ctx.output_file == Path("out.json")
        assert ctx.output_only_failures is True
        assert ctx.show_all_failures is True


class TestRunWithBaselineAndState:
    """Tests for `run --baseline` / `--state` (`_resolve_accepted_fingerprints`)."""

    @pytest.fixture
    def empty_baseline_file(self, tmp_path: Path) -> Path:
        """Write a baseline that accepts no failures.

        Returns:
            Path: The baseline file path.

        """
        baseline_file = tmp_path / "baseline.json"
        baseline_file.write_bytes(json_utils.dumps(build_baseline([])))
        return baseline_file

    @staticmethod
    def _invoke_run(config_file: Path, *extra_args: str):
        return CliRunner().invoke(
            app,
            ["run", "--config-file", PurePath(config_file).as_posix(), *extra_args],
        )

    def test_baseline_without_state_keeps_new_failures(
        self, empty_baseline_file: Path, failing_config_file: Path
    ):
        """An empty baseline accepts nothing, so the failures still report."""
        result = self._invoke_run(
            failing_config_file, "--baseline", PurePath(empty_baseline_file).as_posix()
        )

        assert result.exit_code == ExitCode.CHECK_ERRORS

    def test_baseline_and_state_combined(
        self,
        dbt_112_target_dir: Path,
        empty_baseline_file: Path,
        failing_config_file: Path,
    ):
        """`--state` against the same artifacts suppresses every failure."""
        result = self._invoke_run(
            failing_config_file,
            "--baseline",
            PurePath(empty_baseline_file).as_posix(),
            "--state",
            dbt_112_target_dir.as_posix(),
        )

        assert result.exit_code == ExitCode.SUCCESS, result.output

    def test_state_not_a_directory_is_config_error(
        self, failing_config_file: Path, tmp_path: Path
    ):
        """`--state` pointing at a non-directory exits with CONFIG_ERROR."""
        result = self._invoke_run(
            failing_config_file, "--state", PurePath(tmp_path / "missing").as_posix()
        )

        assert result.exit_code == ExitCode.CONFIG_ERROR

    def test_state_without_artifacts_is_artifact_error(
        self, caplog, failing_config_file: Path, tmp_path: Path
    ):
        """`--state` at a directory without artifacts names `--state` as the cause."""
        empty_dir = tmp_path / "empty_target"
        empty_dir.mkdir()

        result = self._invoke_run(
            failing_config_file, "--state", PurePath(empty_dir).as_posix()
        )

        assert result.exit_code == ExitCode.ARTIFACT_ERROR
        assert "Failed to load the base artifacts from `--state" in caplog.text


class TestRunGithubPrComment:
    """Tests for `run --github-pr-comment`."""

    @staticmethod
    def _invoke_run(config_file: Path, *extra_args: str):
        return CliRunner().invoke(
            app,
            ["run", "--config-file", PurePath(config_file).as_posix(), *extra_args],
        )

    @patch("dbt_bouncer.reporting.github_pr_comment.sync_github_pr_comment")
    def test_flag_syncs_comment_with_results(
        self, mock_sync: MagicMock, failing_config_file: Path
    ):
        """The flag sends the failed results and keeps the exit code."""
        result = self._invoke_run(failing_config_file, "--github-pr-comment")

        assert result.exit_code == ExitCode.CHECK_ERRORS
        mock_sync.assert_called_once()
        results = mock_sync.call_args.args[0]
        assert any(r["outcome"] != "success" for r in results)
        assert mock_sync.call_args.kwargs["comment_key"].endswith(
            failing_config_file.name
        )

    @patch("dbt_bouncer.reporting.github_pr_comment.sync_github_pr_comment")
    def test_no_flag_does_not_sync(
        self, mock_sync: MagicMock, failing_config_file: Path
    ):
        """Without the flag, no comment is sent."""
        self._invoke_run(failing_config_file)

        mock_sync.assert_not_called()

    @patch("dbt_bouncer.reporting.github_pr_comment.sync_github_pr_comment")
    def test_dry_run_does_not_sync(
        self, mock_sync: MagicMock, failing_config_file: Path
    ):
        """A dry run executes no checks, so it sends no comment."""
        result = self._invoke_run(
            failing_config_file, "--github-pr-comment", "--dry-run"
        )

        assert result.exit_code == ExitCode.SUCCESS
        mock_sync.assert_not_called()


class TestPrCommentKey:
    """Tests for `_pr_comment_key`."""

    def test_relative_to_working_directory(self, monkeypatch, tmp_path: Path):
        """A config inside the working directory is keyed by its relative path."""
        monkeypatch.chdir(tmp_path)
        (tmp_path / "ci").mkdir()

        assert (
            _pr_comment_key(tmp_path / "ci" / "dbt-bouncer.yml") == "ci/dbt-bouncer.yml"
        )

    def test_outside_working_directory(self, monkeypatch, tmp_path: Path):
        """A config outside the working directory (a preset) is keyed by its name."""
        work_dir = tmp_path / "work"
        work_dir.mkdir()
        monkeypatch.chdir(work_dir)

        assert _pr_comment_key(tmp_path / "presets" / "strict.yml") == "strict.yml"


class TestResolveOutputFormat:
    """Tests for `_resolve_output_format`."""

    def test_neither_file_nor_format_defaults_to_json_without_warning(self, caplog):
        """Omitting both options defaults to json without logging a warning."""
        with caplog.at_level("WARNING"):
            assert _resolve_output_format(None, None) == "json"
        assert caplog.records == []

    def test_infers_format_from_file_extension(self, caplog):
        """Omitting `output_format` infers the format from `output_file`."""
        with caplog.at_level("WARNING"):
            assert _resolve_output_format(Path("results.sarif"), None) == "sarif"
            assert _resolve_output_format(Path("results.xml"), None) == "junit"
            assert _resolve_output_format(Path("results.out"), None) == "json"
        assert caplog.records == []

    def test_explicit_format_overrides_extension(self, caplog):
        """An explicit `output_format` overrides the extension."""
        with caplog.at_level("WARNING"):
            assert (
                _resolve_output_format(Path("results.sarif"), OutputFormat.JSON)
                == "json"
            )
            assert _resolve_output_format(Path("results.json"), "SARIF") == "sarif"
        assert caplog.records == []

    def test_format_without_file_warns(self, caplog):
        """Setting `output_format` without `output_file` logs a warning."""
        with caplog.at_level("WARNING"):
            assert _resolve_output_format(None, OutputFormat.SARIF) == "sarif"
        assert (
            "`--output-format sarif` was provided without `--output-file`"
            in caplog.text
        )

    def test_invalid_format_raises_value_error(self):
        """An unrecognised string format raises ValueError."""
        with pytest.raises(ValueError, match="not-a-format"):
            _resolve_output_format(Path("results.json"), "not-a-format")
