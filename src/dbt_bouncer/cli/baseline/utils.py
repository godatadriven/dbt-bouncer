"""Utility functions for the baseline CLI subcommand."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pathlib import PurePath

    from dbt_bouncer.enums import ConfigFileSource

DEFAULT_BASELINE_FILE = ".dbt-bouncer-baseline.json"


def write_baseline(
    config_file: PurePath | None = None,
    check: str = "",
    only: str = "",
    output_file: Path | None = None,
    verbosity: int = 0,
    config_file_source: ConfigFileSource | None = None,
) -> int:
    """Run all configured checks and write their failures to a baseline file.

    Args:
        config_file: Location of the config file (YML, YAML, or TOML).
        check: Limit the checks to specific check names, comma-separated.
        only: Limit the checks to specific categories.
        output_file: Where to write the baseline file.
        verbosity: Verbosity level.
        config_file_source: Source of the config file.

    An invalid config propagates as `DbtBouncerConfigError`. A missing dbt
    artifact propagates as `DbtBouncerArtifactError`.

    Returns:
        int: The number of failures written to the baseline.

    """
    from dbt_bouncer import json_utils
    from dbt_bouncer.cli.run.utils import (
        _context_from_config,
        _parse_check_names,
        _parse_only,
        _prepare_bouncer_config,
        _resolve_config_file_source,
    )
    from dbt_bouncer.cli.utils import resolve_config_path
    from dbt_bouncer.enums import CheckOutcome
    from dbt_bouncer.regression import build_baseline
    from dbt_bouncer.reporting.logger import configure_console_logging
    from dbt_bouncer.runner import collect_failures

    configure_console_logging(verbosity)

    only_parsed = _parse_only(only)
    check_names = _parse_check_names(check)

    config_file = resolve_config_path(config_file)
    config_file_source = _resolve_config_file_source(config_file, config_file_source)

    bouncer_config, check_categories, config_file_path = _prepare_bouncer_config(
        config_file, config_file_source, only_parsed, check_names, preset=None
    )
    ctx = _context_from_config(bouncer_config, check_categories, config_file_path)

    results = collect_failures(ctx)
    num_internal_errors = sum(
        1 for r in results if r.get("outcome") == CheckOutcome.INTERNAL_ERROR
    )
    if num_internal_errors:
        # A crash is not a known failure to accept, so it stays out of the
        # baseline and `run --baseline` keeps reporting it.
        logging.warning(
            f"{num_internal_errors} check(s) raised an unexpected error and were not recorded in the baseline. `dbt-bouncer run --baseline` will still report them."
        )
    document = build_baseline(results)

    target = output_file or Path(DEFAULT_BASELINE_FILE)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(json_utils.dumps(document, indent=2))
    logging.info(f"Wrote baseline to `{target}`.")

    return len(document["failures"])
