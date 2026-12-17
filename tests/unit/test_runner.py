import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
import typer
from typer.main import get_command

from dbt_bouncer.artifact_parsers.parser import wrap_dict
from dbt_bouncer.context import BouncerContext
from dbt_bouncer.main import app
from dbt_bouncer.reporting.logger import configure_console_logging
from dbt_bouncer.runner import (
    _assemble_checks_to_run,
    _check_applies_to_resource,
    _ResourceFacts,
    runner,
)


def test_decorator_checks_dispatch_per_resource_and_context_only():
    """``@check``-decorated checks dispatch correctly, both flavours.

    A check over ``model`` (an ``iterate_over``-bound resource check) must
    produce one dispatch per matching model. A context-only check (no
    positional resource parameter) must still dispatch exactly once, with no
    ``resource`` / ``iterate_value`` binding and a context-only
    ``check_run_id`` of the form ``name:index``.

    This used to be contrasted with a hand-written, class-based check, which
    silently degraded to the context-only dispatch path instead of being
    rejected outright. That legacy path is now a loud ``RuntimeError`` at
    check discovery (see ``utils._reject_class_based_check``), so there is
    nothing left to dispatch here for it -- this test only needs to confirm
    the two legitimate decorator-generated shapes still behave correctly.
    """
    from dbt_bouncer.check_framework.decorator import check

    @check
    def check_model_always_passes(model) -> None:
        """Pass unconditionally."""

    @check
    def check_context_only_always_passes(ctx) -> None:
        """Pass unconditionally; exists only to prove context-only dispatch."""

    models = [
        SimpleNamespace(
            model=wrap_dict(
                {
                    "config": {"meta": None},
                    "fqn": ["dbt_bouncer_test_project", f"model_{i}"],
                    "name": f"model_{i}",
                    "original_file_path": f"models/model_{i}.sql",
                    "resource_type": "model",
                    "unique_id": f"model.dbt_bouncer_test_project.model_{i}",
                },
            ),
            original_file_path=f"models/model_{i}.sql",
            unique_id=f"model.dbt_bouncer_test_project.model_{i}",
        )
        for i in range(2)
    ]

    resource_check = check_model_always_passes(index=0)
    context_only_check = check_context_only_always_passes(index=1)

    ctx = BouncerContext.model_construct(
        **{
            "bouncer_config": SimpleNamespace(
                manifest_checks=[resource_check, context_only_check],
            ),
            "catalog_nodes": [],
            "catalog_sources": [],
            "check_categories": ["manifest_checks"],
            "create_pr_comment_file": False,
            "dry_run": False,
            "exposures": [],
            "macros": [],
            "manifest_obj": None,
            "models": models,
            "output_file": None,
            "output_format": "json",
            "output_only_failures": False,
            "run_results": [],
            "seeds": [],
            "semantic_models": [],
            "show_all_failures": False,
            "snapshots": [],
            "sources": [],
            "tests": [],
            "unit_tests": [],
        }
    )

    checks_to_run = _assemble_checks_to_run(ctx)

    resource_entries = [c for c in checks_to_run if c["check"] is resource_check]
    context_only_entries = [
        c for c in checks_to_run if c["check"] is context_only_check
    ]

    # A decorator-based resource check produces one dispatch per matching
    # resource.
    assert len(resource_entries) == len(models)
    for entry in resource_entries:
        assert "resource" in entry
        assert entry["iterate_value"] == "model"

    # A decorator-based context-only check dispatches exactly once, with no
    # resource binding -- and, importantly, does NOT trip the class-based
    # check guard even though its ``iterate_over`` is ``None`` just like a
    # never-decorated class's would be.
    assert len(context_only_entries) == 1
    context_only_entry = context_only_entries[0]
    assert "resource" not in context_only_entry
    assert "iterate_value" not in context_only_entry
    assert context_only_entry["check_run_id"] == "check_context_only_always_passes:1"


def test_runner_coverage(caplog, tmp_path):
    configure_console_logging(verbosity=0)
    ctx = typer.Context(
        get_command(app),
        obj={
            "config_file_path": "",
            "custom_checks_dir": None,
        },
    )

    with ctx:
        from dbt_bouncer.configuration_file.parser import (  # ruff: ignore[lowercase-imported-as-non-lowercase]
            create_bouncer_conf_class as DbtBouncerConf,
        )

        DbtBouncerConf = DbtBouncerConf()  # ruff: ignore[non-lowercase-variable-in-function]
        results = runner(
            ctx=BouncerContext.model_construct(
                **{
                    "bouncer_config": DbtBouncerConf(
                        **{
                            "manifest_checks": [
                                {
                                    "exclude": None,
                                    "include": None,
                                    "index": 0,
                                    "name": "check_model_description_populated",
                                },
                            ]
                        }
                    ),
                    "catalog_nodes": [],
                    "catalog_sources": [],
                    "check_categories": ["manifest_checks"],
                    "create_pr_comment_file": False,
                    "dry_run": False,
                    "exposures": [],
                    "macros": [],
                    "manifest_obj": SimpleNamespace(
                        manifest=wrap_dict(
                            {
                                "child_map": {},
                                "disabled": {},
                                "docs": {},
                                "exposures": {},
                                "group_map": {},
                                "groups": {},
                                "macros": {},
                                "metadata": {
                                    "dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json",
                                    "project_name": "dbt_bouncer_test_project",
                                },
                                "metrics": {},
                                "nodes": {},
                                "parent_map": {},
                                "saved_queries": {},
                                "selectors": {},
                                "semantic_models": {},
                                "sources": {},
                                "unit_tests": {},
                            },
                        )
                    ),
                    "models": [
                        SimpleNamespace(
                            **{
                                "model": wrap_dict(
                                    {
                                        "access": "public",
                                        "alias": "stg_payments",
                                        "checksum": {"name": "sha256", "checksum": ""},
                                        "columns": {
                                            "col_1": {
                                                "index": 1,
                                                "name": "col_1",
                                                "type": "INTEGER",
                                            },
                                        },
                                        "config": {"meta": None},
                                        "description": "This is a description",
                                        "fqn": [
                                            "dbt_bouncer_test_project",
                                            "stg_payments",
                                        ],
                                        "name": "stg_payments",
                                        "original_file_path": "models/staging/stg_payments.sql",
                                        "package_name": "dbt_bouncer_test_project",
                                        "path": "staging/stg_payments.sql",
                                        "resource_type": "model",
                                        "schema": "main",
                                        "unique_id": "model.dbt_bouncer_test_project.stg_payments",
                                    },
                                ),
                                "original_file_path": "models/staging/stg_payments.sql",
                                "unique_id": "model.dbt_bouncer_test_project.stg_payments",
                            },
                        ),
                    ],
                    "output_file": tmp_path / "coverage.json",
                    "output_format": "json",
                    "output_only_failures": False,
                    "run_results": [],
                    "seeds": [],
                    "semantic_models": [],
                    "snapshots": [],
                    "show_all_failures": False,
                    "sources": [],
                    "tests": [],
                    "unit_tests": [],
                }
            )
        )

    with Path.open(tmp_path / "coverage.json", "r", encoding="utf-8") as f:
        coverage = json.load(f)

    assert results[0] == 0
    assert (tmp_path / "coverage.json").exists()
    assert len(coverage) == 1
    assert f"Saving results file to `{tmp_path}/coverage.json`".replace(
        "\\", "/"
    ) in caplog.text.replace("\\", "/")


def test_runner_failure():
    ctx = typer.Context(
        get_command(app),
        obj={
            "config_file_path": "",
            "custom_checks_dir": None,
        },
    )

    with ctx:
        from dbt_bouncer.configuration_file.parser import (  # ruff: ignore[lowercase-imported-as-non-lowercase]
            create_bouncer_conf_class as DbtBouncerConf,
        )

        DbtBouncerConf = DbtBouncerConf()  # ruff: ignore[non-lowercase-variable-in-function]
        results = runner(
            ctx=BouncerContext.model_construct(
                **{
                    "bouncer_config": DbtBouncerConf(
                        **{
                            "manifest_checks": [
                                {
                                    "exclude": None,
                                    "include": None,
                                    "index": 0,
                                    "name": "check_model_description_populated",
                                },
                            ]
                        }
                    ),
                    "catalog_nodes": [],
                    "catalog_sources": [],
                    "check_categories": ["manifest_checks"],
                    "create_pr_comment_file": False,
                    "dry_run": False,
                    "exposures": [],
                    "macros": [],
                    "manifest_obj": SimpleNamespace(
                        manifest=wrap_dict(
                            {
                                "child_map": {},
                                "disabled": {},
                                "docs": {},
                                "exposures": {},
                                "group_map": {},
                                "groups": {},
                                "macros": {},
                                "metadata": {
                                    "dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json",
                                    "project_name": "dbt_bouncer_test_project",
                                },
                                "metrics": {},
                                "nodes": {},
                                "parent_map": {},
                                "saved_queries": {},
                                "selectors": {},
                                "semantic_models": {},
                                "sources": {},
                                "unit_tests": {},
                            },
                        )
                    ),
                    "models": [
                        SimpleNamespace(
                            **{
                                "model": wrap_dict(
                                    {
                                        "access": "public",
                                        "alias": "stg_payments",
                                        "checksum": {"name": "sha256", "checksum": ""},
                                        "columns": {
                                            "col_1": {
                                                "index": 1,
                                                "name": "col_1",
                                                "type": "INTEGER",
                                            },
                                        },
                                        "config": {"meta": None},
                                        "description": "",
                                        "fqn": [
                                            "dbt_bouncer_test_project",
                                            "stg_payments",
                                        ],
                                        "name": "stg_payments",
                                        "original_file_path": "models/staging/stg_payments.sql",
                                        "package_name": "dbt_bouncer_test_project",
                                        "path": "staging/stg_payments.sql",
                                        "resource_type": "model",
                                        "schema": "main",
                                        "unique_id": "model.dbt_bouncer_test_project.stg_payments",
                                    },
                                ),
                                "original_file_path": "models/staging/stg_payments.sql",
                                "unique_id": "model.dbt_bouncer_test_project.stg_payments",
                            },
                        ),
                    ],
                    "output_file": None,
                    "output_format": "json",
                    "output_only_failures": False,
                    "run_results": [],
                    "seeds": [],
                    "semantic_models": [],
                    "snapshots": [],
                    "show_all_failures": False,
                    "sources": [],
                    "tests": [],
                    "unit_tests": [],
                }
            )
        )

    assert results[0] == 1


def test_runner_skip(tmp_path):
    configure_console_logging(verbosity=0)
    ctx = typer.Context(
        get_command(app),
        obj={
            "config_file_path": "",
            "custom_checks_dir": None,
        },
    )

    with ctx:
        from dbt_bouncer.configuration_file.parser import (  # ruff: ignore[lowercase-imported-as-non-lowercase]
            create_bouncer_conf_class as DbtBouncerConf,
        )

        DbtBouncerConf = DbtBouncerConf()  # ruff: ignore[non-lowercase-variable-in-function]
        results = runner(
            ctx=BouncerContext.model_construct(
                **{
                    "bouncer_config": DbtBouncerConf(
                        **{
                            "manifest_checks": [
                                {
                                    "exclude": None,
                                    "include": None,
                                    "index": 0,
                                    "name": "check_model_description_populated",
                                },
                            ]
                        }
                    ),
                    "catalog_nodes": [],
                    "catalog_sources": [],
                    "check_categories": ["manifest_checks"],
                    "create_pr_comment_file": False,
                    "dry_run": False,
                    "exposures": [],
                    "macros": [],
                    "manifest_obj": SimpleNamespace(
                        manifest=wrap_dict(
                            {
                                "child_map": {},
                                "disabled": {},
                                "docs": {},
                                "exposures": {},
                                "group_map": {},
                                "groups": {},
                                "macros": {},
                                "metadata": {
                                    "dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json",
                                    "project_name": "dbt_bouncer_test_project",
                                },
                                "metrics": {},
                                "nodes": {},
                                "parent_map": {},
                                "saved_queries": {},
                                "selectors": {},
                                "semantic_models": {},
                                "sources": {},
                                "unit_tests": {},
                            },
                        )
                    ),
                    "models": [
                        SimpleNamespace(
                            **{
                                "model": wrap_dict(
                                    {
                                        "access": "public",
                                        "alias": "stg_payments",
                                        "checksum": {"name": "sha256", "checksum": ""},
                                        "columns": {
                                            "col_1": {
                                                "index": 1,
                                                "name": "col_1",
                                                "type": "INTEGER",
                                            },
                                        },
                                        "config": {"meta": None},
                                        "description": "This is a description",
                                        "fqn": [
                                            "dbt_bouncer_test_project",
                                            "stg_payments",
                                        ],
                                        "name": "stg_payments",
                                        "original_file_path": "models/staging/stg_payments.sql",
                                        "package_name": "dbt_bouncer_test_project",
                                        "path": "staging/stg_payments.sql",
                                        "resource_type": "model",
                                        "schema": "main",
                                        "unique_id": "model.dbt_bouncer_test_project.stg_payments",
                                    },
                                ),
                                "original_file_path": "models/staging/stg_payments.sql",
                                "unique_id": "model.dbt_bouncer_test_project.stg_payments",
                            },
                        ),
                        SimpleNamespace(
                            **{
                                "model": wrap_dict(
                                    {
                                        "access": "public",
                                        "alias": "stg_orders",
                                        "checksum": {"name": "sha256", "checksum": ""},
                                        "columns": {
                                            "col_1": {
                                                "index": 1,
                                                "name": "col_1",
                                                "type": "INTEGER",
                                            },
                                        },
                                        "config": {
                                            "meta": {
                                                "dbt-bouncer": {
                                                    "skip_checks": [
                                                        "check_model_description_populated"
                                                    ]
                                                }
                                            }
                                        },
                                        "description": None,
                                        "fqn": [
                                            "dbt_bouncer_test_project",
                                            "stg_orders",
                                        ],
                                        "name": "stg_orders",
                                        "original_file_path": "models/staging/stg_orders.sql",
                                        "package_name": "dbt_bouncer_test_project",
                                        "path": "staging/stg_orders.sql",
                                        "resource_type": "model",
                                        "schema": "main",
                                        "unique_id": "model.dbt_bouncer_test_project.stg_orders",
                                    },
                                ),
                                "original_file_path": "models/staging/stg_orders.sql",
                                "unique_id": "model.dbt_bouncer_test_project.stg_orders",
                            },
                        ),
                    ],
                    "output_file": tmp_path / "coverage.json",
                    "output_format": "json",
                    "output_only_failures": False,
                    "run_results": [],
                    "seeds": [],
                    "semantic_models": [],
                    "snapshots": [],
                    "show_all_failures": False,
                    "sources": [],
                    "tests": [],
                    "unit_tests": [],
                }
            )
        )

    with Path.open(tmp_path / "coverage.json", "r", encoding="utf-8") as f:
        coverage = json.load(f)

    assert results[0] == 0
    assert len(coverage) == 1


def test_runner_success():
    ctx = typer.Context(
        get_command(app),
        obj={
            "config_file_path": "",
            "custom_checks_dir": None,
        },
    )

    with ctx:
        from dbt_bouncer.configuration_file.parser import (  # ruff: ignore[lowercase-imported-as-non-lowercase]
            create_bouncer_conf_class as DbtBouncerConf,
        )

        DbtBouncerConf = DbtBouncerConf()  # ruff: ignore[non-lowercase-variable-in-function]
        results = runner(
            ctx=BouncerContext.model_construct(
                **{
                    "bouncer_config": DbtBouncerConf(
                        **{
                            "manifest_checks": [
                                {
                                    "exclude": None,
                                    "include": None,
                                    "index": 0,
                                    "name": "check_model_description_populated",
                                },
                            ]
                        }
                    ),
                    "catalog_nodes": [],
                    "catalog_sources": [],
                    "check_categories": ["manifest_checks"],
                    "create_pr_comment_file": False,
                    "dry_run": False,
                    "exposures": [],
                    "macros": [],
                    "manifest_obj": SimpleNamespace(
                        manifest=wrap_dict(
                            {
                                "child_map": {},
                                "disabled": {},
                                "docs": {},
                                "exposures": {},
                                "group_map": {},
                                "groups": {},
                                "macros": {},
                                "metadata": {
                                    "dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json",
                                    "project_name": "dbt_bouncer_test_project",
                                },
                                "metrics": {},
                                "nodes": {},
                                "parent_map": {},
                                "saved_queries": {},
                                "selectors": {},
                                "semantic_models": {},
                                "sources": {},
                                "unit_tests": {},
                            },
                        )
                    ),
                    "models": [
                        SimpleNamespace(
                            **{
                                "model": wrap_dict(
                                    {
                                        "access": "public",
                                        "alias": "stg_payments",
                                        "checksum": {"name": "sha256", "checksum": ""},
                                        "columns": {
                                            "col_1": {
                                                "index": 1,
                                                "name": "col_1",
                                                "type": "INTEGER",
                                            },
                                        },
                                        "config": {"meta": None},
                                        "description": "This is a description",
                                        "fqn": [
                                            "dbt_bouncer_test_project",
                                            "stg_payments",
                                        ],
                                        "name": "stg_payments",
                                        "original_file_path": "models/staging/stg_payments.sql",
                                        "package_name": "dbt_bouncer_test_project",
                                        "path": "staging/stg_payments.sql",
                                        "resource_type": "model",
                                        "schema": "main",
                                        "unique_id": "model.dbt_bouncer_test_project.stg_payments",
                                    },
                                ),
                                "original_file_path": "models/staging/stg_payments.sql",
                                "unique_id": "model.dbt_bouncer_test_project.stg_payments",
                            },
                        ),
                    ],
                    "output_file": None,
                    "output_format": "json",
                    "output_only_failures": False,
                    "run_results": [],
                    "seeds": [],
                    "semantic_models": [],
                    "snapshots": [],
                    "show_all_failures": False,
                    "sources": [],
                    "tests": [],
                    "unit_tests": [],
                }
            )
        )

    assert results[0] == 0


def _no_match_context(
    *, dry_run: bool, allow_zero_checks: bool = False
) -> BouncerContext:
    """Build a context whose model check matches no resources.

    The config has one model check, but the ``models`` list is empty, so the
    match phase produces zero checks to run.

    Returns:
        BouncerContext: A ready-to-run context with no matching resources.

    """
    from dbt_bouncer.configuration_file.parser import (  # ruff: ignore[lowercase-imported-as-non-lowercase]
        create_bouncer_conf_class as DbtBouncerConf,
    )

    DbtBouncerConf = DbtBouncerConf()  # ruff: ignore[non-lowercase-variable-in-function]
    return BouncerContext.model_construct(
        **{
            "allow_zero_checks": allow_zero_checks,
            "bouncer_config": DbtBouncerConf(
                **{
                    "manifest_checks": [
                        {
                            "exclude": None,
                            "include": None,
                            "index": 0,
                            "name": "check_model_description_populated",
                        },
                    ]
                }
            ),
            "catalog_nodes": [],
            "catalog_sources": [],
            "check_categories": ["manifest_checks"],
            "create_pr_comment_file": False,
            "dry_run": dry_run,
            "exposures": [],
            "macros": [],
            "manifest_obj": SimpleNamespace(
                manifest=wrap_dict(
                    {
                        "child_map": {},
                        "disabled": {},
                        "docs": {},
                        "exposures": {},
                        "group_map": {},
                        "groups": {},
                        "macros": {},
                        "metadata": {
                            "dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json",
                            "project_name": "dbt_bouncer_test_project",
                        },
                        "metrics": {},
                        "nodes": {},
                        "parent_map": {},
                        "saved_queries": {},
                        "selectors": {},
                        "semantic_models": {},
                        "sources": {},
                        "unit_tests": {},
                    },
                )
            ),
            "models": [],
            "output_file": None,
            "output_format": "json",
            "output_only_failures": False,
            "run_results": [],
            "seeds": [],
            "semantic_models": [],
            "snapshots": [],
            "show_all_failures": False,
            "sources": [],
            "tests": [],
            "unit_tests": [],
        }
    )


def test_runner_no_checks_run(caplog):
    """A run that matches no resources exits with `NO_CHECKS_RUN`.

    A config that matches nothing is almost always a mistake, so the runner
    must not hide it behind a green "all checks passed" summary.
    """
    from dbt_bouncer.enums import ExitCode

    configure_console_logging(verbosity=0)
    results = runner(ctx=_no_match_context(dry_run=False))

    assert results[0] == ExitCode.NO_CHECKS_RUN
    assert results[1] == []
    assert "No checks were run" in caplog.text


def test_runner_no_checks_run_allow_zero_checks(caplog):
    """`allow_zero_checks` turns a run that matches no resources into `SUCCESS`.

    dbt Slim CI builds only modified resources, so a PR that changes no models
    legitimately produces artifacts that match nothing.
    """
    from dbt_bouncer.enums import ExitCode

    configure_console_logging(verbosity=0)
    results = runner(ctx=_no_match_context(dry_run=False, allow_zero_checks=True))

    assert results[0] == ExitCode.SUCCESS
    assert results[1] == []
    assert "`--allow-zero-checks` is set" in caplog.text


def test_runner_no_checks_run_dry_run():
    """A dry run that matches no resources keeps the existing behaviour.

    The dry-run path reports the empty plan and returns `SUCCESS`; it must not
    trip the `NO_CHECKS_RUN` guard.
    """
    from dbt_bouncer.enums import ExitCode

    results = runner(ctx=_no_match_context(dry_run=True))

    assert results[0] == ExitCode.SUCCESS


def test_runner_windows(caplog, tmp_path):
    configure_console_logging(verbosity=0)
    from dbt_bouncer.configuration_file.parser import (  # ruff: ignore[lowercase-imported-as-non-lowercase]
        create_bouncer_conf_class as DbtBouncerConf,
    )

    DbtBouncerConf = DbtBouncerConf()  # ruff: ignore[non-lowercase-variable-in-function]
    results = runner(
        ctx=BouncerContext.model_construct(
            **{
                "bouncer_config": DbtBouncerConf(
                    **{
                        "manifest_checks": [
                            {
                                "exclude": None,
                                "include": None,
                                "index": 0,
                                "name": "check_model_documented_in_same_directory",
                            },
                        ]
                    }
                ),
                "catalog_nodes": [],
                "catalog_sources": [],
                "check_categories": ["manifest_checks"],
                "create_pr_comment_file": False,
                "dry_run": False,
                "exposures": [],
                "macros": [],
                "manifest_obj": SimpleNamespace(
                    manifest=wrap_dict(
                        {
                            "child_map": {},
                            "disabled": {},
                            "docs": {},
                            "exposures": {},
                            "group_map": {},
                            "groups": {},
                            "macros": {},
                            "metadata": {
                                "dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json",
                                "project_name": "dbt_bouncer_test_project",
                            },
                            "metrics": {},
                            "nodes": {},
                            "parent_map": {},
                            "saved_queries": {},
                            "selectors": {},
                            "semantic_models": {},
                            "sources": {},
                            "unit_tests": {},
                        },
                    )
                ),
                "models": [
                    SimpleNamespace(
                        **{
                            "model": wrap_dict(
                                {
                                    "access": "public",
                                    "alias": "stg_payments",
                                    "checksum": {"name": "sha256", "checksum": ""},
                                    "columns": {
                                        "col_1": {
                                            "index": 1,
                                            "name": "col_1",
                                            "type": "INTEGER",
                                        },
                                    },
                                    "config": {"meta": None},
                                    "description": "This is a description",
                                    "fqn": [
                                        "dbt_bouncer_test_project",
                                        "stg_payments",
                                    ],
                                    "name": "stg_payments",
                                    "original_file_path": "models\\staging\\stg_payments.sql",
                                    "package_name": "dbt_bouncer_test_project",
                                    "patch_path": "dbt_bouncer_test_project://models\\staging\\_stg__models.yml",
                                    "path": "staging\\stg_payments.sql",
                                    "resource_type": "model",
                                    "schema": "main",
                                    "unique_id": "model.dbt_bouncer_test_project.stg_payments",
                                },
                            ),
                            "original_file_path": "models/staging/stg_payments.sql",
                            "unique_id": "model.dbt_bouncer_test_project.stg_payments",
                        },
                    ),
                ],
                "output_file": tmp_path / "coverage.json",
                "output_format": "json",
                "output_only_failures": False,
                "run_results": [],
                "seeds": [],
                "semantic_models": [],
                "snapshots": [],
                "show_all_failures": False,
                "sources": [],
                "tests": [],
                "unit_tests": [],
            }
        )
    )

    with Path.open(tmp_path / "coverage.json", "r", encoding="utf-8") as f:
        coverage = json.load(f)

    assert results[0] == 0
    assert (tmp_path / "coverage.json").exists()
    assert len(coverage) == 1
    assert f"Saving results file to `{tmp_path}/coverage.json`".replace(
        "\\", "/"
    ) in caplog.text.replace("\\", "/")


def test_runner_check_id(tmp_path):
    configure_console_logging(verbosity=0)
    ctx = typer.Context(
        get_command(app),
        obj={
            "config_file_path": "",
            "custom_checks_dir": None,
        },
    )

    with ctx:
        from dbt_bouncer.configuration_file.parser import (  # ruff: ignore[lowercase-imported-as-non-lowercase]
            create_bouncer_conf_class as DbtBouncerConf,
        )

        DbtBouncerConf = DbtBouncerConf()  # ruff: ignore[non-lowercase-variable-in-function]
        results = runner(
            ctx=BouncerContext.model_construct(
                **{
                    "bouncer_config": DbtBouncerConf(
                        **{
                            "manifest_checks": [
                                {
                                    "exclude": None,
                                    "include": None,
                                    "index": 0,
                                    "name": "check_model_description_populated",
                                },
                            ]
                        }
                    ),
                    "catalog_nodes": [],
                    "catalog_sources": [],
                    "check_categories": ["manifest_checks"],
                    "create_pr_comment_file": False,
                    "dry_run": False,
                    "exposures": [],
                    "macros": [],
                    "manifest_obj": SimpleNamespace(
                        manifest=wrap_dict(
                            {
                                "child_map": {},
                                "disabled": {},
                                "docs": {},
                                "exposures": {},
                                "group_map": {},
                                "groups": {},
                                "macros": {},
                                "metadata": {
                                    "dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json",
                                    "project_name": "dbt_bouncer_test_project",
                                },
                                "metrics": {},
                                "nodes": {},
                                "parent_map": {},
                                "saved_queries": {},
                                "selectors": {},
                                "semantic_models": {},
                                "sources": {},
                                "unit_tests": {},
                            },
                        )
                    ),
                    "models": [
                        SimpleNamespace(
                            **{
                                "model": wrap_dict(
                                    {
                                        "access": "public",
                                        "alias": "stg_payments_v1",
                                        "checksum": {"name": "sha256", "checksum": ""},
                                        "columns": {
                                            "col_1": {
                                                "index": 1,
                                                "name": "col_1",
                                                "type": "INTEGER",
                                            },
                                        },
                                        "config": {"meta": None},
                                        "description": "This is a description",
                                        "fqn": [
                                            "dbt_bouncer_test_project",
                                            "stg_payments",
                                            "v1",
                                        ],
                                        "name": "stg_payments",
                                        "original_file_path": "models/staging/stg_payments_v1.sql",
                                        "package_name": "dbt_bouncer_test_project",
                                        "path": "staging/stg_payments_v1.sql",
                                        "resource_type": "model",
                                        "schema": "main",
                                        "unique_id": "model.dbt_bouncer_test_project.stg_payments.v1",
                                    },
                                ),
                                "original_file_path": "models/staging/stg_payments_v1.sql",
                                "unique_id": "model.dbt_bouncer_test_project.stg_payments.v1",
                            },
                        ),
                        SimpleNamespace(
                            **{
                                "model": wrap_dict(
                                    {
                                        "access": "public",
                                        "alias": "stg_payments_v2",
                                        "checksum": {"name": "sha256", "checksum": ""},
                                        "columns": {
                                            "col_1": {
                                                "index": 1,
                                                "name": "col_1",
                                                "type": "INTEGER",
                                            },
                                        },
                                        "config": {"meta": None},
                                        "description": "This is a description",
                                        "fqn": [
                                            "dbt_bouncer_test_project",
                                            "stg_payments",
                                            "v2",
                                        ],
                                        "name": "stg_payments",
                                        "original_file_path": "models/staging/stg_payments_v2.sql",
                                        "package_name": "dbt_bouncer_test_project",
                                        "path": "staging/stg_payments_v2.sql",
                                        "resource_type": "model",
                                        "schema": "main",
                                        "unique_id": "model.dbt_bouncer_test_project.stg_payments.v2",
                                    },
                                ),
                                "original_file_path": "models/staging/stg_payments_v2.sql",
                                "unique_id": "model.dbt_bouncer_test_project.stg_payments.v2",
                            },
                        ),
                    ],
                    "output_file": tmp_path / "output.json",
                    "output_format": "json",
                    "output_only_failures": False,
                    "run_results": [],
                    "seeds": [],
                    "semantic_models": [],
                    "snapshots": [],
                    "show_all_failures": False,
                    "sources": [],
                    "tests": [],
                    "unit_tests": [],
                }
            )
        )

    with Path.open(tmp_path / "output.json", "r", encoding="utf-8") as f:
        output = json.load(f)

    check_run_ids = [x["check_run_id"] for x in output]
    assert "check_model_description_populated:0:stg_payments_v1" in check_run_ids
    assert "check_model_description_populated:0:stg_payments_v2" in check_run_ids

    # The resource's file path and unique_id are carried through to the result.
    file_paths = {x["file_path"] for x in output}
    assert "models/staging/stg_payments_v1.sql" in file_paths
    assert "models/staging/stg_payments_v2.sql" in file_paths
    unique_ids = {x["unique_id"] for x in output}
    assert "model.dbt_bouncer_test_project.stg_payments.v1" in unique_ids
    assert "model.dbt_bouncer_test_project.stg_payments.v2" in unique_ids

    assert results[0] == 0
    assert (tmp_path / "output.json").exists()


@pytest.mark.parametrize(
    ("output_only_failures", "num_checks"),
    [
        (False, 2),
        (True, 1),
    ],
)
def test_runner_output_only_failures(output_only_failures, num_checks, tmp_path):
    ctx = typer.Context(
        get_command(app),
        obj={
            "config_file_path": "",
            "custom_checks_dir": None,
        },
    )

    with ctx:
        from dbt_bouncer.configuration_file.parser import (  # ruff: ignore[lowercase-imported-as-non-lowercase]
            create_bouncer_conf_class as DbtBouncerConf,
        )

        DbtBouncerConf = DbtBouncerConf()  # ruff: ignore[non-lowercase-variable-in-function]
        runner(
            ctx=BouncerContext.model_construct(
                **{
                    "bouncer_config": DbtBouncerConf(
                        **{
                            "manifest_checks": [
                                {
                                    "exclude": None,
                                    "include": None,
                                    "index": 0,
                                    "name": "check_model_description_populated",
                                },
                            ]
                        }
                    ),
                    "catalog_nodes": [],
                    "catalog_sources": [],
                    "check_categories": ["manifest_checks"],
                    "create_pr_comment_file": False,
                    "dry_run": False,
                    "exposures": [],
                    "macros": [],
                    "manifest_obj": SimpleNamespace(
                        manifest=wrap_dict(
                            {
                                "child_map": {},
                                "disabled": {},
                                "docs": {},
                                "exposures": {},
                                "group_map": {},
                                "groups": {},
                                "macros": {},
                                "metadata": {
                                    "dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json",
                                    "project_name": "dbt_bouncer_test_project",
                                },
                                "metrics": {},
                                "nodes": {},
                                "parent_map": {},
                                "saved_queries": {},
                                "selectors": {},
                                "semantic_models": {},
                                "sources": {},
                                "unit_tests": {},
                            },
                        )
                    ),
                    "models": [
                        SimpleNamespace(
                            **{
                                "model": wrap_dict(
                                    {
                                        "access": "public",
                                        "alias": "stg_payments",
                                        "checksum": {"name": "sha256", "checksum": ""},
                                        "columns": {
                                            "col_1": {
                                                "index": 1,
                                                "name": "col_1",
                                                "type": "INTEGER",
                                            },
                                        },
                                        "config": {"meta": None},
                                        "description": "",
                                        "fqn": [
                                            "dbt_bouncer_test_project",
                                            "stg_payments",
                                        ],
                                        "name": "stg_payments",
                                        "original_file_path": "models/staging/stg_payments.sql",
                                        "package_name": "dbt_bouncer_test_project",
                                        "path": "staging/stg_payments.sql",
                                        "resource_type": "model",
                                        "schema": "main",
                                        "unique_id": "model.dbt_bouncer_test_project.stg_payments",
                                    },
                                ),
                                "original_file_path": "models/staging/stg_payments.sql",
                                "unique_id": "model.dbt_bouncer_test_project.stg_payments",
                            },
                        ),
                        SimpleNamespace(
                            **{
                                "model": wrap_dict(
                                    {
                                        "access": "public",
                                        "alias": "stg_orders",
                                        "checksum": {"name": "sha256", "checksum": ""},
                                        "columns": {
                                            "col_1": {
                                                "index": 1,
                                                "name": "col_1",
                                                "type": "INTEGER",
                                            },
                                        },
                                        "config": {"meta": None},
                                        "description": "This is a populated description",
                                        "fqn": [
                                            "dbt_bouncer_test_project",
                                            "stg_orders",
                                        ],
                                        "name": "stg_orders",
                                        "original_file_path": "models/staging/stg_orders.sql",
                                        "package_name": "dbt_bouncer_test_project",
                                        "path": "staging/stg_orders.sql",
                                        "resource_type": "model",
                                        "schema": "main",
                                        "unique_id": "model.dbt_bouncer_test_project.stg_orders",
                                    },
                                ),
                                "original_file_path": "models/staging/stg_orders.sql",
                                "unique_id": "model.dbt_bouncer_test_project.stg_orders",
                            },
                        ),
                    ],
                    "output_file": Path(tmp_path / "output.json"),
                    "output_format": "json",
                    "output_only_failures": output_only_failures,
                    "run_results": [],
                    "seeds": [],
                    "semantic_models": [],
                    "snapshots": [],
                    "show_all_failures": False,
                    "sources": [],
                    "tests": [],
                    "unit_tests": [],
                }
            )
        )

    with Path.open(tmp_path / "output.json", "r", encoding="utf-8") as f:
        output = json.load(f)

    assert (tmp_path / "output.json").exists()
    assert len(output) == num_checks


def test_runner_skip_catalog_check(tmp_path):
    """Test that skip_checks in model meta config works for catalog_checks.

    Scenario:
    - stg_payments: normal model with col_1 documented -> check runs and passes
    - stg_orders: model with skip_checks for check_columns_are_all_documented
      and undocumented col_2 in catalog -> check is skipped
    """
    configure_console_logging(verbosity=0)
    ctx = typer.Context(
        get_command(app),
        obj={
            "config_file_path": "",
            "custom_checks_dir": None,
        },
    )

    with ctx:
        from dbt_bouncer.configuration_file.parser import (  # ruff: ignore[lowercase-imported-as-non-lowercase]
            create_bouncer_conf_class as DbtBouncerConf,
        )

        DbtBouncerConf = DbtBouncerConf()  # ruff: ignore[non-lowercase-variable-in-function]

        results = runner(
            ctx=BouncerContext.model_construct(
                **{
                    "bouncer_config": DbtBouncerConf(
                        **{
                            "catalog_checks": [
                                {
                                    "exclude": None,
                                    "include": None,
                                    "index": 0,
                                    "name": "check_columns_are_all_documented",
                                },
                            ],
                        }
                    ),
                    "catalog_nodes": [
                        SimpleNamespace(
                            catalog_node=wrap_dict(
                                {
                                    "columns": {
                                        "col_1": {
                                            "index": 1,
                                            "name": "col_1",
                                            "type": "INTEGER",
                                        },
                                    },
                                    "metadata": {
                                        "name": "stg_payments",
                                        "schema": "main",
                                        "type": "VIEW",
                                    },
                                    "stats": {},
                                    "unique_id": "model.dbt_bouncer_test_project.stg_payments",
                                }
                            ),
                            original_file_path="models/staging/stg_payments.sql",
                            unique_id="model.dbt_bouncer_test_project.stg_payments",
                        ),
                        SimpleNamespace(
                            catalog_node=wrap_dict(
                                {
                                    "columns": {
                                        "col_1": {
                                            "index": 1,
                                            "name": "col_1",
                                            "type": "INTEGER",
                                        },
                                        "col_2": {
                                            "index": 2,
                                            "name": "col_2",
                                            "type": "VARCHAR",
                                        },
                                    },
                                    "metadata": {
                                        "name": "stg_orders",
                                        "schema": "main",
                                        "type": "VIEW",
                                    },
                                    "stats": {},
                                    "unique_id": "model.dbt_bouncer_test_project.stg_orders",
                                }
                            ),
                            original_file_path="models/staging/stg_orders.sql",
                            unique_id="model.dbt_bouncer_test_project.stg_orders",
                        ),
                    ],
                    "catalog_sources": [],
                    "check_categories": ["catalog_checks"],
                    "create_pr_comment_file": False,
                    "dry_run": False,
                    "exposures": [],
                    "macros": [],
                    "manifest_obj": SimpleNamespace(
                        manifest=wrap_dict(
                            {
                                "metadata": {
                                    "dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json",
                                    "project_name": "dbt_bouncer_test_project",
                                    "adapter_type": "postgres",
                                },
                                "child_map": {},
                                "disabled": {},
                                "docs": {},
                                "exposures": {},
                                "group_map": {},
                                "groups": {},
                                "macros": {},
                                "metrics": {},
                                "nodes": {},
                                "parent_map": {},
                                "saved_queries": {},
                                "selectors": {},
                                "semantic_models": {},
                                "sources": {},
                                "unit_tests": {},
                            },
                        ),
                    ),
                    "models": [
                        SimpleNamespace(
                            **{
                                "model": wrap_dict(
                                    {
                                        "access": "public",
                                        "alias": "stg_payments",
                                        "checksum": {"name": "sha256", "checksum": ""},
                                        "columns": {
                                            "col_1": {
                                                "description": "Column 1 description",
                                                "index": 1,
                                                "name": "col_1",
                                                "type": "INTEGER",
                                            },
                                        },
                                        "config": {"meta": None},
                                        "description": "Payments staging model",
                                        "fqn": [
                                            "dbt_bouncer_test_project",
                                            "stg_payments",
                                        ],
                                        "name": "stg_payments",
                                        "original_file_path": "models/staging/stg_payments.sql",
                                        "package_name": "dbt_bouncer_test_project",
                                        "path": "staging/stg_payments.sql",
                                        "resource_type": "model",
                                        "schema": "main",
                                        "unique_id": "model.dbt_bouncer_test_project.stg_payments",
                                    },
                                ),
                                "original_file_path": "models/staging/stg_payments.sql",
                                "unique_id": "model.dbt_bouncer_test_project.stg_payments",
                            },
                        ),
                        SimpleNamespace(
                            **{
                                "model": wrap_dict(
                                    {
                                        "access": "public",
                                        "alias": "stg_orders",
                                        "checksum": {"name": "sha256", "checksum": ""},
                                        "columns": {
                                            "col_1": {
                                                "description": "Column 1 description",
                                                "index": 1,
                                                "name": "col_1",
                                                "type": "INTEGER",
                                            },
                                        },
                                        "config": {
                                            "meta": {
                                                "dbt-bouncer": {
                                                    "skip_checks": [
                                                        "check_columns_are_all_documented"
                                                    ]
                                                }
                                            }
                                        },
                                        "description": "Orders staging model",
                                        "fqn": [
                                            "dbt_bouncer_test_project",
                                            "stg_orders",
                                        ],
                                        "name": "stg_orders",
                                        "original_file_path": "models/staging/stg_orders.sql",
                                        "package_name": "dbt_bouncer_test_project",
                                        "path": "staging/stg_orders.sql",
                                        "resource_type": "model",
                                        "schema": "main",
                                        "unique_id": "model.dbt_bouncer_test_project.stg_orders",
                                    },
                                ),
                                "original_file_path": "models/staging/stg_orders.sql",
                                "unique_id": "model.dbt_bouncer_test_project.stg_orders",
                            },
                        ),
                    ],
                    "output_file": tmp_path / "coverage.json",
                    "output_format": "json",
                    "output_only_failures": False,
                    "run_results": [],
                    "seeds": [],
                    "semantic_models": [],
                    "snapshots": [],
                    "show_all_failures": False,
                    "sources": [],
                    "tests": [],
                    "unit_tests": [],
                }
            )
        )

    with Path.open(tmp_path / "coverage.json", "r", encoding="utf-8") as f:
        coverage = json.load(f)

    # stg_orders check is skipped due to skip_checks, so no failures
    assert results[0] == 0
    # Only stg_payments check was executed (stg_orders was skipped)
    assert len(coverage) == 1


def test_should_run_check_include_pattern_no_match():
    """Test that check doesn't run when include pattern doesn't match."""
    from dbt_bouncer.utils import resource_in_path

    check = MagicMock()
    check.include = "^models/marts"
    check.exclude = None

    resource = MagicMock()
    resource.original_file_path = "models/staging/stg_orders.sql"

    assert resource_in_path(check, resource) is False


def test_should_run_check_exclude_pattern_matches():
    """Test that check doesn't run when exclude pattern matches."""
    from dbt_bouncer.utils import resource_in_path

    check = MagicMock()
    check.include = None
    check.exclude = ".*_tmp.*"

    resource = MagicMock()
    resource.original_file_path = "models/staging/stg_orders_tmp.sql"

    assert resource_in_path(check, resource) is False


def test_should_run_check_exclude_list_pattern_matches():
    """Test that a list of exclude patterns matches if any pattern matches."""
    from dbt_bouncer.utils import resource_in_path

    check = MagicMock()
    check.include = None
    check.exclude = ["^seeds", ".*_tmp.*"]

    resource = MagicMock()
    resource.original_file_path = "models/staging/stg_orders_tmp.sql"

    assert resource_in_path(check, resource) is False


def test_should_run_check_exclude_list_pattern_no_match():
    """Test that a check runs when no exclude pattern in the list matches."""
    from dbt_bouncer.utils import resource_in_path

    check = MagicMock()
    check.include = None
    check.exclude = ["^seeds", "^macros"]

    resource = MagicMock()
    resource.original_file_path = "models/staging/stg_orders.sql"

    assert resource_in_path(check, resource) is True


def test_should_run_check_include_list_pattern_matches():
    """Test that a list of include patterns matches if any pattern matches."""
    from dbt_bouncer.utils import resource_in_path

    check = MagicMock()
    check.include = ["^models/marts", "^models/staging"]
    check.exclude = None

    resource = MagicMock()
    resource.original_file_path = "models/staging/stg_orders.sql"

    assert resource_in_path(check, resource) is True


def test_should_run_check_empty_exclude_list_runs_check():
    """Test that an empty exclude list is treated as no filter (check runs)."""
    from dbt_bouncer.utils import resource_in_path

    check = MagicMock()
    check.include = None
    check.exclude = []

    resource = MagicMock()
    resource.original_file_path = "models/staging/stg_orders.sql"

    assert resource_in_path(check, resource) is True


def test_should_run_check_list_include_and_list_exclude_compose():
    """Test that list include and list exclude filters compose correctly."""
    from dbt_bouncer.utils import resource_in_path

    check = MagicMock()
    check.include = ["^models/staging", "^models/marts"]
    check.exclude = [".*_tmp.*", ".*_scratch.*"]

    # Matches an include pattern and no exclude pattern -> check runs.
    included = MagicMock()
    included.original_file_path = "models/staging/stg_orders.sql"
    assert resource_in_path(check, included) is True

    # Matches an include pattern but also an exclude pattern -> check skipped.
    excluded = MagicMock()
    excluded.original_file_path = "models/marts/fct_orders_tmp.sql"
    assert resource_in_path(check, excluded) is False

    # Matches no include pattern -> check skipped.
    not_included = MagicMock()
    not_included.original_file_path = "models/intermediate/int_orders.sql"
    assert resource_in_path(check, not_included) is False


def test_should_run_check_empty_include_list_runs_check():
    """Test that an empty include list is treated as no filter (check runs)."""
    from dbt_bouncer.utils import resource_in_path

    check = MagicMock()
    check.include = []
    check.exclude = None

    resource = MagicMock()
    resource.original_file_path = "models/staging/stg_orders.sql"

    assert resource_in_path(check, resource) is True


def _facts(
    materialized="view",
    skip_checks=None,
    path="models/staging/stg_orders.sql",
    language="sql",
):
    """Build a _ResourceFacts for the non-path half of the match predicate.

    Returns:
        _ResourceFacts: The precomputed facts for a stub resource.

    """
    resource = MagicMock()
    resource.model.config.materialized = materialized
    resource.model.language = language
    resource.original_file_path = path
    return _ResourceFacts(
        resource=resource,
        skip_checks=skip_checks or [],
        run_id_suffix="stg_orders",
        file_path=path,
        unique_id="model.package.stg_orders",
        cleaned_path=path,
    )


def test_check_applies_materialization_mismatch():
    """Test that check doesn't run when materialization doesn't match."""
    assert (
        _check_applies_to_resource(
            "test_check", None, None, "table", _facts(materialized="view")
        )
        is False
    )


def test_check_applies_materialization_matches():
    """Test that check runs when materialization matches."""
    assert (
        _check_applies_to_resource(
            "test_check", None, None, "view", _facts(materialized="view")
        )
        is True
    )


@pytest.mark.parametrize(
    ("language", "model_language", "expected"),
    [
        pytest.param("python", "python", True, id="python_matches"),
        pytest.param("python", "sql", False, id="python_mismatch"),
        pytest.param("sql", "sql", True, id="sql_matches"),
        pytest.param("sql", "python", False, id="sql_mismatch"),
        pytest.param("sql", None, True, id="missing_language_is_sql"),
        pytest.param("python", None, False, id="missing_language_is_not_python"),
        pytest.param(None, "python", True, id="no_filter"),
    ],
)
def test_check_applies_language(language, model_language, expected):
    """Test that the language filter matches the model language."""
    assert (
        _check_applies_to_resource(
            "test_check", None, language, None, _facts(language=model_language)
        )
        is expected
    )


def test_check_applies_non_model_resource():
    """Test that the model-only filters are skipped for non-model resources.

    The caller passes ``language=None`` and ``materialization=None`` for every
    non-model resource, so a check configured with either still runs against
    them.
    """
    assert (
        _check_applies_to_resource(
            "test_check", None, None, None, _facts(path="macros/my_macro.sql")
        )
        is True
    )


def test_check_applies_skipped_by_name():
    """Test that a resource's skip_checks meta skips the check by name."""
    assert (
        _check_applies_to_resource(
            "test_check", None, None, None, _facts(skip_checks=["test_check"])
        )
        is False
    )


def test_check_applies_skipped_by_rule_code():
    """Test that a resource's skip_checks meta skips the check by rule code."""
    assert (
        _check_applies_to_resource(
            "test_check", "MO123", None, None, _facts(skip_checks=["MO123"])
        )
        is False
    )


def test_check_applies_unrelated_skip_checks():
    """Test that an unrelated skip_checks entry does not skip the check."""
    assert (
        _check_applies_to_resource(
            "test_check",
            "MO123",
            None,
            None,
            _facts(skip_checks=["other_check", "MO999"]),
        )
        is True
    )


def _undescribed_model_context() -> BouncerContext:
    """Build a context with one undescribed model, so its description check fails.

    Returns:
        BouncerContext: A ready-to-run context with one failing check.

    """
    ctx = _no_match_context(dry_run=False)
    unique_id = "model.dbt_bouncer_test_project.stg_payments"
    ctx.models = [
        SimpleNamespace(
            model=wrap_dict(
                {
                    "config": {"meta": None},
                    "description": "",
                    "fqn": ["dbt_bouncer_test_project", "stg_payments"],
                    "name": "stg_payments",
                    "original_file_path": "models/staging/stg_payments.sql",
                    "package_name": "dbt_bouncer_test_project",
                    "resource_type": "model",
                    "unique_id": unique_id,
                },
            ),
            original_file_path="models/staging/stg_payments.sql",
            unique_id=unique_id,
        ),
    ]
    return ctx


def test_collect_failures_no_checks_run():
    """`collect_failures` returns nothing when no check matches a resource."""
    from dbt_bouncer.runner import collect_failures

    assert collect_failures(_no_match_context(dry_run=False)) == []


def test_collect_failures_returns_raw_results():
    """`collect_failures` runs the matched checks and returns their results."""
    from dbt_bouncer.enums import CheckOutcome
    from dbt_bouncer.runner import collect_failures

    results = collect_failures(_undescribed_model_context())

    assert [r["outcome"] for r in results] == [CheckOutcome.FAILED]


def test_runner_accept_suppresses_known_failures():
    """A failure whose fingerprint is accepted does not fail the run."""
    from dbt_bouncer.enums import ExitCode
    from dbt_bouncer.regression import fingerprint
    from dbt_bouncer.runner import collect_failures

    accepted = {fingerprint(r) for r in collect_failures(_undescribed_model_context())}

    exit_code, failed_checks = runner(ctx=_undescribed_model_context(), accept=accepted)

    assert exit_code == ExitCode.SUCCESS
    assert failed_checks == []


def test_get_resource_meta_falls_back_to_top_level_meta():
    """Resources without `config.meta` fall back to their top-level `meta`."""
    from dbt_bouncer.runner import _get_resource_meta, _run_id_suffix

    model_wrapper = SimpleNamespace(model=SimpleNamespace(meta={"owner": "a"}))
    dict_model_wrapper = SimpleNamespace(model={"meta": {"owner": "c"}})
    exposure = SimpleNamespace(meta={"owner": "b"})

    assert _get_resource_meta(model_wrapper, "model", {}) == {"owner": "a"}
    assert _get_resource_meta(dict_model_wrapper, "model", {}) == {"owner": "c"}
    assert _get_resource_meta(exposure, "exposure", {}) == {"owner": "b"}

    # Wrapper without top-level unique_id falls back to the inner node's unique_id.
    no_top_uid = SimpleNamespace(model={"unique_id": "model.pkg.my_model"})
    assert _run_id_suffix(no_top_uid, "model") == "my_model"


def test_build_meta_by_unique_id_handles_unusual_nodes():
    """Nodes without `unique_id` are skipped; nodes without `config` use `meta`."""
    from dbt_bouncer.runner import _build_meta_by_unique_id

    meta_by_unique_id = _build_meta_by_unique_id(
        {
            "models": [
                SimpleNamespace(model=None),
                SimpleNamespace(model={"name": "dict_without_unique_id"}),
                SimpleNamespace(model=SimpleNamespace(name="no_unique_id")),
                SimpleNamespace(
                    model=SimpleNamespace(unique_id="model.p.m", meta={"owner": "a"})
                ),
            ],
        }
    )

    assert meta_by_unique_id == {"model.p.m": {"owner": "a"}}


@pytest.mark.parametrize(
    "node",
    [
        pytest.param(
            wrap_dict({"config": {}, "unique_id": "model.p.m"}),
            id="dict_config_without_meta",
        ),
        pytest.param(
            wrap_dict({"config": {"meta": None}, "unique_id": "model.p.m"}),
            id="dict_config_meta_none",
        ),
        pytest.param(
            SimpleNamespace(config=SimpleNamespace(meta=None), unique_id="model.p.m"),
            id="object_config_meta_none",
        ),
        pytest.param(
            SimpleNamespace(unique_id="model.p.m"),
            id="object_without_config_or_meta",
        ),
    ],
)
def test_build_meta_by_unique_id_stores_empty_dict_for_missing_meta(node):
    """A missing or ``None`` meta is stored as ``{}``, never ``None``."""
    from dbt_bouncer.runner import _build_meta_by_unique_id

    meta_by_unique_id = _build_meta_by_unique_id(
        {"models": [SimpleNamespace(model=node)]}
    )

    assert meta_by_unique_id == {"model.p.m": {}}


def test_check_matcher_reuses_resolved_selector():
    """A selector string is resolved once and reused for later checks."""
    from dbt_bouncer.runner import _CheckMatcher

    matcher = _CheckMatcher(
        resource_map={},
        meta_by_unique_id={},
        manifest_obj=SimpleNamespace(manifest=SimpleNamespace()),
    )

    first = matcher._selector_for("tag:nightly")
    second = matcher._selector_for("tag:daily")

    assert matcher._selector_for("tag:nightly") is first
    assert second is not first


class TestRunnerOptimizationProperties:
    """Property-based equivalence tests for runner fast paths."""

    def test_extract_skip_checks_matches_get_nested_value(self):
        """`_extract_skip_checks` agrees with `get_nested_value` across arbitrary meta dicts."""
        from hypothesis import given, settings
        from hypothesis import strategies as st

        from dbt_bouncer.runner import _extract_skip_checks
        from dbt_bouncer.utils import get_nested_value

        skip_names = st.sampled_from(["check_a", "check_b", "MO001", "SO002"])
        skip_value = st.one_of(
            st.none(),
            st.lists(skip_names, max_size=4),
        )
        bouncer_value = st.one_of(
            st.none(),
            st.integers(),
            st.text(max_size=5),
            st.dictionaries(
                st.sampled_from(["skip_checks", "other"]),
                skip_value,
                max_size=2,
            ),
        )
        meta_strategy = st.dictionaries(
            st.sampled_from(["dbt-bouncer", "owner", "maturity"]),
            bouncer_value,
            max_size=3,
        )

        @settings(max_examples=50)
        @given(meta=meta_strategy)
        def _check(meta):
            expected_raw = get_nested_value(meta, ["dbt-bouncer", "skip_checks"], [])
            expected = frozenset(expected_raw) if expected_raw else frozenset()
            assert _extract_skip_checks(meta) == expected

        _check()

    def test_path_filtered_for_matches_path_helpers(self):
        """Pre-compiled regex filtering in `_CheckMatcher` matches `object_in_path`/`object_excluded_by_path`."""
        from hypothesis import given, settings
        from hypothesis import strategies as st

        from dbt_bouncer.runner import _CheckMatcher
        from dbt_bouncer.utils import object_excluded_by_path, object_in_path

        path_atom = st.sampled_from(
            [
                "models/staging/crm/stg_orders.sql",
                "models\\staging\\crm\\stg_customers.sql",
                "models/intermediate/int_payments.sql",
                "models/marts/finance/fct_revenue.sql",
                "models\\marts\\dim_users.sql",
            ]
        )
        regex_atom = st.sampled_from(
            [
                "^models/staging",
                "^models/marts",
                ".*crm.*",
                ".*finance.*",
                " ^models/intermediate ",
            ]
        )
        pattern_spec = st.one_of(
            st.none(),
            regex_atom,
            st.lists(regex_atom, max_size=3),
        )

        @settings(max_examples=50)
        @given(
            paths=st.lists(path_atom, min_size=1, max_size=6),
            include=pattern_spec,
            exclude=pattern_spec,
        )
        def _check(paths, include, exclude):
            models = [
                SimpleNamespace(
                    model=wrap_dict(
                        {
                            "config": {"meta": {}},
                            "original_file_path": p,
                            "unique_id": f"model.pkg.m_{i}",
                        }
                    ),
                    original_file_path=p,
                    unique_id=f"model.pkg.m_{i}",
                )
                for i, p in enumerate(paths)
            ]
            matcher = _CheckMatcher({"models": models}, None, None)
            fake_check = SimpleNamespace(
                include=include, exclude=exclude, selector=None
            )

            actual = [
                f.unique_id for f in matcher.path_filtered_for(fake_check, "model")
            ]
            expected = [
                m.unique_id
                for m in models
                if object_in_path(include, m.original_file_path)
                and not object_excluded_by_path(exclude, m.original_file_path)
            ]
            assert actual == expected

        _check()

    def test_dict_and_object_resource_meta_and_suffix_equivalence(self):
        """`_get_resource_meta` and `_run_id_suffix` agree on DictProxy and SimpleNamespace resources."""
        from hypothesis import given, settings
        from hypothesis import strategies as st

        from dbt_bouncer.runner import _get_resource_meta, _run_id_suffix

        meta_dict = st.one_of(
            st.none(),
            st.dictionaries(
                st.sampled_from(["owner", "dbt-bouncer"]),
                st.sampled_from(["team", {"skip_checks": ["MO001"]}]),
                max_size=2,
            ),
        )
        resource_types = st.sampled_from(
            [
                "catalog_node",
                "catalog_source",
                "exposure",
                "macro",
                "model",
                "run_result",
                "seed",
                "semantic_model",
                "snapshot",
                "source",
                "test",
                "unit_test",
            ]
        )

        @settings(max_examples=50)
        @given(
            iterate_value=resource_types,
            has_config=st.booleans(),
            cfg_meta=meta_dict,
            top_meta=meta_dict,
            name_parts=st.lists(
                st.sampled_from(["stg_orders", "customers", "v1", "v2"]),
                min_size=1,
                max_size=2,
            ),
        )
        def _check(iterate_value, has_config, cfg_meta, top_meta, name_parts):
            uid = f"{iterate_value}.pkg.{'.'.join(name_parts)}"
            meta_by_uid = {uid: top_meta or {}}

            raw_node: dict = {"unique_id": uid, "meta": top_meta}
            if has_config:
                raw_node["config"] = {"meta": cfg_meta}
            ns_node = SimpleNamespace(
                unique_id=uid,
                meta=top_meta,
                **({"config": SimpleNamespace(meta=cfg_meta)} if has_config else {}),
            )

            if iterate_value in {
                "catalog_node",
                "catalog_source",
                "model",
                "run_result",
                "seed",
                "semantic_model",
                "snapshot",
                "source",
                "test",
            }:
                dict_res = SimpleNamespace(
                    unique_id=uid, **{iterate_value: wrap_dict(raw_node)}
                )
                ns_res = SimpleNamespace(unique_id=uid, **{iterate_value: ns_node})
            else:
                dict_res = wrap_dict(raw_node)
                ns_res = ns_node

            assert _get_resource_meta(
                dict_res, iterate_value, meta_by_uid
            ) == _get_resource_meta(ns_res, iterate_value, meta_by_uid)
            assert _run_id_suffix(dict_res, iterate_value) == _run_id_suffix(
                ns_res, iterate_value
            )

        _check()


def test_assemble_checks_to_run_keeps_config_index_order():
    """Run entries follow config ``index`` order across resource types.

    Grouping checks by resource type would emit both model checks before the
    context-only check, which reorders every output format.
    """
    from dbt_bouncer.check_framework.decorator import check

    @check
    def check_model_first(model) -> None:
        """Pass unconditionally."""

    @check
    def check_context_middle(ctx) -> None:
        """Pass unconditionally."""

    @check
    def check_model_last(model) -> None:
        """Pass unconditionally."""

    models = [
        SimpleNamespace(
            model=wrap_dict(
                {
                    "config": {"meta": None},
                    "fqn": ["dbt_bouncer_test_project", "model_0"],
                    "name": "model_0",
                    "original_file_path": "models/model_0.sql",
                    "resource_type": "model",
                    "unique_id": "model.dbt_bouncer_test_project.model_0",
                },
            ),
            original_file_path="models/model_0.sql",
            unique_id="model.dbt_bouncer_test_project.model_0",
        )
    ]
    ctx = BouncerContext.model_construct(
        **{
            "bouncer_config": SimpleNamespace(
                manifest_checks=[
                    check_model_last(index=2),
                    check_context_middle(index=1),
                    check_model_first(index=0),
                ],
            ),
            "catalog_nodes": [],
            "catalog_sources": [],
            "check_categories": ["manifest_checks"],
            "create_pr_comment_file": False,
            "dry_run": False,
            "exposures": [],
            "macros": [],
            "manifest_obj": None,
            "models": models,
            "output_file": None,
            "output_format": "json",
            "output_only_failures": False,
            "run_results": [],
            "seeds": [],
            "semantic_models": [],
            "show_all_failures": False,
            "snapshots": [],
            "sources": [],
            "tests": [],
            "unit_tests": [],
        }
    )

    check_run_ids = [c["check_run_id"] for c in _assemble_checks_to_run(ctx)]

    assert check_run_ids == [
        "check_model_first:0:model_0",
        "check_context_middle:1",
        "check_model_last:2:model_0",
    ]


@pytest.mark.parametrize(
    ("skip_checks", "expected"),
    [
        ("check_model_names", frozenset({"check_model_names"})),
        (["check_model_names", "MO001"], frozenset({"check_model_names", "MO001"})),
        ([], frozenset()),
        (None, frozenset()),
    ],
)
def test_extract_skip_checks_treats_string_as_one_name(skip_checks, expected):
    """A bare string ``skip_checks`` names one check, not one per character."""
    from dbt_bouncer.runner import _extract_skip_checks

    meta = {"dbt-bouncer": {"skip_checks": skip_checks}}

    assert _extract_skip_checks(meta) == expected
