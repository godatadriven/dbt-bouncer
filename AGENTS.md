# dbt-bouncer

dbt-bouncer enforces conventions for dbt projects by running validation checks against dbt artifacts (manifest, catalog, run results). See [README](README.md) for full project details and [CONTRIBUTING](docs/CONTRIBUTING.md) for contribution guidelines.

## Setup

- **Python:** 3.11+
- **Package manager:** [uv](https://docs.astral.sh/uv/)
- **Dev Container:** supported (VSCode / GitHub Codespaces)

```bash
mise run install
```

## Common Commands

| Command | Description |
|---|---|
| `mise run test` | Run all tests (unit + integration) |
| `mise run test-unit` | Run unit tests only |
| `mise run test-integration` | Run integration tests only |
| `prek run --all-files` | Run pre-commit hooks (**not** `pre-commit run`) |
| `mise run build-and-run-dbt-bouncer` | End-to-end validation |
| `mise run build-artifacts` | Regenerate test fixtures (dbt 1.12, 2.0) |
| `mise run generate-schema` | Regenerate `schema.json` from Pydantic models |
| `mise run test-perf` | End-to-end performance benchmarks (bencher + hyperfine) |
| `mise run test-benchmark` | Code-level micro-benchmarks (pytest-benchmark, synthetic 5k-model manifest) |
| `mise run test-benchmark-aggregate` | Sweep the end-to-end benchmark across model counts and print a summary table |
| `mise run test-benchmark-chart` | Generate an Altair performance density chart and display the bell curve in the terminal |

## Architecture

### Directory Layout

- `src/dbt_bouncer/checks/` — checks organised by artifact type:
  - `catalog/` — catalog checks (`columns/` subdirectory for column-level)
  - `manifest/` — manifest checks (`models/` has 11 files by concern: access, code, columns, description, directories, lineage, meta, naming, tags, tests, versioning; `sources/` similarly split)
  - `run_results/` — run results checks
- `src/dbt_bouncer/cli/` — CLI subpackage, one subdirectory per subcommand:
  - `baseline/` — record current failures to a baseline file (`baseline`, `write_baseline`)
  - `explain/` — explain one check offline (`explain_check`, `build_explain_payload`, `print_text_explanation`)
  - `init/` — interactive config file creation (`init`, `build_initial_config`, `write_config_file`)
  - `list/` — list available checks (`list_checks`, `build_checks_payload`, `category_key`, `get_check_params`, `print_text_checks`)
  - `mcp/` — MCP server exposing dbt-bouncer to AI coding agents (`mcp_serve`, `build_server`; requires the optional `mcp` extra)
  - `run/` — execute bouncer checks (`run`, `run_bouncer`, `_detect_config_file_source`, `_build_context`)
  - `studio/` — terminal studio dashboard, rendered once per invocation (`studio`, `render_studio_dashboard`, `filter_checks`, `load_configured_checks`)
  - `validate/` — lint config file (`validate`)
- `src/dbt_bouncer/main.py` — Typer app setup, subcommand registration, backward-compatible `main_callback`
- `src/dbt_bouncer/check_framework/` — core check infrastructure package:
  - `base.py` — `BaseCheck` (Pydantic model), the internal base class the `@check` decorator generates subclasses from
  - `context.py` — `CheckContext` dataclass for execution context
  - `decorator.py` — `@check` decorator and `fail()` helper — the only way to define a check
  - `exceptions.py` — `DbtBouncerFailedCheckError` and `NestedDict`
- `src/dbt_bouncer/runner.py` — orchestrates check execution
- `src/dbt_bouncer/executor.py` — sequential check execution with progress tracking
- `src/dbt_bouncer/presets/` — bundled configs (`minimal.yml`, `standard.yml`, `strict.yml`) loaded by `--preset`
- `src/dbt_bouncer/regression.py` — baseline and `--state` filtering (`fingerprint`, `build_baseline`, `load_baseline`, `apply_regression_filter`)
- `src/dbt_bouncer/selectors.py` — selector expression parsing for check targeting (`SelectorAtom`, `Selector`, `parse_selector`)
- `tests/` — mirrors `src/` structure; fixtures in `tests/fixtures/`

### Check System

Checks are written using the `@check` decorator, which infers the check name and resource type from the function signature.

### Runner Flow

1. `runner.py` iterates checks, determines the resource type from the function's first positional parameter
2. Injects the per-iteration resource into the check
3. `Executor` runs checks sequentially with a Rich progress bar
4. Failed checks call `fail()` to raise `DbtBouncerFailedCheckError`

**Resource types:** catalog_node, catalog_source, exposure, macro, model, run_result, seed, semantic_model, snapshot, source, test, unit_test

## Writing a New Check

**Naming:** `check_<resource_type>_xxx` (e.g. `check_model_has_description`, `check_exposure_based_on_model`). The check name and resource type are inferred from the function name.

**Template:**

```python
from dbt_bouncer.check_framework.decorator import check, fail


@check(code="XX000")
def check_model_xxx(model, *, some_param: str):
    """One-line description of the check.

    Parameters:
        some_param (str): Description. (omit this section if no extra params)

    Receives:
        model (ModelNode): The ModelNode object to check.

    Other Parameters:
        description (str | None): Description of what the check does and why it is implemented.
        exclude (str | list[str] | None): Regex pattern(s) to match the model path. Model paths that match any pattern will not be checked.
        include (str | list[str] | None): Regex pattern(s) to match the model path. Only model paths that match any pattern will be checked.
        materialization (Literal["dynamic_table", "ephemeral", "incremental", "materialized_view", "table", "view"] | None): Limit check to models with the specified materialization.
        severity (Literal["error", "warn"] | None): Severity level of the check. Default: `error`.

    Example(s):
        ```yaml
        manifest_checks:
            - name: check_model_xxx
              some_param: value
        ```

    """
    if not some_condition:
        fail(f"`{model.unique_id}` failed: reason.")
```

**Key rules:**

- **Every check needs a unique rule code** — pass it as `@check(code="XX000")` and add the corresponding member to the matching `*RuleCode` enum in `enums.py`. Use the next free number for the resource's prefix; never reuse or renumber a published code, as users reference them in config
- `@check` takes only `code` and, optionally, `validate` — the check name and `iterate_over` are inferred from the function name and signature
- **Validate parameters at config load, never in the check body.** Constrain a single parameter through its annotation (`RegexPattern` from `dbt_bouncer.types` for any regex, `Annotated[int, Field(gt=0)]` for bounds). For a rule spanning several parameters, pass `@check(code=..., validate=fn)`, where `fn(**params)` raises `ValueError`. A `raise` in the body runs once per resource and is reported as an `internal_error`, not a config error
- First positional parameter (excluding `ctx`) = the resource being checked (e.g. `model`, `source`, `exposure`)
- Keyword-only arguments (after `*`) = user-configurable parameters in YAML
- Add `ctx` as a parameter only when you need access to other resources (e.g. models list, manifest)
- **Parameter ordering must be `(resource, ctx, *, params)`** — resource first, `ctx` second. Putting `ctx` before the resource would cause `ctx` to be treated as the iterate_over target (since the decorator picks the first non-reserved positional param). For context-only checks (no resource), use `(ctx, *, params)`.
- Call `fail()` to signal a check failure

**After adding or modifying checks**, regenerate the JSON Schema so editor autocomplete stays in sync, and the rule codes reference page so the published code mapping stays accurate:

```bash
mise run generate-schema
mise run generate-rule-codes-doc
```

CI will fail if `schema.json` is out of date.

**Steps after writing:**

1. Place in the appropriate submodule under `src/dbt_bouncer/checks/`
2. Add to `dbt-bouncer-example.yml` and validate: `dbt-bouncer run --config-file dbt-bouncer-example.yml`
3. Write tests (happy + unhappy paths) in the mirror location under `tests/unit/checks/`
4. Run `mise run test-unit` and `prek run --all-files`

## Testing

- Test files mirror `src/` structure under `tests/unit/checks/`
- **Happy path + unhappy path** test cases required
- `__init__.py` required in test subdirectories
- Shared fixtures in `conftest.py` files (session-scoped and per-directory)
- Run: `mise run test-unit`

## Skills

AI skills live in `skills/`. Each skill is a directory with a `SKILL.md` file and an optional `references/` subdirectory.

The repository is also a Claude Code plugin. The plugin metadata lives in `.claude-plugin/`:

- `.claude-plugin/marketplace.json` — the marketplace catalog. It lists one plugin (`dbt-bouncer`) with `source: "./"`.
- `.claude-plugin/plugin.json` — the plugin manifest. Its `version` field is the single version for all bundled skills.

Claude Code auto-discovers `skills/`. To add a skill, create `skills/<skill-name>/SKILL.md`. No `marketplace.json` change is needed.

**After any change to a file under `skills/`, bump the `version` in `.claude-plugin/plugin.json`.** Use semantic versioning. The bump must be part of the same PR. CI does not enforce this rule, so the PR author and the AI reviewer must confirm it.

## Releases

### Release notes

Release notes are used as the body for GitHub Releases. They are **not** committed to the repo. They are printed to console.

Auto-generated changelog categories are configured in `.github/release.yml` (Bug Fixes, New Features, Performance, Refactoring, Documentation, CI, Dependencies).

### Migration guides

Migration guides for major versions live in `docs/migration/` (e.g. `docs/migration/v3.md`). These **are** committed to the repo.

### Verification process

When drafting release notes, verify every item against the previous release tag to confirm it represents a real user-facing change:

1. Compare the last release tag against current main (`git show <tag>:<file>` vs current)
2. Confirm features/flags were actually shipped in a prior release before listing them as "removed" — changes introduced and reverted between releases are not breaking changes
3. Confirm dependency changes are real (e.g. a dep listed as "new" must not already exist in the prior release's `pyproject.toml`)
4. Confirm bug fixes are still relevant (code that was fixed then later deleted is moot)

## CI & Workflows

- After CI succeeds on a PR, an AI review workflow (`pull_request_ai_review.yml`) runs automatically and posts a review comment. Check this comment for feedback and action any suggestions before merging.
- The same workflow sets an `ai-review` commit status on the PR head commit: `success` if the review has no 🔴 findings, `failure` if it has any, and `error` if the review did not complete. If the status is `error`, re-run the workflow.
- On Dependabot PRs, the `dependabot_auto_merge` job in the same workflow approves the PR and enables auto-merge if the AI review comment has no 🔴 or 🟡 findings. GitHub then squash-merges the PR when every required check passes.
- In GitHub Actions workflows, always pin actions to full SHA commits with a version comment, e.g. `uses: actions/checkout@9c091bb21b7c1c1d1991bb908d89e4e9dddfe3e0 # v7`.
- Use `/build-artifacts` to regenerate test fixtures after dbt_project changes.
- Use `/new-check` to scaffold a new check class with tests.

## Brand Assets

- Brand colour: `#ff694a`
- Logo: `docs/assets/logo.svg`
- Social cards and brand assets: `docs/assets/brand/`
- See `docs/assets/brand/README.md` for usage guidelines and available variants

## Key Constraints

- Use `prek run --all-files`, **not** `pre-commit run`
- Use `[project.optional-dependencies]` for dev deps, **not** `uv add --dev`
- Do not manually edit generated fixture JSON files in `tests/fixtures/`
- Maintain **alphabetical ordering** everywhere (checks, dependencies, lists)
- Do not modify `prek.toml` to fix lint errors
- Append `# ty: ignore` to disable the `ty` type checker on a specific line
- Suppress a ruff rule with `# ruff: ignore[rule-name]` (or `# ruff: file-ignore[rule-name]` for a whole file), **not** `# noqa: CODE`. Ruff runs with `preview = true`, so RUF105 flags `noqa` comments and RUF106 flags rule codes in place of rule names. Both autofix to the `ruff: ignore` form

<!-- cspell:ignore noqa -->
