# Config file

`dbt-bouncer` requires a config file which determines what checks are run.
The following options are available, in order of priority:

1. A file passed via the `--config-file` CLI flag.
1. A file path passed via the `DBT_BOUNCER_CONFIG_FILE` environment variable.
1. A file named `dbt-bouncer.yml` in the current working directory.
1. A file named `dbt-bouncer.yaml` in the current working directory.
1. A file named `dbt-bouncer.toml` in the current working directory.
1. A `[tool.dbt-bouncer]` section in `pyproject.toml`.

The config file selects *which checks* run. The `run` command's other options — output
file and format, check and category filters, verbosity — are not config file keys; set
them on the command line, or with the `DBT_BOUNCER_*` variables described under
[CLI > Environment variables](cli.md#environment-variables).

Here is an example config file in `yaml`:

```yaml
# [Optional] Directory where the dbt artifacts exists, generally the `target` directory inside a dbt project. Defaults to `$DBT_PROJECT_DIR/target` if $DBT_PROJECT_DIR is set, else `./target`.
dbt_artifacts_dir: target

manifest_checks:
  - name: check_macro_name_matches_file_name
  - name: check_model_names
    include: ^models/staging
    model_name_pattern: ^stg_
```

And the same config in `dbt-bouncer.toml`:

```toml
# [Optional] Directory where the dbt artifacts exists, generally the `target` directory inside a dbt project. Defaults to `$DBT_PROJECT_DIR/target` if $DBT_PROJECT_DIR is set, else `./target`.
dbt_artifacts_dir = "target"

[[manifest_checks]]
name = "check_macro_name_matches_file_name"

[[manifest_checks]]
name = "check_model_names"
include = "^models/staging"
model_name_pattern = "^stg_"
```

Or in `pyproject.toml`:

```toml
[tool.dbt-bouncer]
# [Optional] Directory where the dbt artifacts exists, generally the `target` directory inside a dbt project. Defaults to `$DBT_PROJECT_DIR/target` if $DBT_PROJECT_DIR is set, else `./target`.
dbt_artifacts_dir = "target"

[[tool.dbt-bouncer.manifest_checks]]
name = "check_macro_name_matches_file_name"

[[tool.dbt-bouncer.manifest_checks]]
name = "check_model_names"
include = "^models/staging"
model_name_pattern = "^stg_"
```

For more example config files, see [here](https://github.com/godatadriven/dbt-bouncer/tree/main/tests/unit/config_files/valid). A comprehensive TOML example is available [here](https://github.com/godatadriven/dbt-bouncer/blob/main/docs/dbt-bouncer-example.toml). For a detailed description of how to use `dbt-bouncer` in a CI pipeline see [here](./faq.md#how-to-configure-dbt-bouncer-for-use-in-a-ci-pipeline).

## Editor integration

A [JSON Schema](https://json-schema.org/) is published for the `dbt-bouncer` config file format. When configured, your editor can provide autocomplete for check names and parameters, inline validation of typos and incorrect types, and hover documentation for each field.

Files created with `dbt-bouncer init` (both interactively and with `--preset`) automatically include a `# yaml-language-server: $schema=...` header on line 1, giving zero-config autocomplete in VS Code (with the Red Hat YAML extension), Neovim, and JetBrains IDEs. If you write a config file by hand, you can add that comment or configure your editor as below.

### VS Code

Install the [YAML extension](https://marketplace.visualstudio.com/items?itemName=redhat.vscode-yaml) by Red Hat, then add the following to your VS Code settings (`.vscode/settings.json`):

```json
{
  "yaml.schemas": {
    "https://raw.githubusercontent.com/godatadriven/dbt-bouncer/main/schema.json": ["dbt-bouncer.yml", "dbt-bouncer.yaml"]
  }
}
```

### JetBrains (PyCharm, IntelliJ)

JetBrains IDEs have built-in YAML schema support. Go to **Settings > Languages & Frameworks > Schemas and DTDs > JSON Schema Mappings**, then add a new mapping:

- **Name:** dbt-bouncer
- **Schema URL:** `https://raw.githubusercontent.com/godatadriven/dbt-bouncer/main/schema.json`
- **File path pattern:** `dbt-bouncer.y*ml` (matches both `dbt-bouncer.yml` and `dbt-bouncer.yaml`)

### Neovim

With [yaml-language-server](https://github.com/redhat-developer/yaml-language-server) configured via LSP, add a schema comment at the top of your config file:

```yaml
# yaml-language-server: $schema=https://raw.githubusercontent.com/godatadriven/dbt-bouncer/main/schema.json
```

Alternatively, configure the schema mapping in your LSP settings.

## Common arguments

### Name and code

Every check is identified by both a name (e.g. `check_model_description_populated`) and a unique [rule code](./checks/rule_codes.md) (e.g. `MO021`). Either can be used to select a check, so these two entries are equivalent:

```yaml
manifest_checks:
  - name: check_model_description_populated
  - code: MO021
```

### Description

All checks support a `description` argument, this can be used to provide more context about the purpose of a check and why it is implemented. The description is included in the failure message. For example, this check:

```yaml
manifest_checks:
  - name: check_model_names
    description: Models in the staging layer should always start with "stg_".
    include: ^models/staging
    model_name_pattern: ^stg_
```

Produces this failure message:

```shell
`dbt-bouncer` failed. Please see below for more details or run `dbt-bouncer` with the `-v` flag.
Failed checks
╭────────────────────────────────────┬────────────┬──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╮
│ Check name                         │  Severity  │ Failure message                                                                                                          │
├────────────────────────────────────┼────────────┼──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┤
│ check_model_names:48:orders        │   ERROR    │ Models in the staging layer should always start with "stg_". - `orders` does not match the supplied regex `^stg_`.       │
╰────────────────────────────────────┴────────────┴──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╯
Done. SUCCESS=462 WARN=0 ERROR=1
```

### Exclude and Include

Most (but not all) checks accept the following optional arguments:

- `exclude`: Regexp (or list of regexps) to match which original file paths to exclude.
- `include`: Regexp (or list of regexps) to match which original file paths to include.

Both arguments accept either a single pattern or a list of patterns. When a list is supplied, a path is considered a match if it matches **any** pattern in the list (OR semantics). For example:

```yaml
manifest_checks:
  - name: check_model_names
    # Run the check on models in either the staging or intermediate directories
    include:
      - ^models/staging
      - ^models/intermediate
    model_name_pattern: ^(stg|int)_
```

An empty list (`[]`) is treated the same as omitting the argument: no filtering is applied.

Patterns are matched from the start of the path (Python's `re.match`), so `stg_orders` or `\.py$` matches only a path that begins with it: write `.*stg_orders` or `.*\.py$` to match anywhere. `dbt-bouncer run` logs a warning for an `include` pattern that matches no path of the resources its check runs on, and for an `exclude` pattern that matches no path but would if unanchored. A global pattern is reported once. Run results and catalog entries are left out, since they cover only what dbt last ran or built. The warnings do not change the exit code.

Example per resource type:

- `Exposures`: The original file path to the properties file where the source is defined, e.g. `^models/marts/finance` will match exposures defined in `./models/marts/finance/_exposures.yml`.
- `Macros`: The original file path to the macro file, e.g. `^macros/system` will match files like `./macros/system/generate_schema_name.sql`.
- `Models`: The original file path to the model file, e.g. `^models/marts` will match files like `./models/marts/customers.sql`.
- `Run results`: The original file path to the file associated with the resource, e.g. `^seeds/finance` will match seeds in `./seeds/finance`, `^models/staging` will match models and tests in `./models/staging`.
- `Seeds`: The original file path to the properties file where the seed is defined, e.g. `^seeds` will match seeds defined in `./seeds/_seeds.yml`.
- `Semantic models`: The original file path to the properties file where the semantic model is defined, e.g. `^models/marts/finance` will match semantic models defined in `./models/marts/finance/_finance__semantic_models.yml`.
- `Sources`: The original file path to the properties file where the source is defined, e.g. `^models/staging/crm` will match sources defined in `./models/staging/crm/_crm__sources.yml`.
- `Unit tests`: The original file path to the properties file where the unit test is defined, e.g. `^models/staging/crm` will match unit tests defined in `^staging/crm/_stg_crm__unit_tests.yml`.

To determine if a check accepts these arguments view the [Checks page](./checks/index.md).

!!! note

    `exclude` and `include` can be specified at both the check level and the global level. Should both levels be specified, then the **check** level is applied. All the below examples result in the `check_model_names` check being run on all models in `./models/staging`:

    ```yaml
    # Specify `include` at the check level only
    manifest_checks:
      - name: check_model_names
        include: ^models/staging
        model_name_pattern: ^stg_
    ```

    ```yaml
    # Specify `include` at the check and global levels
    include: ^models/marts
    manifest_checks:
      - name: check_model_names
        include: ^models/staging
        model_name_pattern: ^stg_
    ```

    ```yaml
    # Specify `include` at the global level only
    include: ^models/staging
    manifest_checks:
      - name: check_model_names
        model_name_pattern: ^stg_
    ```

!!! note

    When compiled on Windows machines, keys such as `original_file_path`, `patch_path` and `path` take the form:

    ```shell
    models\\staging\\crm\\model_1.sql
    ```

    When compiled on Linux and Mac machines, these same keys take the form:

    ```shell
    models/staging/crm/model_1.sql
    ```

    `dbt-bouncer` converts all of these paths to the Linux/Mac form, hence when you are supplying values to `exclude` and `include` you should use the Linux/Mac form.

### Language and materialization

Model checks accept two more optional arguments:

- `language`: Run the check only on models written in this language, either `python` or `sql`.
- `materialization`: Run the check only on models with this materialization, one of `dynamic_table`, `ephemeral`, `incremental`, `materialized_view`, `table` or `view`.

Each argument takes one value. A model must match every argument that is set, and these arguments combine with `exclude`, `include` and `selector` in the same way. Checks that do not iterate over models ignore both arguments.

Use `language: sql` to skip Python models in a check that only applies to SQL. For example, to enforce a SQL coding rule on the raw code of SQL models only:

```yaml
manifest_checks:
  - name: check_model_code_does_not_contain_regexp_pattern
    description: Do not use `select *`.
    language: sql
    regexp_pattern: (?i)select\s+\*
```

### Only

`dbt-bouncer` has checks for four categories: `catalog_checks`, `info_schema_checks`, `manifest_checks` and `run_results_checks`. Running `dbt-bouncer` runs all checks for all categories. If you want to limit `dbt-bouncer` to a subset of check categories then you can use the `--only` CLI flag. It takes a comma-separated list of check categories to run. Examples:

```shell
dbt-bouncer run --only manifest_checks
dbt-bouncer run --only catalog_checks,manifest_checks
```

For a detailed description see [here](./faq.md#how-to-configure-dbt-bouncer-for-use-in-a-ci-pipeline).

### Selector

All checks accept an optional `selector` argument that uses dbt-style node selection syntax. Where `include`/`exclude` filter on file paths, `selector` filters on node properties and the dbt DAG:

- `tag:finance`: resources with the tag.
- `path:models/staging`: resources under a path (glob patterns supported).
- `fqn:my_project.marts.*`: glob match on the dot-joined fully qualified name.
- `config.materialized:table`: resources whose `config.<key>` equals the value. List config values (for example `config.tags`) use a membership test, and boolean values (for example `config.enabled:false`) match case-insensitively. Custom config keys are supported.
- `package:my_package`: resources from a package.
- `stg_customers` or `stg_*`: glob match on the resource name.
- `+orders`: `orders` plus all of its ancestors. `orders+`: `orders` plus all of its descendants. `+orders+`: both. Graph operators can wrap any method, for example `+tag:critical`.
- `2+orders`: `orders` plus ancestors up to 2 edges away. `orders+3`: `orders` plus descendants up to 3 edges away. A number limits the graph walk to that many hops.
- `@orders`: `orders`, all of its descendants, and the ancestors of those descendants — the same as dbt's `@` operator.
- Space-separated atoms form a union (OR), comma-separated atoms form an intersection (AND) — the same semantics as dbt. For example, `stg_*,tag:critical tag:finance` selects staging models with the `critical` tag, plus everything with the `finance` tag.

```yaml
manifest_checks:
  # Enforce descriptions on every ancestor of the `orders` model
  - name: check_model_description_populated
    selector: +orders

  # Enforce a unique test on all models tagged `critical`
  - name: check_model_has_unique_test
    selector: tag:critical
```

`selector` can also be set at the global level; as with `include`/`exclude`, the **check** level wins when both are set. It composes with `include`/`exclude`: a resource must pass both filters.

!!! note

    - Selection is resolved against the manifest. A check still only runs on the resource type it iterates: a model check with `selector: +orders` runs on the model ancestors of `orders`, not on its source ancestors.
    - `tag:`, `package:`, `path:`, and `fqn:` only match resources that carry the corresponding attribute in the manifest.
    - Not supported (run dbt itself for these): the `state:`, `result:`, and `test_type:` methods, and YAML-defined named selectors.

### Severity

All checks accept a `severity` argument, valid values are:

- `error`: If the check fails then `dbt-bouncer` will return a non-zero exit code.
- `warn`: If the check fails then `dbt-bouncer` will log a warning but return a zero exit code.

A check that raises an unexpected error (for example, a bug in a custom check) has not verified anything, so it is reported with the outcome `internal_error` rather than as a pass. It follows the check's severity: at `error` (the default) it fails the run, at `warn` it is reported but the run passes. Internal errors are never recorded by `dbt-bouncer baseline`, so `--baseline` and `--state` cannot suppress them.

`severity` can also be specified globally, this is useful when applying `dbt-bouncer` to a pre-existing dbt project. It allows you to run `dbt-bouncer`, identify the checks that fail and address the failures in your own time without receiving non-zero exit codes:

```yaml
# Specify `severity` at the global levels: all checks will have a `warn` severity, avoiding non-zero exit codes.
severity: warn

manifest_checks:
  - name: check_exposure_based_on_view
  ...
```

!!! note

    `severity` can be specified at both the check level and the global level. Should both levels be specified, then the **global** level is applied. Note: this differs from `include`/`exclude`, where the **check** level overrides the global level.

    ```yaml
    # No `severity` specified: check will have an `error` severity.
    manifest_checks:
      - name: check_exposure_based_on_view
    ```

    ```yaml
    # Specify `severity` at the check level only: check will have a `warn` severity.
    manifest_checks:
      - name: check_exposure_based_on_view
        severity: warn
    ```

    ```yaml
    # Specify `severity` at the check and global levels: check will have a `warn` severity.
    severity: warn
    manifest_checks:
      - name: check_exposure_based_on_view
        severity: error
    ```

    ```yaml
    # Specify `severity` at the global level only: check will have a `warn` severity.
    severity: warn
    manifest_checks:
      - name: check_exposure_based_on_view
    ```
