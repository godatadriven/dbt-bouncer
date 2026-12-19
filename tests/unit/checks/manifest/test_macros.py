import pytest

from dbt_bouncer.testing import check_fails, check_passes


class TestCheckMacroArgumentsDescriptionPopulated:
    @pytest.mark.parametrize(
        ("macro_overrides", "check_fn"),
        [
            pytest.param(
                {
                    "arguments": [
                        {"name": "arg_1", "description": "This is arg_1."},
                        {"name": "arg_2", "description": "This is arg_2."},
                    ],
                    "macro_sql": "{% macro no_makes_sense(arg_1, arg_2) %} select coalesce({{ arg_1 }}, {{ arg_2 }}) from table {% endmacro %}",
                },
                check_passes,
                id="valid_arguments",
            ),
            pytest.param(
                {
                    "arguments": [],
                    "macro_sql": "{% materialization udf, adapter=\"bigquery\" %}\n{%- set target = adapter.quote(this.database ~ '.' ~ this.schema ~ '.' ~ this.identifier) -%}\n{%- set parameter_list=config.get('parameter_list') -%}\n{%- set ret=config.get('returns') -%}\n{%- set description=config.get('description') -%}\n\n{%- set create_sql -%}\nCREATE OR REPLACE FUNCTION {{ target }}({{ parameter_list }})\nAS (\n  {{ sql }}\n);\n{%- endset -%}\n\n{% call statement('main') -%}\n  {{ create_sql }}\n{%- endcall %}\n\n{{ return({'relations': []}) }}\n\n{% endmaterialization %}",
                    "name": "materialization_udf",
                    "original_file_path": "macros/materialization_udf.sql",
                    "unique_id": "macro.package_name.materialization_udf",
                },
                check_passes,
                id="valid_materialization_no_args",
            ),
            pytest.param(
                {
                    "arguments": [
                        {"name": "arg_1", "description": "This is arg_1."},
                        {"name": "arg_2", "description": ""},
                    ],
                    "macro_sql": "{% macro no_makes_sense(arg_1, arg_2) %} select coalesce({{ arg_1 }}, {{ arg_2 }}) from table {% endmacro %}",
                },
                check_fails,
                id="empty_description",
            ),
            pytest.param(
                {
                    "arguments": [
                        {"name": "arg_1", "description": "This is arg_1."},
                        {"name": "arg_2", "description": "                   "},
                    ],
                    "macro_sql": "{% macro no_makes_sense(arg_1, arg_2) %} select coalesce({{ arg_1 }}, {{ arg_2 }}) from table {% endmacro %}",
                },
                check_fails,
                id="whitespace_description",
            ),
            pytest.param(
                {
                    "arguments": [
                        {"name": "arg_1", "description": "This is arg_1."},
                        {
                            "name": "arg_2",
                            "description": """
                            """,
                        },
                    ],
                    "macro_sql": "{% macro no_makes_sense(arg_1, arg_2) %} select coalesce({{ arg_1 }}, {{ arg_2 }}) from table {% endmacro %}",
                },
                check_fails,
                id="multiline_whitespace_description",
            ),
            pytest.param(
                {
                    "arguments": [
                        {"name": "arg_1", "description": "This is arg_1."},
                    ],
                    "macro_sql": "{% macro no_makes_sense(arg_1, arg_2) %} select coalesce({{ arg_1 }}, {{ arg_2 }}) from table {% endmacro %}",
                },
                check_fails,
                id="missing_argument_in_config",
            ),
            pytest.param(
                {
                    "arguments": [
                        {"name": "model", "description": "The model under test."},
                        {"name": "column_name", "description": "The column to check."},
                        {"name": "list_values", "description": "Allowed values."},
                    ],
                    # Test macro whose body is a single macro call: the `{% set %}`
                    # statement parses to a `jinja2.nodes.Assign` that has no `.nodes`
                    # attribute (see issue #927).
                    "macro_sql": '{% test expect_valid_length(model, column_name, list_values) %}\n{%- set expression = column_name ~ " in (" ~ list_values | join(\',\') ~ ")" -%}\n{{ dbt_expectations.expression_is_true(model, expression=expression) }}\n{% endtest %}',
                    "name": "test_expect_valid_length",
                    "original_file_path": "macros/expect_valid_length.sql",
                    "unique_id": "macro.package_name.test_expect_valid_length",
                },
                check_passes,
                id="test_macro_with_set_statement",
            ),
            pytest.param(
                {
                    "arguments": [
                        {"name": "model", "description": "The model under test."},
                        {"name": "column_name", "description": ""},
                        {"name": "list_values", "description": "Allowed values."},
                    ],
                    "macro_sql": '{% test expect_valid_length(model, column_name, list_values) %}\n{%- set expression = column_name ~ " in (" ~ list_values | join(\',\') ~ ")" -%}\n{{ dbt_expectations.expression_is_true(model, expression=expression) }}\n{% endtest %}',
                    "name": "test_expect_valid_length",
                    "original_file_path": "macros/expect_valid_length.sql",
                    "unique_id": "macro.package_name.test_expect_valid_length",
                },
                check_fails,
                id="test_macro_with_set_statement_missing_description",
            ),
            pytest.param(
                {
                    "arguments": [
                        {"name": "model", "description": "The model under test."},
                        {"name": "column_name", "description": "The column to check."},
                        {"name": "max_value", "description": ""},
                    ],
                    "macro_sql": "{% test at_most(model, column_name, max_value=10) %}\nselect * from {{ model }} where {{ column_name }} > {{ max_value }}\n{% endtest %}",
                    "name": "test_at_most",
                    "original_file_path": "macros/at_most.sql",
                    "unique_id": "macro.package_name.test_at_most",
                },
                check_fails,
                id="test_macro_argument_with_default_missing_description",
            ),
            pytest.param(
                {
                    "arguments": [
                        {"name": "model", "description": "The model under test."},
                        {"name": "column_name", "description": "The column to check."},
                        {
                            "name": "max_value",
                            "description": "The largest value allowed.",
                        },
                    ],
                    "macro_sql": "{% test at_most(model, column_name, max_value=10) %}\nselect * from {{ model }} where {{ column_name }} > {{ max_value }}\n{% endtest %}",
                    "name": "test_at_most",
                    "original_file_path": "macros/at_most.sql",
                    "unique_id": "macro.package_name.test_at_most",
                },
                check_passes,
                id="test_macro_argument_with_default",
            ),
            pytest.param(
                {
                    "arguments": [
                        {"name": "arg_1", "description": "n/a"},
                    ],
                    "macro_sql": "{% macro no_makes_sense(arg_1) %} select {{ arg_1 }} from table {% endmacro %}",
                },
                check_fails,
                id="blocklisted_description_value",
            ),
            pytest.param(
                # No arguments are documented, so the check is a no-op even
                # though the macro SQL declares arguments (guarded by
                # `if macro.arguments:`).
                {
                    "arguments": [],
                    "macro_sql": "{% macro no_makes_sense(arg_1, arg_2) %} select coalesce({{ arg_1 }}, {{ arg_2 }}) from table {% endmacro %}",
                },
                check_passes,
                id="no_documented_arguments_is_noop",
            ),
        ],
    )
    def test_check_macro_arguments_description_populated(
        self, macro_overrides, check_fn
    ):
        check_fn(
            "check_macro_arguments_description_populated",
            macro=macro_overrides,
        )

    @pytest.mark.parametrize(
        ("macro_overrides", "min_description_length", "check_fn"),
        [
            pytest.param(
                {
                    "arguments": [
                        {
                            "name": "arg_1",
                            "description": "This description is long enough.",
                        },
                    ],
                    "macro_sql": "{% macro no_makes_sense(arg_1) %} select {{ arg_1 }} from table {% endmacro %}",
                },
                25,
                check_passes,
                id="description_satisfies_custom_min_length",
            ),
            pytest.param(
                # "short" (5 chars) passes the default min length of 4 but
                # fails a stricter custom requirement.
                {
                    "arguments": [
                        {"name": "arg_1", "description": "short"},
                    ],
                    "macro_sql": "{% macro no_makes_sense(arg_1) %} select {{ arg_1 }} from table {% endmacro %}",
                },
                25,
                check_fails,
                id="description_below_custom_min_length",
            ),
        ],
    )
    def test_check_macro_arguments_description_populated_min_length(
        self, macro_overrides, min_description_length, check_fn
    ):
        check_fn(
            "check_macro_arguments_description_populated",
            macro=macro_overrides,
            min_description_length=min_description_length,
        )


class TestCheckMacroArgumentsTypePopulated:
    _CENTS_TO_DOLLARS_SQL = "{% macro cents_to_dollars(column_name, scale=2) %} ({{ column_name }} / 100)::numeric(16, {{ scale }}) {% endmacro %}"

    @pytest.mark.parametrize(
        ("macro_overrides", "check_fn"),
        [
            pytest.param(
                {
                    "arguments": [
                        {
                            "name": "column_name",
                            "type": "string",
                            "description": "The column holding an amount in cents.",
                        },
                        {
                            "name": "scale",
                            "type": "integer",
                            "description": "The number of decimal places.",
                        },
                    ],
                    "macro_sql": _CENTS_TO_DOLLARS_SQL,
                },
                check_passes,
                id="valid_types",
            ),
            pytest.param(
                {
                    "arguments": [
                        {"name": "column_name", "type": "string"},
                        {"name": "scale", "type": "integer"},
                    ],
                    "macro_sql": _CENTS_TO_DOLLARS_SQL,
                },
                check_passes,
                id="types_without_descriptions",
            ),
            pytest.param(
                {
                    "arguments": [
                        {"name": "column_name", "type": "string"},
                        {"name": "scale", "type": "integer"},
                        {"name": "not_in_signature"},
                    ],
                    "macro_sql": _CENTS_TO_DOLLARS_SQL,
                },
                check_passes,
                id="documented_argument_not_in_signature_is_ignored",
            ),
            pytest.param(
                {
                    "arguments": [
                        {"name": "column_name", "type": "string"},
                        {"name": "scale"},
                    ],
                    "macro_sql": _CENTS_TO_DOLLARS_SQL,
                },
                check_fails,
                id="missing_type",
            ),
            pytest.param(
                {
                    "arguments": [
                        {"name": "column_name", "type": "string"},
                        {"name": "scale", "type": ""},
                    ],
                    "macro_sql": _CENTS_TO_DOLLARS_SQL,
                },
                check_fails,
                id="empty_type",
            ),
            pytest.param(
                {
                    "arguments": [
                        {"name": "column_name", "type": "string"},
                        {"name": "scale", "type": "   "},
                    ],
                    "macro_sql": _CENTS_TO_DOLLARS_SQL,
                },
                check_fails,
                id="whitespace_type",
            ),
            pytest.param(
                {
                    "arguments": [
                        {"name": "column_name", "type": "string"},
                    ],
                    "macro_sql": _CENTS_TO_DOLLARS_SQL,
                },
                check_fails,
                id="missing_argument_in_config",
            ),
            pytest.param(
                {
                    # A documented argument without a type, which would fail if the check read one
                    # from a materialization's signature: it reads none.
                    "arguments": [{"name": "udf"}],
                    "macro_sql": "{% materialization udf, adapter=\"bigquery\" %}\n{{ return({'relations': []}) }}\n{% endmaterialization %}",
                    "name": "materialization_udf",
                    "original_file_path": "macros/materialization_udf.sql",
                    "unique_id": "macro.package_name.materialization_udf",
                },
                check_passes,
                id="valid_materialization_no_args",
            ),
            pytest.param(
                {
                    "arguments": [
                        {"name": "model", "type": "relation"},
                        {"name": "column_name", "type": "string"},
                    ],
                    "macro_sql": "{% test not_negative(model, column_name) %}\n{% set failing %}\nselect * from {{ model }} where {{ column_name }} < 0\n{% endset %}\n{{ failing }}\n{% endtest %}",
                    "name": "test_not_negative",
                    "original_file_path": "macros/not_negative.sql",
                    "unique_id": "macro.package_name.test_not_negative",
                },
                check_passes,
                id="test_macro_with_set_block_typed",
            ),
            pytest.param(
                {
                    "arguments": [{"name": "unused", "type": "string"}],
                    "macro_sql": "{% macro current_timestamp_utc() %} current_timestamp at time zone 'utc' {% endmacro %}",
                },
                check_passes,
                id="macro_without_arguments",
            ),
            pytest.param(
                {
                    "arguments": [
                        {"name": "model", "type": "relation"},
                        {"name": "column_name", "type": "string"},
                        {"name": "max_value", "type": "integer"},
                    ],
                    "macro_sql": "{% test at_most(model, column_name, max_value=10) %}\nselect * from {{ model }} where {{ column_name }} > {{ max_value }}\n{% endtest %}",
                    "name": "test_at_most",
                    "original_file_path": "macros/at_most.sql",
                    "unique_id": "macro.package_name.test_at_most",
                },
                check_passes,
                id="test_macro_argument_with_default",
            ),
            pytest.param(
                {
                    "arguments": [
                        {"name": "model", "type": "relation"},
                        {"name": "column_name", "type": "string"},
                        {"name": "max_value"},
                    ],
                    "macro_sql": "{% test at_most(model, column_name, max_value=10) %}\nselect * from {{ model }} where {{ column_name }} > {{ max_value }}\n{% endtest %}",
                    "name": "test_at_most",
                    "original_file_path": "macros/at_most.sql",
                    "unique_id": "macro.package_name.test_at_most",
                },
                check_fails,
                id="test_macro_argument_with_default_missing_type",
            ),
            pytest.param(
                {
                    "arguments": [
                        {"name": "model", "type": "relation"},
                        {"name": "column_name"},
                        {"name": "list_values", "type": "list[string]"},
                    ],
                    "macro_sql": '{% test expect_valid_length(model, column_name, list_values) %}\n{%- set expression = column_name ~ " in (" ~ list_values | join(\',\') ~ ")" -%}\n{{ dbt_expectations.expression_is_true(model, expression=expression) }}\n{% endtest %}',
                    "name": "test_expect_valid_length",
                    "original_file_path": "macros/expect_valid_length.sql",
                    "unique_id": "macro.package_name.test_expect_valid_length",
                },
                check_fails,
                id="test_macro_with_set_statement_missing_type",
            ),
            pytest.param(
                # Whether a type is one dbt accepts is left to dbt.
                {
                    "arguments": [
                        {"name": "column_name", "type": "foo"},
                        {"name": "scale", "type": "integer"},
                    ],
                    "macro_sql": _CENTS_TO_DOLLARS_SQL,
                },
                check_passes,
                id="type_dbt_does_not_accept_is_populated",
            ),
            pytest.param(
                # The first entry for an argument documented twice is judged.
                {
                    "arguments": [
                        {"name": "column_name", "type": ""},
                        {"name": "column_name", "type": "string"},
                        {"name": "scale", "type": "integer"},
                    ],
                    "macro_sql": _CENTS_TO_DOLLARS_SQL,
                },
                check_fails,
                id="duplicate_argument_first_entry_untyped",
            ),
            pytest.param(
                {
                    "arguments": [
                        {"name": "column_name", "type": "string"},
                        {"name": "column_name", "type": ""},
                        {"name": "scale", "type": "integer"},
                    ],
                    "macro_sql": _CENTS_TO_DOLLARS_SQL,
                },
                check_passes,
                id="duplicate_argument_first_entry_typed",
            ),
            pytest.param(
                # No arguments are listed, so the check is a no-op even though
                # the macro SQL declares arguments.
                {
                    "arguments": [],
                    "macro_sql": _CENTS_TO_DOLLARS_SQL,
                },
                check_passes,
                id="no_documented_arguments_is_noop",
            ),
        ],
    )
    def test_check_macro_arguments_type_populated(self, macro_overrides, check_fn):
        check_fn("check_macro_arguments_type_populated", macro=macro_overrides)

    def test_failure_names_every_argument_without_a_type(self):
        check_fails(
            "check_macro_arguments_type_populated",
            macro={
                "arguments": [
                    {"name": "model", "type": "relation"},
                    {"name": "column_name", "type": ""},
                ],
                "macro_sql": "{% macro sum_cents(model, column_name, scale=2) %} select 1 {% endmacro %}",
                "name": "sum_cents",
            },
            match=r"Macro `sum_cents` does not have a populated type for the following argument\(s\): \['column_name', 'scale'\]\.",
        )


class TestMacroLoopControls:
    """`{% break %}` and `{% continue %}` are valid dbt Jinja.

    dbt enables Jinja's `loopcontrols` extension, so macros may use them. Parsing
    such a macro used to raise, which crashed both checks that read macro
    arguments.
    """

    _MACRO_SQL = (
        "{% macro first_non_null(arg_1, arg_2) %}"
        "{% for x in [arg_1, arg_2] %}"
        "{% if x is none %}{% continue %}{% endif %}"
        "{{ x }}{% break %}"
        "{% endfor %}"
        "{% endmacro %}"
    )

    def test_arguments_description_populated_parses_loop_controls(self):
        check_passes(
            "check_macro_arguments_description_populated",
            macro={
                "arguments": [
                    {"name": "arg_1", "description": "This is arg_1."},
                    {"name": "arg_2", "description": "This is arg_2."},
                ],
                "macro_sql": self._MACRO_SQL,
            },
        )

    def test_max_number_of_arguments_parses_loop_controls(self):
        check_fails(
            "check_macro_max_number_of_arguments",
            macro={"macro_sql": self._MACRO_SQL},
            max_number_of_arguments=1,
            match="arguments",
        )


class TestTestSignatureWithoutParentheses:
    """A `{% test name %}` signature with no parentheses declares no arguments.

    dbt rejects this form, but the parser must not count the test name itself
    as an argument.
    """

    def test_arguments_description_populated_finds_no_arguments(self):
        check_passes(
            "check_macro_arguments_description_populated",
            macro={
                # One documented argument, so the check compares the parsed names.
                "arguments": [{"name": "model", "description": "The model to test."}],
                "macro_sql": "{% test not_null_custom %}select 1{% endtest %}",
            },
        )

    def test_arguments_type_populated_finds_no_arguments(self):
        check_passes(
            "check_macro_arguments_type_populated",
            macro={
                # One documented argument without a type, so the check compares
                # the parsed names and would fail if the test name were one.
                "arguments": [{"name": "not_null_custom"}],
                "macro_sql": "{% test not_null_custom %}select 1{% endtest %}",
            },
        )


class TestCheckMacroCodeDoesNotContainRegexpPattern:
    @pytest.mark.parametrize(
        ("macro_overrides", "regexp_pattern", "check_fn"),
        [
            pytest.param(
                {
                    "arguments": [
                        {"name": "arg_1", "description": "This is arg_1."},
                        {"name": "arg_2", "description": "This is arg_2."},
                    ],
                    "macro_sql": "{% macro no_makes_sense(a, b) %} select coalesce({{ a }}, {{ b  }}) from table {% endmacro %}",
                },
                ".*[i][f][n][u][l][l].*",
                check_passes,
                id="does_not_contain_pattern",
            ),
            pytest.param(
                {
                    "arguments": [
                        {"name": "arg_1", "description": "This is arg_1."},
                        {"name": "arg_2", "description": "This is arg_2."},
                    ],
                    "macro_sql": "{% macro no_makes_sense(a, b) %} select ifnull({{ a }}, {{ b  }}) from table {% endmacro %}",
                },
                ".*[i][f][n][u][l][l].*",
                check_fails,
                id="contains_pattern",
            ),
            pytest.param(
                # The pattern is applied with `re.DOTALL`, so `.*` spans
                # newlines and matches a banned string on a later line.
                {
                    "macro_sql": "{% macro no_makes_sense(a, b) %}\n select ifnull({{ a }}, {{ b }}) from table \n{% endmacro %}",
                },
                ".*ifnull.*",
                check_fails,
                id="contains_pattern_across_newlines",
            ),
            pytest.param(
                # `re.match` is anchored at the start of the string, so an
                # unanchored pattern that only appears mid-string does NOT
                # match. Users must prefix with `.*` to match anywhere.
                {
                    "macro_sql": "{% macro no_makes_sense(a, b) %} select ifnull({{ a }}, {{ b }}) from table {% endmacro %}",
                },
                "ifnull",
                check_passes,
                id="unanchored_pattern_mid_string_does_not_match",
            ),
        ],
    )
    def test_check_macro_code_does_not_contain_regexp_pattern(
        self,
        macro_overrides,
        regexp_pattern,
        check_fn,
    ):
        check_fn(
            "check_macro_code_does_not_contain_regexp_pattern",
            macro=macro_overrides,
            regexp_pattern=regexp_pattern,
        )


class TestCheckMacroDescriptionPopulated:
    @pytest.mark.parametrize(
        ("macro_overrides", "check_fn"),
        [
            pytest.param(
                {"description": "This is macro_1.", "macro_sql": "select 1"},
                check_passes,
                id="valid_description",
            ),
            pytest.param(
                {"description": "", "macro_sql": "select 1"},
                check_fails,
                id="empty_description",
            ),
            pytest.param(
                {"description": "                ", "macro_sql": "select 1"},
                check_fails,
                id="whitespace_description",
            ),
            pytest.param(
                {
                    "description": """
                            """,
                    "macro_sql": "select 1",
                },
                check_fails,
                id="multiline_whitespace_description",
            ),
            pytest.param(
                # "n/a" is a non-empty placeholder that is explicitly treated
                # as unpopulated (alongside "none" and "null").
                {"description": "n/a", "macro_sql": "select 1"},
                check_fails,
                id="blocklisted_description_value",
            ),
        ],
    )
    def test_check_macro_description_populated(self, macro_overrides, check_fn):
        check_fn(
            "check_macro_description_populated",
            macro=macro_overrides,
        )

    @pytest.mark.parametrize(
        ("macro_overrides", "min_description_length", "check_fn"),
        [
            pytest.param(
                {
                    "description": "This is a sufficiently long description.",
                    "macro_sql": "select 1",
                },
                25,
                check_passes,
                id="description_satisfies_custom_min_length",
            ),
            pytest.param(
                # "A short one." (12 chars) passes the default min length of 4
                # but fails a stricter custom requirement.
                {"description": "A short one.", "macro_sql": "select 1"},
                25,
                check_fails,
                id="description_below_custom_min_length",
            ),
        ],
    )
    def test_check_macro_description_populated_min_length(
        self, macro_overrides, min_description_length, check_fn
    ):
        check_fn(
            "check_macro_description_populated",
            macro=macro_overrides,
            min_description_length=min_description_length,
        )


class TestCheckMacroHasMetaKeys:
    @pytest.mark.parametrize(
        ("keys", "macro_overrides"),
        [
            pytest.param(
                ["owner"],
                {"meta": {"owner": "Data Team"}},
                id="has_key",
            ),
            pytest.param(
                ["owner"],
                {"meta": {"maturity": "high", "owner": "Data Team"}},
                id="has_key_with_others",
            ),
            pytest.param(
                ["owner", {"team": ["name", "slack"]}],
                {
                    "meta": {
                        "owner": "Data Team",
                        "team": {"name": "Analytics", "slack": "#analytics"},
                    },
                },
                id="has_nested_keys",
            ),
            pytest.param(
                [{"governance": [{"pii": ["level"]}]}],
                {"meta": {"governance": {"pii": {"level": "high"}}}},
                id="has_deeply_nested_keys",
            ),
        ],
    )
    def test_passes(self, keys, macro_overrides):
        check_passes("check_macro_has_meta_keys", keys=keys, macro=macro_overrides)

    @pytest.mark.parametrize(
        ("keys", "macro_overrides"),
        [
            pytest.param(
                ["owner"],
                {"meta": {}},
                id="empty_meta",
            ),
            pytest.param(
                ["owner"],
                {"meta": {"maturity": "high"}},
                id="missing_key",
            ),
            pytest.param(
                ["owner", {"team": ["name", "slack"]}],
                {"meta": {"owner": "Data Team", "team": {"name": "Analytics"}}},
                id="missing_nested_key",
            ),
            pytest.param(
                [{"governance": [{"pii": ["level"]}]}],
                {"meta": {"governance": {"pii": {"classified": True}}}},
                id="missing_deeply_nested_key",
            ),
        ],
    )
    def test_fails(self, keys, macro_overrides):
        check_fails("check_macro_has_meta_keys", keys=keys, macro=macro_overrides)

    @pytest.mark.parametrize(
        ("keys", "criteria", "macro_overrides", "check_fn"),
        [
            pytest.param(
                ["owner", "maturity"],
                "any",
                {"meta": {"owner": "Data Team"}},
                check_passes,
                id="criteria_any_one_key_present",
            ),
            pytest.param(
                ["owner", "maturity"],
                "any",
                {"meta": {}},
                check_fails,
                id="criteria_any_no_keys_present",
            ),
            pytest.param(
                ["owner", "maturity"],
                "one",
                {"meta": {"owner": "Data Team"}},
                check_passes,
                id="criteria_one_exactly_one_key_present",
            ),
            pytest.param(
                ["owner", "maturity"],
                "one",
                {"meta": {"owner": "Data Team", "maturity": "high"}},
                check_fails,
                id="criteria_one_two_keys_present",
            ),
        ],
    )
    def test_criteria(self, keys, criteria, macro_overrides, check_fn):
        check_fn(
            "check_macro_has_meta_keys",
            keys=keys,
            criteria=criteria,
            macro=macro_overrides,
        )


class TestCheckMacroMaxNumberOfLines:
    @pytest.mark.parametrize(
        ("macro_overrides", "max_number_of_lines", "check_fn"),
        [
            pytest.param(
                {
                    "macro_sql": '{% macro generate_schema_name(custom_schema_name, node) -%}\n    {#\n        Enter this block when run on stg or prd (except for CICD runs).\n        We want the same dataset and table names to be used across all environments.\n        For example, `marts.dim_customer` should exist in stg and prd, i.e. there should be no references to the project in the dataset name.\n        This will allow other tooling (BI, CICD scripts, etc.) to work across all environments without the need for differing logic per environment.\n    #}\n    {% if env_var("DBT_CICD_RUN", "false") == "true" %} {{ env_var("DBT_DATASET") }}\n\n    {% elif target.name in ["stg", "prd"] and env_var(\n        "DBT_CICD_RUN", "false"\n    ) == "false" %}\n\n        {{ node.config.schema }}\n\n    {% else %} {{ default__generate_schema_name(custom_schema_name, node) }}\n\n    {%- endif -%}\n\n{%- endmacro %}',
                },
                50,
                check_passes,
                id="within_limit",
            ),
            pytest.param(
                {
                    "macro_sql": '{% macro generate_schema_name(custom_schema_name, node) -%}\n    {#\n        Enter this block when run on stg or prd (except for CICD runs).\n        We want the same dataset and table names to be used across all environments.\n        For example, `marts.dim_customer` should exist in stg and prd, i.e. there should be no references to the project in the dataset name.\n        This will allow other tooling (BI, CICD scripts, etc.) to work across all environments without the need for differing logic per environment.\n    #}\n    {% if env_var("DBT_CICD_RUN", "false") == "true" %} {{ env_var("DBT_DATASET") }}\n\n    {% elif target.name in ["stg", "prd"] and env_var(\n        "DBT_CICD_RUN", "false"\n    ) == "false" %}\n\n        {{ node.config.schema }}\n\n    {% else %} {{ default__generate_schema_name(custom_schema_name, node) }}\n\n    {%- endif -%}\n\n{%- endmacro %}',
                    "name": "test_logic_2",
                    "original_file_path": "macros/test_logic_2.sql",
                    "path": "tests/test_logic_2.sql",
                    "unique_id": "macro.package_name.test_logic_2",
                },
                10,
                check_fails,
                id="exceeds_limit",
            ),
            pytest.param(
                # Exactly at the limit passes: the check only fails when the
                # count is strictly greater than the maximum.
                {"macro_sql": "line_1\nline_2\nline_3"},
                3,
                check_passes,
                id="exactly_at_limit",
            ),
            pytest.param(
                {"macro_sql": "line_1\nline_2\nline_3"},
                2,
                check_fails,
                id="one_over_limit",
            ),
        ],
    )
    def test_check_macro_max_number_of_lines(
        self, macro_overrides, max_number_of_lines, check_fn
    ):
        check_fn(
            "check_macro_max_number_of_lines",
            macro=macro_overrides,
            max_number_of_lines=max_number_of_lines,
        )

    @pytest.mark.parametrize(
        ("macro_overrides", "check_fn"),
        [
            pytest.param(
                {"macro_sql": "\n".join(["select 1"] * 100)},
                check_passes,
                id="default_limit_within",
            ),
            pytest.param(
                {"macro_sql": "\n".join(["select 1"] * 101)},
                check_fails,
                id="default_limit_exceeded",
            ),
        ],
    )
    def test_check_macro_max_number_of_lines_default(self, macro_overrides, check_fn):
        # The parameter is omitted so the default limit of 100 applies.
        check_fn(
            "check_macro_max_number_of_lines",
            macro=macro_overrides,
        )


class TestCheckMacroMaxNumberOfLinesInvalidParam:
    @pytest.mark.parametrize(
        "max_number_of_lines",
        [
            pytest.param(0, id="zero"),
            pytest.param(-1, id="negative"),
        ],
    )
    def test_raises_value_error(self, max_number_of_lines):
        from dbt_bouncer.testing import _run_check

        with pytest.raises(ValueError, match="greater than 0"):
            _run_check(
                "check_macro_max_number_of_lines",
                macro={"macro_sql": "select 1"},
                max_number_of_lines=max_number_of_lines,
            )


class TestCheckMacroMaxNumberOfArguments:
    @pytest.mark.parametrize(
        ("macro_overrides", "max_number_of_arguments", "check_fn"),
        [
            pytest.param(
                {
                    "macro_sql": "{% macro no_makes_sense(arg_1, arg_2) %} select coalesce({{ arg_1 }}, {{ arg_2 }}) from table {% endmacro %}",
                },
                5,
                check_passes,
                id="within_limit",
            ),
            pytest.param(
                {
                    "macro_sql": "{% macro no_makes_sense(arg_1, arg_2, arg_3, arg_4, arg_5, arg_6) %} select 1 {% endmacro %}",
                },
                4,
                check_fails,
                id="exceeds_limit",
            ),
            pytest.param(
                # Exactly at the limit passes: the check only fails when the
                # count is strictly greater than the maximum.
                {
                    "macro_sql": "{% macro no_makes_sense(arg_1, arg_2, arg_3) %} select 1 {% endmacro %}",
                },
                3,
                check_passes,
                id="exactly_at_limit",
            ),
            pytest.param(
                {
                    "macro_sql": "{% macro no_makes_sense(arg_1, arg_2, arg_3) %} select 1 {% endmacro %}",
                },
                2,
                check_fails,
                id="one_over_limit",
            ),
            pytest.param(
                # Materializations declare no arguments, so they always pass.
                {
                    "macro_sql": "{% materialization udf, adapter=\"bigquery\" %}\n{{ return({'relations': []}) }}\n{% endmaterialization %}",
                    "name": "materialization_udf",
                    "original_file_path": "macros/materialization_udf.sql",
                    "unique_id": "macro.package_name.materialization_udf",
                },
                1,
                check_passes,
                id="materialization_has_no_arguments",
            ),
            pytest.param(
                # Generic tests are counted by their signature arguments,
                # including the implicit `model` argument (here: 3).
                {
                    "macro_sql": '{% test expect_valid_length(model, column_name, list_values) %}\n{{ dbt_expectations.expression_is_true(model, expression="1=1") }}\n{% endtest %}',
                    "name": "test_expect_valid_length",
                    "original_file_path": "macros/expect_valid_length.sql",
                    "unique_id": "macro.package_name.test_expect_valid_length",
                },
                2,
                check_fails,
                id="generic_test_counts_signature_arguments",
            ),
            pytest.param(
                # Arguments with defaults count too (here: 4, over a limit of 3).
                {
                    "macro_sql": "{% test at_most(model, column_name, max_value=10, inclusive=true) %}\nselect 1\n{% endtest %}",
                    "name": "test_at_most",
                    "original_file_path": "macros/at_most.sql",
                    "unique_id": "macro.package_name.test_at_most",
                },
                3,
                check_fails,
                id="generic_test_counts_arguments_with_defaults",
            ),
        ],
    )
    def test_check_macro_max_number_of_arguments(
        self, macro_overrides, max_number_of_arguments, check_fn
    ):
        check_fn(
            "check_macro_max_number_of_arguments",
            macro=macro_overrides,
            max_number_of_arguments=max_number_of_arguments,
        )

    @pytest.mark.parametrize(
        ("macro_overrides", "check_fn"),
        [
            pytest.param(
                {
                    "macro_sql": "{% macro no_makes_sense(arg_1, arg_2, arg_3, arg_4) %} select 1 {% endmacro %}",
                },
                check_passes,
                id="default_limit_within",
            ),
            pytest.param(
                {
                    "macro_sql": "{% macro no_makes_sense(arg_1, arg_2, arg_3, arg_4, arg_5) %} select 1 {% endmacro %}",
                },
                check_fails,
                id="default_limit_exceeded",
            ),
        ],
    )
    def test_check_macro_max_number_of_arguments_default(
        self, macro_overrides, check_fn
    ):
        # The parameter is omitted so the default limit of 4 applies.
        check_fn(
            "check_macro_max_number_of_arguments",
            macro=macro_overrides,
        )


class TestCheckMacroMaxNumberOfArgumentsInvalidParam:
    @pytest.mark.parametrize(
        "max_number_of_arguments",
        [
            pytest.param(0, id="zero"),
            pytest.param(-1, id="negative"),
        ],
    )
    def test_raises_value_error(self, max_number_of_arguments):
        from dbt_bouncer.testing import _run_check

        with pytest.raises(ValueError, match="greater than 0"):
            _run_check(
                "check_macro_max_number_of_arguments",
                macro={
                    "macro_sql": "{% macro no_makes_sense(arg_1) %} select {{ arg_1 }} {% endmacro %}"
                },
                max_number_of_arguments=max_number_of_arguments,
            )


_META_SCHEMA = {
    "required": ["owner"],
    "properties": {"maturity": {"enum": ["high", "medium", "low"]}},
}


class TestCheckMacroMetaMatchesSchema:
    @pytest.mark.parametrize(
        ("meta", "check_fn"),
        [
            pytest.param(
                {"maturity": "high", "owner": "Finance"},
                check_passes,
                id="matches",
            ),
            pytest.param({"owner": "Finance"}, check_passes, id="optional_key_absent"),
            pytest.param(
                {"maturity": "unknown", "owner": "Finance"},
                check_fails,
                id="value_not_in_enum",
            ),
            pytest.param({"maturity": "high"}, check_fails, id="required_key_missing"),
            pytest.param(None, check_fails, id="meta_none_is_empty"),
        ],
    )
    def test_check_macro_meta_matches_schema(self, meta, check_fn):
        check_fn(
            "check_macro_meta_matches_schema",
            json_schema=_META_SCHEMA,
            macro={"meta": meta},
        )

    def test_fails_message(self):
        check_fails(
            "check_macro_meta_matches_schema",
            json_schema=_META_SCHEMA,
            macro={"meta": {}},
            match=r"`macro_1`\ does\ not\ match\ the\ `meta`\ schema:\ \$:\ 'owner'\ is\ a\ required\ property",
        )


class TestCheckMacroNameMatchesFileName:
    @pytest.mark.parametrize(
        ("macro_overrides", "check_fn"),
        [
            pytest.param(
                {},
                check_passes,
                id="matches_default",
            ),
            pytest.param(
                {
                    "name": "test_logic_1",
                    "original_file_path": "tests/logic_1.sql",
                    "path": "tests/logic_1.sql",
                    "unique_id": "macro.package_name.test_logic_1",
                },
                check_passes,
                id="matches_custom_path",
            ),
            pytest.param(
                {
                    "name": "my_macro_2",
                    "original_file_path": "macros/macro_2.sql",
                    "path": "macros/macro_2.sql",
                    "unique_id": "macro.package_name.macro_2",
                },
                check_fails,
                id="name_mismatch",
            ),
            pytest.param(
                {
                    "name": "test_logic_2",
                    "original_file_path": "macros/test_logic_2.sql",
                    "path": "tests/test_logic_2.sql",
                    "unique_id": "macro.package_name.test_logic_2",
                },
                check_fails,
                id="path_mismatch_in_object",
            ),
            pytest.param(
                # Windows-style backslash separators are normalised by
                # `clean_path_str` before the file stem is compared.
                {
                    "name": "macro_1",
                    "original_file_path": "macros\\subdir\\macro_1.sql",
                    "path": "macros\\subdir\\macro_1.sql",
                    "unique_id": "macro.package_name.macro_1",
                },
                check_passes,
                id="matches_windows_path",
            ),
        ],
    )
    def test_check_macro_name_matches_file_name(self, macro_overrides, check_fn):
        check_fn(
            "check_macro_name_matches_file_name",
            macro=macro_overrides,
        )


class TestCheckMacroNames:
    @pytest.mark.parametrize(
        ("macro_overrides", "include", "check_fn"),
        [
            pytest.param(
                {},
                "",
                check_passes,
                id="matches_pattern",
            ),
            pytest.param(
                {"name": "MyMacro"},
                "",
                check_fails,
                id="does_not_match_pattern",
            ),
            pytest.param(
                {},
                "^macros/",
                check_passes,
                id="matches_pattern_with_include",
            ),
        ],
    )
    def test_check_macro_names(self, macro_overrides, include, check_fn):
        check_fn(
            "check_macro_names",
            include=include,
            macro_name_pattern="^[a-z_0-9]+$",
            macro=macro_overrides,
        )

    @pytest.mark.parametrize(
        ("macro_overrides", "macro_name_pattern", "check_fn"),
        [
            pytest.param(
                # `re.match` anchors at the start but not the end, so a prefix
                # pattern matches a longer name.
                {"name": "finance_revenue"},
                "^finance_",
                check_passes,
                id="prefix_pattern_matches_longer_name",
            ),
            pytest.param(
                {"name": "revenue_finance"},
                "^finance_",
                check_fails,
                id="prefix_pattern_requires_start",
            ),
        ],
    )
    def test_check_macro_names_start_anchored(
        self, macro_overrides, macro_name_pattern, check_fn
    ):
        check_fn(
            "check_macro_names",
            macro_name_pattern=macro_name_pattern,
            macro=macro_overrides,
        )


class TestCheckMacroPropertyFileLocation:
    @pytest.mark.parametrize(
        ("macro_overrides", "check_fn"),
        [
            pytest.param(
                {"patch_path": "package_name://macros/_macros.yml"},
                check_passes,
                id="valid_underscore_prefix",
            ),
            pytest.param(
                {
                    "original_file_path": "macros/dir1/macro_1.sql",
                    "patch_path": "package_name://macros/dir1/_dir1__macros.yml",
                    "path": "macros/dir1/macro_1.sql",
                },
                check_passes,
                id="valid_nested_underscore_prefix",
            ),
            pytest.param(
                {
                    "name": "test_macro",
                    "original_file_path": "tests/generic/test_macro.sql",
                    "patch_path": "package_name://tests/generic/test_macro.yml",
                    "path": "tests/generic/test_macro.sql",
                    "unique_id": "macro.package_name.test_macro",
                },
                check_passes,
                id="valid_test_macro",
            ),
            pytest.param(
                {"patch_path": "package_name://macros/macros.yml"},
                check_fails,
                id="invalid_no_underscore",
            ),
            pytest.param(
                {
                    "original_file_path": "macros/dir1/macro_1.sql",
                    "patch_path": "package_name://macros/dir1/__macros.yml",
                    "path": "macros/dir1/macro_1.sql",
                },
                check_fails,
                id="invalid_double_underscore",
            ),
            pytest.param(
                {"patch_path": ""},
                check_fails,
                id="invalid_empty_patch_path",
            ),
            pytest.param(
                {
                    "original_file_path": "macros/dir1/macro_1.sql",
                    "patch_path": "package_name://macros/dir1/dir1__macros.yml",
                    "path": "macros/dir1/macro_1.sql",
                },
                check_fails,
                id="invalid_nested_no_underscore",
            ),
            pytest.param(
                {
                    "original_file_path": "macros/dir1/macro_1.sql",
                    "patch_path": None,
                    "path": "macros/dir1/macro_1.sql",
                },
                check_fails,
                id="missing_patch_path",
            ),
            pytest.param(
                # Two-level directory: the expected substring is `_dir1_dir2`
                # and the file must still end with `__macros.yml`.
                {
                    "original_file_path": "macros/dir1/dir2/macro_1.sql",
                    "patch_path": "package_name://macros/dir1/dir2/_dir1_dir2__macros.yml",
                    "path": "macros/dir1/dir2/macro_1.sql",
                },
                check_passes,
                id="valid_two_level_nested",
            ),
            pytest.param(
                # Underscore prefix and expected substring are present, but the
                # file does not end with `__macros.yml`.
                {
                    "original_file_path": "macros/dir1/macro_1.sql",
                    "patch_path": "package_name://macros/dir1/_dir1_macros.yml",
                    "path": "macros/dir1/macro_1.sql",
                },
                check_fails,
                id="invalid_wrong_suffix",
            ),
            pytest.param(
                # Underscore prefix is present but the expected `_dir1`
                # substring is missing.
                {
                    "original_file_path": "macros/dir1/macro_1.sql",
                    "patch_path": "package_name://macros/dir1/_other__macros.yml",
                    "path": "macros/dir1/macro_1.sql",
                },
                check_fails,
                id="invalid_missing_substring",
            ),
        ],
    )
    def test_check_macro_property_file_location(self, macro_overrides, check_fn):
        check_fn(
            "check_macro_property_file_location",
            macro=macro_overrides,
        )

    @pytest.mark.parametrize(
        ("macro_overrides", "match"),
        [
            pytest.param(
                {"patch_path": "package_name://macros/macros.yml"},
                r"\(`macros\.yml`\) should be `_macros\.yml`\.",
                id="root",
            ),
            pytest.param(
                {
                    "original_file_path": "macros/dir1/macro_1.sql",
                    "patch_path": "package_name://macros/dir1/dir1__macros.yml",
                },
                r"does not start with an underscore",
                id="missing_leading_underscore",
            ),
            pytest.param(
                {
                    "original_file_path": "macros/dir1/macro_1.sql",
                    "patch_path": "package_name://macros/dir1/_other__macros.yml",
                },
                r"does not contain the expected substring \(`_dir1`\)",
                id="missing_expected_substring",
            ),
            pytest.param(
                {
                    "original_file_path": "macros/dir1/macro_1.sql",
                    "patch_path": "package_name://macros/dir1/_dir1_macros.yml",
                },
                r"does not end with `__macros\.yml`",
                id="wrong_suffix",
            ),
            pytest.param(
                {
                    "original_file_path": "macros/dir1/dir2/macro_1.sql",
                    "patch_path": "package_name://macros/dir1/dir2/_dir1__macros.yml",
                },
                r"does not contain the expected substring \(`_dir1_dir2`\)",
                id="two_level_missing_substring",
            ),
            pytest.param(
                {
                    "original_file_path": "macros\\dir1\\macro_1.sql",
                    "patch_path": "package_name://macros\\dir1\\_other__macros.yml",
                },
                r"does not contain the expected substring \(`_dir1`\)",
                id="windows_separators",
            ),
        ],
    )
    def test_per_directory_failure_messages(self, macro_overrides, match):
        check_fails(
            "check_macro_property_file_location",
            macro=macro_overrides,
            match=match,
        )


_PER_MACRO_LAYOUT_MACRO = {
    "name": "cents_to_dollars",
    "original_file_path": "macros/utils/cents_to_dollars.sql",
    "path": "macros/utils/cents_to_dollars.sql",
    "unique_id": "macro.package_name.cents_to_dollars",
}

_PER_MACRO_LAYOUT_GENERIC_TEST = {
    "name": "test_not_empty",
    "original_file_path": "tests/generic/not_empty.sql",
    "path": "tests/generic/not_empty.sql",
    "unique_id": "macro.package_name.test_not_empty",
}


class TestCheckMacroPropertyFileLocationPerMacroLayout:
    @pytest.mark.parametrize(
        ("macro_overrides", "check_fn"),
        [
            pytest.param(
                {
                    **_PER_MACRO_LAYOUT_MACRO,
                    "patch_path": "package_name://macros/utils/cents_to_dollars.yml",
                },
                check_passes,
                id="own_file_beside_macro",
            ),
            pytest.param(
                {
                    **_PER_MACRO_LAYOUT_MACRO,
                    "patch_path": "macros/utils/cents_to_dollars.yml",
                },
                check_passes,
                id="own_file_without_package_prefix",
            ),
            pytest.param(
                {
                    **_PER_MACRO_LAYOUT_MACRO,
                    "patch_path": "package_name://macros\\utils\\cents_to_dollars.yml",
                    "original_file_path": "macros\\utils\\cents_to_dollars.sql",
                },
                check_passes,
                id="own_file_windows_separators",
            ),
            pytest.param(
                # The file, not the macro, names the properties file: a file holding
                # several macros documents them all in the file named after it.
                {
                    "name": "dollars_to_cents",
                    "original_file_path": "macros/utils/cents_to_dollars.sql",
                    "path": "macros/utils/cents_to_dollars.sql",
                    "patch_path": "package_name://macros/utils/cents_to_dollars.yml",
                    "unique_id": "macro.package_name.dollars_to_cents",
                },
                check_passes,
                id="second_macro_of_the_file",
            ),
            pytest.param(
                {
                    **_PER_MACRO_LAYOUT_GENERIC_TEST,
                    "patch_path": "package_name://tests/generic/not_empty.yml",
                },
                check_passes,
                id="generic_test_named_after_its_file",
            ),
            pytest.param(
                # dbt stores the generic test as `test_not_empty`, but its file is
                # `not_empty.sql`, so `test_not_empty.yml` is not its own file.
                {
                    **_PER_MACRO_LAYOUT_GENERIC_TEST,
                    "patch_path": "package_name://tests/generic/test_not_empty.yml",
                },
                check_fails,
                id="generic_test_named_after_its_macro",
            ),
            pytest.param(
                {
                    **_PER_MACRO_LAYOUT_GENERIC_TEST,
                    "patch_path": "package_name://tests/generic/_generic__macros.yml",
                },
                check_fails,
                id="generic_test_in_shared_file",
            ),
            pytest.param(
                {
                    **_PER_MACRO_LAYOUT_MACRO,
                    "patch_path": "package_name://macros/utils/_utils__macros.yml",
                },
                check_fails,
                id="per_directory_file",
            ),
            pytest.param(
                {
                    **_PER_MACRO_LAYOUT_MACRO,
                    "patch_path": "package_name://macros/utils/date_spine.yml",
                },
                check_fails,
                id="another_macros_file",
            ),
            pytest.param(
                # Named after the macro's file, but not beside it.
                {
                    **_PER_MACRO_LAYOUT_MACRO,
                    "patch_path": "package_name://macros/cents_to_dollars.yml",
                },
                check_fails,
                id="own_name_in_another_directory",
            ),
            pytest.param(
                {
                    **_PER_MACRO_LAYOUT_MACRO,
                    "patch_path": "package_name://macros/utils/cents_to_dollars.yaml",
                },
                check_fails,
                id="yaml_extension",
            ),
        ],
    )
    def test_check_macro_property_file_location_per_macro(
        self, macro_overrides, check_fn
    ):
        check_fn(
            "check_macro_property_file_location",
            layout="per_macro",
            macro=macro_overrides,
        )

    def test_per_macro_failure_message(self):
        check_fails(
            "check_macro_property_file_location",
            layout="per_macro",
            macro={
                **_PER_MACRO_LAYOUT_MACRO,
                "patch_path": "package_name://macros/utils/date_spine.yml",
            },
            match=(
                r"`cents_to_dollars` is documented in `macros/utils/date_spine\.yml`, "
                r"not in `macros/utils/cents_to_dollars\.yml`"
            ),
        )

    @pytest.mark.parametrize(
        "layout",
        [
            pytest.param("per_directory", id="per_directory"),
            pytest.param("per_macro", id="per_macro"),
        ],
    )
    def test_undocumented_macro_fails_for_every_layout(self, layout):
        check_fails(
            "check_macro_property_file_location",
            layout=layout,
            macro={**_PER_MACRO_LAYOUT_MACRO, "patch_path": None},
            match=r"is not defined in a `\.yml` properties file",
        )

    def test_per_directory_is_the_default(self):
        # A per-macro file must fail when `layout` is omitted, proving the
        # default preserves the pre-existing behaviour.
        check_fails(
            "check_macro_property_file_location",
            macro={
                **_PER_MACRO_LAYOUT_MACRO,
                "patch_path": "package_name://macros/utils/cents_to_dollars.yml",
            },
        )

    def test_invalid_layout_rejected(self):
        with pytest.raises(ValueError, match="per_macro"):
            check_passes(
                "check_macro_property_file_location",
                layout="per_model",
                macro={},
            )


class TestCheckMacroIsUsed:
    @pytest.mark.parametrize(
        ("macro_overrides", "ctx_overrides", "check_fn"),
        [
            pytest.param(
                {"unique_id": "macro.package_name.macro_1"},
                {
                    "nodes": {
                        "model.package_name.model_1": {
                            "depends_on": {"macros": ["macro.package_name.macro_1"]}
                        }
                    }
                },
                check_passes,
                id="used_by_model",
            ),
            pytest.param(
                {"unique_id": "macro.package_name.macro_1"},
                {
                    "macros": {
                        "macro.package_name.macro_2": {
                            "depends_on": {"macros": ["macro.package_name.macro_1"]}
                        }
                    }
                },
                check_passes,
                id="used_by_macro",
            ),
            pytest.param(
                {"unique_id": "macro.package_name.macro_1"},
                {
                    "exposures": {
                        "exposure.package_name.exposure_1": {
                            "depends_on": {"macros": ["macro.package_name.macro_1"]}
                        }
                    }
                },
                check_passes,
                id="used_by_exposure",
            ),
            pytest.param(
                {"unique_id": "macro.package_name.macro_1"},
                {
                    "unit_tests": {
                        "unit_test.package_name.model_1.unit_test_1": {
                            "depends_on": {"macros": ["macro.package_name.macro_1"]}
                        }
                    }
                },
                check_passes,
                id="used_by_unit_test",
            ),
            pytest.param(
                {
                    "name": "generate_schema_name",
                    "unique_id": "macro.my_project.generate_schema_name",
                    "depends_on": {
                        "macros": ["macro.dbt.default__generate_schema_name"]
                    },
                },
                {
                    "macros": {
                        "macro.dbt.generate_schema_name": {
                            "name": "generate_schema_name",
                            "package_name": "dbt",
                            "depends_on": {
                                "macros": ["macro.dbt.default__generate_schema_name"]
                            },
                        },
                        "macro.my_project.generate_schema_name": {
                            "name": "generate_schema_name",
                            "package_name": "my_project",
                            "unique_id": "macro.my_project.generate_schema_name",
                            "depends_on": {
                                "macros": ["macro.dbt.default__generate_schema_name"]
                            },
                        },
                    }
                },
                check_passes,
                id="overrides_dbt_builtin",
            ),
            pytest.param(
                # dbt 2.0 no longer populates `depends_on.macros` for macros in
                # the built-in `dbt` package, so the override must be detected
                # from the overriding macro's own dispatch edge.
                {
                    "name": "generate_schema_name",
                    "unique_id": "macro.my_project.generate_schema_name",
                    "depends_on": {
                        "macros": ["macro.dbt.default__generate_schema_name"]
                    },
                },
                {
                    "macros": {
                        "macro.dbt.generate_schema_name": {
                            "name": "generate_schema_name",
                            "package_name": "dbt",
                            "depends_on": {"macros": []},
                        },
                        "macro.my_project.generate_schema_name": {
                            "name": "generate_schema_name",
                            "package_name": "my_project",
                            "unique_id": "macro.my_project.generate_schema_name",
                            "depends_on": {
                                "macros": ["macro.dbt.default__generate_schema_name"]
                            },
                        },
                    }
                },
                check_passes,
                id="overrides_dbt_builtin_without_dbt_package_dispatch_edge",
            ),
            pytest.param(
                # An override of an adapter-dispatched macro calls the adapter
                # implementation (`duckdb__`) rather than `default__`.
                {
                    "name": "apply_grants",
                    "unique_id": "macro.my_project.apply_grants",
                    "depends_on": {"macros": ["macro.dbt_duckdb.duckdb__apply_grants"]},
                },
                {
                    "macros": {
                        "macro.my_project.apply_grants": {
                            "name": "apply_grants",
                            "package_name": "my_project",
                            "unique_id": "macro.my_project.apply_grants",
                            "depends_on": {
                                "macros": ["macro.dbt_duckdb.duckdb__apply_grants"]
                            },
                        },
                    }
                },
                check_passes,
                id="overrides_adapter_dispatched_builtin",
            ),
            pytest.param(
                {"unique_id": "macro.package_name.macro_1"},
                {
                    "nodes": {
                        "model.package_name.model_1": {"depends_on": {"macros": []}}
                    }
                },
                check_fails,
                id="unused",
            ),
            pytest.param(
                # Calling a dispatched macro is not the same as overriding one:
                # the dispatched name must match the calling macro's own name.
                {
                    "name": "macro_1",
                    "unique_id": "macro.package_name.macro_1",
                    "depends_on": {
                        "macros": ["macro.dbt.default__generate_schema_name"]
                    },
                },
                {
                    "macros": {
                        "macro.package_name.macro_1": {
                            "name": "macro_1",
                            "package_name": "package_name",
                            "unique_id": "macro.package_name.macro_1",
                            "depends_on": {
                                "macros": ["macro.dbt.default__generate_schema_name"]
                            },
                        },
                    }
                },
                check_fails,
                id="calls_dispatched_macro_of_another_name",
            ),
            pytest.param(
                # dbt 2.0 omits `depends_on` for some macros; such a macro
                # neither uses nor overrides anything.
                {"unique_id": "macro.package_name.macro_1"},
                {
                    "macros": {
                        "macro.package_name.macro_2": {
                            "name": "macro_2",
                            "package_name": "package_name",
                            "unique_id": "macro.package_name.macro_2",
                        },
                    }
                },
                check_fails,
                id="manifest_macro_without_depends_on",
            ),
        ],
    )
    def test_check_macro_is_used(self, macro_overrides, ctx_overrides, check_fn):
        check_fn(
            "check_macro_is_used",
            macro=macro_overrides,
            ctx_manifest_obj=ctx_overrides,
        )
