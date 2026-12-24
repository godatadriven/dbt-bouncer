import pytest

from dbt_bouncer.testing import _run_check, check_fails, check_passes

MODEL_1 = "model.package_name.model_1"
MODEL_2 = "model.package_name.model_2"


def _model(name: str) -> dict:
    """Build a model override dict keyed off the model name.

    Returns:
        dict: A manifest model node dict.

    """
    return {
        "alias": name,
        "fqn": ["package_name", name],
        "name": name,
        "original_file_path": f"{name}.sql",
        "path": f"staging/finance/{name}.sql",
        "unique_id": f"model.package_name.{name}",
    }


def _relationships_test(attached_node: str | None, *depends_on: str) -> dict:
    """Build a `relationships` test on `attached_node`, which is None for a source.

    Returns:
        dict: A manifest test node dict.

    """
    return {
        "attached_node": attached_node,
        "depends_on": {"nodes": list(depends_on)},
        "test_metadata": {"name": "relationships"},
        "unique_id": "test.package_name.relationships.c4baa7acc1",
    }


def _singular_test(*depends_on: str) -> dict:
    """Build a singular test, which has no `attached_node` or `test_metadata`.

    Returns:
        dict: A manifest test node dict.

    """
    return {
        "attached_node": None,
        "column_name": None,
        "depends_on": {"nodes": list(depends_on)},
        "test_metadata": None,
        "unique_id": "test.package_name.assert_something",
    }


def _test_on(model_name: str) -> dict:
    """Build a test node attached to `model_name`.

    Returns:
        dict: A manifest test node dict.

    """
    return {
        "alias": f"not_null_{model_name}",
        "attached_node": f"model.package_name.{model_name}",
        "depends_on": {"nodes": [f"model.package_name.{model_name}"]},
        "unique_id": f"test.package_name.not_null_{model_name}.cf6c17daed",
    }


_MANIFEST_METADATA = {"metadata": {"dbt_version": "1.10.0"}}


class TestCheckModelHasTestsByName:
    @pytest.mark.parametrize(
        ("test_names", "min_number_of_tests", "ctx_tests", "check_fn"),
        [
            pytest.param(
                ["not_null", "unique"],
                1,
                [{"test_metadata": {"name": "not_null"}}],
                check_passes,
                id="one_matching_schema_test",
            ),
            pytest.param(
                ["not_null", "unique"],
                2,
                [
                    {"test_metadata": {"name": "not_null"}},
                    {"test_metadata": {"name": "unique"}},
                ],
                check_passes,
                id="two_matching_schema_tests",
            ),
            pytest.param(
                ["my_singular_test"],
                1,
                [{"test_metadata": None, "name": "my_singular_test"}],
                check_passes,
                id="matching_singular_test",
            ),
            # A falsy test_metadata falls back to the test's own `name`, which is
            # how singular tests are matched.
            pytest.param(
                ["my_singular_test"],
                1,
                [{"test_metadata": {}, "name": "my_singular_test"}],
                check_passes,
                id="empty_test_metadata_falls_back_to_test_name",
            ),
            pytest.param(
                ["not_null"],
                1,
                [],
                check_fails,
                id="no_tests",
            ),
            pytest.param(
                ["not_null"],
                1,
                [{"test_metadata": {"name": "unique"}}],
                check_fails,
                id="test_name_does_not_match",
            ),
            pytest.param(
                ["not_null", "unique"],
                2,
                [{"test_metadata": {"name": "not_null"}}],
                check_fails,
                id="one_test_below_minimum_of_2",
            ),
            pytest.param(
                [],
                1,
                [{"test_metadata": {"name": "not_null"}}],
                check_fails,
                id="no_test_names_matches_nothing",
            ),
        ],
    )
    def test_check_model_has_tests_by_name(
        self, test_names, min_number_of_tests, ctx_tests, check_fn
    ):
        check_fn(
            "check_model_has_tests_by_name",
            test_names=test_names,
            min_number_of_tests=min_number_of_tests,
            model={},
            ctx_tests=ctx_tests,
        )

    def test_raises_value_error_for_zero_minimum(self):
        with pytest.raises(ValueError, match="greater than 0"):
            _run_check(
                "check_model_has_tests_by_name",
                test_names=["not_null"],
                min_number_of_tests=0,
                model={},
                ctx_tests=[],
            )

    def test_failure_message_reports_the_count_and_minimum(self):
        check_fails(
            "check_model_has_tests_by_name",
            test_names=["not_null"],
            min_number_of_tests=2,
            model={},
            ctx_tests=[{"test_metadata": {"name": "not_null"}}],
            match=(
                r"has 1 test\(s\) matching \['not_null'\], fewer than the minimum 2\."
            ),
        )


class TestCheckModelHasTestsByType:
    @pytest.mark.parametrize(
        (
            "min_number_of_schema_tests",
            "min_number_of_data_tests",
            "ctx_tests",
            "check_fn",
        ),
        [
            pytest.param(
                1,
                0,
                [{"test_metadata": {"name": "not_null"}}],
                check_passes,
                id="one_schema_test_meets_minimum",
            ),
            pytest.param(
                0,
                1,
                [{"test_metadata": None, "name": "my_data_test"}],
                check_passes,
                id="one_data_test_meets_minimum",
            ),
            pytest.param(
                1,
                1,
                [
                    {"test_metadata": {"name": "not_null"}},
                    {"test_metadata": None, "name": "my_data_test"},
                ],
                check_passes,
                id="one_schema_and_one_data_test",
            ),
            pytest.param(
                1,
                0,
                [],
                check_fails,
                id="no_tests_schema_minimum_not_met",
            ),
            pytest.param(
                0,
                1,
                [],
                check_fails,
                id="no_tests_data_minimum_not_met",
            ),
            pytest.param(
                1,
                1,
                [{"test_metadata": {"name": "not_null"}}],
                check_fails,
                id="schema_ok_but_data_minimum_not_met",
            ),
            pytest.param(
                2,
                0,
                [{"test_metadata": {"name": "not_null"}}],
                check_fails,
                id="one_schema_test_below_minimum_of_2",
            ),
            pytest.param(
                1,
                1,
                [],
                check_fails,
                id="both_minimums_not_met",
            ),
        ],
    )
    def test_check_model_has_tests_by_type(
        self,
        min_number_of_schema_tests,
        min_number_of_data_tests,
        ctx_tests,
        check_fn,
    ):
        check_fn(
            "check_model_has_tests_by_type",
            min_number_of_schema_tests=min_number_of_schema_tests,
            min_number_of_data_tests=min_number_of_data_tests,
            model={},
            ctx_tests=ctx_tests,
        )

    def test_failure_message_joins_both_shortfalls(self):
        # Both minimums unmet, so the two clauses are joined with "; and ".
        check_fails(
            "check_model_has_tests_by_type",
            min_number_of_schema_tests=1,
            min_number_of_data_tests=1,
            model={},
            ctx_tests=[],
            match=(
                r"has 0 schema test\(s\), fewer than the minimum 1"
                r"; and 0 data test\(s\), fewer than the minimum 1\."
            ),
        )

    def test_raises_value_error_for_both_zero(self):
        with pytest.raises(ValueError, match="At least one of"):
            _run_check(
                "check_model_has_tests_by_type",
                min_number_of_data_tests=0,
                min_number_of_schema_tests=0,
                model={},
                ctx_tests=[],
            )

    def test_raises_value_error_for_negative_minimum(self):
        with pytest.raises(ValueError, match="greater than or equal to 0"):
            _run_check(
                "check_model_has_tests_by_type",
                min_number_of_schema_tests=-1,
                min_number_of_data_tests=1,
                model={},
                ctx_tests=[],
            )


class TestCheckModelHasUniqueTest:
    @pytest.mark.parametrize(
        ("accepted_uniqueness_tests", "ctx_tests", "check_fn"),
        [
            pytest.param(
                ["expect_compound_columns_to_be_unique", "unique"],
                [{}],
                check_passes,
                id="has_unique_test",
            ),
            pytest.param(
                ["my_custom_test", "unique"],
                [{"test_metadata": {"name": "my_custom_test"}}],
                check_passes,
                id="has_custom_unique_test",
            ),
            pytest.param(
                ["unique"],
                [{"test_metadata": {"name": "expect_compound_columns_to_be_unique"}}],
                check_fails,
                id="missing_unique_test_strict",
            ),
            pytest.param(
                ["expect_compound_columns_to_be_unique", "unique"],
                [],
                check_fails,
                id="missing_unique_test",
            ),
            # An accepted list of None accepts nothing.
            pytest.param(None, [{}], check_fails, id="accepted_list_is_none"),
            pytest.param([], [{}], check_fails, id="accepted_list_is_empty"),
            # A namespaced test is matched as "<namespace>.<name>", so the same
            # bare name under a different package is not accepted.
            pytest.param(
                ["unique"],
                [{"test_metadata": {"name": "unique", "namespace": "other_pkg"}}],
                check_fails,
                id="namespaced_test_not_matched_by_bare_name",
            ),
        ],
    )
    def test_check_model_has_unique_test(
        self, accepted_uniqueness_tests, ctx_tests, check_fn
    ):
        check_fn(
            "check_model_has_unique_test",
            accepted_uniqueness_tests=accepted_uniqueness_tests,
            model={},
            ctx_tests=ctx_tests,
        )

    @pytest.mark.parametrize(
        "ctx_tests",
        [
            pytest.param([{}], id="bare_unique_test"),
            pytest.param(
                [
                    {
                        "test_metadata": {
                            "name": "unique_combination_of_columns",
                            "namespace": "dbt_utils",
                        }
                    }
                ],
                id="namespaced_dbt_utils_test",
            ),
            pytest.param(
                [
                    {
                        "test_metadata": {
                            "name": "expect_compound_columns_to_be_unique",
                            "namespace": "dbt_expectations",
                        }
                    }
                ],
                id="namespaced_dbt_expectations_test",
            ),
        ],
    )
    def test_default_accepted_uniqueness_tests(self, ctx_tests):
        # Exercises the documented default list, including its namespaced
        # entries, without passing accepted_uniqueness_tests explicitly.
        check_passes("check_model_has_unique_test", model={}, ctx_tests=ctx_tests)


def _generic_test(
    name: str,
    column_name: str | None = None,
    *,
    namespace: str | None = None,
    **config: object,
) -> dict:
    """Build a generic test node as dbt writes it to `manifest.json`.

    Args:
        name: The test's name, e.g. `unique`.
        column_name: The column the test is on, if any.
        namespace: The package the test comes from; None for dbt's own tests.
        **config: Config values that differ from dbt's defaults.

    Returns:
        dict: A manifest test node dict.

    """
    test_arguments = {"model": "{{ get_where_subquery(ref('orders')) }}"}
    if column_name is not None:
        test_arguments["column_name"] = column_name
    return {
        "column_name": column_name,
        "config": {
            "enabled": True,
            "error_if": "!= 0",
            "fail_calc": "count(*)",
            "limit": None,
            "materialized": "test",
            "severity": "ERROR",
            "warn_if": "!= 0",
            "where": None,
            **config,
        },
        "test_metadata": {
            "kwargs": test_arguments,
            "name": name,
            "namespace": namespace,
        },
    }


_COMPOSITE_KEY_TEST = _generic_test(
    "unique_combination_of_columns", namespace="dbt_utils"
)

# Each config dbt lets a test be weakened with, so that it no longer checks
# every row or no longer fails the build.
_WEAKENED_CONFIGS = [
    pytest.param({"where": "status != 'returned'"}, id="where"),
    pytest.param({"limit": 0}, id="limit_zero"),
    pytest.param({"severity": "warn"}, id="severity_warn"),
    pytest.param({"severity": "WARN"}, id="severity_warn_upper_case"),
    pytest.param({"error_if": "> 10"}, id="error_if"),
    pytest.param({"fail_calc": "sum(n_records)"}, id="fail_calc"),
    pytest.param({"limit": "five"}, id="limit_not_a_number"),
    pytest.param({"limit": True}, id="limit_bool"),
    pytest.param({"limit": 5.5}, id="limit_fraction"),
    pytest.param({"enabled": False}, id="disabled"),
]


class TestCheckModelHasUniqueTestNotNull:
    @pytest.mark.parametrize(
        ("ctx_tests", "check_fn"),
        [
            pytest.param(
                [_generic_test("unique", "order_id")],
                check_fails,
                id="unique_alone",
            ),
            pytest.param(
                [
                    _generic_test("unique", "order_id"),
                    _generic_test("not_null", "order_id"),
                ],
                check_passes,
                id="unique_and_not_null",
            ),
            pytest.param(
                [
                    _generic_test("unique", "order_id"),
                    _generic_test("not_null", "customer_id"),
                ],
                check_fails,
                id="not_null_on_another_column",
            ),
            pytest.param(
                [
                    _generic_test("unique", "order_id"),
                    _generic_test("unique", "order_number"),
                    _generic_test("not_null", "order_number"),
                ],
                check_passes,
                id="not_null_on_one_of_two_unique_columns",
            ),
            pytest.param(
                [_COMPOSITE_KEY_TEST],
                check_passes,
                id="composite_key",
            ),
            pytest.param(
                [_COMPOSITE_KEY_TEST, _generic_test("unique", "order_id")],
                check_passes,
                id="composite_key_beside_unique",
            ),
            pytest.param(
                [
                    _generic_test("unique", "order_id"),
                    _generic_test("not_null", "order_id", namespace="my_package"),
                ],
                check_fails,
                id="not_null_from_another_package",
            ),
            pytest.param(
                [
                    _generic_test("unique", "order_id"),
                    _generic_test("not_null", "order_id", enabled=False),
                ],
                check_fails,
                id="disabled_not_null",
            ),
        ],
    )
    def test_require_not_null_on_single_column_key(self, ctx_tests, check_fn):
        check_fn(
            "check_model_has_unique_test",
            require_not_null_on_single_column_key=True,
            model={},
            ctx_tests=ctx_tests,
        )

    @pytest.mark.parametrize(
        ("ctx_tests", "check_fn"),
        [
            pytest.param(
                [
                    {
                        "column_name": "order_id",
                        "test_metadata": {
                            "kwargs": {"column_name": "order_id"},
                            "name": "unique",
                        },
                    },
                    {
                        "column_name": "order_id",
                        "test_metadata": {
                            "kwargs": {"column_name": "order_id"},
                            "name": "not_null",
                        },
                    },
                ],
                check_passes,
                id="no_namespace_as_in_dbt_fusion",
            ),
            pytest.param(
                [
                    _generic_test("unique", "ORDER_ID"),
                    _generic_test("not_null", "order_id"),
                ],
                check_passes,
                id="column_names_differ_in_case",
            ),
            pytest.param(
                [
                    {**_generic_test("unique", "order_id"), "column_name": None},
                    {**_generic_test("not_null"), "column_name": "order_id"},
                ],
                check_passes,
                id="kwargs_column_name_first_then_node_column_name",
            ),
            pytest.param(
                [
                    {**_generic_test("unique"), "column_name": "customer_id"},
                    {
                        **_generic_test("not_null", "order_id"),
                        "column_name": "customer_id",
                    },
                ],
                check_fails,
                id="kwargs_column_name_wins_over_node_column_name",
            ),
            pytest.param(
                [_generic_test("unique"), _generic_test("not_null")],
                check_fails,
                id="no_column_names",
            ),
            pytest.param(
                [
                    _generic_test("unique", '"ORDER_ID"'),
                    _generic_test("not_null", "order_id"),
                ],
                check_passes,
                id="quoted_unique_unquoted_not_null",
            ),
            pytest.param(
                [
                    _generic_test("unique", "order_id"),
                    _generic_test("not_null", "`order_id`"),
                ],
                check_passes,
                id="unquoted_unique_backtick_quoted_not_null",
            ),
            pytest.param(
                [
                    _generic_test("unique", "[Order_Id]"),
                    _generic_test("not_null", "[Order_Id]"),
                ],
                check_passes,
                id="bracket_quoted_both",
            ),
            pytest.param(
                [
                    _generic_test("unique", '"Id"'),
                    _generic_test("not_null", '"id"'),
                ],
                check_fails,
                id="quoted_names_differ_in_case",
            ),
            pytest.param(
                [
                    _generic_test("unique", '"'),
                    _generic_test("not_null", "order_id"),
                ],
                check_fails,
                id="lone_quote_character_is_not_quoting",
            ),
        ],
    )
    def test_column_matching(self, ctx_tests, check_fn):
        check_fn(
            "check_model_has_unique_test",
            require_not_null_on_single_column_key=True,
            model={},
            ctx_tests=ctx_tests,
        )

    def test_unique_alone_passes_by_default(self):
        check_passes(
            "check_model_has_unique_test",
            model={},
            ctx_tests=[_generic_test("unique", "order_id")],
        )

    def test_failure_message_names_the_key_columns(self):
        check_fails(
            "check_model_has_unique_test",
            match=r"tests \['order_id'\] only with `unique`",
            require_not_null_on_single_column_key=True,
            model={},
            ctx_tests=[_generic_test("unique", "order_id")],
        )

    def test_accepted_unique_from_a_package_is_not_held_to_not_null(self):
        check_passes(
            "check_model_has_unique_test",
            accepted_uniqueness_tests=["my_pkg.unique"],
            require_not_null_on_single_column_key=True,
            model={},
            ctx_tests=[_generic_test("unique", "order_id", namespace="my_pkg")],
        )

    def test_unique_with_no_column_has_its_own_message(self):
        check_fails(
            "check_model_has_unique_test",
            match=r"only with `unique` tests that name no column",
            require_not_null_on_single_column_key=True,
            model={},
            ctx_tests=[_generic_test("unique"), _generic_test("not_null", "order_id")],
        )

    def test_disabled_not_null_counts_with_options_off(self):
        # With both options off the not_null test is not looked at at all.
        check_passes(
            "check_model_has_unique_test",
            model={},
            ctx_tests=[
                _generic_test("unique", "order_id", enabled=False),
                _generic_test("not_null", "order_id", enabled=False),
            ],
        )

    def test_custom_accepted_test_is_not_held_to_not_null(self):
        check_passes(
            "check_model_has_unique_test",
            accepted_uniqueness_tests=["my_custom_uniqueness_test", "unique"],
            require_not_null_on_single_column_key=True,
            model={},
            ctx_tests=[
                _generic_test("my_custom_uniqueness_test", "order_id"),
                _generic_test("unique", "order_id"),
            ],
        )

    def test_no_uniqueness_test_still_fails(self):
        check_fails(
            "check_model_has_unique_test",
            require_not_null_on_single_column_key=True,
            model={},
            ctx_tests=[_generic_test("not_null", "order_id")],
        )

    def test_weakened_not_null_counts_without_count_only_whole_model_tests(self):
        check_passes(
            "check_model_has_unique_test",
            require_not_null_on_single_column_key=True,
            model={},
            ctx_tests=[
                _generic_test("unique", "order_id"),
                _generic_test("not_null", "order_id", severity="warn"),
            ],
        )


class TestCheckModelHasUniqueTestWholeModel:
    @pytest.mark.parametrize(
        ("condition", "strict", "require_not_null", "check_fn"),
        [
            pytest.param("is_current", False, False, check_passes, id="default"),
            pytest.param("is_current", True, False, check_fails, id="filtered"),
            pytest.param(None, True, False, check_passes, id="unfiltered"),
            pytest.param(
                "is_current", True, True, check_fails, id="unique_needs_not_null"
            ),
            pytest.param(None, True, True, check_passes, id="compound_key_counts"),
        ],
    )
    def test_compound_key_row_condition(
        self, condition, strict, require_not_null, check_fn
    ):
        compound = _generic_test(
            "expect_compound_columns_to_be_unique", namespace="dbt_expectations"
        )
        compound["test_metadata"]["kwargs"].update(
            column_list=["order_id", "version"], row_condition=condition
        )
        tests = [compound]
        if require_not_null:
            tests.append(_generic_test("unique", "order_id"))
        check_fn(
            "check_model_has_unique_test",
            count_only_whole_model_tests=strict,
            require_not_null_on_single_column_key=require_not_null,
            model={},
            ctx_tests=tests,
        )

    @pytest.mark.parametrize("weakened_config", _WEAKENED_CONFIGS)
    def test_weakened_unique_test_does_not_count(self, weakened_config):
        check_fails(
            "check_model_has_unique_test",
            count_only_whole_model_tests=True,
            model={},
            ctx_tests=[_generic_test("unique", "order_id", **weakened_config)],
        )

    def test_failure_message_says_tests_were_not_counted(self):
        check_fails(
            "check_model_has_unique_test",
            match=r"checks every row and fails the build \(2 not counted: disabled,",
            count_only_whole_model_tests=True,
            model={},
            ctx_tests=[
                _generic_test("unique", "order_id", severity="warn"),
                _generic_test("unique", "order_number", limit=0),
            ],
        )

    def test_failure_message_without_uniqueness_tests_is_unchanged(self):
        check_fails(
            "check_model_has_unique_test",
            match=r"does not have a test for uniqueness of a column\.$",
            count_only_whole_model_tests=True,
            model={},
            ctx_tests=[_generic_test("not_null", "order_id")],
        )

    @pytest.mark.parametrize("weakened_config", _WEAKENED_CONFIGS)
    def test_weakened_unique_test_counts_by_default(self, weakened_config):
        check_passes(
            "check_model_has_unique_test",
            model={},
            ctx_tests=[_generic_test("unique", "order_id", **weakened_config)],
        )

    @pytest.mark.parametrize("weakened_config", _WEAKENED_CONFIGS)
    def test_weakened_composite_key_test_does_not_count(self, weakened_config):
        check_fails(
            "check_model_has_unique_test",
            count_only_whole_model_tests=True,
            model={},
            ctx_tests=[
                _generic_test(
                    "unique_combination_of_columns",
                    namespace="dbt_utils",
                    **weakened_config,
                )
            ],
        )

    @pytest.mark.parametrize(
        "ctx_tests",
        [
            pytest.param([_generic_test("unique", "order_id")], id="dbt_defaults"),
            pytest.param(
                [_generic_test("unique", "order_id", severity="error")],
                id="severity_error_lower_case",
            ),
            pytest.param(
                [_generic_test("unique", "order_id", limit=5)],
                id="positive_limit",
            ),
            pytest.param(
                [_generic_test("unique", "order_id", limit="5")],
                id="positive_limit_as_text",
            ),
            pytest.param(
                [
                    _generic_test(
                        "unique", "order_id", error_if="!=0", fail_calc="COUNT(*)"
                    )
                ],
                id="defaults_spelled_differently",
            ),
            pytest.param(
                [_generic_test("unique", "order_id", error_if="<> 0")],
                id="error_if_not_equal_sql_style",
            ),
            pytest.param(
                [_generic_test("unique", "order_id", error_if="> 0")],
                id="error_if_greater_than_zero",
            ),
            pytest.param(
                [_generic_test("unique", "order_id", error_if=">=1")],
                id="error_if_at_least_one",
            ),
            pytest.param(
                [_generic_test("unique", "order_id", fail_calc="count(1)")],
                id="fail_calc_count_one",
            ),
            pytest.param(
                [_generic_test("unique", "order_id", where="")],
                id="empty_where",
            ),
            pytest.param([{}], id="no_config"),
            pytest.param(
                [
                    _generic_test("unique", "order_id", severity="warn"),
                    _generic_test("unique", "order_number"),
                ],
                id="one_weakened_one_whole",
            ),
        ],
    )
    def test_whole_model_test_counts(self, ctx_tests):
        check_passes(
            "check_model_has_unique_test",
            count_only_whole_model_tests=True,
            model={},
            ctx_tests=ctx_tests,
        )


class TestCheckModelHasUniqueTestBothOptions:
    @pytest.mark.parametrize("weakened_config", _WEAKENED_CONFIGS)
    def test_weakened_not_null_does_not_count(self, weakened_config):
        check_fails(
            "check_model_has_unique_test",
            match=r"no `not_null` test on any of them that checks every row and fails the build\.$",
            count_only_whole_model_tests=True,
            require_not_null_on_single_column_key=True,
            model={},
            ctx_tests=[
                _generic_test("unique", "order_id"),
                _generic_test("not_null", "order_id", **weakened_config),
            ],
        )

    def test_whole_unique_and_not_null_pass(self):
        check_passes(
            "check_model_has_unique_test",
            count_only_whole_model_tests=True,
            require_not_null_on_single_column_key=True,
            model={},
            ctx_tests=[
                _generic_test("unique", "order_id"),
                _generic_test("not_null", "order_id"),
            ],
        )

    def test_not_null_only_on_a_weakened_unique_column_fails(self):
        # The weakened `unique` on order_number does not count, so its
        # `not_null` does not make the key on order_id whole.
        check_fails(
            "check_model_has_unique_test",
            count_only_whole_model_tests=True,
            require_not_null_on_single_column_key=True,
            model={},
            ctx_tests=[
                _generic_test("unique", "order_id"),
                _generic_test("unique", "order_number", where="order_number > 0"),
                _generic_test("not_null", "order_number"),
            ],
        )

    def test_weakened_composite_key_leaves_unique_held_to_not_null(self):
        # A filtered composite key test does not count, so the model's only
        # counted uniqueness test is `unique`, which needs `not_null`.
        check_fails(
            "check_model_has_unique_test",
            count_only_whole_model_tests=True,
            require_not_null_on_single_column_key=True,
            model={},
            ctx_tests=[
                _generic_test(
                    "unique_combination_of_columns",
                    namespace="dbt_utils",
                    where="status = 'placed'",
                ),
                _generic_test("unique", "order_id"),
            ],
        )


class TestCheckModelHasUnitTests:
    @pytest.mark.parametrize(
        ("min_number_of_unit_tests", "ctx_unit_tests", "check_fn"),
        [
            pytest.param(1, [{}], check_passes, id="has_unit_test"),
            pytest.param(2, [{}], check_fails, id="not_enough_unit_tests"),
            pytest.param(1, [], check_fails, id="no_unit_tests"),
        ],
    )
    def test_check_model_has_unit_tests(
        self, min_number_of_unit_tests, ctx_unit_tests, check_fn
    ):
        check_fn(
            "check_model_has_unit_tests",
            min_number_of_unit_tests=min_number_of_unit_tests,
            model={},
            ctx_unit_tests=ctx_unit_tests,
            ctx_manifest_obj=_MANIFEST_METADATA,
        )

    def test_failure_message_reports_the_count_and_minimum(self):
        check_fails(
            "check_model_has_unit_tests",
            min_number_of_unit_tests=2,
            model={},
            ctx_unit_tests=[{}],
            ctx_manifest_obj=_MANIFEST_METADATA,
            match=r"has 1 unit tests, this is less than the minimum of 2\.",
        )


class TestCheckModelTestCoverage:
    @pytest.mark.parametrize(
        ("min_model_test_coverage_pct", "ctx_models", "ctx_tests", "check_fn"),
        [
            pytest.param(
                100,
                [{}],
                [_test_on("model_1")],
                check_passes,
                id="100_percent_coverage",
            ),
            pytest.param(
                50,
                [_model("model_1"), _model("model_2")],
                [_test_on("model_1")],
                check_passes,
                id="50_percent_coverage",
            ),
            pytest.param(
                0,
                [_model("model_1")],
                [],
                check_passes,
                id="zero_percent_minimum_always_passes",
            ),
            pytest.param(
                100,
                [_model("model_1"), _model("model_2")],
                [_test_on("model_2")],
                check_fails,
                id="less_than_100_percent_coverage",
            ),
            pytest.param(
                75,
                [_model("model_1"), _model("model_2")],
                [_test_on("model_1")],
                check_fails,
                id="coverage_below_minimum",
            ),
        ],
    )
    def test_check_model_test_coverage(
        self, min_model_test_coverage_pct, ctx_models, ctx_tests, check_fn
    ):
        check_fn(
            "check_model_test_coverage",
            min_model_test_coverage_pct=min_model_test_coverage_pct,
            ctx_models=ctx_models,
            ctx_tests=ctx_tests,
        )

    @pytest.mark.parametrize(
        ("ctx_tests", "coverage_pct"),
        [
            # dbt 1.x lists the referenced model first, dbt 2.0 the tested one. The
            # second test shows which of the two models is counted.
            pytest.param(
                [
                    _relationships_test(MODEL_1, MODEL_2, MODEL_1),
                    _test_on("model_1"),
                ],
                50,
                id="relationships_test_covers_only_the_model_it_is_on_dbt_1",
            ),
            pytest.param(
                [
                    _relationships_test(MODEL_1, MODEL_1, MODEL_2),
                    _test_on("model_1"),
                ],
                50,
                id="relationships_test_covers_only_the_model_it_is_on_dbt_2",
            ),
            pytest.param(
                [
                    _relationships_test(MODEL_1, MODEL_2, MODEL_1),
                    _test_on("model_2"),
                ],
                100,
                id="referenced_model_with_its_own_test",
            ),
            pytest.param(
                [
                    _relationships_test(
                        None, MODEL_2, "source.package_name.source_1.table_1"
                    )
                ],
                0,
                id="relationships_test_on_a_source",
            ),
            pytest.param(
                [
                    _relationships_test(
                        "seed.package_name.seed_1", MODEL_2, "seed.package_name.seed_1"
                    )
                ],
                0,
                id="relationships_test_on_a_seed",
            ),
            pytest.param(
                [_singular_test(MODEL_1)], 50, id="singular_test_on_one_model"
            ),
            # Nothing in the manifest says which of the two is under test.
            pytest.param(
                [_singular_test(MODEL_1, MODEL_2)],
                100,
                id="singular_test_covers_every_model_it_refers_to",
            ),
            pytest.param([_singular_test()], 0, id="singular_test_without_a_ref"),
            pytest.param(
                [{**_singular_test(), "depends_on": None}],
                0,
                id="singular_test_without_depends_on",
            ),
            # dbt 2.0 keeps disabled tests in the manifest, without `depends_on` nodes.
            pytest.param(
                [
                    {
                        **_test_on("model_1"),
                        "config": {"enabled": False},
                        "depends_on": {"nodes": []},
                    }
                ],
                0,
                id="disabled_generic_test",
            ),
            pytest.param(
                [{**_singular_test(MODEL_1), "config": {"enabled": False}}],
                0,
                id="disabled_singular_test",
            ),
        ],
    )
    def test_which_models_a_test_covers(self, ctx_tests, coverage_pct):
        ctx_models = [_model("model_1"), _model("model_2")]
        check_passes(
            "check_model_test_coverage",
            min_model_test_coverage_pct=coverage_pct,
            ctx_models=ctx_models,
            ctx_tests=ctx_tests,
        )
        if coverage_pct < 100:
            check_fails(
                "check_model_test_coverage",
                min_model_test_coverage_pct=coverage_pct + 1,
                ctx_models=ctx_models,
                ctx_tests=ctx_tests,
                match=rf"Only {coverage_pct}\.0% of models",
            )

    def test_relationships_test_covers_only_the_version_it_is_on(self):
        v1, v2 = f"{MODEL_1}.v1", f"{MODEL_1}.v2"
        check_fails(
            "check_model_test_coverage",
            min_model_test_coverage_pct=100,
            ctx_models=[
                {**_model("model_1"), "unique_id": v1},
                {**_model("model_1"), "unique_id": v2},
            ],
            ctx_tests=[_relationships_test(v2, v1, v2)],
            match=r"Only 50\.0% of models",
        )

    @pytest.mark.parametrize(
        "min_pct",
        [
            pytest.param(0, id="zero_percent_minimum"),
            pytest.param(100, id="hundred_percent_minimum"),
        ],
    )
    def test_empty_model_list_passes(self, min_pct):
        # With no models there is nothing left untested, so coverage is
        # vacuously 100% and the check passes rather than dividing by zero.
        check_passes(
            "check_model_test_coverage",
            min_model_test_coverage_pct=min_pct,
            ctx_models=[],
            ctx_tests=[],
        )

    @pytest.mark.parametrize(
        ("min_pct", "match_pattern"),
        [
            pytest.param(-1, "greater than or equal to 0", id="negative"),
            pytest.param(101, "less than or equal to 100", id="over_100"),
        ],
    )
    def test_raises_value_error_for_invalid_pct(self, min_pct, match_pattern):
        with pytest.raises(ValueError, match=match_pattern):
            _run_check(
                "check_model_test_coverage",
                min_model_test_coverage_pct=min_pct,
                ctx_models=[{}],
                ctx_tests=[{}],
            )

    def test_failure_message_reports_the_coverage_and_minimum(self):
        check_fails(
            "check_model_test_coverage",
            min_model_test_coverage_pct=100,
            ctx_models=[_model("model_1"), _model("model_2")],
            ctx_tests=[_test_on("model_1")],
            match=(
                r"Only 50\.0% of models have at least one test, this is less than "
                r"the permitted minimum of 100\.0%\."
            ),
        )
