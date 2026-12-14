import pytest

from dbt_bouncer.enums import Criteria
from dbt_bouncer.testing import check_fails, check_passes


class TestCheckModelHasTags:
    @pytest.mark.parametrize(
        ("tags", "criteria", "model", "check_fn"),
        [
            pytest.param(
                ["tag_1"],
                "all",
                {"tags": ["tag_1"]},
                check_passes,
                id="has_all_tags",
            ),
            pytest.param(
                ["tag_1", "tag_2"],
                "all",
                {"tags": ["tag_1", "tag_2"]},
                check_passes,
                id="has_all_multiple_tags",
            ),
            pytest.param(
                ["tag_1", "tag_2"],
                "any",
                {"tags": ["tag_1"]},
                check_passes,
                id="has_any_tag",
            ),
            pytest.param(
                ["tag_1", "tag_2"],
                "one",
                {"tags": ["tag_1", "tag_3"]},
                check_passes,
                id="has_one_tag",
            ),
            pytest.param(
                ["tag_1"],
                "all",
                {"tags": ["tag_1", "tag_2", "tag_3"]},
                check_passes,
                id="has_all_tags_with_extra_tags",
            ),
            pytest.param(
                [],
                "all",
                {"tags": ["tag_1"]},
                check_passes,
                id="no_required_tags_vacuously_passes",
            ),
            pytest.param(
                ["tag_1"],
                "all",
                {"tags": []},
                check_fails,
                id="missing_tag",
            ),
            pytest.param(
                ["tag_1", "tag_2"],
                "all",
                {"tags": ["tag_1"]},
                check_fails,
                id="missing_one_tag",
            ),
            pytest.param(
                ["tag_1", "tag_2"],
                "any",
                {"tags": ["tag_3", "tag_4"]},
                check_fails,
                id="missing_any_tag",
            ),
            pytest.param(
                ["tag_1", "tag_2"],
                "one",
                {"tags": ["tag_1", "tag_2"]},
                check_fails,
                id="has_more_than_one_tag",
            ),
            pytest.param(
                ["tag_1", "tag_2"],
                "one",
                {"tags": ["tag_3"]},
                check_fails,
                id="has_none_of_the_tags_with_criteria_one",
            ),
            pytest.param(
                [],
                "any",
                {"tags": ["tag_1"]},
                check_fails,
                id="no_required_tags_fails_criteria_any",
            ),
            pytest.param(
                [],
                "one",
                {"tags": ["tag_1"]},
                check_fails,
                id="no_required_tags_fails_criteria_one",
            ),
            pytest.param(
                ["Tag_1"],
                "all",
                {"tags": ["tag_1"]},
                check_fails,
                id="tag_case_mismatch",
            ),
            pytest.param(
                ["tag_1"],
                "all",
                {"tags": None},
                check_fails,
                id="tags_is_none",
            ),
            pytest.param(
                ["tag_1"],
                "all",
                {},
                check_fails,
                id="tags_key_absent",
            ),
        ],
    )
    def test_check_model_has_tags(self, tags, criteria, model, check_fn):
        check_fn("check_model_has_tags", model=model, tags=tags, criteria=criteria)

    @pytest.mark.parametrize(
        ("model", "check_fn"),
        [
            pytest.param({"tags": ["tag_1", "tag_2"]}, check_passes, id="has_all_tags"),
            pytest.param({"tags": ["tag_1"]}, check_fails, id="missing_one_tag"),
        ],
    )
    def test_check_model_has_tags_criteria_defaults_to_all(self, model, check_fn):
        check_fn("check_model_has_tags", model=model, tags=["tag_1", "tag_2"])

    @pytest.mark.parametrize(
        ("criteria", "model", "check_fn"),
        [
            pytest.param(
                Criteria.ALL,
                {"tags": ["tag_1", "tag_2"]},
                check_passes,
                id="criteria_all_enum",
            ),
            pytest.param(
                Criteria.ANY,
                {"tags": ["tag_2"]},
                check_passes,
                id="criteria_any_enum",
            ),
            pytest.param(
                Criteria.ONE,
                {"tags": ["tag_1"]},
                check_passes,
                id="criteria_one_enum",
            ),
            pytest.param(
                Criteria.ALL,
                {"tags": ["tag_1"]},
                check_fails,
                id="criteria_all_enum_missing_tag",
            ),
        ],
    )
    def test_check_model_has_tags_criteria_as_enum(self, criteria, model, check_fn):
        check_fn(
            "check_model_has_tags",
            model=model,
            tags=["tag_1", "tag_2"],
            criteria=criteria,
        )


class TestCheckModelHasTagsInvalidParam:
    def test_invalid_criteria_rejected(self):
        with pytest.raises(ValueError, match="'all', 'any' or 'one'"):
            check_passes(
                "check_model_has_tags",
                model={"tags": ["tag_1"]},
                tags=["tag_1"],
                criteria="alll",
            )


class TestCheckModelHasDatabricksTags:
    @pytest.mark.parametrize(
        ("databricks_tags", "criteria", "model", "check_fn"),
        [
            # List reference: each tag is matched against keys and values.
            pytest.param(
                ["data_classification"],
                "all",
                {"config": {"databricks_tags": {"data_classification": "pii"}}},
                check_passes,
                id="list_ref_matches_key",
            ),
            pytest.param(
                ["pii"],
                "all",
                {"config": {"databricks_tags": {"data_classification": "pii"}}},
                check_passes,
                id="list_ref_matches_value",
            ),
            pytest.param(
                ["email"],
                "all",
                {"config": {"databricks_tags": {"pii": ["name", "email"]}}},
                check_passes,
                id="list_ref_matches_list_value",
            ),
            pytest.param(
                ["pii", "gdpr"],
                "all",
                {"config": {"databricks_tags": ["pii", "gdpr"]}},
                check_passes,
                id="list_ref_matches_list_tags",
            ),
            pytest.param(
                ["pii"],
                "all",
                {"config": {"databricks_tags": "pii"}},
                check_passes,
                id="list_ref_matches_string_tag",
            ),
            pytest.param(
                ["pii", "gdpr"],
                "any",
                {"config": {"databricks_tags": ["gdpr"]}},
                check_passes,
                id="list_ref_any",
            ),
            pytest.param(
                ["pii", "gdpr"],
                "one",
                {"config": {"databricks_tags": ["pii", "gdpr"]}},
                check_fails,
                id="list_ref_one_with_two_present",
            ),
            pytest.param(
                ["pii"],
                "all",
                {"config": {"databricks_tags": {"data_classification": "public"}}},
                check_fails,
                id="list_ref_missing",
            ),
            pytest.param(
                ["pii"],
                "all",
                {},
                check_fails,
                id="list_ref_no_databricks_tags",
            ),
            # Dict reference: `criteria` governs keys, and each present key's
            # value must be one of its allowed values.
            pytest.param(
                {"data_classification": ["public", "internal", "pii"]},
                "all",
                {"config": {"databricks_tags": {"data_classification": "pii"}}},
                check_passes,
                id="dict_ref_allowed_value",
            ),
            pytest.param(
                {"data_classification": "pii"},
                "all",
                {"config": {"databricks_tags": {"data_classification": "pii"}}},
                check_passes,
                id="dict_ref_single_allowed_value",
            ),
            pytest.param(
                {"data_classification": "pii"},
                "all",
                {"config": {"databricks_tags": {"data_classification": "public"}}},
                check_fails,
                id="dict_ref_single_allowed_value_mismatch",
            ),
            pytest.param(
                {"pii": ["name", "email"]},
                "all",
                {"config": {"databricks_tags": {"pii": "phone"}}},
                check_fails,
                id="dict_ref_disallowed_value",
            ),
            pytest.param(
                {"pii": ["name", "email"]},
                "all",
                {"config": {"databricks_tags": {"pii": ["name", "email"]}}},
                check_passes,
                id="dict_ref_list_value_allowed",
            ),
            pytest.param(
                {"pii": ["name", "email"]},
                "all",
                {"config": {"databricks_tags": {"pii": ["name", "phone"]}}},
                check_fails,
                id="dict_ref_list_value_partly_disallowed",
            ),
            pytest.param(
                {"data_classification": ["pii"], "pii": ["name", "email"]},
                "any",
                {"config": {"databricks_tags": {"data_classification": "pii"}}},
                check_passes,
                id="dict_ref_any_one_key_present",
            ),
            pytest.param(
                {"data_classification": ["pii"], "pii": ["name", "email"]},
                "any",
                {"config": {"databricks_tags": {"data_classification": "public"}}},
                check_fails,
                id="dict_ref_any_present_key_disallowed_value",
            ),
            pytest.param(
                {"data_classification": ["pii"], "pii": ["name", "email"]},
                "all",
                {"config": {"databricks_tags": {"data_classification": "pii"}}},
                check_fails,
                id="dict_ref_all_missing_key",
            ),
            pytest.param(
                {"data_classification": ["pii"], "pii": ["name", "email"]},
                "one",
                {"config": {"databricks_tags": {"data_classification": "pii"}}},
                check_passes,
                id="dict_ref_one_with_one_key_present",
            ),
            pytest.param(
                {"data_classification": ["pii"], "pii": ["name", "email"]},
                "one",
                {
                    "config": {
                        "databricks_tags": {
                            "data_classification": "pii",
                            "pii": "email",
                        }
                    }
                },
                check_fails,
                id="dict_ref_one_with_two_keys_present",
            ),
            pytest.param(
                {"data_classification": ["pii"]},
                "all",
                {"config": {"databricks_tags": ["data_classification", "pii"]}},
                check_fails,
                id="dict_ref_list_tags_on_model",
            ),
            pytest.param(
                {"data_classification": ["pii"]},
                "all",
                {},
                check_fails,
                id="dict_ref_no_databricks_tags",
            ),
        ],
    )
    def test_check_model_has_databricks_tags(
        self, databricks_tags, criteria, model, check_fn
    ):
        check_fn(
            "check_model_has_databricks_tags",
            model=model,
            databricks_tags=databricks_tags,
            criteria=criteria,
        )

    @pytest.mark.parametrize(
        "databricks_tags",
        [
            pytest.param([], id="empty_list"),
            pytest.param({}, id="empty_dict"),
            pytest.param({"pii": []}, id="empty_allowed_values"),
        ],
    )
    def test_empty_reference_rejected(self, databricks_tags):
        with pytest.raises(ValueError, match="at least 1 item"):
            check_passes(
                "check_model_has_databricks_tags",
                model={"config": {"databricks_tags": {"pii": "email"}}},
                databricks_tags=databricks_tags,
            )
