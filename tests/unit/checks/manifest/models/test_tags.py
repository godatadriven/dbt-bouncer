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
            # flat reference list, dict tags on the model: matches a key
            pytest.param(
                ["data_classification"],
                "all",
                {"config": {"databricks_tags": {"data_classification": "pii"}}},
                check_passes,
                id="list_ref_matches_key",
            ),
            # flat reference list, dict tags on the model: matches a value
            pytest.param(
                ["pii"],
                "all",
                {"config": {"databricks_tags": {"data_classification": "pii"}}},
                check_passes,
                id="list_ref_matches_value",
            ),
            # flat reference list, list tags on the model (values only, like dbt tags)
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
                {"config": {"databricks_tags": {"data_classification": "public"}}},
                check_fails,
                id="list_ref_missing",
            ),
            # dict reference: key present and value allowed
            pytest.param(
                {"data_classification": ["public", "internal", "pii"]},
                "any",
                {"config": {"databricks_tags": {"data_classification": "pii"}}},
                check_passes,
                id="dict_ref_allowed_value_any",
            ),
            pytest.param(
                {"data_classification": ["public", "internal", "pii"]},
                "all",
                {"config": {"databricks_tags": {"data_classification": "pii"}}},
                check_fails,
                id="dict_ref_value_fails_criteria_all",
            ),
            pytest.param(
                {"pii": ["name", "email"]},
                "any",
                {"config": {"databricks_tags": {"pii": "email"}}},
                check_passes,
                id="dict_ref_pii_email_allowed_any",
            ),
            pytest.param(
                {"pii": ["name", "email"]},
                "one",
                {"config": {"databricks_tags": {"pii": "email"}}},
                check_passes,
                id="dict_ref_pii_email_allowed_one",
            ),
            pytest.param(
                {"pii": ["name", "email"]},
                "any",
                {"config": {"databricks_tags": {"pii": "phone"}}},
                check_fails,
                id="dict_ref_disallowed_value",
            ),
            pytest.param(
                {"pii": ["name", "email"]},
                "all",
                {"config": {"databricks_tags": {"pii": ["name", "email"]}}},
                check_passes,
                id="dict_ref_list_value_satisfies_all",
            ),
            pytest.param(
                {"data_classification": "pii"},
                "all",
                {"config": {"databricks_tags": {"data_classification": "public"}}},
                check_fails,
                id="dict_ref_single_allowed_value_mismatch",
            ),
            pytest.param(
                {"data_classification": ["pii"]},
                "all",
                {"config": {"databricks_tags": {"team": "data_platform"}}},
                check_fails,
                id="dict_ref_missing_key",
            ),
            pytest.param(
                {"data_classification": ["pii"]},
                "all",
                {},
                check_fails,
                id="no_databricks_tags_at_all",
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
