import pytest

from dbt_bouncer.testing import check_fails, check_passes

_EXPOSURE_BASE = {
    "depends_on": {"nodes": ["model.package_name.model_1"]},
    "description": "A valid description.",
    "meta": {"maturity": "high", "owner": "Finance"},
    "name": "exposure_1",
    "owner": {"email": "owner@example.com", "name": "Owner Name"},
    "unique_id": "exposure.package_name.exposure_1",
}


class TestCheckExposureBasedOnModel:
    @pytest.mark.parametrize(
        (
            "exposure_overrides",
            "maximum_number_of_models",
            "minimum_number_of_models",
            "check_fn",
        ),
        [
            pytest.param(
                {"depends_on": {"nodes": ["model.package_name.model_1"]}},
                100,
                1,
                check_passes,
                id="within_bounds",
            ),
            pytest.param(
                {
                    "depends_on": {
                        "nodes": [
                            "model.package_name.model_1",
                            "model.package_name.model_2",
                        ],
                    },
                },
                1,
                1,
                check_fails,
                id="exceeds_maximum",
            ),
            pytest.param(
                {"depends_on": {"nodes": ["model.package_name.model_1"]}},
                100,
                2,
                check_fails,
                id="below_minimum",
            ),
            pytest.param(
                {"depends_on": {"nodes": ["source.package_name.source_1.table_1"]}},
                100,
                1,
                check_fails,
                id="only_a_source",
            ),
            pytest.param(
                {
                    "depends_on": {
                        "nodes": [
                            "metric.package_name.metric_1",
                            "model.package_name.model_1",
                            "source.package_name.source_1.table_1",
                        ],
                    },
                },
                1,
                1,
                check_passes,
                id="other_nodes_not_counted",
            ),
        ],
    )
    def test_check_exposure_based_on_model(
        self,
        exposure_overrides,
        maximum_number_of_models,
        minimum_number_of_models,
        check_fn,
    ):
        check_fn(
            "check_exposure_based_on_model",
            exposure=exposure_overrides,
            maximum_number_of_models=maximum_number_of_models,
            minimum_number_of_models=minimum_number_of_models,
        )


class TestCheckExposureBasedOnNonPublicModels:
    @pytest.mark.parametrize(
        ("exposure_overrides", "ctx_models", "check_fn"),
        [
            pytest.param(
                {},
                [
                    {
                        "access": "public",
                        "unique_id": "model.package_name.model_1",
                    },
                ],
                check_passes,
                id="all_public",
            ),
            pytest.param(
                {},
                [
                    {
                        "access": "protected",
                        "unique_id": "model.package_name.model_1",
                    },
                ],
                check_fails,
                id="non_public",
            ),
        ],
    )
    def test_check_exposure_based_on_non_public_models(
        self, exposure_overrides, ctx_models, check_fn
    ):
        check_fn(
            "check_exposure_based_on_non_public_models",
            exposure=exposure_overrides,
            ctx_models=ctx_models,
        )


class TestCheckExposureBasedOnView:
    @pytest.mark.parametrize(
        (
            "exposure_overrides",
            "materializations_to_include",
            "ctx_models",
            "check_fn",
        ),
        [
            pytest.param(
                {},
                ["ephemeral", "view"],
                [
                    {
                        "access": "protected",
                        "config": {"materialized": "table"},
                        "unique_id": "model.package_name.model_1",
                    },
                ],
                check_passes,
                id="no_view_dependency",
            ),
            pytest.param(
                {
                    "depends_on": {
                        "nodes": [
                            "model.package_name.model_1",
                            "model.package_name.model_2",
                        ],
                    },
                },
                ["ephemeral", "view"],
                [
                    {
                        "access": "protected",
                        "alias": "model_1",
                        "config": {"materialized": "view"},
                        "name": "model_1",
                        "unique_id": "model.package_name.model_1",
                    },
                    {
                        "access": "protected",
                        "alias": "model_2",
                        "checksum": {"name": "sha256", "checksum": ""},
                        "config": {"materialized": "table"},
                        "fqn": ["package_name", "model_2"],
                        "name": "model_2",
                        "original_file_path": "model_2.sql",
                        "package_name": "package_name",
                        "path": "model_2.sql",
                        "resource_type": "model",
                        "schema": "main",
                        "unique_id": "model.package_name.model_2",
                    },
                ],
                check_fails,
                id="view_dependency_multi_model",
            ),
            pytest.param(
                {},
                ["ephemeral", "view"],
                [
                    {
                        "access": "protected",
                        "config": {"materialized": "view"},
                        "unique_id": "model.package_name.model_1",
                    },
                ],
                check_fails,
                id="view_dependency_single_model",
            ),
        ],
    )
    def test_check_exposure_based_on_view(
        self,
        exposure_overrides,
        materializations_to_include,
        ctx_models,
        check_fn,
    ):
        check_fn(
            "check_exposure_based_on_view",
            exposure=exposure_overrides,
            materializations_to_include=materializations_to_include,
            ctx_models=ctx_models,
        )


class TestCheckExposureDescriptionPopulated:
    @pytest.mark.parametrize(
        ("exposure_overrides", "min_description_length", "check_fn"),
        [
            pytest.param(
                {**_EXPOSURE_BASE, "description": "A valid description."},
                None,
                check_passes,
                id="has_description",
            ),
            pytest.param(
                {
                    **_EXPOSURE_BASE,
                    "description": "A valid description that is long enough.",
                },
                25,
                check_passes,
                id="has_description_min_length",
            ),
            pytest.param(
                {**_EXPOSURE_BASE, "description": ""},
                None,
                check_fails,
                id="empty_description",
            ),
            pytest.param(
                {**_EXPOSURE_BASE, "description": "abc"},
                None,
                check_fails,
                id="too_short_description",
            ),
            pytest.param(
                {**_EXPOSURE_BASE, "description": "Short desc."},
                25,
                check_fails,
                id="below_min_description_length",
            ),
        ],
    )
    def test_check_exposure_description_populated(
        self, exposure_overrides, min_description_length, check_fn
    ):
        kwargs = {"exposure": exposure_overrides}
        if min_description_length is not None:
            kwargs["min_description_length"] = min_description_length
        check_fn("check_exposure_description_populated", **kwargs)


class TestCheckExposureHasMetaKeys:
    @pytest.mark.parametrize(
        ("keys", "exposure_overrides", "check_fn"),
        [
            pytest.param(
                ["owner"],
                {**_EXPOSURE_BASE, "meta": {"owner": "Finance"}},
                check_passes,
                id="has_key",
            ),
            pytest.param(
                ["maturity", "owner"],
                {**_EXPOSURE_BASE, "meta": {"maturity": "high", "owner": "Finance"}},
                check_passes,
                id="has_multiple_keys",
            ),
            pytest.param(
                ["owner"],
                {**_EXPOSURE_BASE, "meta": {}},
                check_fails,
                id="missing_key",
            ),
        ],
    )
    def test_check_exposure_has_meta_keys(self, keys, exposure_overrides, check_fn):
        check_fn("check_exposure_has_meta_keys", keys=keys, exposure=exposure_overrides)

    @pytest.mark.parametrize(
        ("keys", "criteria", "exposure_overrides", "check_fn"),
        [
            pytest.param(
                ["owner", "maturity"],
                "any",
                {**_EXPOSURE_BASE, "meta": {"owner": "Finance"}},
                check_passes,
                id="criteria_any_one_key_present",
            ),
            pytest.param(
                ["owner", "maturity"],
                "any",
                {**_EXPOSURE_BASE, "meta": {}},
                check_fails,
                id="criteria_any_no_keys_present",
            ),
            pytest.param(
                ["owner", "maturity"],
                "one",
                {**_EXPOSURE_BASE, "meta": {"owner": "Finance"}},
                check_passes,
                id="criteria_one_exactly_one_key_present",
            ),
            pytest.param(
                ["owner", "maturity"],
                "one",
                {**_EXPOSURE_BASE, "meta": {"owner": "Finance", "maturity": "high"}},
                check_fails,
                id="criteria_one_two_keys_present",
            ),
        ],
    )
    def test_check_exposure_has_meta_keys_criteria(
        self, keys, criteria, exposure_overrides, check_fn
    ):
        check_fn(
            "check_exposure_has_meta_keys",
            keys=keys,
            criteria=criteria,
            exposure=exposure_overrides,
        )


class TestCheckExposureHasOwner:
    @pytest.mark.parametrize(
        ("exposure_overrides", "required_fields", "check_fn"),
        [
            pytest.param(
                {
                    **_EXPOSURE_BASE,
                    "owner": {"email": "owner@example.com", "name": "Owner Name"},
                },
                ["email"],
                check_passes,
                id="has_email",
            ),
            pytest.param(
                {
                    **_EXPOSURE_BASE,
                    "owner": {"email": "owner@example.com", "name": "Owner Name"},
                },
                ["email", "name"],
                check_passes,
                id="has_email_and_name",
            ),
            pytest.param(
                {**_EXPOSURE_BASE, "owner": None},
                ["email"],
                check_fails,
                id="owner_key_absent",
            ),
            pytest.param(
                {**_EXPOSURE_BASE, "owner": {}},
                ["email"],
                check_fails,
                id="no_owner_at_all",
            ),
            pytest.param(
                {**_EXPOSURE_BASE, "owner": {"name": "Owner Name"}},
                ["email"],
                check_fails,
                id="missing_email",
            ),
            pytest.param(
                {**_EXPOSURE_BASE, "owner": {"email": "owner@example.com"}},
                ["email", "name"],
                check_fails,
                id="missing_name",
            ),
        ],
    )
    def test_check_exposure_has_owner(
        self, exposure_overrides, required_fields, check_fn
    ):
        check_fn(
            "check_exposure_has_owner",
            exposure=exposure_overrides,
            required_fields=required_fields,
        )


_META_SCHEMA = {
    "required": ["owner"],
    "properties": {"maturity": {"enum": ["high", "medium", "low"]}},
}


class TestCheckExposureMetaMatchesSchema:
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
    def test_check_exposure_meta_matches_schema(self, meta, check_fn):
        check_fn(
            "check_exposure_meta_matches_schema",
            json_schema=_META_SCHEMA,
            exposure={**_EXPOSURE_BASE, "meta": meta},
        )

    def test_fails_message(self):
        check_fails(
            "check_exposure_meta_matches_schema",
            json_schema=_META_SCHEMA,
            exposure={**_EXPOSURE_BASE, "meta": {}},
            match=r"`exposure_1`\ does\ not\ match\ the\ `meta`\ schema:\ \$:\ 'owner'\ is\ a\ required\ property",
        )
