import pytest

from dbt_bouncer.testing import check_fails, check_passes


class TestCheckSourceHasLabelsKeys:
    @pytest.mark.parametrize(
        ("keys", "source"),
        [
            pytest.param(
                ["team"],
                {"config": {"labels": {"team": "finance"}}},
                id="has_key",
            ),
            pytest.param(
                ["team"],
                {"config": {"labels": {"env": "prod", "team": "analytics"}}},
                id="has_key_with_others",
            ),
            pytest.param(
                [{"team": ["subteam"]}],
                {"config": {"labels": {"team": {"subteam": "frontend"}}}},
                id="has_nested_key",
            ),
            pytest.param(
                ["team"],
                {"config": {"meta": {"labels": {"team": "finance"}}}},
                id="has_key_under_config_meta",  # dbt 2.0/Fusion location
            ),
            pytest.param(
                ["env", "team"],
                {
                    "config": {
                        "labels": {"team": "finance"},
                        "meta": {"labels": {"env": "prod"}},
                    },
                },
                id="has_keys_split_across_both_locations",
            ),
        ],
    )
    def test_passes(self, keys, source):
        check_passes("check_source_has_labels_keys", keys=keys, source=source)

    @pytest.mark.parametrize(
        ("keys", "source"),
        [
            pytest.param(
                ["team"],
                {"config": {"labels": {}}},
                id="missing_key",
            ),
            pytest.param(
                ["team"],
                {},
                id="no_labels_config",
            ),
            pytest.param(
                [{"team": ["subteam"]}],
                {"config": {"labels": {"team": {"other": "value"}}}},
                id="missing_nested_key",
            ),
            pytest.param(
                ["team"],
                {"config": {"meta": {"labels": {}}}},
                id="empty_labels_under_config_meta",
            ),
            pytest.param(
                ["team"],
                {"config": {"meta": {"owner": "Chris"}}},
                id="meta_without_labels",
            ),
        ],
    )
    def test_fails(self, keys, source):
        check_fails("check_source_has_labels_keys", keys=keys, source=source)


class TestCheckSourceHasMetaKeys:
    @pytest.mark.parametrize(
        ("keys", "meta"),
        [
            pytest.param(
                ["owner"],
                {"owner": "Bob"},
                id="single_key",
            ),
            pytest.param(
                ["owner"],
                {"maturity": "high", "owner": "Bob"},
                id="extra_keys",
            ),
            pytest.param(
                ["owner", {"name": ["first", "last"]}],
                {"name": {"first": "Bob", "last": "Bobbington"}, "owner": "Bob"},
                id="nested_keys",
            ),
        ],
    )
    def test_has_meta_keys(self, keys, meta):
        check_passes(
            "check_source_has_meta_keys",
            source={"meta": meta},
            keys=keys,
        )

    @pytest.mark.parametrize(
        ("keys", "meta"),
        [
            pytest.param(
                ["owner"],
                {},
                id="empty_meta",
            ),
            pytest.param(
                ["owner"],
                {"maturity": "high"},
                id="missing_key",
            ),
            pytest.param(
                ["owner", {"name": ["first", "last"]}],
                {"name": {"last": "Bobbington"}, "owner": "Bob"},
                id="missing_nested_key",
            ),
        ],
    )
    def test_missing_meta_keys(self, keys, meta):
        check_fails(
            "check_source_has_meta_keys",
            source={"meta": meta},
            keys=keys,
        )

    @pytest.mark.parametrize(
        ("keys", "criteria", "meta", "check_fn"),
        [
            pytest.param(
                ["owner", "maturity"],
                "any",
                {"owner": "Bob"},
                check_passes,
                id="criteria_any_one_key_present",
            ),
            pytest.param(
                ["owner", "maturity"],
                "any",
                {},
                check_fails,
                id="criteria_any_no_keys_present",
            ),
            pytest.param(
                ["owner", "maturity"],
                "one",
                {"owner": "Bob"},
                check_passes,
                id="criteria_one_exactly_one_key_present",
            ),
            pytest.param(
                ["owner", "maturity"],
                "one",
                {"owner": "Bob", "maturity": "high"},
                check_fails,
                id="criteria_one_two_keys_present",
            ),
        ],
    )
    def test_meta_keys_criteria(self, keys, criteria, meta, check_fn):
        check_fn(
            "check_source_has_meta_keys",
            source={"meta": meta},
            keys=keys,
            criteria=criteria,
        )


_META_SCHEMA = {
    "required": ["owner"],
    "properties": {"maturity": {"enum": ["high", "medium", "low"]}},
}


class TestCheckSourceMetaMatchesSchema:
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
    def test_check_source_meta_matches_schema(self, meta, check_fn):
        check_fn(
            "check_source_meta_matches_schema",
            json_schema=_META_SCHEMA,
            source={"meta": meta},
        )

    def test_fails_message(self):
        check_fails(
            "check_source_meta_matches_schema",
            json_schema=_META_SCHEMA,
            source={"meta": {}},
            match=r"`source_1\.table_1`\ does\ not\ match\ the\ `meta`\ schema:\ \$:\ 'owner'\ is\ a\ required\ property",
        )


class TestCheckSourcePiiMeta:
    @pytest.mark.parametrize(
        ("source_override", "column_name_pattern", "meta_key"),
        [
            pytest.param(
                {
                    "columns": {
                        "email_address": {
                            "name": "email_address",
                            "meta": {"pii": True},
                        },
                    },
                },
                "^email_.*",
                "pii",
                id="matching_column_has_meta_key",
            ),
            pytest.param(
                {
                    "columns": {
                        "order_id": {
                            "name": "order_id",
                            "meta": {},
                        },
                    },
                },
                "^email_.*",
                "pii",
                id="no_matching_columns",
            ),
            pytest.param(
                {"columns": {}},
                "^email_.*",
                "pii",
                id="empty_columns",
            ),
            pytest.param(
                {"columns": None},
                "^email_.*",
                "pii",
                id="none_columns",
            ),
        ],
    )
    def test_pass(self, source_override, column_name_pattern, meta_key):
        check_passes(
            "check_source_pii_meta",
            source=source_override,
            column_name_pattern=column_name_pattern,
            meta_key=meta_key,
        )

    @pytest.mark.parametrize(
        ("source_override", "column_name_pattern", "meta_key"),
        [
            pytest.param(
                {
                    "columns": {
                        "email_address": {
                            "name": "email_address",
                            "meta": {},
                        },
                    },
                },
                "^email_.*",
                "pii",
                id="matching_column_missing_meta_key",
            ),
            pytest.param(
                {
                    "columns": {
                        "email_address": {
                            "name": "email_address",
                            "meta": {"owner": "data-team"},
                        },
                    },
                },
                "^email_.*",
                "pii",
                id="matching_column_has_different_meta_key",
            ),
        ],
    )
    def test_fail(self, source_override, column_name_pattern, meta_key):
        check_fails(
            "check_source_pii_meta",
            source=source_override,
            column_name_pattern=column_name_pattern,
            meta_key=meta_key,
        )
