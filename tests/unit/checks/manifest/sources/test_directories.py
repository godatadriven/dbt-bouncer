import pytest

from dbt_bouncer.testing import check_fails, check_passes


class TestCheckSourceHasOwnPropertiesFile:
    @pytest.mark.parametrize(
        "original_file_path",
        [
            pytest.param("models/staging/stripe/_stripe__sources.yml", id="own_file"),
            pytest.param(
                "transformations/staging/stripe/_stripe__sources.yml",
                id="custom_model_path",
            ),
            pytest.param(
                "models\\staging\\stripe\\_stripe__sources.yml",
                id="windows_separators",
            ),
        ],
    )
    def test_pass(self, original_file_path):
        check_passes(
            "check_source_has_own_properties_file",
            source={
                "name": "charges",
                "original_file_path": original_file_path,
                "source_name": "stripe",
            },
        )

    @pytest.mark.parametrize(
        "original_file_path",
        [
            pytest.param(
                "models/staging/shopify/_shopify__sources.yml",
                id="another_sources_file",
            ),
            pytest.param(
                "models/staging/st/_stripe__sources.yml", id="part_of_its_name"
            ),
            pytest.param(
                "models/staging/_stripe__sources.yml", id="directly_in_staging"
            ),
            pytest.param(
                "models/marts/stripe/_stripe__sources.yml", id="outside_staging"
            ),
            pytest.param(
                "models/staging/stripe/raw/_stripe__sources.yml",
                id="directory_too_deep",
            ),
            pytest.param(
                "models/staging/stripe/_payments__sources.yml",
                id="file_named_after_something_else",
            ),
            pytest.param("models/staging/stripe/stripe.yml", id="not_a_sources_file"),
            pytest.param(
                "models/staging/stripe/_stripe__sources.yaml", id="yaml_extension"
            ),
            pytest.param("models/sources.yml", id="shared_sources_file"),
            pytest.param("_stripe__sources.yml", id="no_parent_directory"),
        ],
    )
    def test_fail(self, original_file_path):
        check_fails(
            "check_source_has_own_properties_file",
            source={
                "name": "charges",
                "original_file_path": original_file_path,
                "source_name": "stripe",
            },
            match=r"`stripe\.charges` is declared in `.+`, not in `<model path>/staging/stripe/_stripe__sources\.yml`",
        )


class TestCheckSourcePropertyFileLocation:
    def test_correct_location(self):
        check_passes(
            "check_source_property_file_location",
            source={
                "original_file_path": "models/staging/crm/_crm__sources.yml",
                "path": "models/staging/crm/_crm__sources.yml",
                "tags": ["tag_1"],
            },
        )

    def test_correct_location_staging_root(self):
        check_passes(
            "check_source_property_file_location",
            source={
                "original_file_path": "models/staging/_staging__sources.yml",
                "path": "models/staging/_staging__sources.yml",
                "tags": ["tag_1"],
            },
        )

    def test_correct_location_custom_model_path(self):
        check_passes(
            "check_source_property_file_location",
            source={
                "original_file_path": "transformations/staging/crm/_crm__sources.yml",
                "path": "transformations/staging/crm/_crm__sources.yml",
                "tags": ["tag_1"],
            },
        )

    @pytest.mark.parametrize(
        "original_file_path",
        [
            pytest.param("models/_sources.yml", id="models_root"),
            pytest.param("_sources.yml", id="no_parent_directory"),
            pytest.param("models/marts/_models_marts__sources.yml", id="marts"),
            pytest.param(
                "models/marts/my_model/_my_model__sources.yml", id="marts_subdir"
            ),
            pytest.param(
                "transformations/marts/_marts__sources.yml", id="custom_model_path"
            ),
        ],
    )
    def test_outside_staging(self, original_file_path):
        check_fails(
            "check_source_property_file_location",
            source={
                "original_file_path": original_file_path,
                "path": original_file_path,
                "tags": ["tag_1"],
            },
            match=r"is not located in `(\w+|<model path>)/staging/`",
        )

    @pytest.mark.parametrize(
        ("original_file_path", "path"),
        [
            pytest.param(
                "models/staging/crm/_crm__source.yml",
                "models/staging/crm/_crm__source.yml",
                id="singular_source",
            ),
            pytest.param(
                "models/staging/crm/__source.yml",
                "models/staging/crm/__source.yml",
                id="double_underscore",
            ),
            pytest.param(
                "models/staging/crm/_staging__source.yml",
                "models/staging/crm/_staging__source.yml",
                id="wrong_prefix",
            ),
            pytest.param(
                "models/staging/crm/crm__source.yml",
                "models/staging/crm/crm__source.yml",
                id="no_leading_underscore",
            ),
        ],
    )
    def test_incorrect_location(self, original_file_path, path):
        check_fails(
            "check_source_property_file_location",
            source={
                "original_file_path": original_file_path,
                "path": path,
                "tags": ["tag_1"],
            },
        )


class TestCheckSourceFileName:
    @pytest.mark.parametrize(
        ("original_file_path", "file_name_pattern"),
        [
            pytest.param(
                "models/staging/crm/_crm__sources.yml",
                "^.*__sources\\.yml$",
                id="simple_match",
            ),
            pytest.param(
                "models/staging/crm/_crm__sources.yml",
                "^_.*\\.yml$",
                id="leading_underscore",
            ),
        ],
    )
    def test_pass(self, original_file_path, file_name_pattern):
        check_passes(
            "check_source_file_name",
            source={
                "name": "my_source",
                "original_file_path": original_file_path,
                "source_name": "crm",
            },
            file_name_pattern=file_name_pattern,
        )

    @pytest.mark.parametrize(
        ("original_file_path", "file_name_pattern"),
        [
            pytest.param(
                "models/staging/crm/crm.yml",
                "^.*__sources\\.yml$",
                id="missing_suffix",
            ),
            pytest.param(
                "models/staging/crm/_crm__sources.yaml",
                "^.*__sources\\.yml$",
                id="wrong_extension",
            ),
            pytest.param(
                "models/staging/crm/_crm__sourcesXyml",
                "^.*__sources\\.yml$",
                id="unescaped_dot_check",
            ),
        ],
    )
    def test_fail(self, original_file_path, file_name_pattern):
        check_fails(
            "check_source_file_name",
            source={
                "name": "my_source",
                "original_file_path": original_file_path,
                "source_name": "crm",
            },
            file_name_pattern=file_name_pattern,
        )
