import re

import pytest
from pydantic import ValidationError

from dbt_bouncer.testing import _get_check_class, check_fails, check_passes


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

    def test_default_directory_message(self):
        check_fails(
            "check_source_has_own_properties_file",
            source={
                "name": "charges",
                "original_file_path": "models/sources/stripe/_stripe__sources.yml",
                "source_name": "stripe",
            },
            match=r"^`stripe\.charges` is declared in `models/sources/stripe/_stripe__sources\.yml`, not in `<model path>/staging/stripe/_stripe__sources\.yml`, a properties file of its own\.$",
        )

    @pytest.mark.parametrize(
        ("directory", "original_file_path"),
        [
            pytest.param(
                "staging/{source_name}",
                "models/staging/stripe/_stripe__sources.yml",
                id="default_spelled_out",
            ),
            pytest.param(
                "sources/{source_name}",
                "models/sources/stripe/_stripe__sources.yml",
                id="own_directory",
            ),
            pytest.param(
                "sources/{source_name}",
                "transformations/sources/stripe/_stripe__sources.yml",
                id="custom_model_path",
            ),
            pytest.param(
                "sources/{source_name}",
                "models\\sources\\stripe\\_stripe__sources.yml",
                id="windows_separators",
            ),
            pytest.param(
                "sources",
                "models/sources/_stripe__sources.yml",
                id="shared_directory",
            ),
            pytest.param(
                "staging/sources/{source_name}",
                "models/staging/sources/stripe/_stripe__sources.yml",
                id="nested_directory",
            ),
            pytest.param(
                "{source_name}/sources",
                "models/stripe/sources/_stripe__sources.yml",
                id="placeholder_first",
            ),
            pytest.param(
                "sources/src_{source_name}",
                "models/sources/src_stripe/_stripe__sources.yml",
                id="placeholder_in_a_name",
            ),
            pytest.param(
                "{source_name}/{source_name}",
                "models/stripe/stripe/_stripe__sources.yml",
                id="repeated_placeholder",
            ),
            pytest.param(
                "my sources/{source_name}",
                "models/my sources/stripe/_stripe__sources.yml",
                id="space_inside_a_name",
            ),
        ],
    )
    def test_pass_with_directory(self, directory, original_file_path):
        check_passes(
            "check_source_has_own_properties_file",
            directory=directory,
            source={
                "name": "charges",
                "original_file_path": original_file_path,
                "source_name": "stripe",
            },
        )

    @pytest.mark.parametrize(
        ("directory", "original_file_path", "expected"),
        [
            pytest.param(
                "sources/{source_name}",
                "models/staging/stripe/_stripe__sources.yml",
                "sources/stripe/_stripe__sources.yml",
                id="in_staging",
            ),
            pytest.param(
                "sources/{source_name}",
                "models/sources/_stripe__sources.yml",
                "sources/stripe/_stripe__sources.yml",
                id="missing_source_directory",
            ),
            pytest.param(
                "sources/{source_name}",
                "models/sources/shopify/_stripe__sources.yml",
                "sources/stripe/_stripe__sources.yml",
                id="another_sources_directory",
            ),
            pytest.param(
                "sources/{source_name}",
                "models/sources/stripe/_shopify__sources.yml",
                "sources/stripe/_stripe__sources.yml",
                id="file_named_after_another_source",
            ),
            pytest.param(
                "sources",
                "models/sources/stripe/_stripe__sources.yml",
                "sources/_stripe__sources.yml",
                id="shared_directory_too_deep",
            ),
            pytest.param(
                "sources",
                "models/sources/_sources.yml",
                "sources/_stripe__sources.yml",
                id="shared_directory_shared_file",
            ),
            pytest.param(
                "staging/sources/{source_name}",
                "models/staging/stripe/_stripe__sources.yml",
                "staging/sources/stripe/_stripe__sources.yml",
                id="nested_directory_level_missing",
            ),
        ],
    )
    def test_fail_with_directory(self, directory, original_file_path, expected):
        check_fails(
            "check_source_has_own_properties_file",
            directory=directory,
            source={
                "name": "charges",
                "original_file_path": original_file_path,
                "source_name": "stripe",
            },
            match=rf"`stripe\.charges` is declared in `.+`, not in `<model path>/{re.escape(expected)}`",
        )

    def test_default_directory_is_valid(self):
        check_class = _get_check_class("check_source_has_own_properties_file")
        default = check_class.model_fields["directory"].default
        assert default == "staging/{source_name}"
        # Pydantic does not validate defaults, so pass it explicitly.
        check_class.model_validate(
            {"directory": default, "name": "check_source_has_own_properties_file"}
        )

    @pytest.mark.parametrize(
        ("directory", "match"),
        [
            pytest.param("", "must not be empty", id="empty"),
            pytest.param(
                " sources/{source_name}", "whitespace", id="leading_whitespace"
            ),
            pytest.param(
                "sources/{source_name} ", "whitespace", id="trailing_whitespace"
            ),
            pytest.param(
                "sources /{source_name}", "whitespace", id="whitespace_before_slash"
            ),
            pytest.param(
                "sources/ {source_name}", "whitespace", id="whitespace_after_slash"
            ),
            pytest.param(" ", "whitespace", id="only_whitespace"),
            pytest.param("a\nb", "non-printable", id="newline"),
            pytest.param("a\x00b", "non-printable", id="nul"),
            pytest.param("\u200bsrc", "non-printable", id="zero_width_space"),
            pytest.param(
                "src/a\tb", r"'src/a\\tb': .*non-printable", id="tab_inside_a_name"
            ),
            pytest.param(
                "/sources/{source_name}",
                r"'/sources/\{source_name\}': .*cannot start with",
                id="absolute",
            ),
            pytest.param(
                "sources/{source_name}/", "no empty part", id="trailing_slash"
            ),
            pytest.param("sources//{source_name}", "no empty part", id="empty_part"),
            pytest.param("../sources/{source_name}", "no empty part", id="parent"),
            pytest.param("./sources/{source_name}", "no empty part", id="current"),
            pytest.param("sources\\{source_name}", "not `\\\\`", id="backslash"),
            pytest.param(
                "sources/{source}",
                r"cannot contain `\{` or `\}` other than `\{source_name\}`",
                id="unknown_placeholder",
            ),
            pytest.param(
                "sources/{source_name", "cannot contain", id="unclosed_placeholder"
            ),
        ],
    )
    def test_invalid_directory_rejected_at_config_load(self, directory, match):
        check_fails(
            "check_source_has_own_properties_file",
            directory=directory,
            source={
                "name": "charges",
                "original_file_path": "models/staging/stripe/_stripe__sources.yml",
                "source_name": "stripe",
            },
            expected_exception=ValidationError,
            match=match,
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

    def test_default_directory_message(self):
        check_fails(
            "check_source_property_file_location",
            source={
                "name": "charges",
                "original_file_path": "models/sources/stripe/_stripe__sources.yml",
                "path": "models/sources/stripe/_stripe__sources.yml",
                "source_name": "stripe",
            },
            match=r"^The properties file for `stripe\.charges` \(`models/sources/stripe/_stripe__sources\.yml`\) is not located in `models/staging/`\.$",
        )

    @pytest.mark.parametrize(
        ("directory", "original_file_path"),
        [
            pytest.param(
                "staging",
                "models/staging/crm/_crm__sources.yml",
                id="default_spelled_out",
            ),
            pytest.param(
                "sources", "models/sources/crm/_crm__sources.yml", id="subdirectory"
            ),
            pytest.param(
                "sources", "models/sources/_sources__sources.yml", id="directory_root"
            ),
            pytest.param(
                "sources",
                "transformations/sources/crm/_crm__sources.yml",
                id="custom_model_path",
            ),
            pytest.param(
                "sources",
                "models\\sources\\crm\\_crm__sources.yml",
                id="windows_separators",
            ),
            pytest.param(
                "sources/raw",
                "models/sources/raw/crm/_crm__sources.yml",
                id="nested_directory",
            ),
            pytest.param(
                "sources/raw",
                "models/sources/raw/_raw__sources.yml",
                id="nested_directory_root",
            ),
        ],
    )
    def test_pass_with_directory(self, directory, original_file_path):
        check_passes(
            "check_source_property_file_location",
            directory=directory,
            source={
                "original_file_path": original_file_path,
                "path": original_file_path,
            },
        )

    @pytest.mark.parametrize(
        ("directory", "original_file_path", "match"),
        [
            pytest.param(
                "sources",
                "models/staging/crm/_crm__sources.yml",
                r"is not located in `models/sources/`",
                id="in_staging",
            ),
            pytest.param(
                "sources",
                "models/sources.yml",
                r"is not located in `models/sources/`",
                id="file_named_like_directory",
            ),
            pytest.param(
                "sources/raw",
                "models/sources/crm/_crm__sources.yml",
                r"is not located in `models/sources/raw/`",
                id="nested_directory_level_missing",
            ),
            pytest.param(
                "sources/raw",
                "models/sources/raw",
                r"is not located in `models/sources/raw/`",
                id="nested_directory_no_file",
            ),
            pytest.param(
                "sources",
                "models/sources/crm/_stripe__sources.yml",
                r"does not contain the expected substring \(`_crm`\)",
                id="wrong_subdirectory_name",
            ),
            pytest.param(
                "sources/raw",
                "models/sources/raw/crm/_raw__sources.yml",
                r"does not contain the expected substring \(`_crm`\)",
                id="nested_directory_named_in_file",
            ),
        ],
    )
    def test_fail_with_directory(self, directory, original_file_path, match):
        check_fails(
            "check_source_property_file_location",
            directory=directory,
            source={
                "original_file_path": original_file_path,
                "path": original_file_path,
            },
            match=match,
        )

    def test_default_directory_is_valid(self):
        check_class = _get_check_class("check_source_property_file_location")
        default = check_class.model_fields["directory"].default
        assert default == "staging"
        # Pydantic does not validate defaults, so pass it explicitly.
        check_class.model_validate(
            {"directory": default, "name": "check_source_property_file_location"}
        )

    @pytest.mark.parametrize(
        ("directory", "match"),
        [
            pytest.param("", "must not be empty", id="empty"),
            pytest.param(" sources", "whitespace", id="leading_whitespace"),
            pytest.param("sources/ ", "whitespace", id="trailing_whitespace_part"),
            pytest.param(
                "sources/ stripe", "whitespace", id="whitespace_around_a_part"
            ),
            pytest.param("sources\t", "whitespace", id="trailing_tab"),
            pytest.param("/sources", "cannot start with", id="absolute"),
            pytest.param("sources/", "no empty part", id="trailing_slash"),
            pytest.param("../sources", "no empty part", id="parent"),
            pytest.param("sources\\raw", "not `\\\\`", id="backslash"),
            pytest.param("a\nb", "non-printable", id="newline"),
            pytest.param("a\x00b", "non-printable", id="nul"),
            pytest.param("\u200bsrc", "non-printable", id="zero_width_space"),
            pytest.param(
                "src/a\tb", r"'src/a\\tb': .*non-printable", id="tab_inside_a_name"
            ),
            pytest.param("sources/{other}", "cannot contain", id="brace"),
            pytest.param(
                "sources/{source_name}",
                r"Invalid directory 'sources/\{source_name\}': this check's directory is a root such as `sources`; `\{source_name\}` is for check_source_has_own_properties_file\.",
                id="placeholder",
            ),
        ],
    )
    def test_invalid_directory_rejected_at_config_load(self, directory, match):
        check_fails(
            "check_source_property_file_location",
            directory=directory,
            source={
                "original_file_path": "models/staging/crm/_crm__sources.yml",
                "path": "models/staging/crm/_crm__sources.yml",
            },
            expected_exception=ValidationError,
            match=match,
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
