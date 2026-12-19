import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from sqlglot import exp

from dbt_bouncer.sql_utils import neutralize_jinja, parse_sql


@pytest.mark.parametrize(
    ("code", "expected"),
    [
        pytest.param("", (), id="empty"),
        pytest.param("   \n  ", (), id="whitespace_only"),
    ],
)
def test_parse_sql_blank_returns_empty_tuple(code, expected):
    assert parse_sql(code) == expected


def test_parse_sql_valid_returns_statements():
    parsed = parse_sql("SELECT id FROM my_table")
    assert parsed is not None
    assert len(parsed) == 1


def test_parse_sql_multiple_statements():
    parsed = parse_sql("SELECT 1; SELECT 2")
    assert parsed is not None
    assert len(parsed) == 2


def test_parse_sql_invalid_returns_none():
    assert parse_sql("this is (((not sql at all !!!") is None


def test_parse_sql_caches_results():
    # parse_sql is @lru_cache'd so a repeated parse is reused across callers;
    # assert identity (not just equality) to document and guard that contract.
    assert parse_sql("SELECT id FROM my_table") is parse_sql("SELECT id FROM my_table")


def test_parse_sql_honours_dialect():
    # The dialect argument is passed straight through to sqlglot; BigQuery-style
    # backtick-quoted identifiers must parse when the BigQuery dialect is given.
    parsed = parse_sql("SELECT col FROM `my-project.dataset.table`", dialect="bigquery")
    assert parsed is not None
    assert len(parsed) == 1


def test_neutralize_jinja_expression_becomes_single_part_identifier():
    # A ref() expression must not survive as a dotted (hard-coded-looking) reference.
    neutralized = neutralize_jinja("SELECT * FROM {{ ref('other_model') }}")
    assert "{{" not in neutralized
    assert "." not in neutralized.split("FROM", 1)[1]


def test_neutralize_jinja_drops_comments():
    neutralized = neutralize_jinja("{# a comment #}\nSELECT id FROM t")
    assert "{#" not in neutralized
    assert "comment" not in neutralized


def test_neutralize_jinja_statement_is_dropped():
    # {% ... %} renders to nothing in dbt, so it must not leave a dangling token.
    neutralized = neutralize_jinja("{% set x = 1 %}SELECT id FROM t")
    assert "{%" not in neutralized
    assert "_dbt_bouncer_jinja_" not in neutralized
    assert parse_sql(neutralized) is not None


@pytest.mark.parametrize(
    "code",
    [
        pytest.param(
            "{% set x %}WHEN a THEN 1{% endset %}SELECT {{ x }} FROM t",
            id="block_set",
        ),
        pytest.param(
            "{%- set x -%}\nWHEN a THEN 1\n{%- endset -%}\nSELECT {{ x }} FROM t",
            id="whitespace_control",
        ),
        pytest.param(
            "{% set x | trim %}WHEN a THEN 1{% endset %}SELECT 1 FROM t",
            id="filter",
        ),
        pytest.param("{% set x %} {% endset %}SELECT 1 FROM t", id="empty_body"),
        pytest.param(
            "{% set x %}-- nothing{% endset %}SELECT 1 FROM t", id="comment_only_body"
        ),
        pytest.param(
            "{% set ns.x | upper %}WHEN a THEN 1{% endset %}SELECT 1 FROM t",
            id="namespace_target_and_filter",
        ),
        pytest.param(
            "{% set x %}{% if y %}WHEN b THEN 2{% set z %}WHEN a THEN 1{% endset %}{% endif %}"
            "{% endset %}SELECT 1 FROM t",
            id="nested_tags_and_set_block",
        ),
        pytest.param(
            "SELECT id\n{% set x %}status = 'active'{% endset %}\nFROM t WHERE {{ x }}",
            id="inside_a_query",
        ),
    ],
)
def test_neutralize_jinja_set_block_is_taken_out_of_the_sql(code):
    # A block set's body is captured into its variable, not rendered in place: it
    # leaves the model's SQL whole, and follows it as a statement of its own.
    neutralized = neutralize_jinja(code)
    assert "{%" not in neutralized
    parsed = parse_sql(neutralized)
    assert parsed is not None
    assert parsed[0].find(exp.From) is not None


def test_neutralize_jinja_set_block_ends_at_its_own_endset():
    # An `{% endset %}` inside `{% raw %}` is text, not the end of the block.
    neutralized = neutralize_jinja(
        "{% set x %}{% raw %}'{% endset %}'{% endraw %}{% endset %}SELECT 1 FROM t"
    )
    parsed = parse_sql(neutralized)
    assert parsed is not None
    assert len(parsed) == 2
    assert parsed[0].find(exp.From) is not None


@pytest.mark.parametrize(
    "code",
    [
        pytest.param(
            "{% set q %}select a from raw.x minus select a from raw.y{% endset %}SELECT 1 FROM t",
            id="unparseable_query",
        ),
        pytest.param(
            "{% set q %}'unterminated{% endset %}SELECT 1 FROM t", id="untokenizable"
        ),
    ],
)
def test_neutralize_jinja_unreadable_set_block_is_returned_unchanged(code):
    # A body no form of which parses would otherwise go unchecked: callers fall
    # back to their best-effort path, as for malformed Jinja.
    assert neutralize_jinja(code) == code


@pytest.mark.parametrize(
    ("code", "wrapped"),
    [
        pytest.param(
            "{% set j %}join {{ ref('d') }} on true{% endset %}SELECT a FROM t {{ j }}",
            "SELECT 1 join",
            id="join_clause",
        ),
        pytest.param(
            "{% set f %}from {{ ref('o') }} as o{% endset %}SELECT o.a {{ f }}",
            "SELECT 1 from",
            id="from_clause_not_read_as_select_star",
        ),
        pytest.param(
            "{% set d %}CASE WHEN a THEN 1 END{% endset %}SELECT {{ d }} FROM t",
            "SELECT CASE",
            id="expression",
        ),
        pytest.param(
            "{% set d %}WHEN a THEN 1{% endset %}SELECT 1 FROM t",
            "SELECT CASE WHEN a THEN 1 END",
            id="when_arms",
        ),
    ],
)
def test_neutralize_jinja_set_block_fragment_is_wrapped(code, wrapped):
    # A fragment is still checked: it is wrapped in a SELECT that parses.
    neutralized = neutralize_jinja(code)
    assert wrapped in " ".join(neutralized.split())
    parsed = parse_sql(neutralized)
    assert parsed is not None
    assert len(parsed) == 2


def test_neutralize_jinja_set_block_trailing_line_comment_keeps_statements_apart():
    neutralized = neutralize_jinja(
        "{% set q %}select a from {{ ref('m') }} -- note{%- endset %}SELECT 1 FROM t"
    )
    parsed = parse_sql(neutralized)
    assert parsed is not None
    assert len(parsed) == 2


def test_neutralize_jinja_set_block_statement_is_kept_apart():
    # A body that parses alone (a query for run_query) stays visible to the
    # checks, as a statement of its own.
    neutralized = neutralize_jinja(
        "{% set q %}select id from {{ ref('m') }}{% endset %}SELECT 1 FROM t"
    )
    parsed = parse_sql(neutralized)
    assert parsed is not None
    assert len(parsed) == 2


@pytest.mark.parametrize(
    "code",
    [
        pytest.param("{% set a, b = 1, 2 %}SELECT {{ a }} FROM t", id="tuple_target"),
        pytest.param(
            "{% set ns.x = 1 %}SELECT {{ ns.x }} FROM t", id="namespace_target"
        ),
        pytest.param(
            "{% if y %}{% endset %}{% endif %}SELECT 1 FROM t", id="stray_endset"
        ),
    ],
)
def test_neutralize_jinja_inline_set_keeps_following_sql(code):
    neutralized = neutralize_jinja(code)
    assert "{%" not in neutralized
    assert "SELECT" in neutralized
    assert parse_sql(neutralized) is not None


def test_neutralize_jinja_unclosed_set_block_is_returned_unchanged():
    # Without `{% endset %}` the block would swallow the rest of the model, so it
    # is treated as malformed and callers fall back.
    code = "{% set x %}SELECT 1 FROM t"
    assert neutralize_jinja(code) == code


def test_neutralize_jinja_leading_config_does_not_break_parsing():
    # A leading {{ config(...) }} renders empty; it must not become an identifier.
    neutralized = neutralize_jinja(
        '{{ config(materialized="view") }}\nSELECT id FROM t'
    )
    assert "_dbt_bouncer_jinja_" not in neutralized
    assert parse_sql(neutralized) is not None


def test_neutralize_jinja_delimiter_inside_string_is_handled():
    # A `%}` inside a Jinja string must not end the statement early. The old
    # non-greedy regex truncated at the first `%}` and corrupted the SQL; the
    # jinja2 lexer closes the block at the real delimiter.
    neutralized = neutralize_jinja('{% set x = "%}" %}SELECT id FROM t')
    assert "%}" not in neutralized
    assert "_dbt_bouncer_jinja_" not in neutralized
    assert parse_sql(neutralized) is not None


def test_neutralize_jinja_nested_braces_become_single_placeholder():
    # A dict/subscript expression contains inner braces; it must collapse to one
    # placeholder rather than being split.
    neutralized = neutralize_jinja("SELECT {{ {'a': 1}['a'] }} AS c FROM t")
    assert neutralized.count("_dbt_bouncer_jinja_") == 1
    assert "{" not in neutralized
    assert parse_sql(neutralized) is not None


def test_neutralize_jinja_whitespace_control_is_dropped():
    # {%- ... -%} statements render to nothing just like {% ... %}.
    neutralized = neutralize_jinja(
        "SELECT id\n{%- if true -%} , name {%- endif -%}\nFROM t"
    )
    assert "{%" not in neutralized
    assert "_dbt_bouncer_jinja_" not in neutralized
    assert parse_sql(neutralized) is not None


def test_neutralize_jinja_malformed_input_does_not_raise():
    # Unclosed Jinja must degrade gracefully (return a string, no exception) so
    # parse_sql can fail and callers hit their best-effort fallback.
    neutralized = neutralize_jinja("SELECT {{ x FROM t")
    assert isinstance(neutralized, str)


def test_neutralize_jinja_unlexable_input_is_returned_unchanged():
    # Jinja the lexer cannot tokenize at all (an unterminated ``{# ... #}``
    # comment raises ``TemplateSyntaxError``) hits the documented fallback: the
    # input is returned unchanged so parse_sql fails and callers fall back.
    code = "SELECT {# unterminated comment"
    assert neutralize_jinja(code) == code


# Reject identifiers the parser treats as reserved words (e.g. `qualify`, `ilike`).
_SQL_IDENT = st.from_regex(r"[a-z][a-z0-9_]{0,12}", fullmatch=True).filter(
    lambda s: (
        parse_sql(f"SELECT {s} FROM t")  # ruff: ignore[hardcoded-sql-expression] - parse probe, not a query
        is not None
    )
)

_JINJA_EXPR = st.one_of(
    _SQL_IDENT.map(lambda c: f"{{{{ {c} }}}}"),
    _SQL_IDENT.map(lambda c: f"{{{{ my_macro('{c}') }}}}"),
    _SQL_IDENT.map(lambda c: f"{{{{ {{'{c}': 1}}['{c}'] }}}}"),
)


@st.composite
def _templated_sql_strategy(draw: st.DrawFn) -> str:
    parts: list[str] = []
    if draw(st.booleans()):
        mat = draw(
            st.sampled_from(
                [
                    "dynamic_table",
                    "ephemeral",
                    "incremental",
                    "materialized_view",
                    "table",
                    "view",
                ]
            )
        )
        parts.append(f'{{{{ config(materialized="{mat}") }}}}')
    if draw(st.booleans()):
        comment_body = draw(
            st.text(
                alphabet=st.characters(blacklist_characters="{#}%\r\n"),
                max_size=25,
            )
        )
        parts.append(f"{{# {comment_body} #}}")
    if draw(st.booleans()):
        tricky_lit = draw(st.sampled_from(["plain", "%}", "}}", "{%", "{{"]))
        parts.append(f'{{% set x = "{tricky_lit}" %}}')

    cols = draw(
        st.lists(
            st.one_of(_SQL_IDENT, _JINJA_EXPR),
            min_size=1,
            max_size=4,
        )
    )
    select_clause = "SELECT " + ", ".join(cols)
    if draw(st.booleans()):
        extra_col = draw(_SQL_IDENT)
        select_clause += f"\n{{%- if true -%}} , {extra_col} {{%- endif -%}}"

    model_ref = draw(_SQL_IDENT)
    rel_expr = draw(
        st.sampled_from(
            [
                f"{{{{ ref('{model_ref}') }}}}",
                f"{{{{ source('raw', '{model_ref}') }}}}",
            ]
        )
    )
    parts.append(f"{select_clause}\nFROM {rel_expr}")
    return "\n".join(parts)


class TestNeutralizeJinjaProperties:
    """Property-based tests for Jinja neutralization."""

    @settings(max_examples=50)
    @given(st.text(alphabet=st.characters(blacklist_characters="{}%#\r\n")))
    def test_identity_on_clean_sql(self, sql: str):
        """Clean SQL without Jinja constructs or newlines is unchanged."""
        assert neutralize_jinja(sql) == sql

    @settings(max_examples=100)
    @given(st.text())
    def test_never_crashes_on_arbitrary_fuzzed_text(self, text: str):
        """neutralize_jinja must never raise unhandled exceptions and is idempotent."""
        result = neutralize_jinja(text)
        assert isinstance(result, str)
        assert neutralize_jinja(result) == result

    @pytest.mark.parametrize(
        ("code", "expected"),
        [
            pytest.param("select 1\n", "select 1\n", id="one_trailing_newline"),
            pytest.param("select 1\n\n", "select 1\n\n", id="two_trailing_newlines"),
            pytest.param("\n\n", "\n\n", id="only_newlines"),
            pytest.param("\r\r", "\n\n", id="carriage_returns"),
            pytest.param("select 1\r\n", "select 1\n", id="crlf"),
            pytest.param(
                "{{ ref('a') }}\n", "_dbt_bouncer_jinja_1\n", id="after_jinja"
            ),
        ],
    )
    def test_trailing_newlines_are_kept(self, code: str, expected: str):
        """The lexer's default would drop one trailing newline on every pass."""
        assert neutralize_jinja(code) == expected
        assert neutralize_jinja(expected) == expected

    @settings(max_examples=50)
    @given(sql=_templated_sql_strategy())
    def test_templated_sql_neutralizes_delimiters_and_parses(self, sql: str):
        """Well-formed Jinja SQL has all delimiters stripped and parses into an AST."""
        neutralized = neutralize_jinja(sql)
        for delimiter in ("{{", "}}", "{%", "%}", "{#", "#}"):
            assert delimiter not in neutralized
        assert neutralize_jinja(neutralized) == neutralized

        parsed = parse_sql(neutralized)
        assert parsed is not None
        assert len(parsed) == 1
        assert parse_sql(neutralized) is parsed
