"""SQL parsing helpers built on sqlglot, shared by SQL-structural checks.

These helpers let checks analyse a model's SQL via sqlglot's abstract syntax
tree instead of regular expressions. Model ``raw_code`` contains un-rendered
Jinja (``{{ ref(...) }}``, ``{% ... %}``) which is not valid SQL, so
:func:`neutralize_jinja` replaces those constructs with placeholders before
parsing. :func:`parse_sql` returns ``None`` when parsing fails, allowing callers
to fall back to a best-effort approach.
"""

from __future__ import annotations

import re
from functools import lru_cache
from typing import TYPE_CHECKING, cast

if TYPE_CHECKING:
    from jinja2 import Environment
    from sqlglot import exp

# ``JINJA_COMMENT_PATTERN`` stays public so the regex-fallback path in
# ``checks.manifest.models.code`` can reuse the same definition of a Jinja
# comment. Jinja in a model's ``raw_code`` is otherwise neutralized structurally
# by :func:`neutralize_jinja`, which walks jinja2's own token stream rather than
# matching regexes against a delimited language.
JINJA_COMMENT_PATTERN = re.compile(r"\{#.*?#\}", re.DOTALL)


@lru_cache(maxsize=1)
def _get_jinja_lexer_environment() -> Environment:
    """Build the Jinja environment used to lex model SQL.

    Deferred and cached: jinja2 adds ~25ms to import time. Lexing is
    tag-agnostic, so - unlike ``check_macros``, which *parses* macros and needs
    dbt's custom tags registered - no extensions are required to tokenize
    ``{% materialization %}`` and friends.

    Returns:
        Environment: A Jinja environment used only for its lexer.

    """
    from jinja2 import Environment

    # ``autoescape`` only affects rendering, and this environment is used solely
    # for its lexer (``.lex``), so it has no functional effect here. It is kept
    # as a defensive default to satisfy bandit's B701 (jinja2_autoescape_false),
    # matching ``check_macros`` which builds its environment the same way.
    # ``keep_trailing_newline``: by default the lexer drops one trailing newline,
    # so each pass of :func:`neutralize_jinja` would remove one more and it would
    # not be idempotent (``"select 1\n"`` -> ``"select 1"``).
    return Environment(autoescape=True, keep_trailing_newline=True)


@lru_cache(maxsize=2048)
def neutralize_jinja(code: str) -> str:
    """Replace Jinja constructs so the SQL is more likely to parse.

    Walks jinja2's own lexer, so delimiters inside strings
    (``{% set x = "%}" %}``), nested braces (``{{ {'a': 1}['a'] }}``) and
    whitespace control (``{%- ... -%}``) are handled correctly. Constructs that
    render to nothing (comments ``{# ... #}``, statements ``{% ... %}`` such as
    ``set``/``if``/``for``, and ``{{ config(...) }}``) become whitespace, while
    every other ``{{ ... }}`` expression becomes a unique single-part
    identifier - so ``{{ ref('x') }}`` never survives as a dotted
    (hard-coded-looking) reference and the surrounding SQL stays structurally
    valid where possible. A block assignment (``{% set x %}...{% endset %}``)
    captures its body into the variable rather than rendering it in place, so
    the body is taken out of the surrounding SQL (where a fragment such as a
    ``CASE`` expression would stop the whole model from parsing) and added after
    it as a statement of its own, so the checks still see it (see
    :func:`_set_block_statement`).

    Malformed Jinja that the lexer cannot tokenize, a block assignment never
    closed by ``{% endset %}``, or one whose body no form of
    :func:`_set_block_statement` parses, is returned unchanged, so
    :func:`parse_sql` fails and callers fall back to their best-effort path.

    Returns:
        The input string with Jinja constructs neutralized.

    """
    from jinja2.exceptions import TemplateSyntaxError
    from jinja2.lexer import (
        TOKEN_BLOCK_BEGIN,
        TOKEN_BLOCK_END,
        TOKEN_COMMENT,
        TOKEN_DATA,
        TOKEN_NAME,
        TOKEN_VARIABLE_BEGIN,
        TOKEN_VARIABLE_END,
        TOKEN_WHITESPACE,
    )

    environment = _get_jinja_lexer_environment()
    try:
        tokens = list(environment.lex(code))
    except TemplateSyntaxError:
        return code

    parts: list[str] = []
    n = 0
    in_variable = False
    variable_first_name: str | None = None
    # The tokens of the ``{% ... %}`` tag being read (whitespace left out), and
    # the output of each block assignment (``{% set x %}`` without ``=``) open
    # around the current token, innermost last.
    block_tag: list[tuple[str, str]] | None = None
    set_block_bodies: list[list[str]] = []
    # The statements made of the block assignments' bodies, added after the SQL.
    lifted_statements: list[str] = []
    for _lineno, token_type, value in tokens:
        if block_tag is not None and token_type != TOKEN_BLOCK_END:
            if token_type != TOKEN_WHITESPACE:
                block_tag.append((token_type, value))
        elif token_type == TOKEN_BLOCK_BEGIN:
            block_tag = []
        elif token_type == TOKEN_BLOCK_END:
            tag = block_tag or []
            block_tag = None
            if _is_set_block(tag):
                set_block_bodies.append(parts)
                parts = []
            elif set_block_bodies and tag[:1] == [(TOKEN_NAME, "endset")]:
                statement = _set_block_statement("".join(parts))
                if statement is None:
                    return code
                parts = set_block_bodies.pop()
                if statement:
                    lifted_statements.append(statement)
            # ``{% ... %}`` statements (set/if/for/...) render to nothing.
            parts.append(" ")
        elif token_type == TOKEN_DATA:
            parts.append(value)
        elif token_type == TOKEN_VARIABLE_BEGIN:
            in_variable = True
            variable_first_name = None
        elif token_type == TOKEN_VARIABLE_END:
            if variable_first_name == "config":
                # ``{{ config(...) }}`` renders to nothing; dropping it (rather
                # than placeholdering) keeps a leading config from becoming a
                # bare identifier that would break parsing.
                parts.append(" ")
            else:
                n += 1
                parts.append(f"_dbt_bouncer_jinja_{n}")
            in_variable = False
        elif token_type == TOKEN_COMMENT:
            # ``{# ... #}`` comments render to nothing.
            parts.append(" ")
        elif in_variable and variable_first_name is None and token_type == TOKEN_NAME:
            variable_first_name = value

    if set_block_bodies:
        # An unclosed block assignment would swallow the rest of the model;
        # treat it as malformed, as the lexer's own errors are.
        return code
    # Each statement starts on a line of its own, so a trailing ``--`` comment
    # in the SQL before it cannot swallow its ``;``.
    return "".join(parts) + "".join(
        f"\n;{statement}\n" for statement in lifted_statements
    )


# A block assignment's body as a statement: itself when it is one, else
# wrapped, as a clause (``FROM``/``JOIN``/``WHERE``/``UNION``) or an expression.
# A clause after a FROM-less SELECT (FROM, WHERE, UNION), an expression or a
# list of them, a CASE expression's WHEN arms, then a clause after a FROM (a
# JOIN). The FROM wrapper comes last: a list of values after it reads as a
# comma join.
_SET_BLOCK_WRAPPERS = (
    "SELECT 1 {}",
    "SELECT {}",
    "SELECT CASE {} END",
    "SELECT 1 FROM _dbt_bouncer_set_block {}",
)


def _set_block_statement(body: str) -> str | None:
    """Turn a block assignment's neutralized body into a statement the checks can parse.

    A body that is a statement of its own (a query passed to ``run_query``) is
    kept as it is; a fragment (a ``JOIN`` or ``WHERE`` clause, a ``CASE``
    expression) is wrapped in the first ``SELECT`` that parses, so the tables
    and joins in it are still checked, and the wrapper adds none of its own.

    Args:
        body: The body, Jinja already neutralized.

    Returns:
        str | None: The statement; ``""`` when the body holds no SQL (blank,
        or comments only); ``None`` when no form of it parses.

    """
    from sqlglot import exp
    from sqlglot.errors import SqlglotError
    from sqlglot.tokens import Tokenizer, TokenType

    try:
        tokens = Tokenizer().tokenize(body)
    except SqlglotError:
        return None
    if not tokens:
        return ""
    first = next(
        (t.token_type for t in tokens if t.token_type != TokenType.L_PAREN), None
    )
    # sqlglot reads ``FROM x`` and ``TABLE x`` alone as ``SELECT * FROM x``.
    if first not in {TokenType.FROM, TokenType.TABLE}:
        parsed = parse_sql(body)
        if parsed and all(
            isinstance(statement, (exp.Query, exp.DDL, exp.DML)) for statement in parsed
        ):
            return body
    for wrapper in _SET_BLOCK_WRAPPERS:
        wrapped = wrapper.format(body)
        if parse_sql(wrapped):
            return wrapped
    return None


def _is_set_block(tag: list[tuple[str, str]]) -> bool:
    """Whether a ``{% ... %}`` tag's tokens open a block assignment.

    Jinja reads ``set``, then the assignment target (a name, a namespace
    attribute ``ns.x`` or a tuple ``a, b``), and the assignment is inline when
    the next token is ``=``; otherwise (``{% set x %}``, ``{% set x | upper %}``)
    it is a block ending at ``{% endset %}``.

    Args:
        tag: The tag's ``(token_type, value)`` pairs, delimiters excluded.

    Returns:
        bool: True for a block assignment.

    """
    from jinja2.lexer import TOKEN_NAME, TOKEN_OPERATOR

    if tag[:1] != [(TOKEN_NAME, "set")]:
        return False
    for token_type, value in tag[1:]:
        if token_type == TOKEN_OPERATOR and value not in {".", ",", "(", ")"}:
            return value != "="
    return True


@lru_cache(maxsize=2048)
def parse_sql(
    code: str, dialect: str | None = None
) -> tuple[exp.Expression, ...] | None:
    """Parse SQL into a tuple of statement ASTs, or ``None`` if it cannot be parsed.

    Results are cached so that SQL parsed by one check is reused by another. The
    returned expressions are shared across callers and must be treated as
    **read-only** - do not mutate the cached AST.

    Args:
        code: The SQL to parse. May contain SQL comments (handled natively by
            sqlglot) but not un-rendered Jinja (neutralize it first).
        dialect: Optional sqlglot dialect. ``None`` parses dialect-agnostically.

    Returns:
        A tuple of parsed statement expressions (empty if ``code`` is blank), or
        ``None`` if sqlglot could not parse the input.

    """
    if not code or not code.strip():
        return ()

    # Deferred like the jinja2 import above: sqlglot costs ~65ms to import, and
    # only the three AST-based checks in ``checks.manifest.models.code`` ever
    # reach this function.
    import sqlglot
    from sqlglot.errors import SqlglotError

    try:
        return cast(
            "tuple[exp.Expression, ...]",
            tuple(e for e in sqlglot.parse(code, dialect=dialect) if e is not None),
        )
    except SqlglotError:
        # SqlglotError is the base of every sqlglot parse/tokenize error, so this
        # catches all parse failures (ParseError, TokenError, ...) while letting
        # genuinely unexpected errors (e.g. MemoryError, RecursionError) surface.
        return None
