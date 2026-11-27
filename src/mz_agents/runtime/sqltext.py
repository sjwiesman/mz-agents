"""Small helpers for generating and splitting SQL text."""

from __future__ import annotations

import re

_IDENT = re.compile(r"^[a-z_][a-z0-9_$]*$")

# Words that cannot be a bare column or relation name.
_RESERVED = frozenset(
    [
        "all",
        "analyse",
        "analyze",
        "and",
        "any",
        "array",
        "as",
        "asc",
        "asymmetric",
        "both",
        "case",
        "cast",
        "check",
        "collate",
        "column",
        "constraint",
        "create",
        "current_catalog",
        "current_date",
        "current_role",
        "current_time",
        "current_timestamp",
        "current_user",
        "default",
        "deferrable",
        "desc",
        "distinct",
        "do",
        "else",
        "end",
        "except",
        "false",
        "fetch",
        "for",
        "foreign",
        "from",
        "grant",
        "group",
        "having",
        "in",
        "initially",
        "intersect",
        "into",
        "lateral",
        "leading",
        "limit",
        "localtime",
        "localtimestamp",
        "not",
        "null",
        "offset",
        "on",
        "only",
        "or",
        "order",
        "placing",
        "primary",
        "references",
        "returning",
        "select",
        "session_user",
        "some",
        "symmetric",
        "table",
        "then",
        "to",
        "trailing",
        "true",
        "union",
        "unique",
        "user",
        "using",
        "variadic",
        "when",
        "where",
        "window",
        "with",
    ]
)


def lit(s: str) -> str:
    """A SQL string literal."""
    return "'" + s.replace("'", "''") + "'"


def ident(name: str) -> str:
    """A SQL identifier, quoted only when it has to be."""
    return name if _IDENT.match(name) and name not in _RESERVED else '"' + name.replace('"', '""') + '"'


def column(name: str) -> str:
    """A column reference in an expression. Always quoted: a column may be named by a keyword that is
    no identifier unquoted there, such as `options`. A lower-case name means the same quoted."""
    return ident(name) if name != name.lower() else '"' + name.replace('"', '""') + '"'


def relation(name: str) -> str:
    """A possibly qualified relation name from a manifest, such as `support.orders`.

    Each dot-separated part is quoted if needed. Names containing dots inside a
    single part are not supported.
    """
    return ".".join(ident(p) for p in name.split("."))


def esc(expr: str) -> str:
    """Wraps a SQL text expression in the key-component escaping, which percent-encodes `%`, `/` and `|`.
    Must match mz_agents.protocol.keys.escape."""
    return f"replace(replace(replace(({expr}), '%', '%25'), '/', '%2F'), '|', '%7C')"


def statements(sql: str) -> list[str]:
    """Splits SQL text into statements.

    Strips `--` comments and splits on `;`, without parsing string literals. The engine SQL files contain
    neither inside a literal. Nothing checks generated literals, so a manifest name containing `--` or `;`
    would be split wrongly.
    """
    sql = re.sub(r"--[^\n]*", "", sql)
    return [s.strip() for s in sql.split(";") if s.strip()]
