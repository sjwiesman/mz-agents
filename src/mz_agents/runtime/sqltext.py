"""Small helpers for generating and splitting SQL text."""

from __future__ import annotations

import re

_IDENT = re.compile(r"^[a-z_][a-z0-9_$]*$")


def lit(s: str) -> str:
    """A SQL string literal."""
    return "'" + s.replace("'", "''") + "'"


def ident(name: str) -> str:
    """A SQL identifier, quoted only when it has to be."""
    return name if _IDENT.match(name) else '"' + name.replace('"', '""') + '"'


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
