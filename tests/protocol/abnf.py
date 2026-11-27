"""A small ABNF (RFC 5234 + RFC 7405) to Python regex translator, so that
docs/keys.abnf is executable rather than prose.

Supports the subset the grammar uses: rules (with continuation lines), comments,
alternation "/", concatenation, groups "( )", options "[ ]", repetition
("*", "1*", "n", "n*m"), case-sensitive %s"..." and case-insensitive "..."
literals, and %x values and ranges. Prose values are not supported. ABNF is not
recursive here, so every rule inlines into one regex.
"""

from __future__ import annotations

import re
from functools import cache
from pathlib import Path

GRAMMAR = Path(__file__).resolve().parents[2] / "docs" / "keys.abnf"

_TOKEN = re.compile(
    r"""
    \s+ | ;[^\n]*
  | (?P<rep>\d*\*\d*|\d+)
  | (?P<cs>%s"[^"]*")
  | (?P<ci>"[^"]*")
  | (?P<num>%x[0-9A-Fa-f]+(?:-[0-9A-Fa-f]+|(?:\.[0-9A-Fa-f]+)+)?)
  | (?P<name>[A-Za-z][A-Za-z0-9-]*)
  | (?P<op>[/()\[\]])
""",
    re.VERBOSE,
)


def _rules(text: str) -> dict[str, str]:
    rules: dict[str, str] = {}
    current = None
    for line in text.splitlines():
        stripped = line.split(";", 1)[0] if not line.lstrip().startswith(";") else ""
        if not stripped.strip():
            continue
        if not line[0].isspace():
            name, _, body = stripped.partition("=")
            current = name.strip()
            rules[current] = body
        else:
            assert current is not None
            rules[current] += " " + stripped
    return rules


def _tokens(body: str) -> list[tuple[str, str]]:
    out, pos = [], 0
    while pos < len(body):
        m = _TOKEN.match(body, pos)
        if m is None:
            raise ValueError(f"cannot parse ABNF near {body[pos : pos + 20]!r}")
        pos = m.end()
        if m.lastgroup:
            out.append((m.lastgroup, m.group(m.lastgroup)))
    return out


def _char(cp: int) -> str:
    return re.escape(chr(cp)) if cp > 0x20 else f"\\x{cp:02x}"


class _Translator:
    def __init__(self, rules: dict[str, str]) -> None:
        self.rules = rules
        self.memo: dict[str, str] = {}

    def rule(self, name: str, stack: tuple = ()) -> str:
        if name in stack:
            raise ValueError(f"recursive rule {name}")
        if name not in self.memo:
            if name not in self.rules:
                raise ValueError(f"undefined rule {name}")
            self.tokens, self.i, self.stack = _tokens(self.rules[name]), 0, (*stack, name)
            saved = (self.tokens, self.i, self.stack)
            self.memo[name] = "(?:" + self._alternation() + ")"
            self.tokens, self.i, self.stack = saved
        return self.memo[name]

    def _peek(self) -> tuple[str, str] | None:
        return self.tokens[self.i] if self.i < len(self.tokens) else None

    def _alternation(self) -> str:
        parts = [self._concatenation()]
        while self._peek() == ("op", "/"):
            self.i += 1
            parts.append(self._concatenation())
        return "|".join(parts)

    def _concatenation(self) -> str:
        parts = []
        while (t := self._peek()) is not None and t not in (("op", "/"), ("op", ")"), ("op", "]")):
            parts.append(self._repetition())
        return "".join(parts)

    def _repetition(self) -> str:
        token = self._peek()
        assert token is not None
        kind, val = token
        quant = ""
        if kind == "rep":
            self.i += 1
            if "*" in val:
                lo, hi = val.split("*")
                quant = "{" + (lo or "0") + "," + hi + "}"
            else:
                quant = "{" + val + "}"
        return "(?:" + self._element() + ")" + quant

    def _element(self) -> str:
        kind, val = self.tokens[self.i]
        self.i += 1
        if kind == "op" and val == "(":
            inner = self._alternation()
            self.i += 1  # ")"
            return "(?:" + inner + ")"
        if kind == "op" and val == "[":
            inner = self._alternation()
            self.i += 1  # "]"
            return "(?:" + inner + ")?"
        if kind == "cs":
            return re.escape(val[3:-1])
        if kind == "ci":
            return "(?i:" + re.escape(val[1:-1]) + ")"
        if kind == "num":
            body = val[2:]
            if "-" in body:
                lo, hi = (int(x, 16) for x in body.split("-"))
                return f"[{_char(lo)}-{_char(hi)}]"
            return "".join(_char(int(x, 16)) for x in body.split("."))
        if kind == "name":
            saved = (self.tokens, self.i, self.stack)
            out = self.rule(val, self.stack)
            self.tokens, self.i, self.stack = saved
            return out
        raise ValueError(f"unexpected {val!r}")


@cache
def compile_rule(name: str, path: Path = GRAMMAR) -> re.Pattern[str]:
    """A compiled full-match regex for one rule of an ABNF file."""
    rules = _rules(path.read_text())
    return re.compile(_Translator(rules).rule(name), re.DOTALL)


def matches(rule: str, text: str) -> bool:
    return compile_rule(rule).fullmatch(text) is not None
