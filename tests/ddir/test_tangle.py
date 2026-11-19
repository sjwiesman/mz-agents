"""The literate engine source: `tangle` keeps the program and its line numbers. Needs no server."""

from importlib.resources import files

from mz_agents.ddir.codec import Names
from mz_agents.ddir.engine import SOURCE, program, tangle


def test_tangle_keeps_ddp_blocks_on_their_lines() -> None:
    source = "# Title\n\nprose\n\n```ddp\nlet a = b;\n```\n\n```text\nlet not = code;\n```\n"
    assert tangle(source).split("\n") == ["", "", "", "", "", "let a = b;", "", "", "", "", "", ""]


def test_the_engine_source_tangles_to_a_program() -> None:
    source = files("mz_agents.ddir").joinpath(SOURCE).read_text()
    text = program(Names())
    assert len(text.split("\n")) == len(source.split("\n"))
    code = [line for line in text.split("\n") if line]
    assert code[0].startswith("let workflows = input")
    assert not any(line.startswith(("#", "|", "- ", "```")) for line in code)
    assert "@" not in text  # Every placeholder is filled in.
    for output in ("cases", "current", "due", "eligible", "admitted", "sealing", "sealed"):
        assert f'output "{output}" =' in text
