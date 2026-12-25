"""What happens to a response that the core cannot read. No network and no key."""

import pytest

from mz_workflows import Measured
from mz_workflows.agents.model import Reply
from mz_workflows.agents.provider import ProviderTurn

pytest.importorskip("anthropic")

from anthropic.types import Message


def message(stop: str, value: int) -> Message:
    return Message.model_validate(
        {
            "id": "m",
            "type": "message",
            "role": "assistant",
            "model": "claude-opus-5-6",
            "content": [{"type": "tool_use", "id": "t1", "name": "look", "input": {"n": value}}],
            "stop_reason": stop,
            "stop_sequence": None,
            "usage": {"input_tokens": 5, "output_tokens": 7},
        }
    )


@pytest.mark.parametrize("stop, stopped", [("tool_use", "schema"), ("max_tokens", "truncated")])
def test_an_integer_that_is_too_long_stops_the_turn_and_keeps_its_usage(stop, stopped):
    turn = ProviderTurn("anthropic", "claude-opus-5-6", "medium", 100).read(message(stop, 2**63), "content")
    assert isinstance(turn, Measured) and turn.units == 12
    assert isinstance(turn.value, Reply) and turn.value.stopped == stopped
    assert turn.value.detail and not turn.value.calls and turn.value.raw is None
