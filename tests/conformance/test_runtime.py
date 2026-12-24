"""Check what the runtime makes of an artifact and of the rules that a worker sends."""

import re
from typing import Any

import pytest

from mz_workflows_contracts import dumps
from mz_workflows_runtime.deployment import load, registration
from tests.conformance.replay import fixture, plain, replay
from tests.contracts.vectors import fixture as contract

ARTIFACT = contract("vectors")["application"]
DEPLOYED = load(bytes.fromhex(ARTIFACT["bytes"]))


def test_registration():
    assert DEPLOYED.fingerprint == ARTIFACT["id"]
    rows: list[Any] = []
    for name, update in registration(DEPLOYED):
        assert (update.diff, update.time) == (1, 0)
        value = plain(update.value)
        if name == "nonce":
            # Each installation draws its own.
            [nonce, prefix] = value
            assert re.fullmatch("[0-9a-f]{32}", nonce)
            value = ["$nonce", prefix]
        rows.append([name, plain(update.key), value])
    # All rows arrive at one timestamp, so their order means nothing.
    assert sorted(map(dumps, rows)) == sorted(map(dumps, fixture("registration")))


@pytest.mark.parametrize("steps", fixture("policies").values(), ids=fixture("policies"))
def test_policies(steps):
    replay(steps, machine=DEPLOYED.compiler)
