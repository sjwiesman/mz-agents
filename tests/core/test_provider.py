"""Check the choice of a handler and the meaning of its end against provider.json. No handler runs."""

import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
from google.protobuf.json_format import ParseDict

from mz_workflows_contracts.application import Names
from mz_workflows_contracts.application_pb2 import Application
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_core.provider import Command, Invalid, Raised, Returned, TimedOut, assigned, command, outcome

CASES = json.loads(Path(__file__).with_name("provider.json").read_text(encoding="utf-8"))
NAMES = Names.of(ParseDict(CASES["application"], Application()))
EVENTS: dict[str, Any] = {"returned": Returned, "invalid": Invalid, "timedout": TimedOut, "raised": Raised}


def test_imports_nothing_from_an_sdk():
    code = (
        "import sys, mz_workflows_core.provider\n"
        "names = {name.partition('.')[0] for name in sys.modules}\n"
        "print(sorted(names & {'mz_workflows', 'mz_workflows_runtime', 'pydantic', 'greenlet', 'websockets'}))"
    )
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert done.stdout.strip() == "[]"


@pytest.mark.parametrize("case", CASES["commands"].values(), ids=CASES["commands"])
def test_commands(case):
    frame = ParseDict(case["frame"], pb.Frame())
    if "error" in case:
        with pytest.raises(ProtocolError) as caught:
            command(NAMES, frame)
        assert str(caught.value) == case["error"]
    else:
        assert command(NAMES, frame) == Command(**case["gives"])


@pytest.mark.parametrize("case", CASES["outcomes"].values(), ids=CASES["outcomes"])
def test_outcomes(case):
    [(name, fields)] = case["event"].items()
    event = EVENTS[name](**fields)
    if "error" in case:
        with pytest.raises(ProtocolError) as caught:
            outcome(case["kind"], event)
        assert str(caught.value) == case["error"]
    else:
        assert outcome(case["kind"], event) == ParseDict(case["gives"], pb.Outcome())


@pytest.mark.parametrize("kind", ["invoke", "act", "observe", "inquire"])
def test_a_job_has_an_assignment(kind):
    frame = ParseDict({"id": "op", "assignment": {"slot": 1, "epoch": 3}, kind: {}}, pb.Frame())
    assert assigned(frame.SerializeToString()) == frame
    for slot, epoch in ((0, 3), (1, 0), (1, -1)):
        frame.assignment.CopyFrom(pb.AssignmentId(slot=slot, epoch=epoch))
        with pytest.raises(ProtocolError, match="invalid assignment"):
            assigned(frame.SerializeToString())


def test_only_a_request_starts_a_job():
    pin = pb.AssignmentId(slot=1, epoch=3)
    with pytest.raises(ProtocolError, match="unexpected message"):
        assigned(pb.Frame(assignment=pin, values=pb.Values()).SerializeToString())
    with pytest.raises(ProtocolError, match="binary"):
        assigned("text")
