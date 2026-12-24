"""Check the portable core against the vectors. This needs no SDK and no runtime."""

from typing import Any

import pytest
from google.protobuf.json_format import ParseDict

from mz_workflows_contracts import check_application
from mz_workflows_contracts.application import Names
from mz_workflows_contracts.application_pb2 import Application
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_core import tools
from mz_workflows_core.agent import Conversation, Limits, State
from mz_workflows_core.batch import Batch
from mz_workflows_core.invocation import Invocation
from mz_workflows_core.loops import Walk
from mz_workflows_core.saga import Saga
from tests.conformance.replay import fixture, replay
from tests.contracts.vectors import application
from tests.protocol import fixtures, vectors

APP = application()
APP.MergeFrom(ParseDict(fixture("application"), Application()))
NAMES = Names.of(APP)


def invocation(**options: Any) -> tuple[Any, Any]:
    core = Invocation(NAMES, **options)
    return core, core.root


def walk(**options: Any) -> tuple[Any, Any]:
    loop = Walk(**options)
    return loop, loop.next


def saga() -> tuple[Any, Any]:
    core = Saga()
    return core, core.next


def conversation(**limits: int) -> tuple[Any, Any]:
    return Conversation(Limits(**limits), State()), None


STARTS = {"invocation": invocation, "tools": invocation, "loops": walk, "saga": saga, "agent": conversation}
CASES = [
    pytest.param(start, steps, id=f"{suite}: {name}")
    for suite, start in STARTS.items()
    for name, steps in fixture(suite).items()
]


def test_the_application_is_valid():
    check_application(APP)


@pytest.mark.parametrize(("start", "steps"), CASES)
def test_commands(start, steps):
    replay(steps, start=start)


def test_keys():
    replay(fixture("keys"), machine=tools)


@pytest.mark.parametrize("case", fixture("batches").values(), ids=fixture("batches"))
def test_batches(case):
    batch = Batch()

    def emit():
        for count, length in case["facts"]:
            for _ in range(count):
                batch.emit(pb.Fact(end=pb.End(result="x" * length)))

    if "error" in case:
        with pytest.raises(ProtocolError) as caught:
            emit()
        assert {"protocol": str(caught.value)} == case["error"]
        return
    emit()
    batch.flush()
    assert [[part.first, len(part.facts)] for part in batch.ready] == case["batches"]


def test_the_protocol_fixtures_are_current():
    assert fixtures.frames() == fixtures.OUT.read_text(encoding="utf-8")
    assert vectors.vectors() == vectors.OUT.read_text(encoding="utf-8")
