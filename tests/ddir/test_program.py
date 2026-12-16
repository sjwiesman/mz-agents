"""Contracts between Python, the DDP declarations and the planner."""

import re
import subprocess

import pytest

from mz_workflows.ddir.admission import Leg, Proposal
from mz_workflows.ddir.engine import INPUTS, PROGRAM, Edge, Node, Question, Read
from mz_workflows.ddir.providers import Intent, Offer, Price, Record, Request
from mz_workflows.ddir.server import RESOLVER, binary


def test_inputs():
    # Every input must be sealed, including inputs with no rows this epoch.
    assert sorted(re.findall(r'\binput "(\w+)"', PROGRAM)) == list(INPUTS)


@pytest.mark.parametrize("record", [Question, Node, Read, Edge, Leg, Proposal, Intent, Offer, Price, Record, Request])
def test_field_order(record):
    fields = PROGRAM.split(f"struct {record.__name__} = {{", 1)[1].split("}", 1)[0]
    assert tuple(re.findall(r"(\w+)\s*:", fields)) == record._fields


@pytest.mark.parametrize("program", [RESOLVER, PROGRAM], ids=["resolver", "workflow"])
def test_round_trip(program, tmp_path):
    planner = binary().with_name("ddir-plan")
    if not planner.exists():
        pytest.skip("build ddir-plan alongside ddir_server")
    path = tmp_path / "mw.ddp"
    path.write_text(program)
    subprocess.run(
        [planner, "--passes", "all", "--emit-ddp", "--check-roundtrip", path], check=True, stdout=subprocess.DEVNULL
    )
