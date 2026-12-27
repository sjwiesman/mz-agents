"""Each step crosses a host boundary. No language has to keep a live planner."""

import json
import os
import subprocess
import sys
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from mz_workflows_contracts.values import dumps
from mz_workflows_host import _native

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests/conformance"
type Plan = Callable[[bytes], bytes]


@pytest.fixture(scope="module")
def plans(engines) -> Iterator[list[Plan]]:
    hosts = [*(engine.plan for engine in engines), _native.plan]
    if not os.environ.get("MZ_PLAN_HOSTS"):
        yield hosts
        return

    # MZ_PLAN_HOSTS adds the FFM entry point, which needs a JDK and the release library.
    classes, libs = subprocess.check_output(["bash", "sdk-java/build.sh"], cwd=ROOT, text=True).splitlines()
    library = ROOT / "sdk-core/target/release"
    suffix = "dylib" if sys.platform == "darwin" else "so"
    command = [
        "java",
        "--enable-native-access=ALL-UNNAMED",
        f"-Dcom.materialize.workflows.library={library}/libmz_sdk_ffi.{suffix}",
        "-cp",
        f"sdk-java/build/tests/test:{classes}/api:{libs}/*",
        "com.materialize.workflows.PlanBridge",
    ]
    with subprocess.Popen(command, cwd=ROOT, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as bridge:

        def java(request: bytes) -> bytes:
            assert bridge.stdin and bridge.stdout
            bridge.stdin.write(request + b"\n")
            bridge.stdin.flush()
            return bridge.stdout.readline().rstrip(b"\n")

        yield [*hosts, java]
        assert bridge.stdin
        bridge.stdin.close()
    assert bridge.returncode == 0


def cases():
    for machine, name in (("loop", "loops"), ("saga", "saga"), ("agent", "agent")):
        for title, steps in json.loads((FIXTURES / (name + ".json")).read_text()).items():
            yield pytest.param(machine, steps, id=f"{machine}: {title}")


def plain(value: Any) -> Any:
    """The fixtures omit unfilled fields of a record."""
    if isinstance(value, dict):
        return {name: plain(item) for name, item in value.items() if item is not None}
    if isinstance(value, list):
        return [plain(item) for item in value]
    return value


@pytest.mark.parametrize(("machine", "steps"), list(cases()))
def test_replay(plans: list[Plan], machine, steps):
    state = None
    for index, step in enumerate(steps):
        event = {name: value for name, value in step.items() if name not in ("gives", "error")}
        request = dumps(dict(machine=machine, state=state, event=event)).encode()
        replies = [plan(request) for plan in plans]
        assert len(set(replies)) == 1
        reply = json.loads(replies[index % len(replies)])
        if "error" in step:
            (reason,) = step["error"].values()
            assert reply == {"error": reason}, event
        else:
            assert set(reply) == {"state", "next"}, (event, reply)
            assert dumps(plain(reply["next"])) == dumps(step.get("gives")), event
            state = reply["state"]


@pytest.mark.parametrize(
    "bad", [b"", b"{}", b"\xff", b'{"machine":"saga","machine":"loop","state":null,"event":{"start":{}}}']
)
def test_bad_request(engines, bad):
    first, second = (engine.plan(bad) for engine in engines)
    assert first == second and json.loads(first)["error"]
