"""`mz-workflows serve --workers`: how many workers `auto` starts, and a supervisor's workers against a real
listener."""

from __future__ import annotations

import asyncio
import os
import re
import signal
import sys
from collections.abc import Callable
from pathlib import Path

import pytest

from mz_workflows.runtime.dispatch import Connection, Dispatcher
from mz_workflows.runtime.listener import listen, port_of
from mz_workflows.runtime.registry import Registry
from mz_workflows.sdk.supervisor import available_cpus, cpu_limit, parse_workers, restart_delay
from tests.sdk import blender_app

ROOT = Path(__file__).resolve().parents[2]


def test_cpu_limit_caps_cores_by_the_cgroup_quota() -> None:
    assert cpu_limit(64, None) == 64
    assert cpu_limit(64, "max 100000\n") == 64
    assert cpu_limit(64, "200000 100000\n") == 2
    assert cpu_limit(64, "150000 100000") == 2  # A fractional quota rounds up.
    assert cpu_limit(64, "50000 100000") == 1
    assert cpu_limit(2, "800000 100000") == 2  # The quota never raises the affinity.
    assert cpu_limit(0, None) == 1
    assert cpu_limit(8, "garbage") == 8


def test_available_cpus_reads_cpu_max(tmp_path: Path) -> None:
    cpu_max = tmp_path / "cpu.max"
    cpu_max.write_text("250000 100000\n")
    assert available_cpus(cores=64, cpu_max_path=cpu_max) == 3
    cpu_max.write_text("max 100000\n")
    assert available_cpus(cores=64, cpu_max_path=cpu_max) == 64
    assert available_cpus(cores=12, cpu_max_path=tmp_path / "absent") == 12
    assert available_cpus(cpu_max_path=tmp_path / "absent") == (os.process_cpu_count() or 1)


def test_workers_is_auto_or_a_positive_count() -> None:
    assert parse_workers("3") == 3
    assert parse_workers("auto") == available_cpus()
    for bad in ("0", "-1", "many", ""):
        with pytest.raises(ValueError, match="--workers"):
            parse_workers(bad)


def test_restart_backoff_doubles_to_a_cap_and_resets_after_a_stable_run() -> None:
    def delay(previous: float | None, uptime: float) -> float:
        return restart_delay(previous, uptime, backoff=0.5, cap=4.0, stable=60.0)

    assert delay(None, 0.1) == 0.5
    assert delay(0.5, 0.1) == 1.0
    assert delay(2.0, 0.1) == 4.0
    assert delay(4.0, 0.1) == 4.0
    assert delay(4.0, 61.0) == 0.5


NAME = re.compile(r":(\d+)/(\d+)$")


def _workers(d: Dispatcher) -> dict[int, tuple[int, Connection]]:
    """Connected workers by index: their pid and connection."""
    found: dict[int, tuple[int, Connection]] = {}
    for c in d.pools.get(blender_app.CODE_VERSION, ()):
        m = NAME.search(c.worker)
        if m and not c.closed and not c.draining:
            found[int(m.group(2))] = (int(m.group(1)), c)
    return found


async def _until(condition: Callable[[], bool], timeout: float = 60.0) -> None:
    async def poll() -> None:
        while not condition():
            await asyncio.sleep(0.02)

    await asyncio.wait_for(poll(), timeout)


def test_a_supervisor_restarts_a_killed_worker_and_drains_all_on_sigterm() -> None:
    async def scenario() -> None:
        d = Dispatcher(Registry([blender_app.ENDPOINT.manifest()]).pool_of)
        server = await listen(d, "127.0.0.1", 0)
        supervisor = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "mz_workflows.cli",
            "serve",
            "tests.sdk.blender_app:ENDPOINT",
            "--runtime",
            f"ws://127.0.0.1:{port_of(server)}",
            "--workers",
            "2",
            "--log-level",
            "warning",
            cwd=ROOT,
        )
        try:
            await _until(lambda: sorted(_workers(d)) == [0, 1])
            pids = {i: pid for i, (pid, _) in _workers(d).items()}
            assert pids[0] != pids[1] != supervisor.pid

            os.kill(pids[0], signal.SIGKILL)
            await _until(lambda: 0 in _workers(d) and _workers(d)[0][0] != pids[0] and 1 in _workers(d))
            assert _workers(d)[1][0] == pids[1]

            last = [c for _, c in _workers(d).values()]
            supervisor.send_signal(signal.SIGTERM)
            assert await asyncio.wait_for(supervisor.wait(), 60) == 0
            await _until(lambda: all(c.closed for c in last))
            assert all(c.draining for c in last)
            assert not d.connected(blender_app.CODE_VERSION)
        finally:
            if supervisor.returncode is None:
                supervisor.kill()
                await supervisor.wait()
            server.close()
            await server.wait_closed()
            await d.close()

    asyncio.run(scenario())


def test_importing_the_sdk_leaves_the_switch_interval() -> None:
    import mz_workflows.sdk  # noqa: F401

    assert sys.getswitchinterval() == pytest.approx(0.005)
