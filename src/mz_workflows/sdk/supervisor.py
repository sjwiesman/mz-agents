"""A supervisor: worker processes serving one endpoint, each with its own connection to the runtime.

    supervise("app:ENDPOINT", runtime="wss://runtime.example.com:8766", workers=available_cpus())

The supervisor imports no user code and holds no connection. Each worker is a process started with
`spawn` that imports the target and calls `serve`, so it dials the runtime on its own, and workers share
nothing. A worker that exits is started again after a backoff that doubles while it keeps exiting soon
after it starts. On SIGTERM or SIGINT the supervisor sends each worker SIGTERM: the worker tells the
runtime it is draining, answers what it has, and exits; the supervisor exits once they all have. A second
signal kills the workers.
"""

from __future__ import annotations

import logging
import math
import multiprocessing
import multiprocessing.connection
import os
import signal
import socket
import sys
import threading
import time
from dataclasses import dataclass
from multiprocessing.process import BaseProcess
from pathlib import Path

from mz_workflows.sdk.worker import SWITCH_INTERVAL, Capacity, check_runtime_url, connect_url

log = logging.getLogger(__name__)

CPU_MAX = "/sys/fs/cgroup/cpu.max"
EX_CONFIG = 78  # A worker's exit status when the target cannot be loaded. The supervisor stops on it.


def cpu_limit(cores: int, cpu_max: str | None) -> int:
    """`cores` capped by a cgroup v2 `cpu.max` value (`"quota period"`, or `"max period"` for no quota),
    with the quota rounded up to whole cores. At least 1. A value that does not parse caps nothing."""
    n = max(1, cores)
    parts = (cpu_max or "").split()
    if not parts or parts[0] == "max":
        return n
    try:
        quota = int(parts[0])
        period = int(parts[1]) if len(parts) > 1 else 100_000
    except ValueError:
        return n
    if quota <= 0 or period <= 0:
        return n
    return max(1, min(n, math.ceil(quota / period)))


def available_cpus(*, cores: int | None = None, cpu_max_path: str | os.PathLike[str] = CPU_MAX) -> int:
    """The cores this process may use: `cores`, by default the CPU affinity count where the platform has
    one and the CPU count elsewhere, capped by the cgroup v2 quota in `cpu_max_path` when it exists."""
    if cores is None:
        cores = os.process_cpu_count() or 1
    try:
        cpu_max = Path(cpu_max_path).read_text()
    except OSError:
        cpu_max = None
    return cpu_limit(cores, cpu_max)


def parse_workers(text: str) -> int:
    """The number of workers `--workers` names: `auto` for `available_cpus()`, or a positive integer.
    Raises ValueError for anything else."""
    if text == "auto":
        return available_cpus()
    try:
        n = int(text)
    except ValueError:
        raise ValueError(f"--workers takes auto or a positive integer, not {text!r}") from None
    if n < 1:
        raise ValueError(f"--workers takes auto or a positive integer, not {text!r}")
    return n


def restart_delay(previous: float | None, uptime: float, *, backoff: float, cap: float, stable: float) -> float:
    """How long to wait before starting a worker again that exited after `uptime` seconds. `previous` is
    the delay before its last start, None for its first. The delay starts at `backoff`, doubles up to `cap`
    while the worker keeps exiting, and starts over once a worker stayed up `stable` seconds."""
    if previous is None or uptime >= stable:
        return backoff
    return min(previous * 2, cap)


@dataclass(frozen=True)
class _Options:
    target: str
    runtime: str
    token: str | None
    insecure: bool
    capacity: Capacity
    switch_interval: float | None
    log_level: str


def _watch_parent(parent: int) -> None:
    """Drains this worker once its supervisor is gone."""

    def watch() -> None:
        while os.getppid() == parent:
            time.sleep(1.0)
        os.kill(os.getpid(), signal.SIGTERM)

    threading.Thread(target=watch, name="mz-workflows-parent", daemon=True).start()


def _worker(options: _Options, index: int, parent: int) -> None:
    """A worker process's entry point. SIGINT is ignored: the supervisor turns it into SIGTERM, which
    drains."""
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    logging.basicConfig(
        level=options.log_level.upper(), format=f"%(asctime)s %(levelname)s [worker {index}] %(message)s"
    )
    _watch_parent(parent)
    from mz_workflows.sdk.endpoint import load_endpoint
    from mz_workflows.sdk.worker import serve

    try:
        endpoint = load_endpoint(options.target)
    except Exception:
        log.exception("could not load %s", options.target)
        sys.exit(EX_CONFIG)
    log.info("serving %s at %s", [w.name for w in endpoint.workflows], endpoint.code_version)
    serve(
        endpoint,
        runtime=options.runtime,
        token=options.token,
        insecure=options.insecure,
        capacity=options.capacity,
        name=f"{socket.gethostname()}:{os.getpid()}/{index}",
        switch_interval=options.switch_interval,
    )


@dataclass
class _Slot:
    index: int
    process: BaseProcess | None = None
    started: float = 0.0
    delay: float | None = None
    restart_at: float = 0.0


class _Supervisor:
    """The worker slots and what the supervisor is doing with them. `stopping` is 0 while it serves, 1
    once the workers were told to drain, and 2 once they were killed."""

    def __init__(self, options: _Options, workers: int, backoff: float, backoff_cap: float, stable: float) -> None:
        self.options = options
        self.context = multiprocessing.get_context("spawn")
        self.slots = [_Slot(i) for i in range(workers)]
        self.backoff, self.backoff_cap, self.stable = backoff, backoff_cap, stable
        self.stopping = 0
        self.status = 0

    def start(self, slot: _Slot) -> None:
        process = self.context.Process(
            target=_worker, args=(self.options, slot.index, os.getpid()), name=f"mz-workflows-worker-{slot.index}"
        )
        process.start()
        slot.process, slot.started = process, time.monotonic()
        log.info("started worker %d (pid %s)", slot.index, process.pid)

    def send(self, how: signal.Signals) -> None:
        for slot in self.slots:
            if slot.process is not None and slot.process.pid is not None:
                try:
                    os.kill(slot.process.pid, how)
                except ProcessLookupError:
                    pass

    def stop(self, signals: int) -> None:
        """Drains the workers on the first signal, and kills them on the second."""
        if signals and not self.stopping:
            running = sum(s.process is not None for s in self.slots)
            log.info("draining %d worker%s", running, "" if running == 1 else "s")
            self.stopping = 1
            self.send(signal.SIGTERM)
        if signals > 1 and self.stopping < 2:
            log.warning("killing the workers")
            self.stopping = 2
            self.send(signal.SIGKILL)

    def step(self, wake: socket.socket) -> bool:
        """Starts the workers that are due, and waits for a worker to exit, a restart to come due or
        `wake` to be written to. False once the supervisor stopped and no worker runs."""
        now = time.monotonic()
        if not self.stopping:
            for slot in self.slots:
                if slot.process is None and slot.restart_at <= now:
                    self.start(slot)
        sentinels = [s.process.sentinel for s in self.slots if s.process is not None]
        if self.stopping and not sentinels:
            return False
        waits = [s.restart_at - now for s in self.slots if s.process is None and not self.stopping]
        multiprocessing.connection.wait([*sentinels, wake], max(0.0, min(waits)) if waits else None)
        try:
            while wake.recv(64):
                pass
        except BlockingIOError:
            pass
        return True

    def reap(self) -> None:
        """Schedules a restart for each worker that exited, unless the supervisor is stopping. A worker
        that could not load the target stops the supervisor with `EX_CONFIG`."""
        now = time.monotonic()
        for slot in self.slots:
            process = slot.process
            if process is None or process.exitcode is None:
                continue
            process.join()
            slot.process = None
            if self.stopping:
                continue
            if process.exitcode == EX_CONFIG:
                log.error("worker %d could not load %s: stopping", slot.index, self.options.target)
                self.status = EX_CONFIG
                self.stop(1)
                continue
            slot.delay = restart_delay(
                slot.delay, now - slot.started, backoff=self.backoff, cap=self.backoff_cap, stable=self.stable
            )
            slot.restart_at = now + slot.delay
            log.warning(
                "worker %d (pid %s) exited with %s; starting it again in %.1fs",
                slot.index,
                process.pid,
                process.exitcode,
                slot.delay,
            )


def supervise(
    target: str,
    *,
    runtime: str,
    workers: int,
    token: str | None = None,
    insecure: bool = False,
    capacity: Capacity = Capacity(),  # noqa: B008 - frozen
    switch_interval: float | None = SWITCH_INTERVAL,
    log_level: str = "info",
    backoff: float = 0.5,
    backoff_cap: float = 30.0,
    stable: float = 60.0,
) -> int:
    """Runs `workers` worker processes serving the endpoint `target` (`module:ENDPOINT`) to the runtime at
    `runtime` until SIGTERM or SIGINT, and returns the exit status: 0 once they drained, or `EX_CONFIG`
    when a worker could not load the target. Each worker calls `serve` with `token`, `insecure`,
    `capacity` and `switch_interval`, and is named `host:pid/index` in its `Hello`. A worker that exits is
    started again after `restart_delay(backoff=backoff, cap=backoff_cap, stable=stable)`. Raises
    ValueError for a runtime URL `serve` would refuse. Call it from the main thread."""
    if workers < 1:
        raise ValueError(f"workers must be at least 1, not {workers}")
    check_runtime_url(connect_url(runtime), insecure=insecure)
    options = _Options(target, runtime, token, insecure, capacity, switch_interval, log_level)
    sup = _Supervisor(options, workers, backoff, backoff_cap, stable)
    wake_r, wake_w = socket.socketpair()
    wake_r.setblocking(False)
    wake_w.setblocking(False)
    signals = 0

    def on_signal(signum: int, frame: object) -> None:
        nonlocal signals
        signals += 1

    previous = {s: signal.signal(s, on_signal) for s in (signal.SIGTERM, signal.SIGINT)}
    previous_wakeup = signal.set_wakeup_fd(wake_w.fileno())
    try:
        log.info("starting %d worker%s for %s", workers, "" if workers == 1 else "s", target)
        while sup.step(wake_r):
            sup.stop(signals)
            sup.reap()
        return sup.status
    finally:
        sup.send(signal.SIGKILL)
        signal.set_wakeup_fd(previous_wakeup)
        for s, handler in previous.items():
            signal.signal(s, handler)
        wake_r.close()
        wake_w.close()
