"""What the operator reads when a runtime cannot go on."""

import sys

import pytest

from mz_workflows_runtime import cli
from mz_workflows_runtime.listener import SessionError


@pytest.mark.parametrize("depth", [0, 1, 2])
def test_a_lost_session_is_explained(monkeypatch, depth):
    """The error comes from a task, and each task group around it adds one more layer."""
    error: Exception = SessionError()
    for _ in range(depth):
        error = ExceptionGroup("unhandled errors in a TaskGroup", [error])

    async def run(*args):
        raise error

    monkeypatch.setattr(cli, "run", run)
    monkeypatch.setattr(cli, "allow_connections", lambda workers: None)
    monkeypatch.setattr(sys, "argv", ["mz-workflows", "run", "--url", "postgresql://nowhere"])
    with pytest.raises(SystemExit, match=r"^An earlier session has used this database"):
        cli.main()
