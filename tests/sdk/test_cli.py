"""The serve command passes its options to the worker."""

import inspect
import sys

import pytest

from mz_workflows import App
from mz_workflows.sdk import cli, worker

app = App("cli")


@pytest.fixture
def served(monkeypatch):
    """Runs the command with these options and gives the arguments of each worker."""
    calls = []

    def serve(*args, **options):
        calls.append((args, options))

    def run(*options: str):
        monkeypatch.setattr(sys, "argv", ["mz-workflows-sdk", "serve", f"{__name__}:app", *options])
        cli.main()
        return calls

    # The command puts the working directory on the import path, which must not outlive the test.
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.setattr(cli, "serve_until_stopped", serve)
    return run


@pytest.mark.parametrize("budget", [0, 7, 1024])
def test_serve_passes_the_call_budget(served, budget):
    options = ("--connect", "ws://test", "--call-budget", str(budget))
    assert served(*options) == [((app, "ws://test"), {"workers": 1, "batch_size": budget, "code": None})]


def test_the_default_call_budget_is_that_of_the_worker(served):
    [(_, options)] = served()
    defaults = inspect.signature(worker.serve).parameters
    assert options == {"workers": 1, "batch_size": defaults["batch_size"].default, "code": None}
    assert defaults["workers"].default == 1


def test_serve_passes_what_identifies_the_code(served):
    [(args, options)] = served("--code", "9c2e")
    assert args == (app, "ws://127.0.0.1:8888/connect") and options["code"] == "9c2e"


def test_serve_passes_the_number_of_workers(served, capsys):
    [(_, options)] = served("--workers", "8")
    assert options["workers"] == 8
    for wrong in ("0", "1025", "-1", "many"):
        with pytest.raises(SystemExit):
            served("--workers", wrong)
        assert f"--workers: expected a number from 1 to 1024, not {wrong}" in capsys.readouterr().err


@pytest.mark.parametrize("budget", ["-1", "1025", "many", "1.5"])
def test_serve_refuses_a_call_budget_out_of_range(served, capsys, budget):
    with pytest.raises(SystemExit) as end:
        served("--call-budget", budget)
    assert end.value.code == 2
    assert f"--call-budget: expected a number from 0 to 1024, not {budget}" in capsys.readouterr().err
