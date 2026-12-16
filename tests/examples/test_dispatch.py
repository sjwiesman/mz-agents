"""Reproduce the dispatch workload without requiring model credentials."""

import asyncio
import json

from examples.agents.dispatch.demo import HERE, run


def test_replay_is_recorded_run():
    html = (HERE / "replay.html").read_text()
    data = json.loads(html.split('id="record">')[1].split("</script>")[0])
    assert data["live"] and data["frames"] == json.loads((HERE / "run.json").read_text())["frames"]


def test_dispatch(mz):
    report = asyncio.run(run())
    recorded = json.loads((HERE / "run.json").read_text())
    for actual, expected in zip(report["frames"], recorded["frames"], strict=True):
        # Competing bids have no preferred order within a depot. Compare
        # the business outcomes independently of which loads won the race.
        for field in ("states", "decisions", "usage"):
            assert actual[field] == expected[field]
