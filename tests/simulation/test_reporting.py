"""Exercise the path from search output to issue history without posting to GitHub."""

from dataclasses import replace
from zipfile import ZipFile

from scripts import report_simulation as reporter

from .generate import explore
from .run import Result
from .schedule import Schedule
from .search import save_minimized


def test_reporting_across_shards_and_runs(tmp_path, monkeypatch):
    commit = "a" * 40
    monkeypatch.setenv("GITHUB_REPOSITORY", "owner/repo")
    monkeypatch.setenv("GITHUB_SERVER_URL", "https://github.com")
    plan = explore(0)
    result = Result(broken=[("one effect", "duplicate payment"), ("progress", "missing answer")])
    first = Result(broken=[("one effect", "three payments"), ("progress", "five answers")])
    first.reached["accepted an altered reply"] += 1
    for name in result.properties:
        save_minimized(tmp_path, plan, name, result, first)
    save_minimized(tmp_path, replace(plan, note="another seed"), "progress", result)
    save_minimized(tmp_path, replace(plan, tick=plan.tick + 1), "progress", result)
    archive = tmp_path / "schedules.zip"
    with ZipFile(archive, "w") as output:
        output.writestr("coverage.json", "{}")
        output.writestr("original-123.json", plan.dump())
        output.writestr("original-123.report", "{}")
        for path in tmp_path.glob("*"):
            if path != archive:
                output.write(path, path.name)

    def download(command, *, stdout, check):
        assert command[-1] in {"repos/owner/repo/actions/artifacts/1/zip", "repos/owner/repo/actions/artifacts/2/zip"}
        stdout.write(archive.read_bytes())

    issues = []
    writes = []

    def api(path, method="GET", **data):
        if path.startswith("actions/runs/"):
            return [
                {"artifacts": [{"name": f"schedules-1-ci-{commit}", "id": 0}, {"name": "ddir-linux", "id": 3}]},
                {"artifacts": [{"name": f"schedules-2-{i}-{commit}", "id": i} for i in (1, 2)]},
            ]
        if path.startswith("labels?"):
            return [[{"name": reporter.LABEL}]] if issues else [[]]
        if path.startswith("issues?"):
            assert "state=all" in path
            return [[], issues]
        writes.append((method, path, data))
        if path == "issues":
            assert data["labels"] == [reporter.LABEL]
            issue = dict(data, number=len(issues) + 1, html_url="url", state="open")
            issue["labels"] = [{"name": reporter.LABEL}]
            issues.append(issue)
            return issue

    monkeypatch.setattr(reporter, "api", api)
    monkeypatch.setattr(reporter.subprocess, "run", download)
    reporter.report(reporter.findings(100, 3))
    assert not writes
    reporter.report(reporter.findings(100, 2))
    assert [path for _, path, _ in writes] == ["labels", "issues", "issues", "issues"]
    for issue in issues:
        body = issue["body"]
        digest = body.split("simulation-failure:")[1].split(" ")[0]
        assert digest[:16] in issue["title"]
        assert commit in body and "search replay schedule.json" in body
        assert "/runs/100/attempts/2" in body
        if "duplicate payment" in body:
            assert "one effect: three payments" in body and "trigger: accepted an altered reply" in body
        schedule = Schedule.load(body.split("```json\n")[1].split("```")[0])
        assert schedule in (plan, replace(plan, tick=plan.tick + 1))
        assert ("duplicate payment" in body) == ("one effect" in issue["title"])
        assert ("missing answer" in body) == ("progress" in issue["title"])

    writes.clear()
    issues[0].update(state="closed", title="Renamed during triage", labels=[])
    reporter.report(reporter.findings(101, 2))
    assert ("PATCH", "issues/1", {"state": "open"}) in writes
    assert ("POST", "issues/1/labels", {"labels": [reporter.LABEL]}) in writes
    assert len(writes) == 5
    for number in range(1, 4):
        (comment,) = [data["body"] for _, path, data in writes if path == f"issues/{number}/comments"]
        assert "/runs/101/attempts/2" in comment
