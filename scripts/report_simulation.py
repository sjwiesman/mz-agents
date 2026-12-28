"""Report minimized simulation schedules from one Actions run attempt. Requires Python 3 and gh."""

import json
import os
import re
import subprocess
from dataclasses import dataclass
from hashlib import sha256
from tempfile import TemporaryFile
from textwrap import indent
from zipfile import ZipFile

LABEL = "simulation-failure"


def api(path, method="GET", **data):
    command = ["gh", "api", f"repos/{os.environ['GITHUB_REPOSITORY']}/{path}"]
    if method == "GET":
        return json.loads(subprocess.check_output([*command, "--paginate", "--slurp"]))
    payload = json.dumps(data).encode()
    return json.loads(subprocess.check_output([*command, "-X", method, "--input", "-"], input=payload))


@dataclass
class Finding:
    name: str
    schedule: dict
    details: list[str]
    commit: str
    link: str
    # What the first run showed before the schedule was reduced.
    original: list[str]

    def digest(self):
        # The note records the generator and seed. It has no effect on replay.
        inputs = {key: value for key, value in self.schedule.items() if key != "note"}
        return sha256(json.dumps([self.name, inputs], sort_keys=True, separators=(",", ":")).encode()).hexdigest()

    def body(self):
        detail = "\n".join(self.details)[:2000] or "The final replay did not repeat the failure."
        first = ""
        if self.original:
            text = indent("\n".join(self.original)[:2000], "    ")
            first = f"\nBefore the reduction the run showed this.\n\n{text}\n"
        # Keep artifact text inside its code block even for an untrusted PR.
        schedule = json.dumps(self.schedule, indent=1).replace("`", r"\u0060")
        return f"""<!-- simulation-failure:{self.digest()} -->
{self.link}

The search found a **{self.name}** failure. The final replay produced this result.

{indent(detail, "    ")}
{first}
### Reproduce

Review the tested commit before running its code. Save the JSON below as `schedule.json` in the repository root.
Use Rust, uv and Python 3.13. No database is required.

```sh
git fetch origin {self.commit}
git switch --detach {self.commit}
scripts/build_ddir.sh --release
export MZ_WORKFLOWS_DDIR_SERVER="$PWD/vendor/differential-dataflow/target/release/ddir_server"
uv run --locked --python 3.13 python -m tests.simulation.search replay schedule.json --journal replay.log
```

### Minimized schedule

```json
{schedule}
```
"""


def read_archive(archive, commit, link):
    def read(path):
        # A PR can supply arbitrary ZIP entries. Bound decompression before parsing the JSON.
        if archive.getinfo(path).file_size > 1_000_000:
            raise ValueError("Oversized simulation finding")
        return json.loads(archive.read(path))

    for path in archive.namelist():
        if not path.endswith(".finding"):
            continue
        report = read(path)
        name = report["property"]
        if not re.fullmatch(r"[a-z0-9 -]{1,80}", name):
            raise ValueError("Invalid simulation property")
        schedule = read(path.removesuffix(".finding") + ".json")
        if not isinstance(schedule.get("edits"), list) or not isinstance(schedule.get("workers"), list):
            raise ValueError("Invalid minimized schedule")
        seen = report.get("original", {})
        original = [f"{prop}: {detail}" for prop, detail in seen.get("broken", [])]
        original += [f"trigger: {what}" for what in seen.get("triggers", [])]
        yield Finding(name, schedule, report["details"], commit, link, original)


def findings(run, attempt):
    repo = os.environ["GITHUB_REPOSITORY"]
    url = f"{os.environ['GITHUB_SERVER_URL']}/{repo}/actions/runs/{run}"
    for page in api(f"actions/runs/{run}/artifacts?per_page=100"):
        for artifact in page["artifacts"]:
            match = re.fullmatch(rf"schedules-{attempt}-(?:ci|[0-9]+)-([0-9a-f]{{40}})", artifact["name"])
            if not match:
                continue
            commit = match[1]
            number = artifact["id"]
            link = (
                f"[Run {run}, attempt {attempt}]({url}/attempts/{attempt}) at `{commit}` "
                f"([schedules]({url}/artifacts/{number}))"
            )
            # Read only the data we need from the ZIP. Never extract files from a PR into the checkout.
            with TemporaryFile() as file:
                subprocess.run(["gh", "api", f"repos/{repo}/actions/artifacts/{number}/zip"], stdout=file, check=True)
                with ZipFile(file) as archive:
                    yield from read_archive(archive, commit, link)


def report(found):
    # One comment per distinct failure in a run, even if several nightly shards find it.
    unique = {}
    for finding in found:
        unique[finding.digest()] = finding
        # Fork CI minimizes one schedule per property. Bound writes from untrusted artifacts.
        if os.environ.get("GITHUB_EVENT_NAME") == "workflow_run" and len(unique) > 40:
            raise ValueError("Too many findings from a single pull request")
    if not unique:
        return
    if not any(label["name"] == LABEL for page in api("labels?per_page=100") for label in page):
        api("labels", "POST", name=LABEL, color="d93f0b", description="Minimized simulation failures")

    # List both states directly so a new issue is visible before the search index catches up.
    existing = {}
    for page in api("issues?state=all&creator=github-actions%5Bbot%5D&per_page=100"):
        for issue in page:
            marker = re.match(r"<!-- simulation-failure:([a-f0-9]{64}) -->", issue["body"] or "")
            if marker and "pull_request" not in issue:
                existing[marker[1]] = issue

    for digest, finding in unique.items():
        issue = existing.get(digest)
        if issue is None:
            title = f"Simulation failure [{digest[:16]}] {finding.name}"
            issue = api("issues", "POST", title=title, body=finding.body(), labels=[LABEL])
        else:
            path = f"issues/{issue['number']}"
            if issue["state"] == "closed":
                api(path, "PATCH", state="open")
            if not any(label["name"] == LABEL for label in issue["labels"]):
                api(f"{path}/labels", "POST", labels=[LABEL])
            api(f"{path}/comments", "POST", body=f"Found again in {finding.link}.")
        print(f"Simulation failure {digest[:16]} → {issue['html_url']}")


if __name__ == "__main__":
    report(findings(int(os.environ["RUN_ID"]), int(os.environ["ATTEMPT"])))
