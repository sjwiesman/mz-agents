"""Drive the Java and TypeScript worker test kits through the same saga and timer histories."""

import argparse
import os
import subprocess
from collections import Counter
from pathlib import Path
from random import Random

ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
STEPS = ("pick", "pack", "send")


def predict(key: str, replies: str) -> tuple[str, int | None]:
    """Model ownership of successful steps. A refused reversal blocks the remaining work."""
    trace = []
    acquired = []
    failed = None
    for i, step in enumerate(STEPS):
        trace.append(f"+{step}/{key}")
        if replies[i] == "r":
            failed = step
            break
        if replies[i] != "s":
            return ",".join(trace), i
        acquired.append(i)
    if failed is None:
        return ",".join(trace) + f" succeeded/send-{key}", None
    for i in reversed(acquired):
        trace.append(f"-{STEPS[i]}/{key}")
        if replies[i + 3] == "r":
            return ",".join(trace) + f" blocked/{failed}/{STEPS[i]}/closed", None
        if replies[i + 3] != "s":
            return ",".join(trace), i + 3
    return ",".join(trace) + f" compensated/{failed}/closed", None


def history(seed: int):
    rng = Random(seed)
    key = f"order-{seed}"
    deadline = 1_800_000_000_000 + rng.randrange(10000)
    for now in (deadline - 1, deadline, deadline + 1, deadline + rng.randint(2, 1000)):
        due = rng.choice(["absent", "pending", deadline, deadline, deadline + 1])
        workflow = rng.choice(["wake", "need"])
        match due:
            case "pending":
                outcome = "waiting"
            case "absent":
                # One workflow goes on without the alarm, and the other waits for it.
                outcome = "absent" if workflow == "wake" else f"missing/app.alarms/{key}"
            case _:
                outcome = f"sleeping/{due}" if now < int(due) else f"awake/{now}"
        yield f"{key} {now} {due} {workflow}", f"read/{key} {outcome}"

    replies = list("pppppp")
    while True:
        snapshot = "".join(replies)
        trace, open_step = predict(key, snapshot)
        if open_step is None:
            yield f"{key} {snapshot}", trace
            return
        for state in rng.choice(["p", "u", "pu", "ppu", "pup"]):
            replies[open_step] = state
            status = "waiting" if state == "p" else "paused"
            yield f"{key} {''.join(replies)}", f"{trace} {status}"
        replies[open_step] = rng.choice("sssr")


def compare(start: int, count: int):
    cases = [case for seed in range(start, start + count) for case in history(seed)]
    script = "".join(schedule + "\n" for schedule, _ in cases)
    classes, libs = subprocess.check_output(["bash", "sdk-java/build.sh"], cwd=ROOT, text=True).splitlines()
    library = next(
        (p for p in (ROOT / "sdk-core/target/release").glob("libmz_sdk_ffi.*") if p.suffix in (".so", ".dylib")), None
    )
    if not library:
        raise RuntimeError("build the release SDK core first")
    java = Path(os.environ["JAVA_HOME"]) / "bin/java" if os.environ.get("JAVA_HOME") else "java"
    runners = {
        "Java": [
            java,
            "--enable-native-access=ALL-UNNAMED",
            f"-Dcom.materialize.workflows.library={library}",
            "-cp",
            os.pathsep.join([f"{classes}/api", f"{libs}/*"]),
            HERE / "SdkSimulation.java",
        ],
        "TypeScript": ["node", HERE / "sdk.mjs"],
    }
    errors = []
    for sdk, cmd in runners.items():
        output = subprocess.check_output(cmd, cwd=ROOT, input=script, text=True, timeout=180).splitlines()
        for (schedule, expected), actual in zip(cases, output, strict=True):
            if actual != expected:
                errors.append(f"{sdk} {schedule}: expected {expected!r}, got {actual!r}")
    outcomes = Counter(expected.split()[1].split("/")[0] for _, expected in cases)
    print(f"{count} histories, {len(cases)} invocations per SDK, {dict(outcomes)}, {len(errors)} differences")
    if errors:
        raise AssertionError("\n".join(errors))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=int, default=0)
    parser.add_argument("-n", type=int, default=64)
    args = parser.parse_args()
    if args.n < 1:
        parser.error("expected a positive history count")
    compare(args.start, args.n)
