"""Exercise the runner's process and reporting contracts with the real CLI."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest

HERE = Path(__file__).resolve().parent
EXAMPLE = HERE / "example" / "keep.ddp"
ORDERED = HERE / "example" / "ordered.ddp"

# Feed one undo and one refusal per key, and compare the keys that stay valid.
ORDER = """
import os, subprocess
cases = {cases}
rows = [f"feed p {{i}} {{k}} val={{v}} time=0" for k, pair, _ in cases for i, v in enumerate(pair)]
source = open(os.environ["DDIR_PROGRAM"]).read()
script = ["load p begin", source, "p end-load", *rows, "seal p 0 1", "seal p 1 1", "peek p::valid as-of 0", "exit", ""]
out = subprocess.run(["target/debug/ddir_server"], input="\\n".join(script), text=True, capture_output=True,
                     env=dict(os.environ, DDIR_BIND="127.0.0.1:0", DDIR_WS_BIND="127.0.0.1:0"))
lines = out.stdout.splitlines()
if out.returncode or not any(l.endswith("ok as-of=0") for l in lines) or any(" err " in l for l in lines):
    exit(2)
got = sorted(l.split(" data ", 1)[1] for l in lines if " data " in l)
exit(got != sorted(f"{{k}} val={{pair[0]}}" for k, pair, valid in cases if valid))
"""


class Campaign(unittest.TestCase):
    def run_cases(self, tests, *options, programs=(EXAMPLE,), cwd=None, families="comparison"):
        with tempfile.TemporaryDirectory() as directory:
            manifest = Path(directory) / "tests.json"
            manifest.write_text(json.dumps({
                name: [sys.executable, "-c", code] for name, code in tests.items()
            }))
            result = subprocess.run(
                [sys.executable, str(HERE / "run.py"), *map(str, programs), str(manifest),
                 "--tool", str(Path("target/debug/ddir-mutate").resolve()),
                 "--operators", families, *options],
                text=True, capture_output=True, timeout=60, cwd=cwd,
            )
        return result.returncode, [json.loads(s) for s in result.stdout.splitlines()]

    def test_failed_baseline_aborts(self):
        self.assertEqual(self.run_cases({"broken": "exit(1)"}), (2, []))

    def test_no_hits_still_runs_tests_and_reports_survivor(self):
        code, rows = self.run_cases({"weak": "pass"}, "--coverage")
        self.assertEqual(code, 1)
        self.assertEqual(rows[0]["status"], "survived")
        self.assertEqual(rows[0]["tried"], ["weak"])

    def test_prior_killer_first_without_skipping_reexecution(self):
        check = 'import os; exit(int(" ge)" in open(os.environ["DDIR_PROGRAM"]).read()))'
        with tempfile.TemporaryDirectory() as directory:
            history = Path(directory) / "history"
            code, rows = self.run_cases({"detect": check}, "--history", history)
            self.assertEqual((code, rows[0]["status"]), (0, "killed"))
            code, rows = self.run_cases({"other": "pass", "detect": check}, "--history", history)
            self.assertEqual(rows[0]["tried"], ["detect"])
            code, rows = self.run_cases({"detect": "pass"}, "--history", history)
            self.assertEqual((code, rows[0]["status"]), (1, "survived"))

    def test_timeout_and_harness_error_are_inconclusive(self):
        for action, expected in [("import time; time.sleep(30)", "timeout"), ("exit(2)", "error")]:
            test = 'import os\nif " ge)" in open(os.environ["DDIR_PROGRAM"]).read(): ' + action
            code, rows = self.run_cases({"test": test}, "--timeout", "1")
            self.assertEqual((code, rows[0]["status"]), (2, expected))

    def test_a_suite_that_ignores_order_leaves_survivors(self):
        # (key, (undo position, refusal position), whether the undo counts)
        after, before, tie = (1, (5, 3), True), (2, (3, 5), False), (3, (4, 4), False)
        cases = {
            "only the accepted undo": ([after], {"* @lt(f, p)", "lt"}),
            "and one that comes first": ([after, before], {"lt"}),
            "and a tie": ([after, before, tie], set()),
        }
        for name, (rows, survivors) in cases.items():
            with self.subTest(name):
                code, found = self.run_cases(
                    {"order": ORDER.format(cases=rows)}, "--jobs", "4",
                    programs=[ORDERED], families="join,comparison",
                )
                self.assertEqual({r["before"] for r in found if r["status"] == "survived"}, survivors)
                self.assertFalse([r for r in found if r["status"] in ("error", "timeout")])
                self.assertEqual(code, int(bool(survivors)))

    def test_several_files_reach_the_test_as_a_directory(self):
        source = EXAMPLE.read_text().splitlines(keepends=True)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            (root / "parts").mkdir()
            (root / "in.ddp").write_text(source[0].rstrip())
            (root / "parts" / "out.ddp").write_text("".join(source[1:]))
            # Kill the mutant only if both forms hold it and the other file is intact.
            test = """
import os
from pathlib import Path
root = Path(os.environ["DDIR_PROGRAM_DIR"])
parts = [(root / p).read_text() for p in ("in.ddp", "parts/out.ddp")]
if "\\n".join(parts) != Path(os.environ["DDIR_PROGRAM"]).read_text(): exit(2)
if not parts[0].startswith("let x = input 0 : (int, int)"): exit(2)
exit(" ge)" in parts[1])
"""
            code, rows = self.run_cases(
                {"split": test}, "--coverage",
                programs=["in.ddp", "parts/out.ddp"], cwd=root,
            )
            self.assertEqual((code, rows[0]["status"]), (0, "killed"))
            self.assertEqual((rows[0]["file"], rows[0]["line"]), ("parts/out.ddp", 1))

    def test_changed_since_reads_every_file(self):
        tool = Path("target/debug/ddir-mutate").resolve()
        with tempfile.TemporaryDirectory() as directory:
            def run(*argv):
                return subprocess.run(argv, cwd=directory, text=True, capture_output=True, check=True).stdout

            def git(*argv):
                run("git", "-c", "user.name=t", "-c", "user.email=t@example.com",
                    "-c", "commit.gpgsign=false", *argv)

            def changed():
                out = run(tool, "list", "--json", "--changed-since", "HEAD", "a.ddp", "b.ddp")
                return {json.loads(line)["binding"] for line in out.splitlines()}

            a, b = Path(directory, "a.ddp"), Path(directory, "b.ddp")
            a.write_text("type A = int;\n-- note\nlet x = input 0 : (A, int);\nlet n = x | negate;\n")
            b.write_text("let y = x | distinct;\noutput z = y + n;\n")
            git("init", "-q")
            git("add", ".")
            git("commit", "-qm", "a")
            self.assertEqual(changed(), set())
            b.write_text(b.read_text().replace("y + n", "n + y"))
            self.assertEqual(changed(), {"z"})
            a.write_text(a.read_text().replace("x | negate", "x | negate | negate"))
            self.assertEqual(changed(), {"n", "z"})
            a.write_text(a.read_text().replace("type A = int;\n", "").replace("(A, ", "(int, "))
            self.assertEqual(changed(), {"n", "y", "z"})

    def test_one_file_sets_no_directory(self):
        code, rows = self.run_cases({"t": "import os; exit(2 * ('DDIR_PROGRAM_DIR' in os.environ))"})
        self.assertEqual((code, rows[0]["status"]), (1, "survived"))

    def test_background_children_are_killed_when_the_test_exits(self):
        with tempfile.TemporaryDirectory() as directory:
            pids = Path(directory) / "pids"
            # The child inherits stderr, which must not stall coverage.
            test = (
                "import subprocess\np = subprocess.Popen(['sleep', '60'])\n"
                f"print(p.pid, file=open({str(pids)!r}, 'a'))"
            )
            code, rows = self.run_cases({"leaky": test}, "--coverage", "--timeout", "5")
            self.assertEqual((code, rows[0]["status"]), (1, "survived"))
            started = [int(pid) for pid in pids.read_text().split()]
        self.assertEqual(len(started), 3)
        deadline = time.monotonic() + 5
        while started and time.monotonic() < deadline:
            started = [pid for pid in started if self.alive(pid)]
            time.sleep(0.05)
        self.assertEqual(started, [])

    @staticmethod
    def alive(pid):
        try:
            os.kill(pid, 0)
            return True
        except ProcessLookupError:
            return False

    def test_example_adapter_reports_exceptions_as_harness_errors(self):
        result = subprocess.run(
            [sys.executable, str(HERE / "example" / "check.py"), "boundary"],
            env=dict(os.environ, DDIR_PROGRAM=str(EXAMPLE), DDIR_SERVER="/nonexistent"),
            capture_output=True,
        )
        self.assertEqual(result.returncode, 2)


if __name__ == "__main__":
    unittest.main()
