"""A black-box oracle for the two example cases. Run from the workspace root."""
import os
from pathlib import Path
import subprocess
import sys
import traceback


def main():
    source = Path(os.environ["DDIR_PROGRAM"]).read_text()
    value, diff = {"boundary": (0, 1), "duplicates": (1, 2)}[sys.argv[1]]
    commands = f"""load p begin
{source}
p end-load
feed p 0 1 val={value} time=0 diff={diff}
seal p 0 1
peek p::kept as-of 0
exit
"""
    server = subprocess.run(
        [os.environ.get("DDIR_SERVER", "target/debug/ddir_server")],
        input=commands, text=True, stdout=subprocess.PIPE,
        env=dict(os.environ, DDIR_BIND="127.0.0.1:0", DDIR_WS_BIND="127.0.0.1:0"),
    )
    lines = server.stdout.splitlines()
    if server.returncode or "_4 ok as-of=0" not in lines or any(" err " in line for line in lines):
        return 2
    rows = [line for line in lines if line.startswith("_4 data ")]
    return 0 if rows == (["_4 data 1 val=1"] if value else []) else 1


if __name__ == "__main__":
    # Python exits 1 on an uncaught exception, which would count as a kill.
    try:
        status = main()
    except Exception:
        traceback.print_exc()
        status = 2
    sys.exit(status)
