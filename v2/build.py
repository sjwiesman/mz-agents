"""Build both native bindings into their independent adapter packages."""

import os
import shutil
import subprocess
import sys
import sysconfig
from pathlib import Path

root = Path(__file__).resolve().parent
subprocess.run(
    ["cargo", "build", "--manifest-path", str(root / "Cargo.toml"), "--workspace", "--offline"],
    check=True,
    env={**os.environ, "PYO3_PYTHON": sys.executable},
)
folder = root / "target" / "debug"
suffix = ".dll" if sys.platform == "win32" else ".dylib" if sys.platform == "darwin" else ".so"
prefix = "" if sys.platform == "win32" else "lib"
shutil.copyfile(
    folder / f"{prefix}_core{suffix}", root / "python/mz_agents_v2" / ("_core" + sysconfig.get_config_var("EXT_SUFFIX"))
)
shutil.copyfile(folder / f"{prefix}mz_agents_node_v2{suffix}", root / "typescript/core.node")
