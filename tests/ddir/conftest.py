"""Point every program at a mutant when tests.ddir.mutate supplies one."""

import os
from pathlib import Path
from tempfile import TemporaryDirectory

from mz_workflows.runtime import programs

from .mutate import split

if program := os.environ.get("DDIR_PROGRAM"):
    # engine reads its program on import, so this runs before pytest imports a test. The module
    # keeps the directory until pytest exits.
    _mutant = TemporaryDirectory(prefix="ddp-")
    split(Path(program).read_text(encoding="utf-8"), Path(_mutant.name))
    programs.DDP_ROOT = Path(_mutant.name)
