"""Point every program at a mutant when tests.ddir.mutate supplies one."""

import os
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory

from mz_workflows.runtime import programs

from .mutate import LIMIT, WORKERS, copy

if mutant := os.environ.get("DDIR_PROGRAM_DIR"):
    # engine reads its program on import, so this runs before pytest imports a test. The module
    # keeps the directory until pytest exits.
    _directory = TemporaryDirectory(prefix="ddp-")
    _root = Path(_directory.name)
    # The mutant holds the parts of the workflow program. Files outside it, such as waits, stay.
    shutil.copytree(programs.DDP_ROOT, _root, dirs_exist_ok=True)
    copy(Path(mutant), _root, LIMIT, WORKERS)
    programs.DDP_ROOT = _root
