"""Put the staged package on the import path before the tests import it."""

import runpy
import sys
from pathlib import Path

sys.path.insert(0, str(runpy.run_path(str(Path(__file__).parents[1] / "stage.py"))["stage"]()))
