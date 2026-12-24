"""Put the staged package and the examples on the import path before the tests import them."""

import runpy
import sys
from pathlib import Path

HERE = Path(__file__).parents[1]
sys.path[:0] = [str(runpy.run_path(str(HERE / "stage.py"))["stage"]()), str(HERE)]
