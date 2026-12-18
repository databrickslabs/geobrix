"""Put `lakeflow/` (so `transformations._config` and `land.land` import) and `examples/tests/` (the fixture
builders of the series' own host tests) on sys.path when pytest runs from `lakeflow/`."""
import sys
from pathlib import Path

_LAKEFLOW_DIR = Path(__file__).resolve().parent.parent
_EXAMPLES_TESTS = _LAKEFLOW_DIR.parents[2] / "tests"
for _p in (_LAKEFLOW_DIR, _EXAMPLES_TESTS, _LAKEFLOW_DIR / "transformations"):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))
