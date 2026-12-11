"""Put the lakeflow/ directory (the parent of tests/) on sys.path so that `from verify import probes` resolves
when pytest runs from the repo root or from inside lakeflow/."""

import sys
from pathlib import Path

_LAKEFLOW_DIR = Path(__file__).resolve().parent.parent
if str(_LAKEFLOW_DIR) not in sys.path:
    sys.path.insert(0, str(_LAKEFLOW_DIR))
