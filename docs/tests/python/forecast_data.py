"""The small real NetCDF forecast the NetCDF and tile series pages read.

The minimal bundle holds it as ``global/ecmwf-forecast/forecast_cut.nc``
(``gbx:data:generate-minimal-bundle --forecast-only`` writes it). Without a bundle copy, the same generator
makes one for the run, so a doc test never reads a different file from the page.
"""

import importlib.util
import tempfile
from pathlib import Path

from path_config import SAMPLE_DATA_BASE

SUBPATH = "global/ecmwf-forecast/forecast_cut.nc"
_MADE: dict = {}


def forecast_path() -> str:
    bundled = Path(SAMPLE_DATA_BASE) / SUBPATH
    if bundled.is_file():
        return str(bundled)
    if "path" not in _MADE:
        script = Path(__file__).resolve().parents[3] / "sample-data" / "generate-minimal-bundle.py"
        spec = importlib.util.spec_from_file_location("gbx_generate_minimal_bundle", script)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        out = Path(tempfile.mkdtemp(prefix="gbx_forecast_"))
        if not mod.run_forecast_cut(out):
            raise RuntimeError("the forecast cut could not be made. Fix: run gbx:data:generate-minimal-bundle --forecast-only")
        _MADE["path"] = str(out / mod.FORECAST_SUBDIR / mod.FORECAST_CUT)
    return _MADE["path"]
