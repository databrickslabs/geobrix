"""The measurement records of the GeoParquet end-to-end suite.

One run leaves one JSON file per suite on a Volume that outlives the run (the test schema is dropped at the end):
``<results dir>/<runtime tag>-<suite>.json``. A record is ``{"id", "value", "ok", ...}``: a measurement the run takes
(a timing, a refusal's error condition, a probe), not a gate. The file is rewritten after every record, so a run that
is cancelled or hangs still leaves what it measured. The module imports no Spark, so a host can test it.
"""

import json
import os
import re
import sys
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Callable, Optional

DEFAULT_RESULTS_DIR = "/Volumes/geospatial_docs/geobrix/sample-data/geobrix/0.6.1-gpq/results"
_SAFE = re.compile(r"[^A-Za-z0-9._-]+")


def runtime_tag(environ=None, pyspark_version: Optional[str] = None) -> str:
    """A file-name tag of the runtime: the Databricks runtime version (``18.0``, ``client.4.9``), ``-sl`` on
    Serverless, and the client's pyspark version (it tells environment 5 from 6 on Serverless)."""
    env = os.environ if environ is None else environ
    runtime = env.get("DATABRICKS_RUNTIME_VERSION", "local")
    serverless = runtime.startswith("client") or env.get("IS_SERVERLESS", "").upper() == "TRUE"
    parts = [runtime] + (["sl"] if serverless and not runtime.startswith("client") else [])
    if pyspark_version:
        parts.append("py" + pyspark_version)
    return _SAFE.sub("_", "-".join(parts))


def suite_name(markexpr: str, own: str) -> str:
    """``smoke`` and ``pipeline`` runs name their own file; every other run files a record under its own suite."""
    expr = (markexpr or "").strip()
    return expr if expr in ("smoke", "pipeline") else own


class Recorder:
    """``rec(id, value, ok=True, **extra)`` adds one record; ``with rec.timed(id):`` adds a timing in seconds."""

    def __init__(self, results_dir: str, tag: str, markexpr: str = "", info: Optional[dict] = None,
                 emit: Optional[Callable[[str], None]] = None):  # fmt: skip
        self.results_dir, self.tag, self.markexpr = results_dir, tag, markexpr
        self.info = dict(info or {})
        self.records: list = []
        self._emit = emit or (lambda line: print(line, file=sys.__stdout__, flush=True))
        self.written: list = []

    def __call__(self, id: str, value=None, ok: bool = True, suite: str = "e2e", **extra) -> dict:
        record = {"id": id, "value": value, "ok": bool(ok), "suite": suite_name(self.markexpr, suite),
                  "t": round(time.time(), 1), **extra}  # fmt: skip
        self.records.append(record)
        self._emit("GPQ-RECORD " + json.dumps(record, default=str))
        self.flush()
        return record

    @contextmanager
    def timed(self, id: str, suite: str = "e2e", **extra):
        t0 = time.time()
        box: dict = {}
        failed: dict = {}
        try:
            yield box
        except BaseException as exc:  # recorded as a failed timing, then raised again
            failed["error"] = type(exc).__name__
            raise
        finally:
            box["seconds"] = round(time.time() - t0, 2)
            self(id, box["seconds"], not failed, suite=suite, unit="s", **extra, **failed)

    def flush(self) -> list:
        """Write one file per suite; a Volume that cannot be written is reported, never fatal."""
        by_suite: dict = {}
        for r in self.records:
            by_suite.setdefault(r["suite"], []).append(r)
        self.written = []
        for suite, records in by_suite.items():
            path = Path(self.results_dir) / f"{self.tag}-{suite}.json"
            body = json.dumps({"runtime": self.info, "suite": suite, "records": records}, indent=1, default=str)
            try:
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(body)
                self.written.append(str(path))
            except OSError as e:
                self._emit(f"GPQ-RESULTS-NOT-WRITTEN {path}: {type(e).__name__}: {e}")
        return self.written
