"""Writes content/pipeline_graph.json: the datasets of the Strata Lakeflow pipeline, read from its own source. Read-only on the repo; no workspace.

    python3 examples/apps/strata/scripts/pipeline_graph.py [--check]

The datasets are the names the pipeline's transformations declare (`@dp.table`, `@dp.materialized_view`, `@dp.view` with a constant `name=`), the
Auto Loader bronze tables of `_bronze.SPECS`, and the raster listings of `_scale.RASTERS`. A name made at run time from a variable is not listed.
Each dataset has its stage (from its name: bronze, silver, registry and gold, telemetry) and the expectations written on it. `--check` fails when the
committed file is not what the source says (the app's test runs the same rule).
"""

from __future__ import annotations

import ast
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT.parents[1] / "notebooks" / "strata" / "lakeflow" / "transformations"
OUT = ROOT / "content" / "pipeline_graph.json"
DECORATORS = {"table", "materialized_view", "view"}


def stage_of(name: str) -> str:
    if name.startswith("bronze_"):
        return "bronze"
    if name.startswith("silver_") or name == "wells":
        return "silver"
    if name.startswith("telemetry") or name == "gauges_latest":
        return "telemetry"
    return "gold"


def expectations(node: ast.AST) -> list[str]:
    """The rules of an `_expect({...})` or `dp.expect_all({...})` decorator: the names of the checks."""
    out = []
    for d in getattr(node, "decorator_list", []):
        if isinstance(d, ast.Call) and getattr(d.func, "id", getattr(d.func, "attr", "")) in {"_expect", "expect_all", "expect_all_or_drop", "expect_all_or_fail"} and d.args:
            a = d.args[0]
            if isinstance(a, ast.Dict):
                out += [k.value for k in a.keys if isinstance(k, ast.Constant) and isinstance(k.value, str)]
    return out


def datasets() -> list[dict]:
    found: dict[str, dict] = {}
    for path in sorted(SRC.glob("*.py")):
        if path.name.startswith("_"):
            continue
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            for d in node.decorator_list:
                if isinstance(d, ast.Call) and isinstance(d.func, ast.Attribute) and d.func.attr in DECORATORS:
                    for kw in d.keywords:
                        if kw.arg == "name" and isinstance(kw.value, ast.Constant) and isinstance(kw.value.value, str):
                            n = kw.value.value
                            found[n] = {"name": n, "kind": {"table": "streaming table", "materialized_view": "materialized view", "view": "view"}[d.func.attr], "file": f"transformations/{path.name}", "stage": stage_of(n), "expectations": expectations(node)}
    bronze = (SRC / "_bronze.py").read_text()
    for n in re.findall(r'^\s*Bronze\("(\w+)"', bronze, re.M):
        found[n] = {"name": n, "kind": "streaming table (Auto Loader, FILE lineage)", "file": "transformations/_bronze.py", "stage": "bronze", "expectations": []}
    scale = (SRC / "_scale.py").read_text()
    m = re.search(r"^RASTERS = \[(.*?)\]$", scale, re.M | re.S)
    for n in re.findall(r'\("(\w+)",', m.group(1)) if m else []:
        found[n] = {"name": n, "kind": "streaming table (Auto Loader)", "file": "transformations/_scale.py", "stage": "bronze", "expectations": []}
    return sorted(found.values(), key=lambda d: (d["stage"], d["name"]))


def build() -> dict:
    return {
        "source": "examples/notebooks/strata/lakeflow/transformations",
        "datasets": datasets(),
        "outside": [
            {"name": "telemetry_raw", "stage": "telemetry", "note": "the Zerobus target: a managed Delta table the producer writes into, read by the pipeline's `telemetry`"},
        ],
    }


def main() -> None:
    text = json.dumps(build(), indent=1) + "\n"
    if "--check" in sys.argv:
        if not OUT.exists() or OUT.read_text() != text:
            raise SystemExit("content/pipeline_graph.json is not what the pipeline source says. Fix: run scripts/pipeline_graph.py")
        print("pipeline_graph.json is current")
        return
    OUT.write_text(text)
    d = json.loads(text)["datasets"]
    by = {}
    for x in d:
        by.setdefault(x["stage"], []).append(x["name"])
    print({k: len(v) for k, v in by.items()}, len(d), "datasets")


if __name__ == "__main__":
    main()
