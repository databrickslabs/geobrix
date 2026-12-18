"""P3 of the native spatial types plan: what a native `GEOMETRY(<srid>)` column does for storage, against WKB, on one SQL warehouse.

Three tables of the same rows in the same order (one source table of building footprints, ordered by an H3 cell so each file covers
a small area):

- `<prefix>_native`: `geom GEOMETRY(4326)`. Delta keeps the bounding box of each file's geometries and skips files with it.
- `<prefix>_wkb`: `geom BINARY`, plain WKB. Delta keeps no statistics on it that a spatial predicate can use.
- `<prefix>_wkb_bbox`: the WKB column plus four `DOUBLE` columns (its bounding box), the manual way to skip files with WKB.

Queries: a selective `st_intersects` filter at three sizes, and a spatial join of the whole table to a grid of squares. Each round runs
every query on every table, in a rotated order, with a literal that changes each round (so the result cache cannot answer). The
numbers come from the warehouse's query history, not from a timer in this process: files read and pruned, bytes read, and the
execution time. The median of rounds 2 to N is reported (round 1 warms the disk cache).

Usage: ``python -m databricks.labs.gbx.bench.native_storage {prepare|run|drop} --profile P --warehouse ID --schema CATALOG.SCHEMA``.
"""

from __future__ import annotations

import argparse
import json
import statistics
import subprocess
import sys
import time
from typing import Dict, List, Optional

DEFAULT_SOURCE = "geospatial_docs.data.open_buildings"  # WKT in `geometry`, `longitude`, `latitude`, `area_in_meters`, `confidence`
PREFIX = "nb_storage"
VARIANTS = ("native", "wkb", "wkb_bbox")
# the centre of the densest part of the source, and the half-widths (degrees) of the three filters
CENTRE = (-117.0, 32.52)
FILTERS = {"tiny": 0.005, "small": 0.05, "medium": 0.4}
COPY_SHIFT = 4.0  # degrees east per copy, wider than the source (3.4 degrees)
GRID_STEP = 0.05  # degrees: the squares of the join
GRID = (-117.3, -113.7, 31.5, 32.9)  # lon min, lon max, lat min, lat max


class Warehouse:
    """A SQL warehouse reached through the Databricks CLI (`databricks api`), under one profile."""

    def __init__(self, profile: str, warehouse_id: str):
        self.profile, self.warehouse_id = profile, warehouse_id

    def _api(self, verb: str, path: str, body: Optional[dict] = None) -> dict:
        cmd = ["databricks", "api", verb, path, "--profile", self.profile]
        if body is not None:
            cmd += ["--json", json.dumps(body)]
        r = subprocess.run(cmd, capture_output=True, text=True)
        if r.returncode != 0:
            raise RuntimeError(
                f"databricks api {verb} {path}: {r.stderr.strip()[:400]}"
            )
        return json.loads(r.stdout or "{}")

    def run(self, sql: str, wait_s: int = 600) -> Dict:
        """Run one statement and wait for it; returns the statement response (with `statement_id`, `result`)."""
        body = {
            "warehouse_id": self.warehouse_id,
            "statement": sql,
            "wait_timeout": "30s",
            "on_wait_timeout": "CONTINUE",
            "disposition": "INLINE",
            "format": "JSON_ARRAY",
        }
        d = self._api("post", "/api/2.0/sql/statements", body)
        t0 = time.time()
        while d["status"]["state"] in ("PENDING", "RUNNING"):
            if time.time() - t0 > wait_s:
                raise TimeoutError(
                    f"statement {d['statement_id']} still running after {wait_s} s"
                )
            time.sleep(2)
            d = self._api("get", f"/api/2.0/sql/statements/{d['statement_id']}")
        if d["status"]["state"] != "SUCCEEDED":
            raise RuntimeError(
                f"{d['status']['state']}: {d['status'].get('error', {}).get('message', '')[:600]}\n{sql[:300]}"
            )
        return d

    def history(self, statement_ids: List[str], tries: int = 30) -> Dict[str, Dict]:
        """The query history rows (with metrics) of the statements; history lags a statement by seconds to a minute."""
        want, got = set(statement_ids), {}
        for _ in range(tries):
            for i in range(0, len(statement_ids), 40):
                chunk = [s for s in statement_ids[i : i + 40] if s not in got]
                if not chunk:
                    continue
                q = "&".join(f"filter_by.statement_ids={s}" for s in chunk)
                d = self._api(
                    "get",
                    f"/api/2.0/sql/history/queries?include_metrics=true&max_results=100&{q}",
                )
                for row in d.get("res", []) or []:
                    if row.get("metrics") and row.get("status") in (
                        "FINISHED",
                        "FAILED",
                        "CANCELED",
                    ):
                        got[row["query_id"]] = row
            if want <= set(got):
                break
            time.sleep(10)
        return got


def _t(schema: str, variant: str) -> str:
    return f"{schema}.{PREFIX}_{variant}"


def prepare(
    wh: Warehouse,
    schema: str,
    source: str = DEFAULT_SOURCE,
    files: int = 64,
    copies: int = 1,
) -> None:
    """Build the three tables and the grid of squares, once. Each table is `files` files, range-partitioned on (cell, id): the same
    rows in the same files for every table, each file one small area, so there are files to skip. `copies` > 1 repeats the source that
    many times, each copy moved east by `COPY_SHIFT` degrees (real shapes, a larger table); a filter near `CENTRE` meets copy 0.
    """
    shifted = "st_translate(st_geomfromtext(geometry, 4326), k * %s, 0)" % COPY_SHIFT
    base = (
        f"SELECT row_number() OVER (ORDER BY h3_longlatash3(st_x(st_centroid(gg)), st_y(st_centroid(gg)), 7), st_x(st_centroid(gg)), "
        f"st_y(st_centroid(gg))) AS id, h3_longlatash3(st_x(st_centroid(gg)), st_y(st_centroid(gg)), 7) AS cell, area_in_meters, confidence, "
        f"CAST(gg AS GEOMETRY(4326)) AS g FROM (SELECT area_in_meters, confidence, {shifted} AS gg FROM {source} "
        f"CROSS JOIN (SELECT explode(sequence(0, {copies - 1})) AS k))"
    )
    props = "TBLPROPERTIES ('delta.autoOptimize.optimizeWrite' = 'false')"
    hint = f"/*+ REPARTITION_BY_RANGE({files}, cell, id) */"
    stage = f"{schema}.{PREFIX}_stage"
    wh.run(f"CREATE OR REPLACE TABLE {stage} AS {base}")
    wh.run(
        f"CREATE OR REPLACE TABLE {_t(schema, 'native')} {props} AS "
        f"SELECT {hint} id, cell, area_in_meters, confidence, g AS geom FROM {stage}"
    )
    wh.run(
        f"CREATE OR REPLACE TABLE {_t(schema, 'wkb')} {props} AS "
        f"SELECT {hint} id, cell, area_in_meters, confidence, st_asbinary(g) AS geom FROM {stage}"
    )
    wh.run(
        f"CREATE OR REPLACE TABLE {_t(schema, 'wkb_bbox')} {props} AS "
        f"SELECT {hint} id, cell, area_in_meters, confidence, st_asbinary(g) AS geom, st_xmin(g) AS xmin, st_ymin(g) AS ymin, "
        f"st_xmax(g) AS xmax, st_ymax(g) AS ymax FROM {stage}"
    )
    x0, x1, y0, y1 = GRID
    nx, ny = round((x1 - x0) / GRID_STEP), round((y1 - y0) / GRID_STEP)
    cells = (
        f"SELECT {x0} + i * {GRID_STEP} AS x, {y0} + j * {GRID_STEP} AS y FROM (SELECT explode(sequence(0, {nx - 1})) AS i) "
        f"CROSS JOIN (SELECT explode(sequence(0, {ny - 1})) AS j)"
    )
    ring = (
        "concat('POLYGON((', x, ' ', y, ', ', x + {s}, ' ', y, ', ', x + {s}, ' ', y + {s}, ', ', x, ' ', y + {s}, ', ', x, ' ', y, '))')"
    ).format(s=GRID_STEP)
    wh.run(
        f"CREATE OR REPLACE TABLE {schema}.{PREFIX}_zones AS SELECT row_number() OVER (ORDER BY x, y) AS zone, "
        f"CAST(st_geomfromtext({ring}, 4326) AS GEOMETRY(4326)) AS geom FROM ({cells})"
    )
    wh.run(
        f"CREATE OR REPLACE TABLE {schema}.{PREFIX}_zones_wkb AS SELECT zone, st_asbinary(geom) AS geom FROM {schema}.{PREFIX}_zones"
    )
    wh.run(f"DROP TABLE IF EXISTS {stage}")


def detail(wh: Warehouse, schema: str) -> Dict[str, Dict]:
    out = {}
    for v in VARIANTS:
        d = wh.run(f"DESCRIBE DETAIL {_t(schema, v)}")
        cols = [c["name"] for c in d["manifest"]["schema"]["columns"]]
        row = dict(zip(cols, d["result"]["data_array"][0]))
        out[v] = {
            "numFiles": int(row["numFiles"]),
            "sizeInBytes": int(row["sizeInBytes"]),
        }
    return out


def _box(half: float, jitter: float):
    cx, cy = CENTRE
    return (
        cx - half + jitter,
        cy - half + jitter,
        cx + half + jitter,
        cy + half + jitter,
    )


def _poly(b) -> str:
    x0, y0, x1, y1 = b
    return f"st_geomfromtext('POLYGON(({x0:.9f} {y0:.9f}, {x1:.9f} {y0:.9f}, {x1:.9f} {y1:.9f}, {x0:.9f} {y1:.9f}, {x0:.9f} {y0:.9f}))', 4326)"


def filter_sql(schema: str, variant: str, name: str, rnd: int) -> str:
    b = _box(FILTERS[name], rnd * 1e-9)
    poly = _poly(b)
    t = _t(schema, variant)
    if variant == "native":
        return f"SELECT count(*), sum(area_in_meters) FROM {t} WHERE st_intersects(geom, {poly})"
    if variant == "wkb":
        return f"SELECT count(*), sum(area_in_meters) FROM {t} WHERE st_intersects(st_geomfromwkb(geom, 4326), {poly})"
    x0, y0, x1, y1 = b
    return (
        f"SELECT count(*), sum(area_in_meters) FROM {t} WHERE xmax >= {x0:.9f} AND xmin <= {x1:.9f} AND ymax >= {y0:.9f} "
        f"AND ymin <= {y1:.9f} AND st_intersects(st_geomfromwkb(geom, 4326), {poly})"
    )


def join_sql(schema: str, variant: str, rnd: int) -> str:
    t = _t(schema, variant)
    z = f"{schema}.{PREFIX}_zones"
    zw = f"{schema}.{PREFIX}_zones_wkb"
    tag = f"/* round {rnd} */"
    if variant == "native":
        return f"{tag} SELECT count(*), count(DISTINCT z.zone) FROM {t} b JOIN {z} z ON st_intersects(b.geom, z.geom) WHERE b.confidence >= {0.6 + rnd * 1e-9:.10f}"
    return (
        f"{tag} SELECT count(*), count(DISTINCT z.zone) FROM {t} b JOIN {zw} z ON "
        f"st_intersects(st_geomfromwkb(b.geom, 4326), st_geomfromwkb(z.geom, 4326)) WHERE b.confidence >= {0.6 + rnd * 1e-9:.10f}"
    )


QUERIES = [f"filter-{n}" for n in FILTERS] + ["join"]


def sql_of(schema: str, variant: str, query: str, rnd: int) -> str:
    if query == "join":
        return join_sql(schema, variant, rnd)
    return filter_sql(schema, variant, query.split("-", 1)[1], rnd)


def run(
    wh: Warehouse, schema: str, rounds: int, queries=None, variants=VARIANTS
) -> List[Dict]:
    """Run every query on every table each round, the variant order rotated by round; returns one row per statement."""
    queries = list(queries or QUERIES)
    sent = []
    for rnd in range(1, rounds + 1):
        for qi, q in enumerate(queries):
            order = list(variants)
            k = (rnd + qi) % len(order)
            order = order[k:] + order[:k]
            for v in order:
                d = wh.run(sql_of(schema, v, q, rnd))
                sent.append(
                    {
                        "round": rnd,
                        "query": q,
                        "variant": v,
                        "statement_id": d["statement_id"],
                        "result": d["result"]["data_array"][0],
                    }
                )
                print(
                    f"[round {rnd}/{rounds}] {q:14s} {v:9s} -> {d['result']['data_array'][0]}",
                    flush=True,
                )
    hist = wh.history([s["statement_id"] for s in sent])
    for s in sent:
        m = (hist.get(s["statement_id"]) or {}).get("metrics") or {}
        s.update(
            {
                "files_read": m.get("read_files_count"),
                "files_pruned": m.get("pruned_files_count"),
                "bytes_read": m.get("read_bytes"),
                "rows_read": m.get("rows_read_count"),
                "exec_ms": m.get("execution_total_time_ms", m.get("execution_time_ms")),
                "total_ms": m.get("total_time_ms"),
                "photon_ms": m.get("photon_total_time_ms"),
            }
        )
    return sent


def summarize(rows: List[Dict]) -> str:
    """A markdown table: per query and variant, the median of rounds 2 to N."""
    lines = [
        "| query | table | files read | files pruned | MB read | rows read | exec s (median) | total s (median) |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for q in QUERIES:
        for v in VARIANTS:
            rs = [
                r
                for r in rows
                if r["query"] == q and r["variant"] == v and r["round"] >= 2
            ]
            if not rs:
                continue

            def med(k):
                xs = [r[k] for r in rs if r.get(k) is not None]
                return statistics.median(xs) if xs else None

            def f(x, scale=1.0, nd=2):
                return "-" if x is None else f"{x / scale:.{nd}f}"

            lines.append(
                f"| {q} | {v} | {f(med('files_read'), 1, 0)} | {f(med('files_pruned'), 1, 0)} | {f(med('bytes_read'), 1e6, 1)} | "
                f"{f(med('rows_read'), 1, 0)} | {f(med('exec_ms'), 1000)} | {f(med('total_ms'), 1000)} |"
            )
    return "\n".join(lines)


def drop(wh: Warehouse, schema: str) -> None:
    for v in VARIANTS:
        wh.run(f"DROP TABLE IF EXISTS {_t(schema, v)}")
    for t in ("zones", "zones_wkb", "stage"):
        wh.run(f"DROP TABLE IF EXISTS {schema}.{PREFIX}_{t}")


def main(argv=None) -> int:
    global PREFIX
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("action", choices=("prepare", "detail", "run", "drop"))
    p.add_argument("--profile", required=True)
    p.add_argument("--warehouse", required=True)
    p.add_argument("--schema", required=True, help="CATALOG.SCHEMA of the tables")
    p.add_argument("--source", default=DEFAULT_SOURCE)
    p.add_argument("--files", type=int, default=64)
    p.add_argument("--copies", type=int, default=1)
    p.add_argument("--prefix", default=PREFIX)
    p.add_argument("--rounds", type=int, default=5)
    p.add_argument("--queries", default="")
    p.add_argument("--out", default="")
    a = p.parse_args(argv)
    PREFIX = a.prefix  # noqa: F841 (module global)
    wh = Warehouse(a.profile, a.warehouse)
    if a.action == "prepare":
        prepare(wh, a.schema, a.source, a.files, a.copies)
        print(json.dumps(detail(wh, a.schema), indent=1))
    elif a.action == "detail":
        print(json.dumps(detail(wh, a.schema), indent=1))
    elif a.action == "run":
        rows = run(
            wh, a.schema, a.rounds, [q for q in a.queries.split(",") if q] or None
        )
        if a.out:
            with open(a.out, "w") as fh:
                json.dump(rows, fh, indent=1)
        print(summarize(rows))
    else:
        drop(wh, a.schema)
    return 0


if __name__ == "__main__":
    sys.exit(main())
