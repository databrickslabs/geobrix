"""Compare the tiles Lakebase holds with the tiles of the Delta tables, and time the Lakebase read, on a workspace. Read-only.

    uv run --with databricks-sdk --with 'psycopg[binary]' python examples/apps/strata/scripts/lakebase_parity.py --profile <cli profile> \
        --warehouse <sql warehouse id> --catalog <c> --schema <s> [--project strata] [--sample 8] [--batch 30]

For each tileset of config/tile_catalog.json whose table is synced to Lakebase (`<table>_sync`):
  parity   `--sample` tile ids chosen in Lakebase are read from Lakebase and from the Delta table on the SQL warehouse; the bytes must be equal;
  timing   a view of `--batch` adjacent tile ids read in one statement (`tile_id = ANY(...)`), five times: the time seen from here, and the time Postgres
           reports for the statement (EXPLAIN ANALYZE), which leaves the distance to the workspace out.
Exit 1 when a tile differs or a tileset has no row in its synced table.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import statistics
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def cli(*args: str, profile: str) -> dict:
    return json.loads(subprocess.run(["databricks", *args, "--profile", profile, "-o", "json"], check=True, capture_output=True, text=True).stdout)


def delta_tiles(profile: str, warehouse: str, table: str, tileset: str, time_col: str | None, time_value: int | None, ids: list[int]) -> dict[int, str]:
    where = f"tileset = '{tileset}'" + (f" AND {time_col} = {int(time_value)}" if time_col else "") + f" AND tile_id IN ({', '.join(str(int(i)) for i in ids)})"
    body = {"warehouse_id": warehouse, "statement": f"SELECT tile_id, tile FROM {table} WHERE {where}", "wait_timeout": "50s", "format": "JSON_ARRAY", "disposition": "INLINE"}
    out = subprocess.run(["databricks", "api", "post", "/api/2.0/sql/statements", "--json", json.dumps(body), "--profile", profile], check=True, capture_output=True, text=True).stdout
    r = json.loads(out)
    if r["status"]["state"] != "SUCCEEDED":
        raise RuntimeError(f"{table}: {r['status']}")
    return {int(row[0]): hashlib.sha1(base64.b64decode(row[1])).hexdigest() for row in r.get("result", {}).get("data_array", [])}


def delta_count(profile: str, warehouse: str, table: str, tileset: str, time_col: str | None, time_value: int | None) -> int:
    where = f"tileset = '{tileset}'" + (f" AND {time_col} = {int(time_value)}" if time_col else "")
    body = {"warehouse_id": warehouse, "statement": f"SELECT count(*) FROM {table} WHERE {where}", "wait_timeout": "50s", "format": "JSON_ARRAY", "disposition": "INLINE"}
    out = subprocess.run(["databricks", "api", "post", "/api/2.0/sql/statements", "--json", json.dumps(body), "--profile", profile], check=True, capture_output=True, text=True).stdout
    return int(json.loads(out)["result"]["data_array"][0][0])


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--profile", required=True)
    ap.add_argument("--warehouse", required=True)
    ap.add_argument("--catalog", required=True)
    ap.add_argument("--schema", required=True)
    ap.add_argument("--project", default="strata")
    ap.add_argument("--sample", type=int, default=8)
    ap.add_argument("--batch", type=int, default=30)
    ns = ap.parse_args()
    import psycopg

    ep = f"projects/{ns.project}/branches/production/endpoints/primary"
    e = cli("postgres", "get-endpoint", ep, profile=ns.profile)
    token = cli("postgres", "generate-database-credential", ep, profile=ns.profile)["token"]
    me = cli("current-user", "me", profile=ns.profile)["userName"]
    conn = psycopg.connect(host=e["status"]["hosts"]["host"], dbname="databricks_postgres", user=me, password=token, sslmode="require", autocommit=True)
    conn.read_only = True
    cur = conn.cursor()
    catalog = json.loads((ROOT / "config" / "tile_catalog.json").read_text())["tilesets"]
    bad: list[str] = []
    print(f"{'tileset':22} {'parity':>9} {'batch ms (here) p50/max':>25} {'Postgres ms p50/max':>21}")
    for name, c in catalog.items():
        pg_table = f"public.{c['table']}_sync"
        tileset, tcol, tval = c.get("tileset", name), c.get("time_col"), c.get("time")
        where, args = "tileset = %s" + (f" AND {tcol} = %s" if tcol else ""), [tileset] + ([tval] if tcol else [])
        try:
            cur.execute(f"SELECT tile_id FROM {pg_table} WHERE {where} ORDER BY tile_id LIMIT 4000", args)
        except Exception as ex:  # noqa: BLE001
            conn.rollback()
            print(f"{name:22} not synced ({str(ex).splitlines()[0][:60]})")
            continue
        ids = [r[0] for r in cur.fetchall()]
        if not ids:
            # a tileset the workspace has not made has no rows in either place; one that has rows in the Delta table and none here is a failed sync
            n = delta_count(ns.profile, ns.warehouse, f"{ns.catalog}.{ns.schema}.{c['table']}", tileset, tcol, tval)
            print(f"{name:22} no rows in {pg_table}" + (" (the workspace has not made it)" if n == 0 else f": the Delta table has {n}"))
            if n:
                bad.append(f"{name}: {n} tiles in the Delta table, none in Lakebase")
            continue
        step = max(1, len(ids) // ns.sample)
        pick = ids[::step][: ns.sample]
        cur.execute(f"SELECT tile_id, tile FROM {pg_table} WHERE {where} AND tile_id = ANY(%s::bigint[])", args + [pick])
        lake = {r[0]: hashlib.sha1(bytes(r[1])).hexdigest() for r in cur.fetchall()}
        delta = delta_tiles(ns.profile, ns.warehouse, f"{ns.catalog}.{ns.schema}.{c['table']}", tileset, tcol, tval, pick)
        same = sum(1 for i in pick if lake.get(i) == delta.get(i) and i in lake)
        if same != len(pick):
            bad.append(f"{name}: {len(pick) - same} of {len(pick)} tiles differ or are absent")
        view = ids[len(ids) // 2 : len(ids) // 2 + ns.batch]
        here, db = [], []
        for _ in range(5):
            t0 = time.perf_counter()
            cur.execute(f"SELECT tile_id, tile FROM {pg_table} WHERE {where} AND tile_id = ANY(%s::bigint[])", args + [view])
            cur.fetchall()
            here.append((time.perf_counter() - t0) * 1000)
            cur.execute(f"EXPLAIN (ANALYZE, FORMAT JSON) SELECT tile_id, tile FROM {pg_table} WHERE {where} AND tile_id = ANY(%s::bigint[])", args + [view])
            db.append(cur.fetchone()[0][0]["Execution Time"])
        print(f"{name:22} {same:>4}/{len(pick):<4} {statistics.median(here):>14.0f} / {max(here):<6.0f} {statistics.median(db):>14.1f} / {max(db):<5.1f}")
    for b in bad:
        print("FAIL", b)
    print("ok" if not bad else f"{len(bad)} problem(s)")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
