"""Write the serving schema the Strata diagrams draw, read-only, from a workspace.

    .venv-spatial/bin/python examples/apps/strata/scripts/schema_from_dev.py --profile <cli profile> --warehouse <sql warehouse id> \
        [--schema geospatial_docs.strata] [--volume data]

It runs SELECT, DESCRIBE and SHOW statements (the Statement Execution API, through the Databricks CLI profile you name) and lists the tiles
folder of the volume. It changes nothing. It writes:

  content/serving_schema.json   the tables, views and functions of the serving layer, with every column and parameter as the workspace has it,
                                which engine reads each, the Lakebase synced tables, views and indexes, and the PMTiles archives of the volume
  content/serving_ddl.sql       the same, as the statements a drawer card shows (one `strata:snippet` block each)

The engines and the Lakebase objects come from the serving task's own definitions (examples/notebooks/strata/lakeflow/serving/_serving.py), so
the diagram follows what the task builds. The diagram reads the JSON and a test fails when the diagram, the drawer or the DDL drifts from it.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import re
import subprocess
import sys
from datetime import date
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(HERE))
from fixtures_from_dev import run  # noqa: E402
from tile_paths import without_legacy  # noqa: E402

SERVING = ROOT.parents[1] / "notebooks" / "strata" / "lakeflow" / "serving" / "_serving.py"

# The Unity Catalog tables and views the diagram draws, by group. The group is where the box sits.
TABLES = {
    "tiles": ["tiles", "tiles_mvt", "tiles_png", "tiles_webp", "tiles_terrain"],
    "lookup": ["assets", "wells", "wells_h3", "gauges_latest", "aoi_raster_stats_preset"],
    "report": ["wells_slope"],
    "lakebase_source": ["wells_wkb", "federal_land_wkb", "aoi_watersheds_wkb"],
    "scale": ["scale_aoi", "scale_screening", "scale_screening_run", "scale_change_polygons", "scale_stats"],
}
FUNCTIONS = ["tile", "assets_near", "latest_readings", "screen_aoi", "wells_on_slope", "steep_wells_by_watershed", "aoi_raster_stats", "raster_values_at_points", "scale_screened"]
# What a warehouse (DBSQL) runs, beside what the serving task says Lakehouse//RT and Lakebase run: the report, the registry and the scale tier.
DBSQL_FUNCTIONS = {"screen_aoi", "wells_on_slope", "steep_wells_by_watershed", "aoi_raster_stats", "raster_values_at_points", "scale_screened"}
DBSQL_TABLES = {"assets", "wells_slope", "aoi_raster_stats_preset"} | set(TABLES["scale"])


# The key each Lakehouse//RT lookup filters a table by, where the table has no declared key (a view or a materialized view cannot have one).
LOOKUP_KEYS = {
    "tiles": ["tileset", "tile_id"],
    "assets": ["asset_id"],
    "wells": ["well_id"],
    "gauges_latest": ["gauge_id"],
    "aoi_raster_stats_preset": ["aoi_name", "metric"],
}


def serving():
    spec = importlib.util.spec_from_file_location("_serving", SERVING)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def q(profile: str, warehouse: str, statement: str) -> list[dict]:
    return run(profile, warehouse, statement)


def split_top(s: str) -> list[str]:
    """Split a column list at its top-level commas."""
    out, depth, cur = [], 0, ""
    for ch in s:
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        if ch == "," and depth == 0:
            out.append(cur.strip())
            cur = ""
        else:
            cur += ch
    if cur.strip():
        out.append(cur.strip())
    return out


def pg_native(S, schema: str) -> list[dict]:
    """The two native Postgres tables, with their columns, read from the statements the serving task runs."""
    tables = []
    for stmt in S.pg_statements():
        m = re.match(r"CREATE TABLE IF NOT EXISTS (\S+)\.(\w+) \((.*)\)$", stmt, re.S)
        if not m:
            continue
        cols = []
        keys = []
        for part in split_top(m.group(3)):
            name, _, rest = part.partition(" ")
            if "PRIMARY KEY" in rest:
                keys.append(name)
            cols.append({"name": name, "type": re.sub(r"\s+(PRIMARY KEY|NOT NULL|DEFAULT .*|REFERENCES .*)$", "", rest).strip(), "nullable": "NOT NULL" not in rest and "PRIMARY KEY" not in rest})
        tables.append({"name": m.group(2), "schema": m.group(1), "columns": cols, "keys": keys, "statement": stmt})
    return tables


def pg_geometry(S) -> list[dict]:
    """The synced table, the view over it that rebuilds the PostGIS geometry, and the expression index the view's filters use."""
    out = []
    stmts = S.pg_statements()
    for name, meta in S.LAKEBASE_SOURCES.items():
        view = name.removesuffix("_sync") + "_geo"
        index = next(s for s in stmts if s.startswith("CREATE INDEX") and f" {name} " in s.replace("(", " ").replace(".", " . ") or f".{name} USING" in s)
        vstmt = next(s for s in stmts if s.startswith("CREATE OR REPLACE VIEW") and f".{view} " in s)
        out.append({"synced": name, "source": meta["source"], "key": meta["key"], "view": view, "index": re.search(r"INDEX IF NOT EXISTS (\w+)", index).group(1), "index_statement": index, "view_statement": vstmt})
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--profile", required=True)
    ap.add_argument("--warehouse", required=True)
    ap.add_argument("--schema", default="geospatial_docs.strata")
    ap.add_argument("--volume", default="data")
    a = ap.parse_args()
    catalog, schema = a.schema.split(".")
    S = serving()
    names = [t for group in TABLES.values() for t in group]
    inlist = ", ".join(f"'{n}'" for n in names)

    tinfo = {r["table_name"]: r for r in q(a.profile, a.warehouse, f"SELECT table_name, table_type, comment FROM {catalog}.information_schema.tables WHERE table_schema = '{schema}' AND table_name IN ({inlist})")}
    missing = [n for n in names if n not in tinfo]
    if missing:
        raise SystemExit(f"not in {a.schema}: {missing}")
    cols: dict[str, list[dict]] = {n: [] for n in names}
    for r in q(a.profile, a.warehouse, f"SELECT table_name, column_name, full_data_type, is_nullable, comment, ordinal_position FROM {catalog}.information_schema.columns WHERE table_schema = '{schema}' AND table_name IN ({inlist}) ORDER BY table_name, CAST(ordinal_position AS INT)"):
        cols[r["table_name"]].append({"name": r["column_name"], "type": r["full_data_type"], "nullable": r["is_nullable"] == "YES", "comment": r["comment"] or ""})
    keys: dict[str, list[str]] = {n: [] for n in names}
    for r in q(a.profile, a.warehouse, f"SELECT c.table_name, k.column_name FROM {catalog}.information_schema.table_constraints c JOIN {catalog}.information_schema.key_column_usage k ON c.constraint_name = k.constraint_name AND c.table_schema = k.table_schema WHERE c.table_schema = '{schema}' AND c.constraint_type = 'PRIMARY KEY' AND c.table_name IN ({inlist}) ORDER BY k.ordinal_position"):
        keys[r["table_name"]].append(r["column_name"])
    clustering: dict[str, list[str]] = {}
    for n in names:
        if tinfo[n]["table_type"] not in ("MANAGED", "EXTERNAL"):
            continue  # a view or a materialized view has no layout to describe
        d = q(a.profile, a.warehouse, f"DESCRIBE DETAIL {a.schema}.{n}")
        clustering[n] = json.loads(d[0].get("clusteringColumns") or "[]") if d else []

    view_ddl = {}
    for n in names:
        if tinfo[n]["table_type"] == "VIEW":
            view_ddl[n] = q(a.profile, a.warehouse, f"SHOW CREATE TABLE {a.schema}.{n}")[0]["createtab_stmt"]

    rt_tables = set(S.RT_TABLES)
    lb_sources = {m["source"] for m in S.LAKEBASE_SOURCES.values()}
    tables = []
    for group, members in TABLES.items():
        for n in members:
            engines = [e for e, on in (("dbsql", n in DBSQL_TABLES or (n in rt_tables and n in {"assets"})), ("rt", n in rt_tables), ("lakebase", n in lb_sources)) if on]
            if not engines:
                engines = ["dbsql"]
            tables.append({
                "name": n, "group": group, "kind": "view" if tinfo[n]["table_type"] == "VIEW" else "table",
                "comment": tinfo[n]["comment"] or "", "columns": cols[n],
                # the key a lookup uses: a declared primary key, else the clustering columns the lookup table is laid out by
                "keys": keys[n] or clustering.get(n, []) or LOOKUP_KEYS.get(n, []),
                "engines": engines,
                **({"definition": view_ddl[n]} if n in view_ddl else {}),
            })

    fn_in = ", ".join(f"'{n}'" for n in FUNCTIONS)
    routines = {r["routine_name"]: r for r in q(a.profile, a.warehouse, f"SELECT routine_name, data_type, full_data_type, comment FROM {catalog}.information_schema.routines WHERE routine_schema = '{schema}' AND routine_name IN ({fn_in})")}
    params: dict[str, list[dict]] = {n: [] for n in FUNCTIONS}
    for r in q(a.profile, a.warehouse, f"SELECT specific_name, parameter_name, full_data_type, comment, ordinal_position FROM {catalog}.information_schema.parameters WHERE specific_schema = '{schema}' AND specific_name IN ({fn_in}) ORDER BY specific_name, CAST(ordinal_position AS INT)"):
        params[r["specific_name"]].append({"name": r["parameter_name"], "type": r["full_data_type"], "comment": r["comment"] or ""})
    returns: dict[str, list[dict]] = {n: [] for n in FUNCTIONS}
    for r in q(a.profile, a.warehouse, f"SELECT specific_name, column_name, full_data_type, ordinal_position FROM {catalog}.information_schema.routine_columns WHERE specific_schema = '{schema}' AND specific_name IN ({fn_in}) ORDER BY specific_name, CAST(ordinal_position AS INT)"):
        returns[r["specific_name"]].append({"name": r["column_name"], "type": r["full_data_type"]})
    rt_fns = set(S.RT_FUNCTIONS)
    functions = []
    for n in FUNCTIONS:
        if n not in routines:
            raise SystemExit(f"function {n} is not in {a.schema}")
        r = routines[n]
        engines = [e for e, on in (("dbsql", n in DBSQL_FUNCTIONS), ("rt", n in rt_fns)) if on] or ["dbsql"]
        functions.append({"name": n, "comment": r["comment"] or "", "params": params[n], "returns": r["full_data_type"] if not returns[n] else "TABLE", "returns_columns": returns[n], "engines": engines})

    listing = subprocess.run(["databricks", "fs", "ls", f"dbfs:/Volumes/{catalog}/{schema}/{a.volume}/tiles", "-l", "--profile", a.profile], check=True, capture_output=True, text=True).stdout
    archives = []
    for line in listing.splitlines():
        parts = line.split()
        if len(parts) >= 4 and parts[0] == "FILE" and parts[3].endswith(".pmtiles"):
            archives.append({"name": parts[3], "bytes": int(parts[1])})
        elif len(parts) >= 4 and parts[0] == "DIRECTORY":
            # a tile series is a folder of `<token>.pmtiles` steps and a `series.json` root: each step is listed as `<series>/<token>.pmtiles`
            inner = subprocess.run(["databricks", "fs", "ls", f"dbfs:/Volumes/{catalog}/{schema}/{a.volume}/tiles/{parts[3]}", "-l", "--profile", a.profile], check=True, capture_output=True, text=True).stdout
            if any(x.split()[-1:] == ["series.json"] for x in inner.splitlines()):
                for x in inner.splitlines():
                    q_ = x.split()
                    if len(q_) >= 4 and q_[0] == "FILE" and q_[3].endswith(".pmtiles"):
                        archives.append({"name": f"{parts[3]}/{q_[3]}", "bytes": int(q_[1])})
    # a flat `<series>_<token>.pmtiles` that a series step replaced is legacy (the rule of scale_stats' legacy_archive rows): it is left out, as the series holds it
    keep = set(without_legacy([x["name"] for x in archives]))
    archives = sorted((x for x in archives if x["name"] in keep), key=lambda x: x["name"])
    fmt = {r["tileset"]: r["tile_type"] for r in q(a.profile, a.warehouse, f"SELECT tileset, tile_type FROM {a.schema}.tiles GROUP BY tileset, tile_type")} if any(t["name"] == "tiles" for t in tables) else {}

    out = {
        "read": date.today().isoformat(),
        "schema": a.schema,
        "volume": f"/Volumes/{catalog}/{schema}/{a.volume}/tiles",
        "tables": tables,
        "functions": functions,
        "archives": archives,
        "tileset_formats": fmt,
        "lakebase": {"schema": S.PG_SCHEMA, "synced": pg_geometry(S), "native": pg_native(S, S.PG_SCHEMA)},
    }
    (ROOT / "content" / "serving_schema.json").write_text(json.dumps(out, indent=2) + "\n")
    (ROOT / "content" / "serving_ddl.sql").write_text(ddl(out))
    print(f"wrote content/serving_schema.json ({len(tables)} tables, {len(functions)} functions, {len(archives)} archives) and content/serving_ddl.sql")


def sql_type(t: str) -> str:
    return t.upper() if t.islower() else t


def ddl(s: dict) -> str:
    """The statements a drawer card shows, one block per object. Pure: tests re-run it on the committed JSON."""
    lines = [f"-- The serving layer of {s['schema']}, written by scripts/schema_from_dev.py from the workspace's own catalog. Do not edit.", ""]
    for t in s["tables"]:
        lines.append(f"-- strata:snippet [table-{t['name']}]")
        if t.get("definition"):
            lines.append(t["definition"].strip().rstrip(";") + ";")
        else:
            lines.append(f"CREATE TABLE {s['schema']}.{t['name']} (")
            body = []
            for c in t["columns"]:
                body.append(f"  {c['name']} {sql_type(c['type'])}{'' if c['nullable'] else ' NOT NULL'}")
            lines.append(",\n".join(body))
            lines.append(");")
            if t["keys"]:
                lines.append(f"-- looked up by {', '.join(t['keys'])}")
        lines.append("-- strata:end")
        lines.append("")
    for f in s["functions"]:
        lines.append(f"-- strata:snippet [function-{f['name']}]")
        args = ", ".join(f"{p['name']} {sql_type(p['type'])}" for p in f["params"])
        if f["returns"] == "TABLE":
            ret = "TABLE (" + ", ".join(f"{c['name']} {sql_type(c['type'])}" for c in f["returns_columns"]) + ")"
        else:
            ret = sql_type(f["returns"])
        lines.append(f"CREATE FUNCTION {s['schema']}.{f['name']}({args})")
        lines.append(f"RETURNS {ret};")
        lines.append("-- strata:end")
        lines.append("")
    lb = s["lakebase"]
    for g in lb["synced"]:
        lines.append(f"-- strata:snippet [lakebase-{g['synced']}]")
        lines.append(f"-- synced from {s['schema']}.{g['source']}, key {g['key']}")
        lines.append(g["index_statement"] + ";")
        lines.append(g["view_statement"] + ";")
        lines.append("-- strata:end")
        lines.append("")
    for t in lb["native"]:
        lines.append(f"-- strata:snippet [lakebase-{t['name']}]")
        lines.append(t["statement"] + ";")
        lines.append("-- strata:end")
        lines.append("")
    lines.append("-- strata:snippet [archives]")
    lines.append(f"-- {s['volume']}")
    for a in s["archives"]:
        lines.append(f"--   {a['name']}  {a['bytes']:,} bytes")
    lines.append("-- strata:end")
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    main()
