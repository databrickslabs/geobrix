"""Write the fixtures that are real measurements of the two preset AOIs, from a workspace, read-only.

    .venv-spatial/bin/python examples/apps/strata/scripts/fixtures_from_dev.py --profile <cli profile> --warehouse <sql warehouse id> \
        [--schema geospatial_docs.strata]

It runs SELECTs only (the Statement Execution API, through the Databricks CLI profile you name) and writes:

  scripts/fixture_wells.json          the wells inside each AOI: well_id, operator, state, status, spud_year, lon, lat (queries/aoi_wells.json is made from it)
  fixtures/engines/screen_aoi.json    the screening report of the hero AOI: screen_aoi(wkt)
  fixtures/engines/screen_aoi_escarpment.json   the same for the escarpment lease

The AOI polygons are read from config/hero_aoi.json and config/escarpment_aoi.json, so a moved lease is one rerun of this script
and then make_fixtures.py. The raster rows of a report are the function's own answer for the polygon (a live read), as the
preset table will hold after the pipeline is rerun: refresh them at integration (see fixtures/README.md).
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RASTER = {"slope_gt_10pct_acres", "disturbed_acres", "mean_slope_pct", "min_elevation_m", "max_elevation_m", "mean_elevation_m"}


def run(profile: str, warehouse: str, statement: str, typed: bool = False) -> list[dict]:
    body = json.dumps({"warehouse_id": warehouse, "statement": statement, "wait_timeout": "50s", "on_wait_timeout": "CONTINUE", "format": "JSON_ARRAY", "disposition": "INLINE"})

    def call(*args):
        out = subprocess.run(["databricks", "api", *args, "--profile", profile], check=True, capture_output=True, text=True).stdout
        return json.loads(out)

    r = call("post", "/api/2.0/sql/statements", "--json", body)
    for _ in range(120):
        if r["status"]["state"] in ("SUCCEEDED", "FAILED", "CANCELED", "CLOSED"):
            break
        time.sleep(5)
        r = call("get", f"/api/2.0/sql/statements/{r['statement_id']}")
    if r["status"]["state"] != "SUCCEEDED":
        raise SystemExit(f"statement did not succeed: {r['status']}")
    cols = [c["name"] for c in r["manifest"]["schema"]["columns"]]
    kinds = [c.get("type_name", "") for c in r["manifest"]["schema"]["columns"]]

    def cell(v, kind):
        # The statement API gives text; with `typed` the numbers and booleans are what their column says they are, and a NULL stays null.
        if not typed or v is None:
            return v
        if kind in ("INT", "LONG", "SHORT", "BYTE", "DOUBLE", "FLOAT", "DECIMAL"):
            return number(v)
        if kind == "BOOLEAN":
            return v == "true"
        return v

    return [dict(zip(cols, (cell(v, k) for v, k in zip(row, kinds)))) for row in r.get("result", {}).get("data_array", [])]


def number(v: str) -> float | int:
    f = float(v)
    return int(f) if f.is_integer() else f


NUMERIC = {"bytes", "rows", "files", "tiles", "objects", "bytes_unknown", "seconds", "input_bytes", "input_rows", "input_objects", "dbus", "cost_usd", "run_tasks", "run_dbus", "run_cost_usd", "usage_records"}


def scale_fixtures(profile: str, warehouse: str, schema: str) -> None:
    """fixtures/queries/scale_stats.json, scale_summary.json and bigger_runs.json: the three scale tables as they are today, every column
    (the statement API gives text; the numeric columns are numbers again, and a NULL stays null)."""
    for table in ("scale_stats", "scale_summary", "bigger_runs", "scale_cost"):
        rows = run(profile, warehouse, f"SELECT * FROM {schema}.{table}")
        out = [{k: (number(v) if k in NUMERIC and v is not None else v) for k, v in r.items()} for r in rows]
        (ROOT / "fixtures" / "queries" / f"{table}.json").write_text(json.dumps(out, indent=1) + "\n")
        print(f"{table}: {len(out)} rows")


def raster_fixtures(profile: str, warehouse: str, schema: str, names: tuple[str, ...] | None = None) -> None:
    """fixtures/queries/change_summary.json, change_polygons.json (every column but the geometry), change_pieces_windows.json (the pieces of each
    lease's window), raster_kinds.json, viewshed_summary.json and aoi_products.json: the raster act's tables as they are today."""
    queries = {
        "change_summary": f"SELECT * FROM {schema}.change_summary ORDER BY aoi_name",
        "change_polygons": f"SELECT id, acres, first_year, last_year, nearest_well_m, has_well_100m, is_pad FROM {schema}.change_polygons ORDER BY id",
        "viewshed_summary": f"SELECT pad_id, aoi_name, st_x(pad_geom) AS pad_lon, st_y(pad_geom) AS pad_lat, elevation_m, observer_height_m, target_height_m, radius_km, visible_acres, visible_km2, visible_pixels, pixel_m2 FROM {schema}.viewshed_summary",
        "change_pieces_windows": f"SELECT window_name, count(*) AS pieces FROM {schema}.change_pieces GROUP BY window_name ORDER BY window_name",
        "raster_kinds": f"SELECT kind, count(*) AS rasters FROM {schema}.rasters GROUP BY kind ORDER BY kind",
        "aoi_products": f"SELECT aoi_name, kind, bytes, crs, pixel_size_m, width, height, vintage, note FROM {schema}.aoi_products ORDER BY aoi_name, kind",
    }
    for name, sql in queries.items():
        if names is not None and name not in names:
            continue
        rows = run(profile, warehouse, sql, typed=True)
        (ROOT / "fixtures" / "queries" / f"{name}.json").write_text(json.dumps(rows, indent=1) + "\n")
        print(f"{name}: {len(rows)} rows")


def screening_fixtures(profile: str, warehouse: str, schema: str) -> None:
    """The basin screening beat: the run (what was read, how long), one row for each 0.04 degree cell (the columns the map and its tooltip read; a cell's
    id is c<i>_<j> and its box is i and j times the cell size), and the best ten cells of the first area, as `scale_screened('aoi_s', 10)` returns them."""
    queries = {
        "scale_screening_run": f"SELECT * FROM {schema}.scale_screening_run",
        "scale_screening_cells": f"SELECT i, j, county, state, classes_hit, wells_active, wells_permitted, buildings, storage_tanks, CAST(ceil(pipeline_km) AS INT) AS pipeline_km, CAST(ceil(roads_km) AS INT) AS roads_km, CAST(ceil(powerline_km) AS INT) AS powerline_km, blm_leases + glo_leases AS leases FROM {schema}.scale_screening ORDER BY i, j",
        "scale_screening_top": f"SELECT cell_id, county, state, west, south, east, north, classes_hit, wells, wells_active, wells_permitted, buildings, storage_tanks, pipeline_km, roads_km, powerline_km, blm_leases, glo_leases, rank FROM {schema}.scale_screened('aoi_s', 10)",
    }
    for name, sql in queries.items():
        rows = run(profile, warehouse, sql, typed=True)
        (ROOT / "fixtures" / "queries" / f"{name}.json").write_text(json.dumps(rows, separators=(",", ":")) + "\n")
        print(f"{name}: {len(rows)} rows")


def scale_change_fixtures(profile: str, warehouse: str, schema: str) -> None:
    """The change over Loving and Ward: the one summary row, the two counties' outlines, the centroid of every polygon (for the overview below the
    tiles' first zoom), and the table rows of the polygons in the window of the committed tile subset (the live query reads every row). The tile carries each
    polygon's acres, pad flag and well flag; the table gives what the tile lacks, the two flights and the distance to the nearest well."""
    w = json.loads((ROOT / "fixtures" / "change_aoi_s_window.json").read_text())["bbox"]
    box = f"POLYGON(({w[0]} {w[1]}, {w[2]} {w[1]}, {w[2]} {w[3]}, {w[0]} {w[3]}, {w[0]} {w[1]}))"
    queries = {
        "scale_change_summary": f"SELECT * FROM {schema}.scale_change_summary WHERE aoi_name = 'aoi_s'",
        "scale_aoi_s_outline": f"SELECT name, st_asgeojson(st_simplify(geom, 0.003)) AS geojson FROM {schema}.scale_aoi WHERE in_aoi_s AND kind = 'county' ORDER BY name",
        "scale_change_counts": f"""WITH a AS (SELECT st_union_agg(geom) AS g FROM {schema}.scale_aoi WHERE in_aoi_s)
SELECT count(*) AS total, count_if(st_intersects(p.geometry, a.g)) AS in_counties, count_if(NOT st_intersects(p.geometry, a.g)) AS outside,
       count_if(p.is_pad) AS pads_total, count_if(p.is_pad AND st_contains(a.g, st_centroid(p.geometry))) AS pads_in_counties
FROM {schema}.scale_change_polygons p CROSS JOIN a""",
        "scale_change_centroids": f"SELECT round(st_x(st_centroid(geometry)), 3) AS lon, round(st_y(st_centroid(geometry)), 3) AS lat, CAST(round(acres) AS INT) AS acres FROM {schema}.scale_change_polygons ORDER BY id",
        "scale_change_polygons_meta": f"SELECT id, first_year, last_year, nearest_well_m FROM {schema}.scale_change_polygons WHERE st_intersects(geometry, st_geomfromtext('{box}', 4326)) ORDER BY id",
    }
    for name, sql in queries.items():
        rows = run(profile, warehouse, sql, typed=True)
        (ROOT / "fixtures" / "queries" / f"{name}.json").write_text(json.dumps(rows, separators=(",", ":")) + "\n")
        print(f"{name}: {len(rows)} rows")


def registry_fixtures(profile: str, warehouse: str, schema: str) -> None:
    """fixtures/queries/registry.json and complex.json: the app's own two queries (config/queries/registry.sql and complex.sql), run on the workspace as they are, with the
    schema named in place of the parameter. The registry and the hero polygon's vertices at each level of detail are the pipeline's, not numbers made up here."""
    import re

    for name in ("registry", "complex"):
        text = (ROOT / "config" / "queries" / f"{name}.sql").read_text()
        text = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("--"))
        text = re.sub(r"IDENTIFIER\(:strata_schema \|\| '\.(\w+)'\)", lambda m: f"{schema}.{m.group(1)}", text)
        rows = run(profile, warehouse, text, typed=True)
        (ROOT / "fixtures" / "queries" / f"{name}.json").write_text(json.dumps(rows, indent=1) + "\n")
        print(f"{name}: {len(rows)} rows")


def emit_fixtures(profile: str, warehouse: str, schema: str) -> None:
    """The methane step's queries, read from the workspace where the plumes are made (EMIT is on the fevm workspace, not on dev): the plumes' numbers, the
    wells and pads within 1 km of the strongest plume, and the 1 km line round its outline. No operator or asset name is selected."""
    q = ROOT / "fixtures" / "queries"
    for name in ("emit_plumes_meta", "emit_plume_assets", "emit_plume_ring"):
        sql = (ROOT / "config" / "queries" / f"{name}.sql").read_text()
        sql = "\n".join(line for line in sql.splitlines() if not line.lstrip().startswith("--"))
        sql = re.sub(r"IDENTIFIER\(:strata_schema \|\| '\.(\w+)'\)", lambda m: f"{schema}.{m.group(1)}", sql)
        rows = run(profile, warehouse, sql, typed=True)
        assert "operator" not in json.dumps(rows).lower() and "asset_name" not in json.dumps(rows).lower(), f"{name} carries a name"
        (q / f"{name}.json").write_text(json.dumps(rows, indent=1) + "\n")
        print(f"{name}: {len(rows)} rows")


def places_fixtures(profile: str, warehouse: str, schema: str) -> None:
    """client/src/map/places.json: where each id an answer of the Agent step can name is, so an answer that carries ids and no coordinates still draws.

    The new-pad ids of `change_polygons` and the gauge ids of `gauges_latest` map to [lon, lat]; the HUC-12 codes of `silver_watersheds` to [lon, lat, name].
    All are the centroid of the geometry, rounded to 5 decimals (about a metre). Three SELECTs. Regenerate when the change task, the gauges or the watersheds are rebuilt;
    `client/src/__tests__/places.test.ts` holds the file to a size budget and to every id the fixtures name.
    """
    pads = run(profile, warehouse, f"SELECT id, st_x(st_centroid(geometry)) AS lon, st_y(st_centroid(geometry)) AS lat FROM {schema}.change_polygons ORDER BY id")
    hucs = run(profile, warehouse, f"SELECT huc, name, st_x(st_centroid(geom)) AS lon, st_y(st_centroid(geom)) AS lat FROM {schema}.silver_watersheds WHERE huc_level = 12 ORDER BY huc")
    gauges = run(profile, warehouse, f"SELECT gauge_id, st_x(geom) AS lon, st_y(geom) AS lat FROM {schema}.gauges_latest ORDER BY gauge_id")
    def xy(r):
        return [round(float(r["lon"]), 5), round(float(r["lat"]), 5)]

    out = {
        "pads": {r["id"]: xy(r) for r in pads},
        "huc12": {r["huc"]: [*xy(r), r["name"]] for r in hucs},
        "gauges": {r["gauge_id"]: xy(r) for r in gauges},
    }
    path = ROOT / "client" / "src" / "map" / "places.json"
    path.write_text(json.dumps(out, separators=(",", ":"), sort_keys=True) + "\n")
    print(f"places: {len(out['pads'])} pads, {len(out['huc12'])} HUC-12, {len(out['gauges'])} gauges, {path.stat().st_size} bytes")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", choices=["all", "scale", "raster", "screening", "scale-change", "registry", "leases", "emit", "places"], default="all", help="places: only client/src/map/places.json, the lookup that puts the ids of a Genie answer (new pads, HUC-12 watersheds, gauges) on the map; emit: only the methane step's queries (run it on the workspace where the plumes are made, with --schema geospatial_catalog.strata); leases: only the wells and the screening report of each preset lease; scale: only the scale tables (fixtures/queries/scale_*.json, bigger_runs.json); raster: only the raster act's tables (change_summary, change_polygons, viewshed_summary, aoi_products)")
    ap.add_argument("--profile", required=True)
    ap.add_argument("--warehouse", required=True)
    ap.add_argument("--schema", default="geospatial_docs.strata")
    a = ap.parse_args()
    if a.only == "raster":
        raster_fixtures(a.profile, a.warehouse, a.schema)
        return
    if a.only == "places":
        places_fixtures(a.profile, a.warehouse, a.schema)
        return
    if a.only == "emit":
        emit_fixtures(a.profile, a.warehouse, a.schema)
        return
    if a.only == "registry":
        registry_fixtures(a.profile, a.warehouse, a.schema)
        return
    if a.only == "scale-change":
        scale_change_fixtures(a.profile, a.warehouse, a.schema)
        return
    if a.only == "screening":
        screening_fixtures(a.profile, a.warehouse, a.schema)
        return
    if a.only != "leases":
        scale_fixtures(a.profile, a.warehouse, a.schema)
        if a.only == "scale":
            return
        raster_fixtures(a.profile, a.warehouse, a.schema)
        screening_fixtures(a.profile, a.warehouse, a.schema)
    lease_fixtures(a)


def lease_fixtures(a) -> None:
    """The wells inside each preset lease and the screening report of each, read from the polygons of `config/*_aoi.json`; with `--only leases`
    also the two tables that follow a lease (the viewshed of its pad and its products)."""
    if a.only == "leases":
        raster_fixtures(a.profile, a.warehouse, a.schema, ("viewshed_summary", "aoi_products"))
    wells_out, reports = [], {}
    for name, report_file in (("hero", "screen_aoi.json"), ("escarpment", "screen_aoi_escarpment.json")):
        wkt = json.loads((ROOT / "config" / f"{name}_aoi.json").read_text())["wkt"]
        rows = run(a.profile, a.warehouse, f"SELECT well_id, operator, state, status, year(spud_date) AS spud_year, st_x(geom) AS lon, st_y(geom) AS lat FROM {a.schema}.wells WHERE st_intersects(geom, st_geomfromwkt('{wkt}', 4326)) ORDER BY well_id")
        wells_out += [
            {"well_id": r["well_id"], "operator": r["operator"], "state": r["state"], "status": r["status"], "spud_year": int(r["spud_year"]) if r["spud_year"] else None, "lon": float(r["lon"]), "lat": float(r["lat"])}
            for r in rows
        ]
        call_name = "'escarpment'" if name == "escarpment" else ""
        report = run(a.profile, a.warehouse, f"SELECT * FROM {a.schema}.screen_aoi('{wkt}'{', ' + call_name if call_name else ''})")
        out = []
        for r in report:
            detail = f"precomputed for {name}" if r["metric"] in RASTER else (r["detail"] or "")
            out.append({"metric": r["metric"], "value": number(r["value"]), "unit": r["unit"], "detail": detail})
        reports[report_file] = out
        total = next(r["value"] for r in out if r["metric"] == "wells_total")
        assert total == len(rows), f"{name}: the report counts {total} wells and the wells query {len(rows)}"
    (ROOT / "scripts" / "fixture_wells.json").write_text(json.dumps(wells_out, indent=1) + "\n")
    for f, out in reports.items():
        (ROOT / "fixtures" / "engines" / f).write_text("[\n" + ",\n".join("  { " + ", ".join(f"{json.dumps(k)}: {json.dumps(v)}" for k, v in r.items()) + " }" for r in out) + "\n]\n")
    print(f"wells: {len(wells_out)}; reports: {', '.join(reports)}")


if __name__ == "__main__":
    main()
