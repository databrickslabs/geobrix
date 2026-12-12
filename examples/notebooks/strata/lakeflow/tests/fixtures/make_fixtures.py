"""Tiny files in each format and CRS the Strata sources are published in, written in the test session.

| fixture | format | CRS | what it holds |
|---|---|---|---|
| `padus_nm` | FileGDB in a zip that also holds a KMZ and a layer file | ESRI:102039 | two touching BLM polygons, an invalid federal polygon, a local one |
| `wbd_pecos` | FileGDB in a zip | EPSG:4269 | HU4, HU8 and HU12 layers, with HUC 1306, 1307 and one outside the basin |
| `wells_nm` | Shapefile in a zip | EPSG:4269 | four wells in the OCD schema |
| `wells_tx` | GeoJSON | EPSG:4326 | four wells in the RRC schema |
| `pipelines` | GeoJSON | EPSG:3857 | two lines |
| `overture_roads` | GeoParquet with no CRS in its metadata | OGC:CRS84 | two segments |

Each `make_*` returns what `read_fixture` needs: `(format, path, options)`.
"""

import json
import os
import shutil
import zipfile
from pathlib import Path

import geopandas as gpd
import pyarrow as pa
import pyarrow.parquet as pq
import shapely
from shapely.geometry import LineString, MultiPolygon, Point, Polygon, box

# New Mexico in USA Contiguous Albers (ESRI:102039), metres
X0, Y0 = -915_000.0, 1_263_000.0
PADUS_LAYER = "PADUS4_1Fee_State_NM"
KML = (
    '<?xml version="1.0"?><kml xmlns="http://www.opengis.net/kml/2.2"><Document><Placemark><name>a</name>'
    "<Point><coordinates>1,2</coordinates></Point></Placemark></Document></kml>"
)


def _zip_dir(gdb_dir: Path, out: Path, extra: dict | None = None):
    with zipfile.ZipFile(out, "w") as z:
        for name, text in (extra or {}).items():
            z.writestr(name, text)
        for root, _, files in os.walk(gdb_dir):
            for f in files:
                full = Path(root) / f
                z.write(full, Path(gdb_dir.name) / full.relative_to(gdb_dir))


def _edge_square(x, y, size, n):
    """A square with `n` vertices on each edge: the shared edge of two neighbours has the same nodes."""
    step = size / n
    pts = [(x + i * step, y) for i in range(n)]
    pts += [(x + size, y + i * step) for i in range(n)]
    pts += [(x + size - i * step, y + size) for i in range(n)]
    pts += [(x, y + size - i * step) for i in range(n)]
    return Polygon(pts + [pts[0]])


def make_padus_nm(root: Path, invalid_blm=False, folder_name="padus_nm"):
    """BLM A and BLM B share an edge (union gives one polygon), an NPS bowtie is invalid, a local park is not federal.

    With `invalid_blm` a third BLM feature is a bowtie too: the dissolve must repair it before the union."""
    a = _edge_square(X0, Y0, 10_000, 3)
    b = _edge_square(X0 + 10_000, Y0, 10_000, 3)
    bowtie = Polygon([(X0, Y0 + 30_000), (X0 + 5_000, Y0 + 35_000), (X0 + 5_000, Y0 + 30_000), (X0, Y0 + 35_000)])
    local = box(X0 + 50_000, Y0, X0 + 52_000, Y0 + 2_000)
    rows = [
        ("FED", "BLM", "FED", "BLM", "Alpha District", "REA", "3", 100, "NM", a),
        ("FED", "BLM", "FED", "BLM", "Beta District", "REA", "3", 120, "NM", b),
        ("FED", "NPS", "FED", "NPS", "Bowtie Monument", "NM", "1", 40, "NM", bowtie),
        ("LOC", "CITY", "LOC", "CITY", "Town Park", "LP", "4", 2, "NM", local),
    ]
    if invalid_blm:
        far = Polygon([(X0 + 80_000, Y0), (X0 + 85_000, Y0 + 5_000), (X0 + 85_000, Y0), (X0 + 80_000, Y0 + 5_000)])
        rows.append(("FED", "BLM", "FED", "BLM", "Gamma District", "REA", "3", 30, "NM", far))
    gdf = gpd.GeoDataFrame(
        rows,
        columns=["Own_Type", "Own_Name", "Mang_Type", "Mang_Name", "Unit_Nm", "Des_Tp", "GAP_Sts", "GIS_Acres", "State_Nm", "geometry"],
        crs="ESRI:102039",
    )
    gdf["geometry"] = [MultiPolygon([g]) for g in gdf.geometry]
    folder = root / folder_name
    folder.mkdir(parents=True)
    gdb = folder / "PADUS4_1_StateNM.gdb"
    gdf.to_file(gdb, layer=PADUS_LAYER, driver="OpenFileGDB")
    # the state download: the .gdb folder with a KMZ copy and a layer file beside it
    _zip_dir(gdb, folder / "PADUS4_1_State_NM_GDB_KMZ.zip", {"PADUS4_1Fee_StateNM.kmz": KML, "legend.lyrx": "{}"})
    shutil.rmtree(gdb)
    return "file_gdb_gbx", str(folder / "PADUS4_1_State_NM_GDB_KMZ.zip"), {"layerName": PADUS_LAYER}


def make_wbd_pecos(root: Path):
    def boxes(codes, col, names):
        rows = [(c, n, "NM,TX", 10.0 + i, box(-104 + i * 0.1, 31, -103.95 + i * 0.1, 31.05)) for i, (c, n) in enumerate(zip(codes, names))]
        return gpd.GeoDataFrame(rows, columns=[col, "name", "states", "areasqkm", "geometry"], crs="EPSG:4269")

    folder = root / "wbd_pecos"
    folder.mkdir(parents=True)
    gdb = folder / "WBD_13_HU2_GDB.gdb"
    boxes(["1306", "1307", "1310"], "huc4", ["Upper Pecos", "Lower Pecos", "Rio Conchos"]).to_file(gdb, layer="WBDHU4", driver="OpenFileGDB")
    boxes(["13060001", "13070001", "13100001"], "huc8", ["a", "b", "c"]).to_file(gdb, layer="WBDHU8", driver="OpenFileGDB", append=True)
    boxes(["130600010101", "130700010101", "131000010101", "130600010102"], "huc12", ["a", "b", "c", "d"]).to_file(
        gdb, layer="WBDHU12", driver="OpenFileGDB", append=True
    )
    _zip_dir(gdb, folder / "WBD_13_HU2_GDB.zip")
    shutil.rmtree(gdb)
    return "file_gdb_gbx", str(folder / "WBD_13_HU2_GDB.zip"), {"layerName": "WBDHU4"}


def make_wells_nm(root: Path):
    rows = [
        ("30-025-00001", "A #1", "Oil", "Active", "ACME OIL", "1961-02-27T00:00:00Z", "{AAAA-1}", Point(-103.5, 32.2)),
        ("30-025-00002", "B #2", "Gas", "Plugged (site released)", "ACME OIL", "9999-12-31T00:00:00Z", "{AAAA-2}", Point(-103.6, 32.3)),
        ("30-025-00003", "C #3", "Oil", "New", "OTHER CO", "1900-01-01T00:00:00Z", "{AAAA-3}", Point(-103.7, 32.4)),
        ("30-025-00004", "D #4", "Injection", "Temporary Abandonment", None, "2001-05-06T00:00:00Z", "{AAAA-4}", Point(-103.8, 32.5)),
    ]
    gdf = gpd.GeoDataFrame(
        rows, columns=["id", "name", "type", "status", "ogrid_name", "spud_date", "GlobalID", "geometry"], crs="EPSG:4269"
    )
    gdf.insert(0, "OBJECTID", range(1, len(gdf) + 1))
    folder = root / "wells_nm"
    folder.mkdir(parents=True)
    shp = folder / "New_Mexico_Oil_and_Gas_Wells.shp"
    gdf.to_file(shp, driver="ESRI Shapefile")
    with zipfile.ZipFile(folder / "New_Mexico_Oil_and_Gas_Wells.zip", "w") as z:
        for f in sorted(folder.glob("New_Mexico_Oil_and_Gas_Wells.*")):
            if f.suffix != ".zip":
                z.write(f, f.name)
                f.unlink()
    return "shapefile_gbx", str(folder / "New_Mexico_Oil_and_Gas_Wells.zip"), {}


def make_wells_tx(root: Path):
    rows = [
        (849731, "38934010", "34010", "Oil Well", Point(-103.50, 31.30)),
        (699787, "49532924", "32924", "Plugged Oil Well", Point(-103.05, 31.87)),
        (798929, "475", "475", "Permitted Location", Point(-103.37, 31.56)),
        (798930, "47536793", "36793", "Dry Hole", Point(-103.38, 31.57)),
    ]
    gdf = gpd.GeoDataFrame(rows, columns=["UNIQID", "API", "GIS_API5", "GIS_SYMBOL_DESCRIPTION", "geometry"], crs="EPSG:4326")
    folder = root / "wells_tx"
    folder.mkdir(parents=True)
    gdf.to_file(folder / "wells_tx.geojson", driver="GeoJSON")
    return "geojson_gbx", str(folder / "wells_tx.geojson"), {}


def make_pipelines(root: Path):
    lines = [LineString([(-11_500_000, 3_700_000), (-11_499_000, 3_701_000), (-11_498_000, 3_700_500)]), LineString([(-11_500_000, 3_710_000), (-11_499_500, 3_711_000)])]
    gdf = gpd.GeoDataFrame(
        {"FID": [3, 4], "TYPEPIPE": ["Interstate", "Intrastate"], "Operator": ["El Paso", "Kinder"], "Status": ["Operating", "Operating"]},
        geometry=lines,
        crs="EPSG:3857",
    )
    folder = root / "pipelines"
    folder.mkdir(parents=True)
    gdf.to_file(folder / "pipelines.geojson", driver="GeoJSON")
    return "geojson_gbx", str(folder / "pipelines.geojson"), {}


def make_overture_roads(root: Path):
    """GeoParquet as Overture publishes it: a plain BINARY column and a `geo` key with no `crs`."""
    folder = root / "overture_roads"
    folder.mkdir(parents=True)
    lines = [LineString([(-104.9, 27.1), (-104.8, 27.2)]), LineString([(-104.7, 30.6), (-104.6, 30.7), (-104.5, 30.6)])]
    table = pa.table(
        {
            "id": ["r1", "r2"],
            "names": [{"primary": "Main St"}, {"primary": None}],
            "subtype": ["road", "road"],
            "class": ["primary", "residential"],
            "subclass": [None, "link"],
            "geometry": [shapely.to_wkb(g) for g in lines],
        }
    )
    geo = {"version": "1.1.0", "primary_column": "geometry", "columns": {"geometry": {"encoding": "WKB", "geometry_types": ["LineString"]}}}
    table = table.replace_schema_metadata({"geo": json.dumps(geo)})
    pq.write_table(table, folder / "overture_roads.parquet")
    return "geoparquet", str(folder / "overture_roads.parquet"), {}


MAKERS = {
    "padus_nm": make_padus_nm,
    "padus_nm_invalid_blm": lambda root: make_padus_nm(root, invalid_blm=True, folder_name="padus_nm_invalid_blm"),
    "wbd_pecos": make_wbd_pecos,
    "wells_nm": make_wells_nm,
    "wells_tx": make_wells_tx,
    "pipelines": make_pipelines,
    "overture_roads": make_overture_roads,
}


def make_all(root: Path):
    return {name: make(root) for name, make in MAKERS.items()}


def read_fixture(spark, spec, layer=None):
    """The DataFrame the bronze table would hold for a fixture: the named reader, over its folder or file."""
    fmt, path, options = spec
    if fmt == "geoparquet":
        from databricks.labs.gbx.geoparquet import gbx_geoparquet_read

        return gbx_geoparquet_read(spark, path)
    reader = spark.read.format(fmt)
    for key, value in options.items():
        reader = reader.option(key, layer if key == "layerName" and layer else value)
    return reader.load(path)
