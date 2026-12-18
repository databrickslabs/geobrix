"""The sources Strata stages, each in the format and CRS its publisher serves.

`SOURCES` maps a source name to a `SourceSpec`. `spec.fetch(out_dir)` fetches the source into `out_dir` and returns the
files it wrote. Nothing here reprojects or converts: the point of the first act is that the sources arrive in mixed
formats and mixed CRSs. Where a service offers only GeoJSON the source stays GeoJSON.

What each endpoint is, as checked on 2026-12-11:

- `wbd_pecos`: USGS Watershed Boundary Dataset, FileGDB of hydrologic region 13 (Rio Grande), `WBD_13_HU2_GDB.zip` from
  the National Map staged products. It holds HUC 2, 4, 6, 8, 10 and 12 (HUC 1306 and 1307, the Pecos, are in it). The
  per-HUC-4 files the first plan named are no longer published; the HU2 package is the nearest. CRS EPSG:4269.
- `padus_nm`: PAD-US 4.1, the New Mexico state download (`PADUS4_1_State_NM_GDB_KMZ.zip`) from ScienceBase. 4.1 has no
  GeoPackage; its state download is a FileGDB (with KMZ copies). The CRS is USA Contiguous Albers (ESRI:102039). The
  BLM surface is the `PADUS4_1Fee_State_NM` layer filtered to `Mang_Name = 'BLM'`. Public domain (USGS). On 2026-12-13 ScienceBase
  answered 404 to its `catalog/file/get/<item>?name=<file>` link for every state file: the files are held in object storage that
  only its signed-in manager serves, and its own GraphQL download call needs a login. The fetch therefore tries the download
  and, when it fails, rebuilds the same FileGDB (same file name, layer `PADUS4_1Fee_State_NM`, ESRI:102039) from the USGS
  PAD-US 4.1 service (`edits.nationalmap.gov/arcgis/rest/services/PAD-US/PAD_US_4_1/MapServer/0`, the fee layer, 2,000 records a
  page), federal features only (`Mang_Type = 'FED'`, the only ones silver reads: 65 rows). The BLM surface from the service is the
  same polygon: dissolved it has 229,791 vertices in 4,338 parts and 13,493,896 acres, as from the download. `NOTES` says which route
  was used. Checked again on 2026-12-15: the item's own listing (`catalog/item/6759abcfd34edfeb8710a004`) now names the file with a
  `sciencebase.usgs.gov/manager/download/<id>` link, and that link answers 200 with the manager's 4,255-byte sign-in page, not the zip;
  the `catalog/file/get/<item>?name=<file>` link still answers 404. No public URL serves the file, so the URL is unchanged and the
  service route stays the one that works.
- `padus_tx`: the Texas federal land of the same PAD-US 4.1 fee layer, from the service above with `State_Nm = 'TX' AND
  Mang_Type = 'FED'` over the basin window: GeoJSON, EPSG:4326 (the service gives GeoJSON in WGS 84 only), 5 features (BLM, and
  Guadalupe Mountains National Park and Fort Davis National Historic Site of the National Park Service). Public domain (USGS).
- `wells_tx`: Texas Railroad Commission public viewer, `RRC_Public_Viewer_Srvs/MapServer/1` ("Well Locations"),
  `ArcGisFeatureDownloader(out_sr=None, strict_count=False)`: GeoJSON in the layer's own CRS, EPSG:4326, with the NAD27
  and NAD83 coordinates as attributes (`GIS_LAT27`, `GIS_LONG27`, `GIS_LAT83`, `GIS_LONG83`). About 70k wells in the
  basin (70,336 on 2026-12-11, 71 of them in the hero AOI), with full coverage there. The server's own count is low:
  `returnCountOnly` said 70,286, while its pages and `returnIdsOnly` give 70,336 distinct ids. The count check only
  warns, and both numbers go into the inventory note. The
  `WellSHL` FeatureServer was dropped: it holds 28,835 wells in 22 counties, none in Reeves and none at the AOI.
- `wells_nm`: New Mexico OCD "Oil and Gas Wells", the shapefile the OCD data hub publishes (`New_Mexico_Oil_and_Gas_Wells.zip`,
  statewide). CRS EPSG:4269.
- `pipelines`: natural gas interstate and intrastate pipelines (EIA data) from the Esri federal-data FeatureServer, kept
  in the layer's own CRS, EPSG:3857, as GeoJSON.
- `nmslo_trust`: New Mexico State Land Office, "New Mexico State Trust Lands By Subdivision" (`slo_STLStatusCombined.zip`, a shapefile
  of 327,145 PLSS subdivisions, statewide, 17.6 MB, from `mapservice.nmstatelands.org/GISDataDownloads`). Each polygon says whether the
  trust owns the surface (`OwnCode` 0), the subsurface (1) or both (2), and the beneficiary of the surface leases (`Benef_Surf`).
  CRS EPSG:26913. Terms of use on the download page: provided as is, not an official record of title, and downloading the file
  accepts those terms; the page states no licence and no restriction on reuse. Attribution: New Mexico State Land Office.
- `glo_psf`: Texas General Land Office, "Permanent School Fund Lands" (public ArcGIS hosted FeatureServer, layer 0, `Permanent_School_Fund_Lands`
  under `services1.arcgis.com/YWG34dhJxrbxQWdF`; 22,309 tracts statewide, 5,685 in the basin window; max 2,000 records a page).
  The layer keeps the GLO's own CRS, EPSG:3857. The item is public and the GLO's GIS page offers it for download; its terms are a
  disclaimer only (no warranty, not for navigation, not a boundary between private and public land, meant for scales of 1:500,000 or
  coarser) and name no licence. Attribution: Texas General Land Office. The layer holds every tract the State has an interest in, by `LandType`
  (the GLO legend): types 04, 12, 13, 14, 17, 18 and 19 are tracts whose surface the State still owns; 07, 08, 15 and 16 are tracts whose
  surface was sold and only the minerals are the State's: silver keeps 07, 15, 16 and 28 as a class of their own (mineral estate, 4,861 tracts in
  the window, 4,529 of them type 07) apart from the 240 tracts of surface the State owns; 08 (free royalty) is a royalty only and is left out.
- `ul_sections`: University Lands (The University of Texas System), "UL_Section" (public ArcGIS hosted FeatureServer, layer 46, under
  `services3.arcgis.com/8jYUORGmDUL39WkJ/arcgis/rest/services/UL_Section`; 3,226 sections of the Permanent University Fund statewide,
  410 in the basin window, in EPSG:3857). It is the data the "GIS Data" page of `universitylands.utsystem.edu` offers as `ArcGIS REST`
  and as a shapefile download. The page has a disclaimer only (collected for the convenience of the reader, no warranty) and names no
  licence. Attribution: University Lands, The University of Texas System. The section layer is used rather than `UL_Block`: a section is
  the unit of University ownership, a block a survey grouping (its sections cover 97% of the area of the blocks).
- `naip`: NAIP 4-band imagery from Planetary Computer for the pad-scale AOI (`NAIP_BBOX`), the two latest vintages, at
  native resolution (0.6 m and 0.3 m), cut to the AOI window, in UTM zone 13N (EPSG:26913). 3.8 GB for the two vintages.
- `naip_change`: NAIP from Planetary Computer (`NaipDownloader`, as `naip`): what the before/after change act needs beyond `naip`, one folder per window and year
  (`<window>/<year>/`): the oldest vintage with four bands whose items cover the lease (2012 at 1 m over the pad window: the
  2011 flight has only the New Mexico quads, which cover the north half of the hero lease), and over the escarpment lease, which the pad window
  does not reach, the oldest and the newest such vintage. Native resolution, cut to the window, EPSG:26913; at most 4 GB
  (a vintage that would pass it is skipped and named). NAIP is public domain (USDA FSA).
- `dem`: USGS 3DEP seamless DEM, finest resolution (10 m), from Planetary Computer, for the basin: nine 1-degree tiles, 953 MB, EPSG:4269.
- `nlcd`: Annual NLCD land cover, the latest year (2025, collection 1 version 2), the CONUS zip from MRLC (1.46 GB, one
  deflate GeoTIFF of 160000 by 105000 pixels at 30 m). It is staged whole; the basin window is cut later. Its CRS is a
  custom Albers equal-area on the WGS 84 datum, named `AEA WGS84`, with no authority code.
- `overture_roads`: Overture Maps `transportation/segment` (roads, rails, waterways) for the basin, as published GeoParquet
  (WGS 84 lon/lat, OGC:CRS84). `OvertureClient.discover` names the release and the part files that meet the basin.
  The part files are 0.4 to 0.6 GB each, so the rows are read from them with a bbox filter on Overture's own `bbox`
  column (the way the `overturemaps` CLI does, which is not installable here) and written as one GeoParquet file with the
  schema and `geo` metadata kept. About 128k segments, no class restriction needed.
- `rrc_wellbore`: Texas Railroad Commission "Wellbore Query Data", the newest dated `OG_WELLBORE_EWA_Report_<date>.csv` (about
  500 MB, 1.37 million rows of 59 quoted fields, a dump with a footer). The RRC well layer of `wells_tx` has no operator; this
  file has one for each wellbore record, by the 8-digit API (county code and well number). It has no header row: the columns
  `_operators.py` reads are named there. Public data of the Commission, from its download page.
- `rrc_p5`: the RRC "P5 Organization" data set, `orf850.txt.gz` (about 20 MB, fixed-width text): one `A` record for each organization
  with its operator number and name. The wellbore file's names have lost their commas; these are the names as filed.
- `rrc_permits`: the RRC "Drilling Permit Master and Trailer" data set, `daf802.txt.gz` (about 175 MB, 1.4 GB of fixed-width text,
  510 characters a record, record id in the first two). Record 01 is a W-1 application: its status number, amendment sequence, operator
  number and name; an application that was cancelled has only this record. Record 02 is the permit: the same status number, and the
  8-digit API. Layout: the Commission's OGA049 guide. The wellbore file names the application of a wellbore in its field 23.
- `emit`: NASA EMIT L2B methane plume complexes (`EMITL2BCH4PLM`, version 002) over the basin, from the LP DAAC through CMR: for each
  plume complex a COG of the enhancement (ppm m, 60 m, EPSG:4326) and a `CH4PLMMETA` GeoJSON with the outline and JPL's rate estimate.
  About 155 complexes and 5 MB on 2026-12-13. The download needs an Earthdata Login token (a secret, `land/emit_secret.py`); the
  search does not. It is the one source the `land` task leaves to the `land_emit` task, which has the token and the `earthaccess` package.
- `usgs_water`: USGS Water Data OGC API (`api.waterdata.usgs.gov/ogcapi/v0`), `continuous` collection: the last 14 days
  of instantaneous values for the basin's active gauges and groundwater sites, one JSON file per site. The API takes an
  optional key, the secret the bundle variable `usgs_api_key_secret` names (`transformations/_usgs.py`; `USGS_API_KEY` as the
  fallback); a key raises the rate limit, and none is needed for this volume.
"""

import json
import os
import re
import shutil
import time
import zipfile
from collections import namedtuple
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Callable, Optional

# The Delaware Basin window, (minx, miny, maxx, maxy) in WGS84.
BASIN_BBOX = (-104.9, 30.6, -102.8, 32.9)

# The Texas-New Mexico line along the north edge of Loving County, TX is the 32nd parallel. The line's eastern leg
# (the meridian near -103.06) runs north from it, 0.26 degrees east of Loving County, so it is not the line to test.
TX_NM_LAT = 32.0
# The bounding box of the Census (TIGERweb) Loving County polygon. The test suite checks the AOI against that polygon.
LOVING_COUNTY_BBOX = (-103.984, 31.650, -103.327, 32.001)

# A lease-sized polygon (about 3.8 km by 4.4 km) across the state line: the south half is in Loving County, TX, the north half in
# New Mexico. It is where the asset classes meet: wells of both states, an interstate gas pipeline, BLM surface, two HUC-12
# watersheds and a gauge in them. `tools/lease_candidates.py` ranks the boxes of a window by those classes.
HERO_AOI_WKT = "POLYGON((-103.86 31.98, -103.82 31.98, -103.82 32.02, -103.86 32.02, -103.86 31.98))"

# A second lease-sized polygon (the same 0.04 degree box as the hero, 3.8 km by 4.4 km) on the Pecos River breaks, TX (89% Loving
# County, the rest across the river in Reeves), 10 km south of the hero: the river bends through the south half and the ground climbs
# 57 m to a dissected bench in the north half.
# The 1 m DEM has 934 acres over a 10% grade (a quarter of the lease; 458 acres on the 10 m slope the presets read), where the hero is
# flat (a 1% mean grade). It is also an active field: 71 active wells (240 in all), 199 storage tanks, an interstate gas pipeline (4.5 km)
# and 53 km of roads. `tools/lease_rank.sql` picked it: of the boxes inside AOI-S (Loving and Ward counties, where the 1 m terrain
# is) that have steep ground and active wells, it has the most of both. It is inside the DEM, slope and land-cover windows.
ESCARPMENT_AOI_WKT = "POLYGON((-103.86 31.88, -103.82 31.88, -103.82 31.92, -103.86 31.92, -103.86 31.88))"

# The pad-scale imagery window: about 10 km by 10 km around the AOI, across the line.
NAIP_BBOX = (-103.895, 31.955, -103.785, 32.045)

# NAIP is staged at its native resolution (0.6 m where the vintage has it), not decimated: pad-level detail is the point.
NAIP_MAX_MPP = None

ALLOWED_FORMATS = {"FileGDB", "GPKG", "GeoJSON", "GeoParquet", "Shapefile", "COG", "GeoTIFF", "JSON", "CSV", "Text"}

_UA = {"User-Agent": "geobrix-strata/0.6 (+https://databrickslabs.github.io/geobrix/)"}


# What a fetch learned that belongs in the inventory note: `{source: text}`, set by the fetcher in this process.
NOTES = {}


@dataclass(frozen=True)
class SourceSpec:
    name: str
    kind: str  # vector | raster | telemetry
    fmt: str
    fetch: Callable[[str], list]
    expected_crs: str
    note: str = ""
    # `current(folder)`: whether the copy in `folder` is the one the code asks for now (a source cut to a window that has moved is not).
    # The land task keeps a valid copy younger than `max_age_days` only when this is absent or true.
    current: Optional[Callable[[str], bool]] = None


# --- validators ----------------------------------------------------------------------------------------------------

# A file written to a Volume can fail to open for a moment, on a worker most of all: read it again before saying no.
READ_TRIES = 10
READ_WAIT = 3.0


def _read_retry(fn, tries=None, wait=None):
    """`fn()`, tried again while it raises `OSError` (a file not there yet, a read that lags on a Volume)."""
    tries = READ_TRIES if tries is None else tries
    wait = READ_WAIT if wait is None else wait
    for attempt in range(tries):
        try:
            return fn()
        except OSError:
            if attempt == tries - 1:
                raise
            time.sleep(wait)


def _settle(path):
    """True once `path` exists, looking again for a while: a library that reports a missing file as a bad format
    (GDAL, pyarrow) would otherwise say the file is invalid when only the Volume is slow."""

    def check():
        if not os.path.exists(path):
            raise FileNotFoundError(path)
        return True

    try:
        return _read_retry(check)
    except OSError:
        return False


def _gdb_member(path):
    """The `.gdb` folder inside a zip, as the path GDAL opens, or None."""
    with zipfile.ZipFile(path) as zf:
        for name in zf.namelist():
            head = name.split("/")[0]
            if head.lower().endswith(".gdb"):
                return f"zip://{path}/{head}"
    return None


def vector_valid(path):
    """True when GDAL opens the file (or the `.gdb` inside a zip) and it holds a layer with rows."""
    import databricks.labs.gbx  # noqa: F401 - before pyogrio, for the driver policy
    import pyogrio

    if not _settle(path):
        return False
    try:
        if path.lower().endswith(".zip"):
            gdb = _read_retry(lambda: _gdb_member(path))
            if gdb:
                return len(pyogrio.list_layers(gdb)) > 0
            return pyogrio.read_info(f"zip://{path}")["features"] > 0
        return pyogrio.read_info(path)["features"] > 0
    except Exception:  # noqa: BLE001 - any open error means not valid
        return False


def raster_valid(path):
    from databricks.labs.gbx.sample import raster_valid as _rv

    return _settle(path) and _rv(path)


def zip_tif_valid(path):
    """True when the zip's central directory lists a non-empty `.tif`."""

    def read():
        with zipfile.ZipFile(path) as zf:
            return any(i.filename.lower().endswith(".tif") and i.file_size > 0 for i in zf.infolist())

    try:
        return _read_retry(read)
    except Exception:  # noqa: BLE001 - a bad zip, or a file that never shows up
        return False


def geoparquet_valid(path):
    """True when the file is a Parquet file with rows, a `geometry` column and `geo` metadata."""
    if not _settle(path):
        return False
    try:
        import pyarrow.parquet as pq

        pf = pq.ParquetFile(path)
        meta = pf.schema_arrow.metadata or {}
        return pf.metadata.num_rows > 0 and "geometry" in pf.schema_arrow.names and b"geo" in meta
    except Exception:  # noqa: BLE001
        return False


WELLBORE_FIELDS = 59  # the quoted fields of one row of the RRC wellbore dump


def rrc_wellbore_valid(path):
    """True when the file is the RRC wellbore dump: rows of 59 quoted fields, and the dump's own closing line (a cut file lacks it)."""
    if not _settle(path):
        return False
    try:

        def read():
            with open(path, "rb") as fh:
                head = fh.read(1 << 16).decode("latin-1").splitlines()
                fh.seek(0, 2)
                fh.seek(max(0, fh.tell() - 4096))
                return head, fh.read().decode("latin-1")

        head, tail = _read_retry(read)
        rows = [ln for ln in head[:-1][:200] if ln.startswith('"')]  # the last line of the block is cut
        return len(rows) >= 100 and all(len(ln[1:-1].split('","')) == WELLBORE_FIELDS for ln in rows) and "was successful" in tail
    except Exception:  # noqa: BLE001
        return False


def rrc_p5_valid(path):
    """True when the gzip file reads to its end and holds the organization records of the P-5 file (`A ` + the operator number)."""
    if not _settle(path):
        return False
    try:
        import gzip

        def count():
            with gzip.open(path, "rb") as fh:
                return sum(1 for ln in fh if ln.startswith(b"A ") and ln[2:8].strip().isdigit())

        return _read_retry(count) > 10000
    except Exception:  # noqa: BLE001 - not gzip, cut short, or a file that never shows up
        return False


def rrc_permits_valid(path):
    """True when the gzip reads to its end (its checksum holds) and starts with application and permit records of 510 characters."""
    if not _settle(path):
        return False
    try:
        import gzip

        def read():
            with gzip.open(path, "rb") as fh:
                head = fh.read(1 << 23)
                size = len(head)
                while True:
                    block = fh.read(1 << 24)
                    if not block:
                        return head, size
                    size += len(block)

        head, size = _read_retry(read)
        lines = head.split(b"\n")[1:-1]
        kinds = {ln[:2] for ln in lines}
        return size > 1_000_000_000 and {b"01", b"02"} <= kinds and all(len(ln.rstrip(b"\r")) == 510 for ln in lines if ln[:2] == b"02")
    except Exception:  # noqa: BLE001 - not gzip, cut short, or a file that never shows up
        return False


def json_valid(path):
    def read():
        with open(path) as fh:
            return json.load(fh)

    try:
        return isinstance(_read_retry(read), (dict, list))
    except Exception:  # noqa: BLE001 - not JSON, or a file that never shows up
        return False


def emit_valid(path):
    """An EMIT plume file: the `CH4PLMMETA` GeoJSON parses and holds a feature, or the plume COG opens."""
    if path.lower().endswith(".json"):

        def read():
            with open(path) as fh:
                return json.load(fh)

        try:
            return bool(_read_retry(read).get("features"))
        except Exception:  # noqa: BLE001 - not JSON, or a file that never shows up
            return False
    return raster_valid(path)


def validator_for(spec):
    """The validator for the files a source stages."""
    if spec.name == "emit":
        return emit_valid
    if spec.name == "nlcd":
        return zip_tif_valid
    if spec.kind == "raster":
        return raster_valid
    if spec.fmt == "JSON":
        return json_valid
    if spec.name == "rrc_wellbore":
        return rrc_wellbore_valid
    if spec.name == "rrc_p5":
        return rrc_p5_valid
    if spec.name == "rrc_permits":
        return rrc_permits_valid
    if spec.fmt == "GeoParquet":
        return geoparquet_valid
    return vector_valid


# --- what a staged file is (for the report) ------------------------------------------------------------------------


def describe(path, spec):
    """`{crs, layers, features}` for a staged file, best effort. A raster gives `{crs, shape, res}`."""
    import databricks.labs.gbx  # noqa: F401
    from databricks.labs.gbx.core.crs import crs_to_canonical, resolve_crs

    def canon(wkt_or_code):
        if not wkt_or_code:
            return None
        try:
            out = crs_to_canonical(resolve_crs(wkt_or_code))
        except Exception:  # noqa: BLE001
            out = str(wkt_or_code)
        if "[" in out:  # a WKT with no authority code: name it
            m = re.search(r'\w+CS\["([^"]+)"', out)
            return "WKT:" + (" ".join(m.group(1).split()) if m else "custom")
        return out

    try:
        if spec.name == "emit" and path.lower().endswith(".json"):
            import pyogrio

            info = pyogrio.read_info(path)
            return {"crs": canon(info["crs"]), "features": info["features"]}
        if spec.name == "nlcd":
            import rasterio

            with zipfile.ZipFile(path) as zf:
                tif = next(i.filename for i in zf.infolist() if i.filename.lower().endswith(".tif"))
            with rasterio.open(f"/vsizip/{path}/{tif}") as ds:
                return {
                    "crs": canon(ds.crs.to_wkt() if ds.crs else None),
                    "shape": f"{ds.width}x{ds.height}",
                    "res": ds.res[0],
                    "inner": tif,
                }
        if spec.fmt == "GeoParquet":
            import pyarrow.parquet as pq

            pf = pq.ParquetFile(path)
            geo = json.loads(pf.schema_arrow.metadata[b"geo"])
            col = geo["columns"][geo.get("primary_column", "geometry")]
            crs = col.get("crs")
            name = (
                "OGC:CRS84"
                if crs is None
                else (crs.get("id", {}).get("authority", "") + ":" + str(crs.get("id", {}).get("code", ""))).strip(":")
                or "PROJJSON"
            )
            return {"crs": name, "features": pf.metadata.num_rows}
        if spec.kind == "table":
            import gzip

            prefix = {"rrc_p5": b"A ", "rrc_permits": b"02"}.get(spec.name, b'"')  # one record of the file's own kind
            with (gzip.open if path.endswith(".gz") else open)(path, "rb") as fh:
                return {"records": sum(1 for ln in fh if ln.startswith(prefix))}
        if spec.kind == "raster":
            import rasterio

            with rasterio.open(path) as ds:
                return {
                    "crs": canon(ds.crs.to_wkt() if ds.crs else None),
                    "shape": f"{ds.width}x{ds.height}",
                    "res": ds.res[0],
                }
        if spec.fmt in ("FileGDB", "Shapefile") and path.lower().endswith(".zip"):
            import pyogrio

            target = _gdb_member(path) or f"zip://{path}"
            layers = {name: gt for name, gt in pyogrio.list_layers(target).tolist() if gt}
            out = {}
            for name in layers:
                info = pyogrio.read_info(target, layer=name)
                out[name] = (info["features"], canon(info["crs"]))
            first = next(iter(out.values()), (None, None))
            return {"crs": first[1], "layers": out}
        if spec.fmt in ("GeoJSON", "GPKG"):
            import pyogrio

            info = pyogrio.read_info(path)
            return {"crs": canon(info["crs"]), "features": info["features"]}
    except Exception as exc:  # noqa: BLE001
        return {"error": f"{type(exc).__name__}: {exc}"}
    return {}


def blm_surface_stats(path):
    """The vertex and part count of the largest BLM surface feature in the PAD-US NM fee layer, as a text."""
    import databricks.labs.gbx  # noqa: F401
    import pyogrio
    import shapely

    df = pyogrio.read_dataframe(_gdb_member(path), layer="PADUS4_1Fee_State_NM", where="Mang_Name = 'BLM'")
    verts = shapely.get_num_coordinates(df.geometry.values)
    parts = shapely.get_num_geometries(df.geometry.values)
    i = int(verts.argmax())
    return (
        f"BLM surface: {len(df)} features, {int(verts.sum())} vertices; largest {df['Unit_Nm'].iloc[i]} "
        f"has {int(verts[i])} vertices in {int(parts[i])} parts"
    )


def summarize(facts):
    """A short text for the inventory note from `describe`."""
    if not facts or "error" in facts:
        return (facts or {}).get("error", "")
    parts = [facts["crs"]] if facts.get("crs") else []
    if "layers" in facts:
        full = {k: v[0] for k, v in facts["layers"].items() if v[0]}
        parts.append(f"{len(full)} layers with rows, {sum(full.values())} features")
    if "features" in facts:
        parts.append(f"{facts['features']} features")
    if "records" in facts:
        parts.append(f"{facts['records']} records")
    if "shape" in facts:
        parts.append(f"{facts['shape']} px at {facts['res']:g}")
    if facts.get("inner"):
        parts.append(f"inner file {facts['inner']} (open as /vsizip/<zip>/{facts['inner']})")
    return "; ".join(parts)


# --- fetchers ------------------------------------------------------------------------------------------------------


def _retry(fn, tries=3, wait=20, what="fetch"):
    last = None
    for attempt in range(1, tries + 1):
        try:
            return fn()
        except Exception as exc:  # noqa: BLE001
            last = exc
            print(
                f"... {what}: attempt {attempt} of {tries} failed: {type(exc).__name__}: {str(exc)[:200]}", flush=True
            )
            if attempt < tries:
                time.sleep(wait)
    raise last


def _spark():
    from pyspark.sql import SparkSession

    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def _http_files(items, hosts, check, label):
    """Fetch `(name, url)` pairs into a folder: `fetch(out_dir)`, files returned, an invalid fetch an error."""
    from databricks.labs.gbx.sample import fetch_files

    def fetch(out_dir):
        assets = [(name, "file", url, name) for name, url in items]

        def go():
            rows = fetch_files(assets, out_dir, check, hosts, spark=_spark(), label=label).collect()
            bad = [r.item_id for r in rows if not r.is_out_file_valid]
            if bad:
                raise OSError(f"{', '.join(bad)} did not fetch as a valid file")
            return [r.out_file_path for r in rows]

        return _retry(go, what=label)

    return fetch


def _arcgis(service_url, layer, name, bbox=BASIN_BBOX, page_size=1000, strict_count=True, where=None, out_sr=None):
    """`fetch(out_dir)` for an ArcGIS layer: one GeoJSON in the layer's own CRS (or in `out_sr`, for a server that gives GeoJSON in
    WGS 84 only). `where` is the layer's SQL filter.

    With `strict_count=False` a server whose count disagrees with its pages still stages; both numbers go to `NOTES`.
    """

    def fetch(out_dir):
        from databricks.labs.gbx.sample import ArcGisFeatureDownloader

        def go():
            extra = {"where": where} if where else {}
            dl = ArcGisFeatureDownloader(service_url, layer, out_sr=out_sr, **extra)
            return dl.download(
                bbox, os.path.join(out_dir, f"{name}.geojson"), page_size=page_size, strict_count=strict_count
            )

        got = _retry(go, what=name)
        if not strict_count:
            counted = got["server_count"]
            NOTES[name] = (
                f"server counted {counted}, paged {got['features']}"
                if counted is not None
                else f"server gave no count, paged {got['features']}"
            )
        return [got["path"]]

    return fetch


def _stac_frames(df):
    rows = df.collect()
    bad = [r for r in rows if not r.is_out_file_valid]
    if bad or not rows:
        raise OSError(f"{len(bad)} of {len(rows)} tiles did not download as valid files")
    return [r.out_file_path for r in rows]


def fetch_naip(out_dir):
    """The two latest NAIP vintages over `NAIP_BBOX`, one folder per year."""
    from databricks.labs.gbx.sample import NaipDownloader

    spark = _spark()
    dl = NaipDownloader()
    years = sorted(
        {r["year"] for r in dl.discover(NAIP_BBOX, spark=spark).select("year").distinct().collect() if r["year"]},
        reverse=True,
    )
    print(f"... naip: vintages over the AOI: {years}", flush=True)
    if not years:
        raise OSError("no NAIP item over the AOI")
    files = []
    for year in years[:2]:
        files += _stac_frames(
            dl.download(NAIP_BBOX, os.path.join(out_dir, str(year)), year=year, max_mpp=NAIP_MAX_MPP, spark=spark)
        )
    return files


# --- the NAIP of the change act --------------------------------------------------------------------------------------------

# The escarpment lease and the ground the 3D terrain step shows around it: the 10 km ring of the viewshed of its pad (-103.8507,
# 31.9011) and about 1 km more, so the imagery has no edge inside the ring. The pad window does not reach it, so its imagery is staged
# on its own; the change act reads the same window. The window stops at 31.94, below the row of z12 web tiles (31.952 and up) that the
# pad window's imagery begins on, so the `naip` tileset's two windows never render the same tile: a tile of one would be written
# twice. The ground north of that line is the pad window's. A test keeps the two windows apart.
ESCARPMENT_NAIP_BBOX = (-103.97, 31.80, -103.73, 31.94)
# The window of the imagery, the lease whose box the vintage must cover, and whether the newest vintage is staged here too (the
# newest over the pad window is already in `raw/naip/<year>/`).
ChangeWindow = namedtuple("ChangeWindow", "name bbox lease_wkt newest")
NAIP_CHANGE_WINDOWS = (
    ChangeWindow("pad_window", NAIP_BBOX, HERO_AOI_WKT, False),
    ChangeWindow("escarpment", ESCARPMENT_NAIP_BBOX, ESCARPMENT_AOI_WKT, True),
)
# the most the change act may add to the Volume, against `approx_bytes`: the escarpment window's two flights are about 1.5 GB (2012,
# 1 m) and 4.2 GB (0.6 m), the pad window's 2012 flight 0.4 GB
NAIP_CHANGE_MAX_BYTES = 10_000_000_000
NAIP_BANDS = 4  # red, green, blue, near-infrared: NDVI needs the near-infrared band
NAIP_LICENCE = "public domain (USDA FSA: NAIP imagery has been in the public domain since the program began in 2003)"


def covering_years(items, lease_wkt):
    """The years whose items, together, cover the box of the lease: `items` are `(year, (w, s, e, n))` pairs, oldest first."""
    from shapely import wkt as shp_wkt
    from shapely.geometry import box
    from shapely.ops import unary_union

    lease = box(*shp_wkt.loads(lease_wkt).bounds)
    by_year = {}
    for year, bb in items:
        if year:
            by_year.setdefault(int(year), []).append(box(*bb))
    return sorted(y for y, boxes in by_year.items() if unary_union(boxes).buffer(1e-9).covers(lease))


def approx_bytes(bbox, res_m, bands=NAIP_BANDS):
    """About the bytes of a window of `bbox` (EPSG:4326) at `res_m` metres, uncompressed 8-bit. An estimate, not a bound: the files
    of a flight overlap by their buffers (the pad window's 2012 flight is 461 MB against 424 MB estimated), and compression gains
    some of it back. The cap is 10 GB against about 8.2 GB for the three flights."""
    import math

    w, s, e, n = bbox
    lat = math.radians((s + n) / 2)
    width_m, height_m = (e - w) * 111_320 * math.cos(lat), (n - s) * 110_574
    return int(width_m / res_m * height_m / res_m * bands)


def pick_vintage(candidates, header, bbox, budget, newest=False):
    """`(year, bands, res, estimate, skipped)`: the oldest (or newest) candidate year with 4 bands whose window fits `budget`.

    `candidates` are the covering years, `header(year)` gives `(band count, pixel size in metres)` of one of its items. A year
    with fewer bands, or whose window would pass the budget, is skipped and named in `skipped` with the reason.
    """
    skipped = []
    for year in sorted(candidates, reverse=newest):
        bands, res = header(year)
        if bands < NAIP_BANDS:
            skipped.append(f"{year}: {bands} bands")
            continue
        est = approx_bytes(bbox, res, bands)
        if est > budget:
            skipped.append(f"{year}: about {est / 1e9:.1f} GB at {res:g} m, over the {budget / 1e9:.1f} GB left")
            continue
        return year, bands, res, est, skipped
    raise OSError(f"no NAIP vintage with {NAIP_BANDS} bands fits ({'; '.join(skipped) or 'no vintage covers the lease'})")


def _naip_header(href):
    """`(band count, pixel size in metres)` of a NAIP item, from its header only."""
    import rasterio

    with rasterio.Env(GDAL_DISABLE_READDIR_ON_OPEN="EMPTY_DIR"):
        with rasterio.open(href) as s:
            return s.count, abs(s.res[0])


def _kept_window(prev_dir, win, tolerance=0.02):
    """The files of the window `win` that the last copy of `naip_change` already holds for it, or `[]`.

    The window is kept when its year folders hold the flights it needs (two for a window that stages the newest too) and the files
    together cover the window's box without running more than `tolerance` degrees past it: files cut to this window. The files of an
    older window of the same name (Lease B moved) lie elsewhere and fail that, so they are fetched again.
    """
    import glob

    import rasterio
    from rasterio.warp import transform_bounds

    years = sorted(d for d in glob.glob(os.path.join(prev_dir, win.name, "*")) if os.path.isdir(d))
    files = [f for d in years for f in sorted(glob.glob(os.path.join(d, "*.tif")))]
    if len(years) < (2 if win.newest else 1) or not files:
        return []
    w, s_, e, n = win.bbox
    for d in years:
        boxes = []
        for f in sorted(glob.glob(os.path.join(d, "*.tif"))):
            try:
                with rasterio.open(f) as src:
                    boxes.append(transform_bounds(src.crs, "EPSG:4326", *src.bounds))
            except Exception:  # noqa: BLE001 - an unreadable file is not a kept file
                return []
        if not boxes:
            return []
        west, south, east, north = min(b[0] for b in boxes), min(b[1] for b in boxes), max(b[2] for b in boxes), max(b[3] for b in boxes)
        if west > w + tolerance or south > s_ + tolerance or east < e - tolerance or north < n - tolerance:
            return []  # does not cover the window
        if west < w - tolerance or south < s_ - tolerance or east > e + tolerance or north > n + tolerance:
            return []  # cut to a bigger window
    return files


def _previous_naip_change(out_dir):
    """The published `naip_change` folder next to the staging folder the land task gives `fetch_naip_change`, or None.

    The land task stages a source at `<raw>/.tmp/<source>-<run>/new` and swaps the whole `<raw>/<source>` folder for it.
    """
    stage = os.path.abspath(out_dir)
    run_dir = os.path.dirname(stage)
    tmp_root = os.path.dirname(run_dir)
    if os.path.basename(stage) != "new" or os.path.basename(tmp_root) != ".tmp":
        return None
    prev = os.path.join(os.path.dirname(tmp_root), "naip_change")
    return prev if os.path.isdir(prev) else None


def naip_change_current(folder):
    """True when every window of `NAIP_CHANGE_WINDOWS` has its flights cut to it in `folder` (a window that moved makes the copy old)."""
    return all(_kept_window(folder, win) for win in NAIP_CHANGE_WINDOWS)


def fetch_naip_change(out_dir, dl=None, header=None):
    """The NAIP of the change act, `<window>/<year>/` under `out_dir`: the oldest 4-band vintage that covers the lease of each
    window, and over the escarpment the newest too (the newest over the pad window is the `naip` source).

    Each vintage is staged at its native resolution, cut to the window. The year, pixel size, band count, file count, bytes
    and licence of each go into the inventory note.

    The land task swaps the whole source folder, so a window the last copy already holds (files cut to that window, see
    `_kept_window`) is copied into the new folder, and only the windows that moved or are missing are fetched: moving one lease
    leaves the other's imagery as it was.
    """
    from databricks.labs.gbx.sample import NaipDownloader

    spark = _spark()
    dl = dl or NaipDownloader()
    prev = _previous_naip_change(out_dir)
    budget, files, notes = NAIP_CHANGE_MAX_BYTES, [], []
    for win in NAIP_CHANGE_WINDOWS:
        kept = _kept_window(prev, win) if prev else []
        if kept:
            for f in kept:
                dest = os.path.join(out_dir, os.path.relpath(f, prev))
                os.makedirs(os.path.dirname(dest), exist_ok=True)
                shutil.copy2(f, dest)
                files.append(dest)
            size = sum(os.path.getsize(f) for f in kept)
            budget -= size
            notes.append(f"{win.name}: kept the {len(kept)} files already staged for this window, {size / 1e6:.0f} MB")
            print(f"... naip_change {win.name}: kept {len(kept)} files, {size / 1e6:.0f} MB", flush=True)
            continue
        rows = dl.discover(win.bbox, spark=spark).collect()
        items = [(r["year"], tuple(r["item_bbox"])) for r in rows]
        years = covering_years(items, win.lease_wkt)
        print(f"... naip_change {win.name}: vintages covering the lease: {years}", flush=True)
        hrefs = {}
        for r in rows:
            if r["year"]:
                hrefs.setdefault(int(r["year"]), r["href"])
        head = header or (lambda y: _naip_header(hrefs[y]))
        picks = [pick_vintage(years, head, win.bbox, budget)]
        newer = [y for y in years if y > picks[0][0]]
        if win.newest and newer:
            picks.append(pick_vintage(newer, head, win.bbox, budget - picks[0][3], newest=True))
        elif win.newest:
            notes.append(f"{win.name}: no flight newer than {picks[0][0]}, so no change there")
        for year, bands, res, _est, skipped in picks:
            got = _stac_frames(dl.download(win.bbox, os.path.join(out_dir, win.name, str(year)), year=year, max_mpp=NAIP_MAX_MPP, spark=spark))
            size = sum(os.path.getsize(f) for f in got)
            budget -= size
            files += got
            extra = f" (skipped {'; '.join(skipped)})" if skipped else ""
            notes.append(f"{win.name} {year}: {res:g} m, {bands} bands, {len(got)} files, {size / 1e6:.0f} MB{extra}")
            print(f"... naip_change {win.name} {year}: {len(got)} files, {size / 1e6:.0f} MB", flush=True)
    NOTES["naip_change"] = "; ".join(notes) + f"; {NAIP_LICENCE}"
    return files


def fetch_dem(out_dir):
    """The finest 3DEP seamless DEM (10 m) over the basin."""
    from databricks.labs.gbx.sample import DemDownloader

    return _stac_frames(DemDownloader().download(BASIN_BBOX, out_dir, resolution="finest", spark=_spark()))


OVERTURE_S3_HOST = "overturemaps-us-west-2.s3.us-west-2.amazonaws.com"


def _overture_source():
    """`(filesystem, [part path], release)` for the Overture `transportation/segment` parts over the basin.

    `OvertureClient.discover` names the release and the parts. The paths are in the public S3 bucket, read anonymously.
    """
    import pyarrow.fs as pafs

    from databricks.labs.gbx.sample import OvertureClient

    def discover():
        _spark()  # discover builds a DataFrame on the active session
        frame = OvertureClient().discover(BASIN_BBOX, themes=["transportation"])
        rows = [r for r in frame.collect() if r["type"] == "segment" and OVERTURE_S3_HOST in r["href"]]
        if not rows:
            raise OSError("Overture lists no transportation/segment part over the basin")
        return rows

    rows = _retry(discover, what="overture discover")
    paths = ["overturemaps-us-west-2/" + r["href"].split(".amazonaws.com/", 1)[1].split("?")[0] for r in rows]
    return pafs.S3FileSystem(anonymous=True, region="us-west-2"), paths, rows[0]["release"]


def _extent_of(table):
    """`[xmin, ymin, xmax, ymax]` of a table's own rows, from Overture's `bbox` struct, or None."""
    import pyarrow.compute as pc

    if "bbox" not in table.column_names or table.num_rows == 0:
        return None
    box = table.column("bbox")
    return [
        pc.min(pc.struct_field(box, "xmin")).as_py(),
        pc.min(pc.struct_field(box, "ymin")).as_py(),
        pc.max(pc.struct_field(box, "xmax")).as_py(),
        pc.max(pc.struct_field(box, "ymax")).as_py(),
    ]


def _with_geo_bbox(schema, extent):
    """`schema` with the `geo` metadata's bbox set to `extent`. `geometry_types` stays: the kept rows are a subset of the published ones."""
    meta = dict(schema.metadata or {})
    if b"geo" not in meta or extent is None:
        return schema
    geo = json.loads(meta[b"geo"])
    geo["columns"][geo.get("primary_column", "geometry")]["bbox"] = extent
    meta[b"geo"] = json.dumps(geo).encode()
    return schema.with_metadata(meta)


def _rewrite_geo_bbox(table):
    """`table` with the `geo` metadata's bbox set to the extent of its own rows (from Overture's `bbox` struct).

    The published file declares its own extent; after a filter that is no longer true.
    """
    extent = _extent_of(table)
    if extent is None:
        return table
    return table.replace_schema_metadata(_with_geo_bbox(table.schema, extent).metadata)


def _merge_parts(part_files, extent, dest):
    """Write the part files as one GeoParquet file, batch by batch (one batch in memory), with the bbox of all the rows."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    schema = _with_geo_bbox(pq.read_schema(part_files[0]), extent)
    with pq.ParquetWriter(dest, schema, compression="zstd") as writer:
        for path in part_files:
            for batch in pq.ParquetFile(path).iter_batches():
                writer.write_table(pa.Table.from_batches([batch]).replace_schema_metadata(schema.metadata))


def fetch_overture_roads(out_dir):
    """`transportation/segment` for the basin as one GeoParquet file, `overture_roads.parquet`.

    `OvertureClient.discover` gives the release and the part files over the basin. Each part is read with a filter on
    Overture's `bbox` struct (row-group pushdown) and written to local disk at once, so only one part is in memory. The
    parts are then merged, batch by batch, into one file with the schema and the `geo` metadata of the published files
    and the bbox of the rows kept. That file is written whole to the Volume and its size checked.
    """
    import pyarrow.dataset as ds
    import pyarrow.parquet as pq

    from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir
    from databricks.labs.gbx.sample._volume_io import publish_file

    fs, parts, release = _overture_source()
    w, s, e, n = BASIN_BBOX
    keep = (
        (ds.field("bbox", "xmin") <= e)
        & (ds.field("bbox", "xmax") >= w)
        & (ds.field("bbox", "ymin") <= n)
        & (ds.field("bbox", "ymax") >= s)
    )
    local = new_local_temp_dir("gbx_overture_roads_")
    try:
        files, rows, extent = [], 0, None
        for i, path in enumerate(parts, start=1):

            def read(path=path):
                return ds.dataset(path, filesystem=fs, format="parquet").to_table(filter=keep)

            table = _retry(read, what=f"overture part {i}")
            print(f"... overture_roads: part {i} of {len(parts)}: {table.num_rows} segments", flush=True)
            if table.num_rows:
                got = _extent_of(table)
                extent = (
                    got
                    if extent is None
                    else [min(extent[0], got[0]), min(extent[1], got[1]), max(extent[2], got[2]), max(extent[3], got[3])]
                )
                part_file = os.path.join(local, f"part{i}.parquet")
                pq.write_table(table, part_file, compression="zstd")
                files.append(part_file)
                rows += table.num_rows
            del table  # the next part is read with this one gone
        if not files:
            raise OSError("no Overture segment meets the basin")
        merged = os.path.join(local, "overture_roads.parquet")
        _merge_parts(files, extent, merged)
        os.makedirs(out_dir, exist_ok=True)
        dest = os.path.join(out_dir, "overture_roads.parquet")
        publish_file(merged, dest)
    finally:
        shutil.rmtree(local, ignore_errors=True)
    NOTES["overture_roads"] = f"release {release}; {rows} segments"
    return [dest]


WATER_API = "https://api.waterdata.usgs.gov/ogcapi/v0"
# discharge, gage height, depth to water, groundwater elevation, reservoir elevation, temperature, specific conductance
WATER_PARAMS = {"00060", "00065", "72019", "62610", "62611", "62614", "62615", "00010", "00095"}
WATER_DAYS = 14


# the secret (scope/key) of the Water Data API key: the land task sets it from the bundle variable usgs_api_key_secret
USGS_KEY_SECRET = None
_WATER_KEY = []  # [(key, line)] once read: the secret is read once per run


def _water_key():
    """The Water Data API key (`transformations/_usgs.read_key`, shared with the telemetry backfill), read once; None runs anonymously."""
    from transformations import _usgs

    if not _WATER_KEY:
        secret = _usgs.DEFAULT_SECRET if USGS_KEY_SECRET is None else USGS_KEY_SECRET
        _WATER_KEY.append(_usgs.read_key(secret))
        print(_WATER_KEY[0][1], flush=True)
    return _WATER_KEY[0][0]


def _water_get(url, params=None, get=None):
    """GET of the Water Data API, the key in the `X-Api-Key` header (never the URL); an error's text is redacted. `get` is a test seam."""
    import requests
    from transformations import _usgs

    key = _water_key()
    get = get or requests.get
    for attempt in range(5):
        try:
            resp = get(url, params=params, headers=_usgs.headers(key), timeout=90)
        except Exception as exc:  # noqa: BLE001 - a transport error's text can echo the request
            raise RuntimeError(_usgs.redact(f"GET {url}: {type(exc).__name__}: {exc}", key)) from None
        if resp.status_code in (429, 502, 503, 504):
            time.sleep(10 * (attempt + 1))
            continue
        break
    try:
        resp.raise_for_status()
    except Exception as exc:  # noqa: BLE001 - an HTTPError names the URL it was for
        raise RuntimeError(_usgs.redact(f"{type(exc).__name__}: {exc}", key)) from None
    return resp.json()


def _water_pages(url, params):
    """Every feature of an OGC API items request, following `next` links."""
    out = []
    page = _water_get(url, params)
    while True:
        out += page.get("features", [])
        nxt = next((link["href"] for link in page.get("links", []) if link.get("rel") == "next"), None)
        if not nxt or not page.get("features"):
            return out
        page = _water_get(nxt)


def active_series(bbox=BASIN_BBOX, days=3):
    """`{monitoring_location_id: [parameter codes]}` of instantaneous series that reported in the last `days`."""
    cut = (datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%d")
    feats = _water_pages(
        f"{WATER_API}/collections/time-series-metadata/items",
        {"f": "json", "bbox": ",".join(str(v) for v in bbox), "computation_identifier": "Instantaneous", "limit": 1000},
    )
    sites = {}
    for f in feats:
        p = f["properties"]
        if p.get("parameter_code") in WATER_PARAMS and (p.get("end_utc") or "") >= cut:
            sites.setdefault(p["monitoring_location_id"], set()).add(p["parameter_code"])
    return {k: sorted(v) for k, v in sites.items()}


RRC_DOWNLOADS = "https://mft.rrc.texas.gov/link/"
RRC_HOST = "mft.rrc.texas.gov"
# The Wellbore Query Data and the P-5 Organization data sets, on the Commission's download page
# (https://www.rrc.texas.gov/resource-center/research/data-sets-available-for-download/).
RRC_WELLBORE_LINK = RRC_DOWNLOADS + "650649b7-e019-4d77-a8e0-d118d6455381"
RRC_P5_LINK = RRC_DOWNLOADS + "04652169-eed6-4396-9019-2e270e790f6c"
RRC_PERMITS_LINK = RRC_DOWNLOADS + "beeeab0c-7d07-4111-af88-783c93677b2c"


def newest_wellbore(names):
    """The newest dated `OG_WELLBORE_EWA_Report_YYYY-MM-DD.csv` among the names a download page lists (the undated one is old)."""
    dated = [n for n in names if re.fullmatch(r"OG_WELLBORE_EWA_Report_\d{4}-\d{2}-\d{2}\.csv", n)]
    if not dated:
        raise RuntimeError(f"no dated wellbore report among {sorted(names)[:5]}")
    return max(dated)


def p5_file(names):
    """The gzip of the P-5 organization file."""
    if "orf850.txt.gz" not in names:
        raise RuntimeError(f"orf850.txt.gz is not among {sorted(names)}")
    return "orf850.txt.gz"


def permits_file(names):
    """The gzip of the drilling permit master and trailer."""
    if "daf802.txt.gz" not in names:
        raise RuntimeError(f"daf802.txt.gz is not among {sorted(names)}")
    return "daf802.txt.gz"


def rrc_listing(html):
    """`({file name: form parameter}, form action, view state)` of a Railroad Commission download page (a JSF form)."""
    files = {
        name: param
        for param, name in re.findall(r"addSubmitParam\('fileList',\{'([^']+)':'[^']+'\}\)\.submit\('fileList'\);return false;\">([^<]+)</a>", html)
    }
    action = re.search(r'id="fileList" name="fileList" method="post" action="([^"]+)"', html)
    state = re.search(r'name="javax.faces.ViewState"[^>]*value="([^"]+)"', html)
    if not (files and action and state):
        raise RuntimeError("the download page has no file list: its layout changed")
    return files, action.group(1), state.group(1)


def _rrc_file(link, pick, label):
    """`fetch(out_dir)` for one file of a Railroad Commission download page: the page lists the files, `pick(names)` names one,
    and a form post streams it. The host is fixed and every redirect must stay on it."""

    def fetch(out_dir):
        import requests
        from urllib.parse import urljoin, urlparse

        from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir
        from databricks.labs.gbx.sample._volume_io import publish_file

        def on_host(r):
            hosts = {urlparse(h.url).hostname for h in [*r.history, r]}
            if hosts != {RRC_HOST}:
                raise RuntimeError(f"{label}: the download left {RRC_HOST} for {sorted(hosts - {RRC_HOST})}")

        def go():
            if urlparse(link).hostname != RRC_HOST or not link.startswith("https://"):
                raise RuntimeError(f"{label}: {link} is not an https link on {RRC_HOST}")
            s = requests.Session()
            s.headers.update(_UA)
            page = s.get(link, timeout=60)
            page.raise_for_status()
            on_host(page)
            files, action, state = rrc_listing(page.text)
            name = pick(set(files))
            param = files[name]
            os.makedirs(out_dir, exist_ok=True)
            dest = os.path.join(out_dir, name)
            local_dir = new_local_temp_dir("gbx_rrc_")
            try:  # the local copy goes on a stream error and on every retry, not only after a good download
                local = os.path.join(local_dir, name)
                with s.post(
                    urljoin(page.url, action),
                    data={"fileList_SUBMIT": "1", "javax.faces.ViewState": state, param: param},
                    stream=True,
                    timeout=(30, 300),
                ) as r:
                    r.raise_for_status()
                    on_host(r)
                    want = int(r.headers.get("content-length") or 0)
                    with open(local, "wb") as fh:  # to local disk first: the Volume gets one whole, checked copy
                        for block in r.iter_content(1 << 20):
                            fh.write(block)
                if want and os.path.getsize(local) != want:
                    raise OSError(f"{label}: {name} is {os.path.getsize(local)} bytes, the server said {want}")
                publish_file(local, dest, expected_size=want or None)
            finally:
                shutil.rmtree(local_dir, ignore_errors=True)
            NOTES[label] = f"{name} from {link}; licence: public data of the Railroad Commission of Texas"
            return [dest]

        return _retry(go, what=label)

    return fetch


def fetch_usgs_water(out_dir):
    """One JSON per site: `{site, window, series}`, the last 14 days of the parameters in `WATER_PARAMS`."""
    os.makedirs(out_dir, exist_ok=True)
    now = datetime.now(timezone.utc)
    t0, t1 = (now - timedelta(days=WATER_DAYS)).strftime("%Y-%m-%dT%H:%M:%SZ"), now.strftime("%Y-%m-%dT%H:%M:%SZ")
    sites = _retry(active_series, what="usgs_water sites")
    print(f"... usgs_water: {len(sites)} active sites", flush=True)
    if not sites:
        raise OSError("no active site in the basin")
    files = []
    for i, (site_id, codes) in enumerate(sorted(sites.items()), start=1):

        def go(site_id=site_id, codes=codes):
            meta = _water_get(f"{WATER_API}/collections/monitoring-locations/items/{site_id}", {"f": "json"})
            rows = _water_pages(
                f"{WATER_API}/collections/continuous/items",
                {"f": "json", "monitoring_location_id": site_id, "time": f"{t0}/{t1}", "limit": 10000},
            )
            series = [
                {
                    k: r["properties"].get(k)
                    for k in ("time", "parameter_code", "value", "unit_of_measure", "approval_status")
                }
                for r in rows
                if r["properties"].get("parameter_code") in codes
            ]
            return {
                "site": {
                    "id": site_id,
                    "geometry": meta.get("geometry"),
                    **{
                        k: meta["properties"].get(k)
                        for k in (
                            "monitoring_location_name",
                            "site_type_code",
                            "site_type",
                            "county_name",
                            "state_name",
                            "original_horizontal_datum",
                            "altitude",
                        )
                    },
                },
                "window": [t0, t1],
                "parameters": codes,
                "series": series,
            }

        doc = _retry(go, what=f"usgs_water {site_id}")
        path = os.path.join(out_dir, f"{site_id}.json")
        with open(path, "w") as fh:
            json.dump(doc, fh)
        files.append(path)
        print(f"... usgs_water: site {i} of {len(sites)} ({site_id}, {len(doc['series'])} values)", flush=True)
    return files


PADUS_SERVICE = "https://edits.nationalmap.gov/arcgis/rest/services/PAD-US/PAD_US_4_1/MapServer"
PADUS_NM_ZIP = "PADUS4_1_State_NM_GDB_KMZ.zip"
PADUS_NM_LAYER = "PADUS4_1Fee_State_NM"
PADUS_NM_URL = f"https://www.sciencebase.gov/catalog/file/get/6759abcfd34edfeb8710a004?name={PADUS_NM_ZIP}"
PADUS_NM_WHERE = "State_Nm='NM' AND Mang_Type='FED'"
NM_BBOX = (-109.1, 31.3, -102.9, 37.1)  # New Mexico in WGS 84


def padus_nm_from_service(out_dir):
    """The New Mexico federal fee land of the PAD-US 4.1 service as a FileGDB in `PADUS_NM_ZIP`, in the CRS of the state download.

    The features are paged as GeoJSON (the service gives GeoJSON in WGS 84 only), moved to USA Contiguous Albers (ESRI:102039) and written
    to the layer `PADUS_NM_LAYER` of a `.gdb` folder that is zipped under the download's own file name, so bronze reads it as it reads the
    download.
    """
    import numpy as np
    import shapely
    from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir
    from databricks.labs.gbx.sample import ArcGisFeatureDownloader
    from databricks.labs.gbx.sample._volume_io import publish_file
    from pyogrio import raw
    from pyproj import CRS, Transformer

    work = new_local_temp_dir("gbx_padus_nm_")
    try:
        got = _retry(
            lambda: ArcGisFeatureDownloader(PADUS_SERVICE, 0, out_sr=4326, where=PADUS_NM_WHERE).download(
                NM_BBOX, os.path.join(work, "padus_nm.geojson"), page_size=500, strict_count=True
            ),
            what="padus_nm service",
        )
        meta, _fid, geoms, fields = _read_retry(lambda: raw.read(got["path"]))
        to_albers = Transformer.from_crs("EPSG:4326", "ESRI:102039", always_xy=True)

        def move(xy):
            x, y = to_albers.transform(xy[:, 0], xy[:, 1])
            return np.column_stack([x, y])

        moved = np.array([shapely.to_wkb(shapely.transform(shapely.from_wkb(g), move)) for g in geoms], dtype=object)
        gdb = os.path.join(work, "PADUS4_1_StateNM.gdb")
        raw.write(
            gdb,
            geometry=moved,
            field_data=fields,
            fields=meta["fields"],
            geometry_type="MultiPolygon",
            crs=CRS.from_user_input("ESRI:102039").to_wkt(),
            driver="OpenFileGDB",
            layer=PADUS_NM_LAYER,
        )
        local = os.path.join(work, PADUS_NM_ZIP)
        with zipfile.ZipFile(local, "w", zipfile.ZIP_DEFLATED) as z:
            for root, _dirs, names in os.walk(gdb):
                for n in sorted(names):
                    full = os.path.join(root, n)
                    z.write(full, os.path.join(os.path.basename(gdb), os.path.relpath(full, gdb)))
        os.makedirs(out_dir, exist_ok=True)
        dest = os.path.join(out_dir, PADUS_NM_ZIP)
        publish_file(local, dest)
    finally:
        shutil.rmtree(work, ignore_errors=True)
    if not vector_valid(dest):
        raise OSError(f"{PADUS_NM_ZIP} rebuilt from the PAD-US service is not a valid FileGDB")
    NOTES["padus_nm"] = f"rebuilt from the USGS PAD-US 4.1 service ({got['features']} federal features): the ScienceBase download failed"
    return [dest]


def fetch_padus_nm(out_dir):
    """The PAD-US 4.1 New Mexico state download from ScienceBase; when that fails, the same FileGDB rebuilt from the USGS service."""
    try:
        files = _http_files([(PADUS_NM_ZIP, PADUS_NM_URL)], ["www.sciencebase.gov"], vector_valid, "padus_nm")(out_dir)
    except Exception as exc:  # noqa: BLE001 - any failure of the download falls back to the service
        print(f"... padus_nm: the ScienceBase download failed ({type(exc).__name__}: {str(exc)[:200]}); using the PAD-US service", flush=True)
        return padus_nm_from_service(out_dir)
    NOTES["padus_nm"] = "ScienceBase state download"
    return files


# --- NASA EMIT methane plumes ------------------------------------------------------------------------------------------------

EMIT_SHORT = "EMITL2BCH4PLM"  # the plume complexes; the scene-wide enhancement (EMITL2BCH4ENH) is 12 GB for the basin and is not staged
# The sources the `land` task leaves to a task of their own: EMIT needs a token and the `earthaccess` package.
SEPARATE = ("emit",)


def fetch_emit(out_dir, downloader=None, bbox=BASIN_BBOX):
    """The EMIT plume complexes over `bbox` (the basin): each one's COG and `CH4PLMMETA` GeoJSON, by the GeoBrix `EmitDownloader`.

    The token must be in `EARTHDATA_TOKEN` (the land task reads it from the secret first). Only the plume product is searched. A file
    that does not download as a valid file fails the source, naming the count.
    """
    from databricks.labs.gbx.sample import EmitDownloader

    dl = downloader or EmitDownloader()
    dl.short_names = [EMIT_SHORT]
    rows = dl.download(bbox, out_dir, spark=_spark()).collect()
    bad = [r for r in rows if not r.is_out_file_valid]
    if bad or not rows:
        raise OSError(f"{len(bad)} of {len(rows)} EMIT files did not download as valid files")
    metas = [r for r in rows if r.asset_name == "plm_geojson"]
    NOTES["emit"] = f"{len(metas)} plume complexes over the basin"
    return [r.out_file_path for r in rows]


SOURCES = {
    "wbd_pecos": SourceSpec(
        "wbd_pecos",
        "vector",
        "FileGDB",
        _http_files(
            [
                (
                    "WBD_13_HU2_GDB.zip",
                    "https://prd-tnm.s3.amazonaws.com/StagedProducts/Hydrography/WBD/HU2/GDB/WBD_13_HU2_GDB.zip",
                )
            ],
            ["prd-tnm.s3.amazonaws.com"],
            vector_valid,
            "wbd_pecos",
        ),
        "EPSG:4269",
        "Region 13 holds HUC 1306 and 1307.",
    ),
    "padus_nm": SourceSpec(
        "padus_nm",
        "vector",
        "FileGDB",
        fetch_padus_nm,
        "ESRI:102039",
        "PAD-US 4.1 publishes states as FileGDB; rebuilt from the USGS service when the download is not served.",
    ),
    "padus_tx": SourceSpec(
        "padus_tx",
        "vector",
        "GeoJSON",
        _arcgis(PADUS_SERVICE, 0, "padus_tx", where="State_Nm='TX' AND Mang_Type='FED'", out_sr=4326),
        "EPSG:4326",
        "PAD-US 4.1 federal fee land of Texas over the basin, from the USGS service (GeoJSON in WGS 84).",
    ),
    "nmslo_trust": SourceSpec(
        "nmslo_trust",
        "vector",
        "Shapefile",
        _http_files(
            [
                (
                    "slo_STLStatusCombined.zip",
                    "https://mapservice.nmstatelands.org/GISDataDownloads/ZipFiles/slo_STLStatusCombined.zip",
                )
            ],
            ["mapservice.nmstatelands.org"],
            vector_valid,
            "nmslo_trust",
        ),
        "EPSG:26913",
        "New Mexico State Land Office trust lands by PLSS subdivision, statewide; OwnCode says surface, subsurface or both.",
    ),
    "glo_psf": SourceSpec(
        "glo_psf",
        "vector",
        "GeoJSON",
        _arcgis(
            "https://services1.arcgis.com/YWG34dhJxrbxQWdF/arcgis/rest/services/Permanent_School_Fund_Lands/FeatureServer",
            0,
            "glo_psf",
        ),
        "EPSG:3857",
        "Texas GLO Permanent School Fund tracts; LandType tells a tract whose surface is the State's from one whose surface was sold.",
    ),
    "ul_sections": SourceSpec(
        "ul_sections",
        "vector",
        "GeoJSON",
        _arcgis(
            "https://services3.arcgis.com/8jYUORGmDUL39WkJ/arcgis/rest/services/UL_Section/FeatureServer",
            46,
            "ul_sections",
        ),
        "EPSG:3857",
        "University Lands (UT System) sections of the Permanent University Fund.",
    ),
    "wells_tx": SourceSpec(
        "wells_tx",
        "vector",
        "GeoJSON",
        _arcgis(
            "https://gis.rrc.texas.gov/server/rest/services/rrc_public/RRC_Public_Viewer_Srvs/MapServer",
            1,
            "wells_tx",
            strict_count=False,
        ),
        "EPSG:4326",
        "RRC viewer Well Locations; NAD27 and NAD83 coordinates are attributes. The server's own count is low.",
    ),
    "wells_nm": SourceSpec(
        "wells_nm",
        "vector",
        "Shapefile",
        _http_files(
            [
                (
                    "New_Mexico_Oil_and_Gas_Wells.zip",
                    "https://ocd-hub-nm-emnrd.hub.arcgis.com/api/download/v1/items/387f397ebf164c7aa6a752aac7d22b17/shapefile?layers=0",
                )
            ],
            [".arcgis.com"],
            vector_valid,
            "wells_nm",
        ),
        "EPSG:4269",
        "The OCD data hub's shapefile download.",
    ),
    "pipelines": SourceSpec(
        "pipelines",
        "vector",
        "GeoJSON",
        _arcgis(
            "https://services2.arcgis.com/FiaPA4ga0iQKduv3/arcgis/rest/services/Natural_Gas_Interstate_and_Intrastate_Pipelines_1/FeatureServer",
            0,
            "pipelines",
        ),
        "EPSG:3857",
        "Layer CRS kept.",
    ),
    "naip": SourceSpec("naip", "raster", "GeoTIFF", fetch_naip, "EPSG:26913", "Two vintages over the pad-scale AOI."),
    "naip_change": SourceSpec(
        "naip_change",
        "raster",
        "GeoTIFF",
        fetch_naip_change,
        "EPSG:26913",
        "Planetary Computer NAIP: the oldest 4-band flight over the pad window and the escarpment, and the newest over the escarpment.",
        current=naip_change_current,
    ),
    "dem": SourceSpec("dem", "raster", "GeoTIFF", fetch_dem, "EPSG:4269", "3DEP seamless, finest resolution."),
    "nlcd": SourceSpec(
        "nlcd",
        "raster",
        "GeoTIFF",
        _http_files(
            [
                (
                    "Annual_NLCD_LndCov_2025_CU_C1V2.zip",
                    "https://www.mrlc.gov/downloads/sciweb1/shared/mrlc/data-bundles/Annual_NLCD_LndCov_2025_CU_C1V2.zip",
                )
            ],
            ["www.mrlc.gov"],
            zip_tif_valid,
            "nlcd",
        ),
        "WKT:AEA WGS84",
        "The CONUS zip, staged whole. Albers equal area on the WGS 84 datum, with no authority code.",
    ),
    "overture_roads": SourceSpec(
        "overture_roads",
        "vector",
        "GeoParquet",
        fetch_overture_roads,
        "OGC:CRS84",
        "Overture transportation/segment over the basin.",
    ),
    "rrc_wellbore": SourceSpec(
        "rrc_wellbore",
        "table",
        "CSV",
        _rrc_file(RRC_WELLBORE_LINK, newest_wellbore, "rrc_wellbore"),
        "none",
        "RRC Wellbore Query Data: each well's API number and its operator number and name.",
    ),
    "rrc_p5": SourceSpec(
        "rrc_p5",
        "table",
        "Text",
        _rrc_file(RRC_P5_LINK, p5_file, "rrc_p5"),
        "none",
        "RRC P-5 Organization file, gzip of fixed-width text: each operator number and its name.",
    ),
    "rrc_permits": SourceSpec(
        "rrc_permits",
        "table",
        "Text",
        _rrc_file(RRC_PERMITS_LINK, permits_file, "rrc_permits"),
        "none",
        "RRC Drilling Permit Master and Trailer (gzip, fixed-width text): each W-1 application with its operator, and each permit with its API.",
    ),
    "usgs_water": SourceSpec(
        "usgs_water", "telemetry", "JSON", fetch_usgs_water, "EPSG:4326", "Last 14 days of instantaneous values."
    ),
    "emit": SourceSpec(
        "emit",
        "raster",
        "COG",
        fetch_emit,
        "EPSG:4326",
        "NASA EMIT L2B methane plume complexes over the basin: the enhancement COG and the outline GeoJSON of each.",
    ),
}
