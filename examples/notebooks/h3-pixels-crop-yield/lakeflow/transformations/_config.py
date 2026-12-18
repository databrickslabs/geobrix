"""Shared config for the H3 Pixels (Crop Yield) Lakeflow bundle.

`cfg(spark)` reads the pipeline `configuration` block (`h3px.<key>` in spark.conf); `cfg_from_args(ns)` gives the same
dict from the argparse namespace of a job task (`add_cfg_args` declares the flags), so the pipeline and the tasks agree.
`register_gbx(spark)` installs the GeoBrix SQL functions and readers: call it INSIDE a dataset function, never at import.
The area-of-interest boxes and the settings mirror config_nb of the notebook series.

`<raw_dir>/_staged/<dataset>@<season>.json` (`staged_marker_path`) marks a part of the dataset layer as staged whole: land writes it
(`write_staged_marker`) and the pipeline declares one flow for each marker it lists (`staged_parts`).

`<raw_dir>/_aoi.json` (`aoi_marker_path`) records the area the files under a raw dir were staged for, so land can refuse a run
for another area before it writes (`read_aoi_marker`, `write_aoi_marker`).
"""
import json
import os

IOWA_BBOX = (-96.646, 40.3287, -90.0372, 43.5833)  # all of Iowa, from the corners of the CSB polys' EPSG:5070 bbox
DEMO_BBOX = (-94.2434, 41.7965, -93.154, 42.2734)  # Story + Boone counties + 5 km
LAST_CSB_SEASON = 2025  # the CSB crop codes run 2018-2025

# key -> default, as text (a bundle variable reaches spark.conf and the CLI as text)
DEFAULTS = {
    "catalog": "geospatial_docs",
    "schema": "h3_pixels_crop_yield_lf",
    "volume": "data",
    "raw_dir": "",  # empty: <volume>/h3-pixels-crop-yield
    "full_aoi": "true",
    "seasons": "2022,2023,2024,2025,2026",
    "forecast_season": "2026",
    "field_h3_res": "13",
    "setback_m": "10",
    "edge_weight_d_m": "30",
    "hls_mask_bits": "1",
    "min_gain": "0.5",
    "retrain": "false",
}


def parse_seasons(s):
    """`"2026, 2022,2024,2022"` -> [2022, 2024, 2026]: sorted, unique, each from 2000 to 2100. ValueError otherwise."""
    try:
        years = {int(x) for x in str(s).split(",") if x.strip()}
    except ValueError:
        raise ValueError(f"seasons {s!r}: a comma-separated list of years. Fix: for example 2022,2023,2024") from None
    if not years or not all(2000 <= y <= 2100 for y in years):
        raise ValueError(f"seasons {s!r}: need at least one year, each from 2000 to 2100. Fix: for example 2022,2023,2024")
    return sorted(years)


def parse_bits(s):
    """`"1,3"` -> [1, 3]: the Fmask bits set to NoData."""
    return sorted({int(x) for x in str(s).split(",") if x.strip()})


def flag(v):
    return str(v).strip().lower() == "true"


def proxy_season(season, last_csb=LAST_CSB_SEASON):
    """The season whose corn fields stand in for `season`: itself while the CSB holds it, else the latest CSB season of its
    rotation parity (2026 -> 2024, 2027 -> 2025)."""
    return season if season <= last_csb else last_csb - (last_csb - season) % 2


def aoi_text(bbox):
    """The box as a `downloads` row records it (`aoi`)."""
    return ",".join(str(x) for x in bbox)


def aoi_wkt(bbox):
    w, s, e, n = bbox
    return f"POLYGON (({w} {s}, {e} {s}, {e} {n}, {w} {n}, {w} {s}))"


def _build(get):
    full = flag(get("full_aoi"))
    bbox = IOWA_BBOX if full else DEMO_BBOX
    return {
        "catalog": get("catalog"),
        "schema": get("schema"),
        "volume": get("volume"),
        "raw_dir": get("raw_dir"),
        "full_aoi": full,
        "bbox": bbox,
        "aoi_wkt": aoi_wkt(bbox),
        "seasons": parse_seasons(get("seasons")),
        "forecast_season": int(get("forecast_season")),
        "field_h3_res": int(get("field_h3_res")),
        "setback_m": int(get("setback_m")),
        "edge_weight_d_m": int(get("edge_weight_d_m")),
        "hls_mask_bits": parse_bits(get("hls_mask_bits")),
        "min_gain": float(get("min_gain")),
        "retrain": flag(get("retrain")),
    }


def cfg(spark):
    """The settings of a pipeline update, from `h3px.<key>` in spark.conf (the defaults above where unset)."""
    return _build(lambda k: spark.conf.get(f"h3px.{k}", DEFAULTS[k]))


def cfg_from_args(ns):
    """The same dict from an argparse namespace of `add_cfg_args` (a job task)."""
    return _build(lambda k: getattr(ns, k))


def add_cfg_args(parser):
    """The flags of every settings key, as the job passes them (`--raw-dir`, `--full-aoi`, ...)."""
    for key, default in DEFAULTS.items():
        parser.add_argument("--" + key.replace("_", "-"), dest=key, default=default)
    return parser


def qualified(c, name):
    """`<catalog>.<schema>.<name>`: a table (or the model `crop_yield_model`) of the bundle's schema."""
    return f"{c['catalog']}.{c['schema']}.{name}"


def raw_dir(c):
    """Where land stages the raw files and the pipeline lists them: `raw_dir`, else under the bundle's volume."""
    return c["raw_dir"] or f"/Volumes/{c['catalog']}/{c['schema']}/{c['volume']}/h3-pixels-crop-yield"


def schema_loc(c):
    """Where Auto Loader keeps its state: in the bundle's own volume, never in a (possibly shared) raw dir."""
    return f"/Volumes/{c['catalog']}/{c['schema']}/{c['volume']}/_h3px_lf/_schema"


def aoi_marker_path(raw):
    return f"{raw}/_aoi.json"


def read_aoi_marker(raw):
    """The area (`aoi_text`) a raw dir was staged for, or None where it has no marker."""
    path = aoi_marker_path(raw)
    if not os.path.isfile(path):
        return None
    with open(path, encoding="utf-8") as fh:
        return json.load(fh).get("aoi")


def write_aoi_marker(raw, aoi):
    """Record `{"aoi": <aoi_text>}` in the raw dir, which is made if it is not there."""
    os.makedirs(raw, exist_ok=True)
    with open(aoi_marker_path(raw), "w", encoding="utf-8") as fh:
        json.dump({"aoi": aoi}, fh)


STAGED_DIR = "_staged"


class ResolutionMismatch(RuntimeError):
    """A part fits another H3 resolution than the layer needs: Stage IV and the normals must join, a dataset holds one resolution,
    the HLS sensors of a season agree, and the field resolution is at least as fine as every dataset's."""


def staged_marker_path(raw, part):
    """`<raw>/_staged/<part>.json` for a part `<dataset>@<season>` of the dataset layer (`stage4@2023`, `hls_l30@2024`)."""
    return f"{raw}/{STAGED_DIR}/{part}.json"


def write_staged_marker(raw, part, files, nbytes, params=None):
    """Mark `part` staged whole: `{"files": n, "bytes": b, **params}` at `staged_marker_path`. `params` are what land measured
    for the part (`h3_res`, `keys`: see `_fit.key_params`). A marker that already holds `h3_res` is kept, so a part keeps the
    values it was marked with (files that arrive later for a held part are not gridded again); one without it (an older land)
    is written again. Returns whether it wrote."""
    path = staged_marker_path(raw, part)
    if os.path.isfile(path) and "h3_res" in staged_part_info(raw).get(part, {}):
        return False
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = f"{path}.tmp"  # written whole beside the marker, then renamed: a pipeline never reads half a marker
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump({"files": int(files), "bytes": int(nbytes), **(params or {})}, fh)
    os.replace(tmp, path)
    return True


def staged_parts(raw):
    """The parts (`<dataset>@<season>`) land marked staged whole under `raw`: a set, empty where there is no marker."""
    folder = f"{raw}/{STAGED_DIR}"
    if not os.path.isdir(folder):
        return set()
    return {n[: -len(".json")] for n in os.listdir(folder) if n.endswith(".json") and not n.endswith(".tmp")}


def staged_part_info(raw):
    """{part: marker dict} of every part land marked under `raw`: `files`, `bytes`, and the measured `h3_res` (one resolution
    for the part) and `keys` ({key: {h3_res, retile_px, band_date_rule, schema_file, [n_scenes, n_partitions]}})."""
    out = {}
    for part in sorted(staged_parts(raw)):
        path = staged_marker_path(raw, part)
        try:
            with open(path, encoding="utf-8") as fh:
                out[part] = json.load(fh)
        except json.JSONDecodeError as e:
            raise ValueError(f"the staged marker {path} is not valid JSON ({e}). Fix: delete that file and run the land task again, "
                             "which measures and writes it") from None
    return out


# What a pipeline plan can reach. Registering the whole library takes about 10 s a call on Serverless (about 19 s the first), and every
# dataset function registers (a name resolves only in the flow that registered it), so a pipeline registers only these.
# The raster functions of the pipeline's own SQL (`_layer`: retile, rastertogrid_partial, fromfile, mapalgebra, derivedband,
# frombands, clip; `_fit`, run by land: h3_fitresolution, numbands), and those of the library calls it makes:
# StageIvDownloader.read selects getsubdataset(fromcontent(content)). No name is built at run time.
PIPELINE_FUNCTIONS = (
    "gbx_rst_clip",
    "gbx_rst_derivedband",
    "gbx_rst_frombands",
    "gbx_rst_fromcontent",
    "gbx_rst_fromfile",
    "gbx_rst_getsubdataset",
    "gbx_rst_h3_fitresolution",
    "gbx_rst_h3_rastertogrid_partial",
    "gbx_rst_mapalgebra",
    "gbx_rst_numbands",
    "gbx_rst_retile",
)
# The readers the pipeline uses: netcdf_gbx (read_paths over the inventories), gpkg_gbx (CsbDownloader.read), shapefile_gbx (the
# Census counties).
PIPELINE_SOURCES = ("netcdf_gbx", "gpkg_gbx", "shapefile_gbx")


def register_gbx(spark, only=None, full=False):
    """Install the gbx_* SQL functions and the *_gbx readers a pipeline plan uses (call inside a dataset function): `only` names
    others to register instead of `PIPELINE_FUNCTIONS`. `full=True` registers everything, for the tasks that run once (land,
    tiles), which may reach any function."""
    from databricks.labs import gbx

    if full:
        gbx.register(spark)
        return
    gbx.register(spark, only=PIPELINE_FUNCTIONS if only is None else only)
    from databricks.labs.gbx import manager

    manager.register_sources(spark, only=PIPELINE_SOURCES)
