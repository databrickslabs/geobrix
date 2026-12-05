"""Shared config for the raster-genie Lakeflow bundle.

`cfg(spark)` reads the pipeline `configuration` block (`rg.<key>` in spark.conf); `cfg_from_args(ns)` gives the same dict
from the argparse namespace of a job task (`add_cfg_args` declares the flags), so the pipeline and the tasks agree. The
focus areas, the fire and the search limits mirror `config_nb` of the notebook series.
`register_gbx(spark)` installs the GeoBrix SQL functions a pipeline plan uses: call it INSIDE a dataset function, never at import.

`dirs(raw)` is the folder tree under the raw dir, the same one the notebooks use. The land task stages the reference files
the pipeline reads (the counties, the state outline, the fire perimeter, the wells and the block groups) at the paths below.
"""

# key -> default, as text (a bundle variable reaches spark.conf and the CLI as text)
DEFAULTS = {
    "catalog": "geospatial_docs",
    "schema": "raster_genie_lf",
    "volume": "data",
    "raw_dir": "",  # empty: <volume>/raster-genie
    "uc_schema": "geobrix_uc",
    "standard_year": "2024",
    "quarters": "Q1,Q2,Q3,Q4",
    "standard_res_m": "20",
    "enhanced_years": "2023,2024",
    "enhanced_cadence": "monthly",
}

# The event: the 2024 Smokehouse Creek fire in the Texas Panhandle (config_nb).
FIRE_NAME = "SMOKEHOUSE CREEK"
FIRE_STATE = "TX"
FIRE_YEAR = 2024
FIRE_AOI_ID = "smokehouse_creek"
PRE_WINDOW = "2024-01-15/2024-02-25"
POST_WINDOW = "2024-03-05/2024-03-31"
MAX_CLOUD = 20  # scene-level cloud cover, percent
MAX_NODATA = 5  # no-data pixels, percent
BBOX_PAD = 0.1  # degrees of margin around a download area
STANDARD_MAX_CLOUD = 30
STATE_FIPS = "48"
STATE_AOI_ID = "tx"
STATE_NAME = "texas"
S2_BAND_NAMES = ("B02", "B03", "B04", "B08", "B11", "B12", "SCL")
# The finest pixel size (m) the burn severity read asks for (it steps up until the window fits).
BURN_RES_M = 20.0
# Where the focus areas are read for the index summary: the finest pixel size (m) of the read.
MAP_RES_M = 80.0

# Focus areas: bbox is lon/lat (west, south, east, north).
FOCUS_AREAS = {
    "permian": {
        "name": "Permian Basin",
        "bbox": (-103.5, 31.2, -101.5, 32.6),
        "description": "Midland and Odessa, the heart of the Permian Basin oil field",
    },
    "high_plains": {
        "name": "Texas High Plains",
        "bbox": (-102.3, 33.2, -101.3, 34.0),
        "description": "Lubbock and the irrigated cropland around it",
    },
    "hill_country": {
        "name": "Texas Hill Country",
        "bbox": (-99.6, 29.7, -97.5, 30.7),
        "description": "The limestone hills from Kerrville to the Austin edge",
    },
}

# What a pipeline plan can reach. Registering the whole library takes about 10 s a call on Serverless, and every dataset
# function registers (a name resolves only in the flow that registered it), so a pipeline registers only these: the raster
# functions of the index summary (`_index`). No name is built at run time.
PIPELINE_FUNCTIONS = (
    "gbx_rst_avg",
    "gbx_rst_fromfile",
    "gbx_rst_height",
    "gbx_rst_histogram",
    "gbx_rst_nbr",
    "gbx_rst_ndvi",
    "gbx_rst_pixelcount",
    "gbx_rst_savi",
    "gbx_rst_width",
)
# The readers the pipeline uses: none. It reads Parquet files and Delta tables.
PIPELINE_SOURCES = ()


def parse_list(s):
    """`"Q1, Q3"` -> ["Q1", "Q3"]: text items, in order, empty items dropped."""
    return [x.strip() for x in str(s).split(",") if x.strip()]


def parse_years(s):
    """`"2024, 2023"` -> [2023, 2024]: sorted, unique, each from 2000 to 2100. ValueError otherwise."""
    try:
        years = {int(x) for x in parse_list(s)}
    except ValueError:
        raise ValueError(f"years {s!r}: a comma-separated list of years. Fix: for example 2023,2024") from None
    if not years or not all(2000 <= y <= 2100 for y in years):
        raise ValueError(f"years {s!r}: need at least one year, each from 2000 to 2100. Fix: for example 2023,2024")
    return sorted(years)


def parse_quarters(s):
    """`"Q1,Q4"` -> ["Q1", "Q4"]: each one of Q1 to Q4. ValueError otherwise."""
    q = parse_list(s)
    if not q or any(x not in ("Q1", "Q2", "Q3", "Q4") for x in q):
        raise ValueError(f"quarters {s!r}: a comma-separated list of Q1 to Q4. Fix: for example Q1,Q2,Q3,Q4")
    return q


def _build(get):
    cadence = get("enhanced_cadence")
    if cadence not in ("monthly", "all"):
        raise ValueError(f"enhanced_cadence {cadence!r}. Fix: set it to monthly or all")
    res = int(get("standard_res_m"))
    if res not in (10, 20):
        raise ValueError(f"standard_res_m {res!r}. Fix: set it to 20 (the default) or 10")
    return {
        "catalog": get("catalog"),
        "schema": get("schema"),
        "volume": get("volume"),
        "raw_dir": get("raw_dir"),
        "uc_schema": get("uc_schema"),
        "standard_year": int(get("standard_year")),
        "quarters": parse_quarters(get("quarters")),
        "standard_res_m": res,
        "enhanced_years": parse_years(get("enhanced_years")),
        "enhanced_cadence": cadence,
    }


def cfg(spark):
    """The settings of a pipeline update, from `rg.<key>` in spark.conf (the defaults above where unset)."""
    return _build(lambda k: spark.conf.get(f"rg.{k}", DEFAULTS[k]))


def cfg_from_args(ns):
    """The same dict from an argparse namespace of `add_cfg_args` (a job task)."""
    return _build(lambda k: getattr(ns, k))


def add_cfg_args(parser):
    """The flags of every settings key, as the job passes them (`--raw-dir`, `--standard-year`, ...)."""
    for key, default in DEFAULTS.items():
        parser.add_argument("--" + key.replace("_", "-"), dest=key, default=default)
    return parser


def qualified(c, name):
    """`<catalog>.<schema>.<name>`: a table of the bundle's schema."""
    return f"{c['catalog']}.{c['schema']}.{name}"


def raw_dir(c):
    """Where land stages the files and the pipeline reads them: `raw_dir`, else under the bundle's volume."""
    return c["raw_dir"] or f"/Volumes/{c['catalog']}/{c['schema']}/{c['volume']}/raster-genie"


def dirs(raw):
    """The folder tree under the raw dir (the notebooks' `config_nb` tree)."""
    std, enh = f"{raw}/standard", f"{raw}/enhanced"
    return {
        "root": raw,
        "context": f"{raw}/context",
        "fire": f"{raw}/fire",
        "s2_raw": f"{raw}/s2_bands",
        "s2_master": f"{raw}/s2_master",
        "pop_raw": f"{raw}/population_raw",
        "pop_cache": f"{raw}/population_src",
        "pop": f"{raw}/population",
        "std_s2_raw": f"{std}/s2_bands",
        "std_s2": f"{std}/s2",
        "dem_raw": f"{std}/dem30_raw",
        "dem": f"{std}/dem30",
        "wc_raw": f"{std}/worldcover_raw",
        "wc": f"{std}/worldcover",
        "enh_s2_raw": f"{enh}/s2_bands",
        "enh_s2": f"{enh}/s2",
        "enh_dem_raw": f"{enh}/dem10_raw",
        "enh_dem": f"{enh}/dem10",
        "wells": f"{enh}/wells",
    }


# The reference files land stages for the pipeline (GeoParquet with a WKB column `geom_wkb`, or plain Parquet).
def counties_path(raw):
    return f"{dirs(raw)['context']}/counties_{STATE_FIPS}.parquet"


def state_path(raw):
    return f"{dirs(raw)['context']}/state_{STATE_FIPS}.parquet"


def block_groups_path(raw):
    return f"{dirs(raw)['context']}/block_groups_{STATE_FIPS}.parquet"


def fire_path(raw):
    return f"{dirs(raw)['fire']}/{FIRE_AOI_ID}.parquet"


def wells_path(raw):
    return f"{dirs(raw)['wells']}/wells.parquet"


def space_title(variant, schema):
    """The title of a Genie Agent of the bundle: it names the schema, so the bundle never replaces the notebook series' agents."""
    return f"Texas raster ({variant}) - {schema}"


# Column comments of the pipeline's tables. Genie reads them. The genie task applies them where Unity Catalog accepts a comment on
# a materialized view column.
COLUMN_COMMENTS = {
    "aois": {
        "aoi_id": "Unique id of the area",
        "name": "Display name",
        "kind": "fire, focus (an Enhanced focus area), county or state",
        "geom": "Boundary as a GEOMETRY(4326)",
        "description": "What the area is",
    },
    "wells": {
        "api": "10-digit API well number as text, 42 for Texas then the county and the well",
        "operator": "Name of the company that operates the well (RRC CompanyName)",
        "status": "RRC status code of the well zone, for example OA, PA, SI or IA (RRC ZoneStatus)",
        "type": "Hole direction: V vertical or H horizontal (RRC HoleDirection)",
        "spud_date": "Date drilling started; null when the RRC has no date",
        "county": "Name of the county the well is in",
        "geom": "Surface location of the well as a GEOMETRY(4326) point",
    },
    "population_bg": {
        "geoid": "12-digit census block group id: state, county, tract, block group",
        "population": "People living in the block group, from the 2020 census",
        "geom": "Boundary of the block group as a GEOMETRY(4326)",
    },
    "coverage": {
        "product": "s2_l2a (Sentinel-2 L2A imagery), population, dem (elevation) or land_cover",
        "tier": "standard (all of Texas) or enhanced (focus areas and events)",
        "aoi_id": "Unique id of the area (aois.aoi_id)",
        "aoi_name": "Display name of the area",
        "aoi_kind": "fire, focus, county or state",
        "best_resolution_m": "Finest pixel size held, in metres (the best resolution)",
        "first_date": "Earliest acquisition date held",
        "last_date": "Latest acquisition date held (how recent the data is)",
        "assets": "Number of master COG files that intersect the area",
        "mean_valid_pct": "Mean percent of pixels that hold data (not nodata) across those files",
    },
    "index_summary": {
        "asset_id": "The Enhanced Sentinel-2 scene: rasters.asset_id",
        "aoi_id": "The focus area the scene was read over: aois.aoi_id",
        "date": "Acquisition date of the scene",
        "index": "The spectral index: ndvi (vegetation), savi (soil-adjusted vegetation index on reflectance, soil factor 0.5) or nbr (burn and dryness)",
        "mean": "Mean of the index over the valid pixels of the focus area",
        "p10": "10th percentile of the index, read off a histogram of 0.01-wide buckets: accurate to 0.01",
        "p90": "90th percentile of the index, read off a histogram of 0.01-wide buckets: accurate to 0.01",
        "valid_pct": "Percent of the pixels read that hold a valid value: cloud, shadow, snow and no data are not valid",
        "focus_cover_pct": "Percent of the focus area the scene covers; a low value is a scene at the edge of the area",
    },
}


def register_gbx(spark, only=None, full=False):
    """Install the gbx_* SQL functions a pipeline plan uses (call inside a dataset function): `only` names others to register
    instead of `PIPELINE_FUNCTIONS`. `full=True` registers everything, for the tasks that run once (land)."""
    from databricks.labs import gbx

    if full:
        gbx.register(spark)
        return
    gbx.register(spark, only=PIPELINE_FUNCTIONS if only is None else only)
    if PIPELINE_SOURCES:
        from databricks.labs.gbx import manager

        manager.register_sources(spark, only=PIPELINE_SOURCES)
