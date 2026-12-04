"""The download ledger and the NASS helpers of the H3 Pixels (Crop Yield) Lakeflow bundle.

Ported from the notebook series: the `downloads` helpers are config_nb cell 15 (`download_scope`,
`download_season_backfill_sql`, `download_delete_sql`, `download_scope_stamp_sql`, `stamp_download_scope`,
`record_downloads`, `recorded_downloads`, `held_valid`, `nass_published`); the NASS helpers are `01_download` cell 11
(`nass_file_url`, `stage_nass_file`, `iowa_corn_yields`, `nass_release_due`, `kept_nass_file`, `nass_year_looks_right`);
`shapefile_zip_valid` is cell 13. Host tests pin each one to its notebook cell.

The notebook's globals are explicit parameters here:
  - `spark` first, for every function that reads or writes `downloads`;
  - `bbox`, the area of interest (the notebook's `get_aoi_bbox()`), and `months` (its `MONTHS`, default `MONTHS` below),
    for `download_scope`, `download_scope_stamp_sql`, `stamp_download_scope`, `_upsert_downloads` and `record_downloads`;
  - `nass_dir` / `nass_file` / `seasons` / `force` for the NASS helpers (the notebook's `NASS_DIR`, `NASS_FILE`, `SEASONS`,
    `FORCE_REBUILD`).
`kept_nass_file` reads the name and size of the staged file from a sidecar record instead of a table property, because land
writes the filtered NASS yields as a file (the pipeline owns the `nass_county_yield` table).

The ledger helpers that take `spark` (the `tableExists` users) run only in the land task, never in the pipeline.
Nothing here touches Spark, a disk or the network at import time.
"""
import datetime as dt
import gzip
import os
import re
import zipfile

DOWNLOAD_COLS = ["dataset", "item_id", "asset_name", "out_file_path", "out_file_sz", "is_out_file_valid", "last_update", "note"]
DOWNLOAD_DDL = ("item_id string, asset_name string, out_file_path string, out_file_sz long, is_out_file_valid boolean, "
                "last_update timestamp, note string")
DOWNLOAD_SEASON_DDL = DOWNLOAD_DDL + ", season int"  # the same rows, each with the season it belongs to
DOWNLOAD_SCOPE_COLS = ["aoi", "months"]  # what a run asked for: the area (a bbox) and the months, where the dataset depends on them
AOI_DOWNLOADS = ("grace", "hls", "sentinel2", "ftw_published")  # the datasets a downloader cuts to the area's bbox
MONTH_DOWNLOADS = ("stage4",)  # the datasets whose files follow MONTHS

# Months scored per dataset (May-September; groundwater May-August; gridMET heat July-August; NDVI August).
MONTHS = {"stage4": (5, 6, 7, 8, 9), "normals": (5, 6, 7, 8, 9), "nclimgrid": (5, 6, 7, 8, 9),
          "gws_inst": (5, 6, 7, 8), "sfsm_inst": (5, 6, 7, 8, 9), "gridmet": (5, 6, 7, 8, 9),
          "gridmet_heat": (7, 8), "hls": (8,)}

# Sources (public HTTPS, no login). A mirror must sit on the same host: each downloader has an HTTP allow-list.
STAGE4_URL_TEMPLATE = ("https://water.noaa.gov/resources/downloads/precip/stageIV/{y:04d}/{m:02d}/{d:02d}/"
                       "nws_precip_1day_{y:04d}{m:02d}{d:02d}_conus.nc")
NORMALS_URL = ("https://www.ncei.noaa.gov/data/oceans/archive/arc0196/0248761/1.1/data/0-data/"
               "prcp-2006_2020-monthly-normals-v1.0.nc")
GRIDMET_BASE = "https://www.northwestknowledge.net/metdata/data"  # files <variable>_<YYYY>.nc: vs, tmmx, vpd
GRIDMET_HEAT_VARS = ("tmmx", "vpd")
CSB_ZIP_URL = ("https://www.nass.usda.gov/sites/default/files/Research_and_Science/Crop-Sequence-Boundaries/datasets/"
               "NationalCSB_2018-2025_rev23.zip")
NASS_DATASETS_URL = "https://www.nass.usda.gov/datasets"  # the page that links the Quick Stats files (no trailing slash)
COUNTIES_URL = "https://www2.census.gov/geo/tiger/GENZ2023/shp/cb_2023_us_county_500k.zip"

# Datasets whose files belong to one season; each file name holds the year (a date or a day of the year follows it).
# Datasets with no season (CSB, the normals, NASS, the Census shapes) keep a NULL season.
SEASONAL_DOWNLOADS = ("stage4", "gridmet", "gridmet_heat", "grace", "hls", "ftw_published", "sentinel2")
YEAR_IN_FILE_NAME = "(?:^|[^0-9])(20[0-9]{2})(?:[0-9]{3,4})?(?:[^0-9]|$)"


def download_season_backfill_sql(dataset):
    """The SQL that sets `season` on the NULL-season rows of one seasonal dataset from the year in the file name, or None.
    A row with no year in its file name (the crop calendar) keeps NULL."""
    if dataset not in SEASONAL_DOWNLOADS:
        return None
    year = f"regexp_extract(regexp_extract(out_file_path, '[^/]+$', 0), '{YEAR_IN_FILE_NAME}', 1)"
    return f"UPDATE downloads SET season = CAST({year} AS INT) WHERE dataset = '{dataset}' AND season IS NULL AND {year} <> ''"


def download_delete_sql(dataset, seasonal, seasons, has_null):
    """The SQL that deletes the rows a run replaces. A run without a `season` column replaces all of the dataset's rows.
    A run with one replaces the rows of its seasons, and the NULL-season rows only when it holds some of its own.
    A subset run therefore never deletes another season's rows, or a NULL-season row that it does not rewrite."""
    base = f"DELETE FROM downloads WHERE dataset = '{dataset}'"
    if not seasonal:
        return base
    parts = ([f"season IN ({', '.join(str(int(s)) for s in seasons)})"] if seasons else []) + (["season IS NULL"] if has_null else [])
    return f"{base} AND ({' OR '.join(parts)})" if parts else f"{base} AND false"


def download_scope(dataset, bbox, months=MONTHS):
    """(aoi, months) of `dataset` as this run asks for them: the bbox and the months as text.
    A part is None where the dataset does not depend on it. A downloaded season is the same again only when both parts are."""
    aoi = ",".join(str(x) for x in bbox) if dataset in AOI_DOWNLOADS else None
    ms = ",".join(str(m) for m in months[dataset]) if dataset in MONTH_DOWNLOADS else None
    return aoi, ms


def download_scope_stamp_sql(dataset, bbox, months=MONTHS):
    """[(column, SQL)] that give the rows of `dataset` with no area or months the ones of this run; empty when it depends on neither.
    A table from before the columns takes the area and months of the first run that reads it, the ones its user staged with."""
    scope = zip(DOWNLOAD_SCOPE_COLS, download_scope(dataset, bbox, months))
    return [(c, f"UPDATE downloads SET {c} = '{v}' WHERE dataset = '{dataset}' AND {c} IS NULL") for c, v in scope if v is not None]


def stamp_download_scope(spark, datasets, bbox, months=MONTHS):
    """Add the `aoi` and `months` columns to an older `downloads` table, and fill them for `datasets` once.
    Without this, a table from before the columns would fetch every held season again on its first run."""
    if not spark.catalog.tableExists("downloads"):
        return
    for col in DOWNLOAD_SCOPE_COLS:
        if col not in spark.table("downloads").columns:
            spark.sql(f"ALTER TABLE downloads ADD COLUMNS ({col} STRING)")
    for dataset in datasets:
        for col, sql in download_scope_stamp_sql(dataset, bbox, months):
            n = spark.table("downloads").where(f"dataset = '{dataset}' AND {col} IS NULL").count()
            if n:
                spark.sql(sql)
                print(f"... downloads: {n} rows of {dataset} recorded no {col}; set it to this run's")


def _upsert_downloads(spark, rows, dataset, seasonal, seasons, has_null, bbox, months=MONTHS):
    """Write `rows` into `downloads`. Add the `season`, `aoi` and `months` columns to an older table.
    Give its rows a season where the file name has one. Then delete what this run replaces, and append."""
    if spark.catalog.tableExists("downloads"):
        if "season" not in spark.table("downloads").columns:
            spark.sql("ALTER TABLE downloads ADD COLUMNS (season INT)")
        backfill = download_season_backfill_sql(dataset)
        if backfill:
            spark.sql(backfill)
        stamp_download_scope(spark, [dataset], bbox, months)
        spark.sql(download_delete_sql(dataset, seasonal, seasons, has_null))
        rows.write.mode("append").option("mergeSchema", "true").saveAsTable("downloads")
    else:
        rows.write.mode("overwrite").saveAsTable("downloads")


def record_downloads(spark, df, dataset, bbox, months=MONTHS):
    """Put the rows of `df` (the downloader's result) into the `downloads` table as `dataset`'s rows.
    A `season` column (NULL for a file that belongs to no season) makes it an upsert per season.
    The rows of the seasons `df` holds replace the table's rows of those seasons, and the other seasons' rows stay.
    Rows from before the column get a season from the year in their file name first.
    Each row also records the area and months of the run (`aoi`, `months`), where the dataset depends on them.
    Without the column, all the dataset's rows are replaced."""
    from pyspark.sql import functions as F

    if "note" not in df.columns:  # a reason for a row, such as a scene replaced by the next one
        df = df.withColumn("note", F.lit(None).cast("string"))
    seasonal = "season" in df.columns
    if not seasonal:
        df = df.withColumn("season", F.lit(None).cast("int"))
    aoi, ms = download_scope(dataset, bbox, months)
    rows = (df.withColumn("dataset", F.lit(dataset)).withColumn("aoi", F.lit(aoi).cast("string"))
            .withColumn("months", F.lit(ms).cast("string")).select(DOWNLOAD_COLS + ["season"] + DOWNLOAD_SCOPE_COLS))
    found = [r["season"] for r in rows.select("season").distinct().collect()]
    _upsert_downloads(spark, rows, dataset, seasonal, sorted(s for s in found if s is not None), None in found, bbox, months)
    n = spark.table("downloads").where(F.col("dataset") == dataset).count()
    print(f"... downloads: {n} rows of {dataset}")
    return spark.table("downloads").where(F.col("dataset") == dataset)


def recorded_downloads(spark, datasets):
    """The `downloads` rows of `datasets` as dicts, for `held_valid`. Empty when the table or its `season` column is not there yet.
    A row from before the `aoi` and `months` columns has None for both."""
    if not spark.catalog.tableExists("downloads") or "season" not in spark.table("downloads").columns:
        return []
    have = spark.table("downloads").columns
    quoted = ", ".join(f"'{d}'" for d in datasets)
    cols = ["dataset", "season", "out_file_path", "is_out_file_valid"] + [c for c in DOWNLOAD_SCOPE_COLS if c in have]
    rows = spark.table("downloads").where(f"dataset IN ({quoted})").select(*cols)
    return [{c: None for c in DOWNLOAD_SCOPE_COLS} | r.asDict() for r in rows.collect()]


def held_valid(downloads_rows, dataset, season, exists=os.path.exists, force=False, scope=(None, None)):
    """(skip, n): whether a downloader call for one season of `dataset` can be skipped, and how many files are recorded.
    It can when `force` is False, the table holds the season and every recorded row is valid and its file is still there.
    The check is a stat of each recorded path, so a held season costs no file open and no search.
    `scope` is the (aoi, months) of this run from `download_scope`. A part of it that is not None must equal the row's.
    A row recorded for another area or months, or recorded with none, is therefore not held."""
    rows = [r for r in downloads_rows if r["dataset"] == dataset and r["season"] == season]
    same = lambda r: all(want is None or r.get(col) == want for col, want in zip(DOWNLOAD_SCOPE_COLS, scope))
    held = bool(rows) and all(r["is_out_file_valid"] and r["out_file_path"] and exists(r["out_file_path"]) and same(r) for r in rows)
    return held and not force, len(rows)


def nass_published(seasons, years_in_table):
    """(published, pending): the `seasons` with NASS county yields, and those NASS has not published yet.
    NASS publishes a year's county yields in the February after harvest, so a season after the latest year in the table is pending.
    A season before that year with no yields is a gap in the data, and raises ValueError."""
    have, wanted = set(years_in_table), set(seasons)
    if not have:
        return [], sorted(wanted)
    latest = max(have)
    gaps = sorted(s for s in wanted if s < latest and s not in have)
    if gaps:
        raise ValueError(f"nass_county_yield has no yield for {gaps}, though it holds later years. "
                         "NASS has no yield for those years; drop them from `seasons`.")
    return sorted(wanted & have), sorted(s for s in wanted if s > latest)


# ---- NASS (01_download cell 11) -------------------------------------------------------------------------------------------

NASS_YIELD = "CORN, GRAIN - YIELD, MEASURED IN BU / ACRE"  # the SHORT_DESC of the yield rows
NASS_DDL = "county_fips string, year int, yield_bu_ac double, ag_district int, ag_district_name string"


def nass_paths(nass_dir):
    """(the staged Quick Stats file, the filtered yields as parquet, the record of the file they came from)."""
    return f"{nass_dir}/qs_crops.txt.gz", f"{nass_dir}/county_yield.parquet", f"{nass_dir}/county_yield.source.json"


def nass_file_url():
    """The Quick Stats crops file named on the NASS datasets page (the name holds the date, so it changes daily)."""
    import requests

    page = requests.get(NASS_DATASETS_URL, timeout=60)
    page.raise_for_status()
    m = re.search(r"/sites/default/files/datasets/qs\.crops_\d{8}\.txt\.gz", page.text)
    assert m, f"no qs.crops_<date>.txt.gz link on {NASS_DATASETS_URL}. Fix: open the page and check the file name."
    return "https://www.nass.usda.gov" + m.group(0)


def stage_nass_file(spark, nass_dir, force=False):
    """Fetch today's file unless the one staged is whole (its size is the server's). A cut-short transfer is fetched again."""
    import requests
    from databricks.labs.gbx.sample import fetch_files

    nass_file = nass_paths(nass_dir)[0]
    url = nass_file_url()
    length = requests.head(url, allow_redirects=True, timeout=60).headers.get("Content-Length", "")
    assert length.isdigit(), f"{url}: the server gave no Content-Length, so the download cannot be checked. Fix: run this cell again."
    size = int(length)
    whole = lambda path: os.path.isfile(path) and os.path.getsize(path) == size
    for attempt in (1, 2, 3):
        got = fetch_files([(os.path.basename(url), "crops", url, os.path.basename(nass_file))], nass_dir, whole,
                          ("www.nass.usda.gov",), force=force and attempt == 1, spark=spark, label="NASS")
        if got.first()["is_out_file_valid"]:
            return got
    raise RuntimeError(f"{url} did not download whole in 3 tries. Fix: run this cell again.")


def iowa_corn_yields(path, state="IA"):
    """The county corn-for-grain yields of `state`, read as a stream, so the file is never held whole.
    Rows are (county_fips, year, yield_bu_ac, ag_district, ag_district_name)."""
    cols = ("SHORT_DESC", "AGG_LEVEL_DESC", "SOURCE_DESC", "STATE_ALPHA", "STATE_ANSI", "ASD_CODE", "ASD_DESC",
            "COUNTY_ANSI", "YEAR", "REFERENCE_PERIOD_DESC", "VALUE")
    out = []
    with gzip.open(path, "rt", encoding="utf-8", errors="replace") as fh:
        head = fh.readline().rstrip("\n").split("\t")
        ix = {c: head.index(c) for c in cols}
        for line in fh:
            if NASS_YIELD not in line:  # a cheap cut before the line is split
                continue
            f = line.rstrip("\n").split("\t")
            if (f[ix["SHORT_DESC"]] != NASS_YIELD or f[ix["AGG_LEVEL_DESC"]] != "COUNTY" or f[ix["SOURCE_DESC"]] != "SURVEY"
                    or f[ix["STATE_ALPHA"]] != state or f[ix["REFERENCE_PERIOD_DESC"]] != "YEAR"):
                continue
            county, value = f[ix["COUNTY_ANSI"]].strip(), f[ix["VALUE"]].strip().replace(",", "")
            if not county.isdigit() or not re.fullmatch(r"\d+(\.\d+)?", value):  # OTHER (COMBINED) COUNTIES has no code, and (D) no value
                continue
            out.append((f[ix["STATE_ANSI"]].zfill(2) + county.zfill(3), int(f[ix["YEAR"]]), float(value),
                        int(f[ix["ASD_CODE"]]), f[ix["ASD_DESC"]].title()))
    return out


def nass_release_due(year, staged_on, today):
    """True when NASS has published `year`'s county yields since the file was staged: they come out on 1 February of the next year."""
    return staged_on < dt.date(year + 1, 2, 1) <= today


# No notebook twin to pin this to: the notebook's `kept_nass_file` reads a table property through Spark, this one takes the
# record as an argument, so tests/test_downloads_parity.py checks it against its specification.
def kept_nass_file(seasons, nass_file, recorded, years, force=False, today=None, staged_on=None):
    """The staged file as (name, size), or None. It is kept when the filtered yields were built from it and the file is still whole.
    `recorded` is {"name", "size"} of the file the yields came from (None when there is no record), `years` the years the
    filtered yields hold.
    The file is fetched again when a season before the yields' latest year has no yield.
    It is also fetched again when a season that was pending has been published since the file was staged.
    A pending season does not trigger a fetch before then, since the file cannot hold it."""
    if force or not (recorded and os.path.isfile(nass_file)):
        return None
    name, size = recorded.get("name"), recorded.get("size")
    if not (name and size and os.path.getsize(nass_file) == int(size)):
        return None
    try:
        _, pending = nass_published(seasons, years)
    except ValueError:
        lacking = sorted(s for s in seasons if s < max(years) and s not in years)
        print(f"... the NASS yields hold no yield for {lacking}: fetching the NASS file again")
        return None
    staged_on = staged_on or dt.date.fromtimestamp(os.path.getmtime(nass_file))
    due = [y for y in pending if nass_release_due(y, staged_on, today or dt.date.today())]
    if due:
        print(f"... NASS has published {due} since the file was staged: fetching the NASS file again")
        return None
    return name, int(size)


def nass_year_looks_right(counties, min_bu_ac, max_bu_ac):
    """True when one year's county yields look like Iowa corn: 50 to 99 counties, every yield from 50 to 300 bu/acre."""
    return 50 <= counties <= 99 and 50 <= min_bu_ac and max_bu_ac <= 300


# ---- Census counties (01_download cell 13) --------------------------------------------------------------------------------


def counties_paths(raw):
    """(the Census folder, the zipped shapefile; the .shp.zip name is how shapefile_gbx knows a zipped shapefile)."""
    folder = f"{raw}/census"
    return folder, f"{folder}/cb_2023_us_county_500k.shp.zip"


def shapefile_zip_valid(path):
    """True when the zip opens, passes its CRC check and holds the .shp, .shx, .dbf and .prj of a shapefile."""
    try:
        with zipfile.ZipFile(path) as z:
            names = z.namelist()
            return z.testzip() is None and all(any(n.endswith(ext) for n in names) for ext in (".shp", ".shx", ".dbf", ".prj"))
    except (zipfile.BadZipFile, OSError):
        return False


# ---- the downloaders ------------------------------------------------------------------------------------------------------


def make_downloaders():
    """The library downloaders of the notebook series (config_nb cell 9), on this module's source URLs."""
    from databricks.labs.gbx.sample import (CsbDownloader, GraceDaDownloader, GridmetDownloader, HlsDownloader, NclimgridDownloader,
                                            StageIvDownloader)

    return {"stage4": StageIvDownloader(template=STAGE4_URL_TEMPLATE),
            "gridmet": GridmetDownloader(base=GRIDMET_BASE),
            "gridmet_heat": {v: GridmetDownloader(variable=v, base=GRIDMET_BASE) for v in GRIDMET_HEAT_VARS},
            "nclim": NclimgridDownloader(normals_url=NORMALS_URL),
            "grace": GraceDaDownloader(), "hls": HlsDownloader(), "csb": CsbDownloader(href=CSB_ZIP_URL)}


# ---- the bronze inventories -----------------------------------------------------------------------------------------------

# source -> (folder under the raw dir, file name glob). The season and the collect date come from the file name.
INVENTORY_SOURCES = {
    "stage4": ("stage4", "nws_precip_1day_*_conus.nc"),
    "gridmet": ("gridmet", "*.nc"),
    "grace": ("grace", "*.nc4"),
    "hls": ("hls", "*.tif"),
    "normals": ("normals", "prcp-*.nc"),
}


def season_column(source):
    """The season of an inventory row, by `download_season_backfill_sql`'s rule: the year in the file name. NULL for the
    normals, which belong to no season, and for a name with no year."""
    from pyspark.sql import functions as F

    if source not in SEASONAL_DOWNLOADS:
        return F.lit(None).cast("int")
    name = F.regexp_extract(F.col("path"), "[^/]+$", 0)
    return F.nullif(F.regexp_extract(name, YEAR_IN_FILE_NAME, 1), F.lit("")).cast("int")


def collect_date_column(source):
    """The date a file's data is for, where its name says: a Stage IV 24 h total ends 12Z on its file date and counts for the
    day before; a GRACE-DA week is stamped `A<YYYYMMDD>`; an HLS scene holds `<YYYY><day of year>`. NULL for gridMET
    (a year per file) and the normals, and for a name without the stamp."""
    from pyspark.sql import functions as F

    path = F.col("path")
    none = F.lit(None).cast("date")
    if source == "stage4":
        d = F.nullif(F.regexp_extract(path, r"nws_precip_1day_(\d{8})", 1), F.lit(""))
        return F.date_sub(F.try_to_timestamp(d, F.lit("yyyyMMdd")).cast("date"), 1)
    if source == "grace":
        d = F.nullif(F.regexp_extract(path, r"\.A(\d{8})\.", 1), F.lit(""))
        return F.try_to_timestamp(d, F.lit("yyyyMMdd")).cast("date")
    if source == "hls":
        d = F.nullif(F.regexp_extract(path, r"\.(\d{7})T\d{6}\.", 1), F.lit(""))
        return F.date_add(F.make_date(F.substring(d, 1, 4).try_cast("int"), F.lit(1), F.lit(1)),
                          F.substring(d, 5, 3).try_cast("int") - 1)
    return none
