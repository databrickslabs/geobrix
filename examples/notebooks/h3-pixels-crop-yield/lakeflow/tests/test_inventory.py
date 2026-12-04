"""The season and collect_date of an inventory row, on a local Spark session (file names only, no data)."""
import datetime as dt

import pytest

from transformations import _downloads as D

pyspark = pytest.importorskip("pyspark")

NAMES = {
    "stage4": ["/Volumes/c/s/d/stage4/nws_precip_1day_20230502_conus.nc"],
    "gridmet": ["/Volumes/c/s/d/gridmet/tmmx_2024.nc"],
    "grace": ["/Volumes/c/s/d/grace/GRACEDADM_CLSM0125US_7D.A20230501.040.nc4"],
    "hls": ["/Volumes/c/s/d/hls/HLS.S30.T15TVG.2023216T165851.v2.0.B04.tif"],
    "normals": ["/Volumes/c/s/d/normals/prcp-2006_2020-monthly-normals-v1.0.nc"],
}
WANT = {"stage4": (2023, dt.date(2023, 5, 1)), "gridmet": (2024, None), "grace": (2023, dt.date(2023, 5, 1)),
        "hls": (2023, dt.date(2023, 8, 4)), "normals": (None, None)}


@pytest.fixture(scope="module")
def spark():
    import os
    import sys

    from pyspark.sql import SparkSession

    os.environ["PYSPARK_PYTHON"] = os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    s = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1").getOrCreate()
    yield s
    s.stop()


@pytest.mark.parametrize("source", sorted(NAMES))
def test_season_and_collect_date_come_from_the_file_name(spark, source):
    df = spark.createDataFrame([(p,) for p in NAMES[source]], "path string")
    row = df.select("path", D.season_column(source).alias("season"), D.collect_date_column(source).alias("collect_date")).first()
    assert (row["season"], row["collect_date"]) == WANT[source]


def test_a_name_with_no_date_gives_null_not_an_error(spark):
    df = spark.createDataFrame([("/Volumes/c/s/d/stage4/odd.nc",)], "path string")
    row = df.select(D.season_column("stage4").alias("season"), D.collect_date_column("stage4").alias("d")).first()
    assert row["season"] is None and row["d"] is None


def test_the_season_rule_is_the_backfill_rule():
    assert D.YEAR_IN_FILE_NAME in D.download_season_backfill_sql("hls")


def test_every_source_has_a_folder_and_a_glob():
    assert set(D.INVENTORY_SOURCES) == set(NAMES)
    for src, (folder, glob) in D.INVENTORY_SOURCES.items():
        assert folder and glob.startswith(("*", "nws_", "prcp"))


# ---- the bronze tables, on local files (a batch binaryFile read stands in for Auto Loader) -------------------------------------

class _Stream:
    """`spark.readStream.format("cloudFiles")...load(dir)` as a batch binaryFile read: only the glob and the folder matter here."""

    def __init__(self, spark):
        self.spark, self.glob = spark, "*"

    def format(self, _):
        return self

    def option(self, key, value):
        self.glob = value if key == "pathGlobFilter" else self.glob
        return self

    def load(self, path):
        return self.spark.read.format("binaryFile").option("pathGlobFilter", self.glob).load(path)


@pytest.fixture
def bronze(spark, tmp_path, monkeypatch):
    import sys
    import types
    from pathlib import Path

    dp = types.ModuleType("pyspark.pipelines")
    dp.table = dp.materialized_view = lambda **kw: (lambda f: f)
    dp.expect_or_fail = lambda *a: (lambda f: f)
    monkeypatch.setitem(sys.modules, "pyspark.pipelines", dp)
    monkeypatch.setattr(pyspark, "pipelines", dp, raising=False)
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "transformations"))
    sys.modules.pop("bronze_inventory", None)
    import bronze_inventory as b

    class Session:
        def __getattr__(self, name):
            return _Stream(spark) if name == "readStream" else getattr(spark, name)

    from pyspark.sql import SparkSession

    monkeypatch.setattr(SparkSession, "getActiveSession", staticmethod(lambda: Session()))
    monkeypatch.setattr(b, "cfg", lambda s: {"catalog": "c", "schema": "s", "volume": "v", "raw_dir": str(tmp_path)})
    monkeypatch.setattr(b, "register_gbx", lambda s: None)
    return b, tmp_path


def test_an_inventory_lists_files_with_season_and_date_and_never_the_content(bronze):
    b, raw = bronze
    (raw / "hls").mkdir()
    for name in ("HLS.S30.T15TVG.2023216T165851.v2.0.B04.tif", "HLS.L30.T15TVG.2024217T165851.v2.0.Fmask.tif", "notes.txt"):
        (raw / "hls" / name).write_bytes(b"x" * 7)
    rows = sorted(b.inv_hls().collect(), key=lambda r: r["path"])
    assert b.inv_hls().columns == ["path", "season", "collect_date", "size", "modificationTime"]
    assert [(r["season"], r["collect_date"], r["size"]) for r in rows] == [(2024, dt.date(2024, 8, 4), 7), (2023, dt.date(2023, 8, 4), 7)]


def test_the_nass_view_is_empty_with_its_schema_where_land_staged_none(bronze):
    b, _ = bronze
    df = b.nass_county_yield()
    assert df.columns == ["county_fips", "year", "yield_bu_ac", "ag_district", "ag_district_name"] and df.count() == 0


def test_the_nass_view_reads_the_parquet_land_wrote(bronze, spark):
    b, raw = bronze
    (raw / "nass").mkdir()
    spark.createDataFrame([("19169", 2024, 203.5, 10, "Central")], D.NASS_DDL).write.parquet(str(raw / "nass" / "county_yield.parquet"))
    assert b.nass_county_yield().collect()[0]["county_fips"] == "19169"


def test_bronze_calls_none_of_the_ledger_helpers():
    import ast
    from pathlib import Path

    src = (Path(__file__).resolve().parents[1] / "transformations" / "bronze_inventory.py").read_text()
    imported = {a.name for n in ast.walk(ast.parse(src)) if isinstance(n, ast.ImportFrom) and n.module == "_downloads" for a in n.names}
    assert not imported & {"record_downloads", "recorded_downloads", "stamp_download_scope", "_upsert_downloads", "stage_nass_file"}
