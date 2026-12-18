"""A bronze source with no landed file: the graph is built without it and downstream reads an empty frame with its columns.

`declare_ingest` reads the table schema from the first file at graph setup, so a folder with none failed the update. Every
`declare_ingest` source of the bundle (the hero specs and the scale families) is tested the same way.
"""

import os

import _bronze as B
import _prep as P
import _scale as S
from pyspark.sql import functions as F
from shapely_geo import SHAPELY

import pytest

pytestmark = pytest.mark.filterwarnings("ignore")

INGESTS = B.ingests()
TABLES = [i[0] for i in INGESTS]


def _name_for(glob, fmt, options):
    """A file name the source's pattern matches."""
    pattern = B._expand(B.glob_of(fmt, options, glob))[0]
    return pattern.replace("*", "x")


def test_every_declare_ingest_source_has_its_columns_listed():
    assert len(TABLES) == len(set(TABLES)) and set(TABLES) == set(B.EMPTY_COLUMNS)
    assert {s.table for s in B.SPECS} | {f.table for f in S.FAMILIES} == set(TABLES)


@pytest.mark.parametrize("table,source,fmt,options,glob", INGESTS, ids=TABLES)
def test_a_source_is_landed_only_when_its_folder_holds_a_file_its_pattern_matches(tmp_path, table, source, fmt, options, glob):
    folder = tmp_path / "raw" / source
    assert B.landed(str(folder), fmt, options, glob) is False  # no folder
    folder.mkdir(parents=True)
    assert B.landed(str(folder), fmt, options, glob) is False  # an empty folder
    (folder / "notes.txt").write_text("not the source")
    (folder / "sub").mkdir()
    (folder / "sub" / _name_for(glob, fmt, options)).write_text("a file a level down is not the landed file")
    assert B.landed(str(folder), fmt, options, glob) is False
    (folder / _name_for(glob, fmt, options)).write_text("x")
    assert B.landed(str(folder), fmt, options, glob) is True


def test_the_check_is_one_directory_scan_and_no_spark(tmp_path, monkeypatch):
    (tmp_path / "wells_tx").mkdir()
    calls = []
    real = os.scandir
    monkeypatch.setattr(os, "scandir", lambda p: calls.append(p) or real(p))
    assert B.landed(str(tmp_path / "wells_tx"), "geojson_gbx") is False
    assert calls == [str(tmp_path / "wells_tx")]


def test_a_volume_that_cannot_be_listed_is_not_landed(monkeypatch):
    def refuse(path):
        raise PermissionError(path)

    monkeypatch.setattr(os, "scandir", refuse)
    assert B.landed("/Volumes/a/b/c/raw/wells_tx", "geojson_gbx") is False


def test_graph_setup_declares_only_the_landed_sources(tmp_path):
    raw = tmp_path / "raw"
    assert B.landed_specs(str(raw)) == []  # a fresh workspace: nothing is declared, nothing fails
    (raw / "wells_tx").mkdir(parents=True)
    (raw / "wells_tx" / "wells_tx.geojson").write_text("{}")
    (raw / "wbd_pecos").mkdir()
    (raw / "wbd_pecos" / "WBD_13_HU2_GDB.zip").write_text("x")
    (raw / "padus_nm").mkdir()  # a folder with no file yet
    assert [s.table for s in B.landed_specs(str(raw))] == ["bronze_wbd_hu4", "bronze_wbd_hu8", "bronze_wbd_hu12", "bronze_wells_tx"]


def test_bronze_py_asks_before_it_declares():
    text = (os.path.join(os.path.dirname(os.path.abspath(B.__file__)), "bronze.py"))
    src = open(text).read()
    assert "landed_specs(" in src and "landed(" in src and "for _s in SPECS" not in src


class Reader:
    def __init__(self, seen, exists=True):
        self.seen, self.exists = seen, exists

    def table(self, name):
        self.seen.append(name)
        if not self.exists:
            raise RuntimeError(f"[TABLE_OR_VIEW_NOT_FOUND] The table or view {name} cannot be found.")
        return name


class FakeSpark:
    """A pipeline session: `spark.catalog` is not allowed there, so a test session refuses it too."""

    def __init__(self, exists=True):
        self.seen = []
        self.exists = exists
        self.read = Reader(self.seen, exists)
        self.sql_seen = []

    @property
    def catalog(self):
        raise AssertionError("spark.catalog is not whitelisted in a pipeline")

    def sql(self, text):
        self.sql_seen.append(text)
        return text


@pytest.mark.parametrize("table", TABLES)
def test_a_source_not_landed_reads_as_no_rows_with_its_columns_and_a_landed_one_reads_its_table(spark, table, monkeypatch):
    c = {"catalog": "cat", "schema": "sch", "volume": "vol"}
    monkeypatch.setattr(B, "landed", lambda *a, **k: False)
    df = B.current(spark, c, table)
    assert df.count() == 0
    want = [f.split()[0] for f in B.empty_ddl(table).split(", ")]
    assert df.columns == want and "_source_path" in want and any(x.endswith("_srid") for x in want)
    assert B.versions(spark, c, table).count() == 0
    monkeypatch.setattr(B, "landed", lambda *a, **k: True)
    fake = FakeSpark()
    B.current(fake, c, table)
    B.versions(fake, c, table)
    assert fake.seen == [f"cat.sch.{table}_current", f"cat.sch.{table}_file_versions"]


def _empty(spark, table):
    return spark.createDataFrame([], B.empty_ddl(table))


PREPS = {
    "bronze_padus_nm": lambda e: P.prep_federal_land(e, SHAPELY),
    "bronze_wells_tx": lambda e: P.prep_wells_tx(e, SHAPELY),
    "bronze_wells_nm": lambda e: P.prep_wells_nm(e, SHAPELY),
    "bronze_pipelines": lambda e: P.prep_pipelines(e, SHAPELY),
    "bronze_scale_wells_tx": lambda e: P.prep_wells_tx(e, SHAPELY),
    "bronze_scale_wells_nm": lambda e: P.prep_wells_nm(S.nm_columns(e), SHAPELY),
    "bronze_scale_pipelines_rrc": lambda e: S.prep_pipelines_rrc(e, SHAPELY),
    "bronze_scale_pipelines_eia": lambda e: S.prep_pipelines_eia(e, SHAPELY),
    "bronze_scale_leases_blm": lambda e: S.prep_leases_blm(e, SHAPELY),
    "bronze_scale_leases_glo": lambda e: S.prep_leases_glo(e, SHAPELY),
    "bronze_scale_surveys": lambda e: S.prep_surveys(e, SHAPELY),
}
PREPS.update({s.bronze: (lambda e, s=s: s.prep(e, SHAPELY)) for s in P.PUBLIC_LAND_SOURCES})


@pytest.mark.parametrize("table", sorted(PREPS))
def test_the_prep_of_a_source_runs_on_its_empty_frame(spark, table):
    out = PREPS[table](_empty(spark, table))
    # the federal prep ends in a global aggregate (the dissolved BLM surface): one row with no geometry, which silver and the registry leave out
    assert out.where(F.col("geom_src").isNotNull()).count() == 0 and {"geom_src", "srid"} <= set(out.columns)


def test_the_watersheds_prep_runs_on_the_empty_frames(spark):
    frames = [_empty(spark, f"bronze_wbd_hu{n}") for n in (4, 8, 12)]
    assert P.prep_watersheds(*frames, geo=SHAPELY).count() == 0


def test_the_public_land_table_and_the_registry_rows_run_on_nothing_landed(spark):
    from _stats import registry_rows

    fed = spark.createDataFrame([], "asset_id STRING, feature_id STRING, mang_name STRING, unit_name STRING, state STRING, gis_acres DOUBLE, geom BINARY")  # silver_federal_land
    out = P.public_land(fed, [s.prep(_empty(spark, s.bronze), SHAPELY) for s in P.PUBLIC_LAND_SOURCES], SHAPELY)
    assert out.count() == 0 and out.columns[:3] == ["asset_id", "feature_id", "owner_class"]
    for s in P.PUBLIC_LAND_SOURCES:
        row = registry_rows(s.prep(_empty(spark, s.bronze), SHAPELY), s.asset_id, s.fmt, geo=SHAPELY, versions=B.versions(spark, {"catalog": "c", "schema": "s", "volume": "v"}, s.bronze)).collect()[0]
        assert row.rows in (0, None) and row.version == 0


def test_a_landed_source_with_no_current_view_reads_the_query_of_the_view(monkeypatch):
    """The sink makes `<t>_current` after a batch, best effort: a batch that failed on that step leaves rows and versions without the view."""
    from databricks.labs.gbx.ds.changes import _current_view_query

    c = {"catalog": "cat", "schema": "sch", "volume": "vol"}
    monkeypatch.setattr(B, "landed", lambda *a, **k: True)
    fake = FakeSpark(exists=False)
    out = B.current(fake, c, "bronze_glo_psf")
    assert fake.seen == ["cat.sch.bronze_glo_psf_current"] and out == _current_view_query("cat.sch.bronze_glo_psf", "cat.sch.bronze_glo_psf_file_versions")
    assert "cat" in out and "bronze_glo_psf_file_versions" in out


def test_any_other_error_reading_the_current_view_is_raised(monkeypatch):
    c = {"catalog": "cat", "schema": "sch", "volume": "vol"}
    monkeypatch.setattr(B, "landed", lambda *a, **k: True)
    fake = FakeSpark()
    fake.read.table = lambda name: (_ for _ in ()).throw(RuntimeError("PERMISSION_DENIED"))
    with pytest.raises(RuntimeError, match="PERMISSION_DENIED"):
        B.current(fake, c, "bronze_glo_psf")
