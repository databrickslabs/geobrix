"""
Tests for the AIS and GEFS downloader pages: each example runs with the downloader's offline seam.

Documentation: docs/docs/sample-data/ais-downloader.mdx, gefs-downloader.mdx
Run: gbx:test:python-docs --path sample_data/test_ais_gefs_downloaders.py --skip-build
"""
import inspect
import io
import zipfile

import pytest

from . import ais_gefs_downloaders as ex

HEADER = (
    "MMSI,BaseDateTime,LAT,LON,SOG,COG,Heading,VesselName,IMO,CallSign,VesselType,Status,Length,Width,Draft,Cargo,"
    "TransceiverClass"
)


def _ais_zip():
    """One day as the server serves it: a cargo ship and a pleasure craft in the Gulf, and a cargo ship off Oregon."""
    rows = [
        f"367000001,2024-09-26T00:0{m}:00,27.0,-90.{m},5.5,90.0,91.0,CARGO,,CALL,70,0,100,20,5.0,70,A" for m in (0, 3, 6)
    ] + [
        "367000001,2024-09-26T00:12:00,27.0,-89.7,5.5,90.0,91.0,CARGO,,CALL,70,0,100,20,5.0,70,A",
        "367000002,2024-09-26T00:01:00,27.1,-90.1,5.5,90.0,91.0,YACHT,,CALL,37,0,10,4,1.0,37,A",
        "367000003,2024-09-26T00:02:00,45.0,-123.0,5.5,90.0,91.0,OTHER,,CALL,70,0,100,20,5.0,70,A",
    ]
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("AIS_2024_09_26.csv", "\n".join([HEADER, *rows]) + "\n")
    return buf.getvalue()


IDX = "".join(
    f"{i}:{i * 1000}:d=2024092400:{v}:{lv}:24 hour fcst:ENS=+1\n"
    for i, (v, lv) in enumerate(
        [
            ("HGT", "500 mb"),
            ("TMP", "2 m above ground"),
            ("UGRD", "10 m above ground"),
            ("VGRD", "10 m above ground"),
            ("PRMSL", "mean sea level"),
        ],
        start=1,
    )
)


@pytest.mark.structure
def test_the_ais_example_names_real_options():
    from databricks.labs.gbx.sample import AisDownloader

    params = set(inspect.signature(AisDownloader.download).parameters)
    for opt in ("bbox", "vessel_types", "thin_minutes"):
        assert opt in params and f"{opt}=" in ex.AIS_DAY
    compile(ex.AIS_DAY, "ais", "exec")
    compile(ex.AIS_READ, "ais_read", "exec")


@pytest.mark.structure
def test_the_gefs_example_names_real_options():
    from databricks.labs.gbx.sample import GefsDownloader

    params = set(inspect.signature(GefsDownloader.download).parameters)
    for opt in ("runs", "members", "leads"):
        assert opt in params and f"{opt}=" in ex.GEFS_FILES
    compile(ex.GEFS_FILES, "gefs", "exec")
    compile(ex.GEFS_READ, "gefs_read", "exec")


def test_the_ais_example_runs(spark, tmp_path, monkeypatch):
    import databricks.labs.gbx.sample as sample
    from databricks.labs.gbx.sample.ais import AisDownloader

    class Offline(AisDownloader):
        def __init__(self):
            super().__init__(_get=lambda url, headers=None: _ais_zip())

    monkeypatch.setattr(sample, "AisDownloader", Offline)
    code = ex.AIS_DAY.replace("/Volumes/main/geo/shipping", str(tmp_path))
    ns: dict = {}
    exec(code, ns)
    assert ns["path"] == str(tmp_path / "ais_2024_09_26.parquet")
    read = ex.AIS_READ.replace("/Volumes/main/geo/shipping", str(tmp_path))
    ns = {"spark": spark}
    exec(read, ns)
    assert ns["ships"].count() == 2  # the cargo ship at 00:00 and at 00:12
    assert dict(ns["ships"].dtypes)["BaseDateTime"] == "timestamp_ntz"


def test_the_gefs_example_runs(tmp_path, monkeypatch):
    import databricks.labs.gbx.sample as sample
    from databricks.labs.gbx.sample.gefs import GefsDownloader

    def get(url, headers=None):
        if url.endswith(".idx"):
            return IDX.encode()
        return b"GRIB" + headers["Range"].encode() + b"7777"

    class Offline(GefsDownloader):
        def __init__(self):
            super().__init__(_get=get)

    monkeypatch.setattr(sample, "GefsDownloader", Offline)
    code = ex.GEFS_FILES.replace("/Volumes/main/geo/forecast/gefs", str(tmp_path))
    ns: dict = {}
    exec(code, ns)
    assert len(ns["files"]) == 2 * 3 * 21
    assert {p.rsplit("/", 1)[1].split("_")[1] for p in ns["files"]} == {"2024092400", "2024092500"}
