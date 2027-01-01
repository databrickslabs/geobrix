"""
Tests for the AIS and GEFS downloader pages: each example runs with the downloader's offline seam.

Documentation: docs/docs/sample-data/ais-downloader.mdx, gefs-downloader.mdx
Run: gbx:test:python-docs --path sample_data/test_ais_gefs_downloaders.py --skip-build
"""
import inspect
import os

import pytest

from . import ais_gefs_downloaders as ex

HEADER = (
    "mmsi,base_date_time,longitude,latitude,sog,cog,heading,vessel_name,imo,call_sign,vessel_type,status,length,width,"
    "draft,cargo,transceiver"
)


def _ais_day():
    """One day as the current host serves it, zstd-compressed CSV: a cargo ship and a pleasure craft in the Gulf, and
    a cargo ship off Oregon."""
    import pyarrow as pa

    def row(mmsi, hms, lat, lon, vtype):
        return f"{mmsi},2024-09-26 {hms},{lon},{lat},5.5,90.0,91,SHIP,,CALL,{vtype},0,100,20,5.0,70,A"

    rows = [
        row(367000001, "00:00:00", 27.0, -90.3, 70),
        row(367000001, "00:03:00", 27.0, -90.2, 70),
        row(367000001, "00:06:00", 27.0, -90.0, 70),
        row(367000001, "00:12:00", 27.0, -89.7, 70),
        row(367000002, "00:01:00", 27.1, -90.1, 37),
        row(367000003, "00:02:00", 45.0, -123.0, 70),
    ]
    return pa.Codec("zstd").compress("\n".join([HEADER, *rows]).encode() + b"\n", asbytes=True)


# the messages of one GEFS file in the order the index lists them: (variable, level, GRIB2 discipline, category,
# number, level type, level value). The first is a message the example does not ask for.
MESSAGES = [
    ("HGT", "500 mb", 0, 3, 5, 100, 50000),
    ("TMP", "2 m above ground", 0, 0, 0, 103, 2),
    ("UGRD", "10 m above ground", 0, 2, 2, 103, 10),
    ("VGRD", "10 m above ground", 0, 2, 3, 103, 10),
    ("PRMSL", "mean sea level", 0, 3, 1, 101, 0),
]


def _real_grib(path):
    """A real GRIB2 file written by GDAL: one message for each of MESSAGES, band ``i`` filled with ``100 + i``.
    Returns its bytes and an ``.idx`` text for it, with the byte offset of each message read from its own header."""
    import struct

    import numpy as np
    from osgeo import gdal, osr

    gdal.UseExceptions()
    ds = gdal.GetDriverByName("MEM").Create("", 12, 6, len(MESSAGES), gdal.GDT_Float32)
    ds.SetGeoTransform((-180, 30, 0, 90, 0, -30))
    srs = osr.SpatialReference()
    srs.ImportFromEPSG(4326)
    ds.SetProjection(srs.ExportToWkt())
    for i, (_, _, disc, cat, num, lt, lv) in enumerate(MESSAGES, 1):
        band = ds.GetRasterBand(i)
        band.WriteArray(np.full((6, 12), 100.0 + i, "f4"))
        template = [cat, num, 2, 0, 0, 0, 255, 0, 1, 0, 0, 0, 0, lt, 0, 0, 0, 0, lv, 255, 0, 0, 0, 0, 0]
        band.SetMetadata({"GRIB_PDS_PDTN": "0", "GRIB_PDS_TEMPLATE_NUMBERS": " ".join(map(str, template)),
                          "GRIB_DISCIPLINE": f"{disc}(Meteorological)"})  # fmt: skip
    options = ["DISCIPLINE=0", "IDS_CENTER=7", "IDS_SIGNF_REF_TIME=1", "IDS_REF_TIME=2024-09-24T00:00:00Z",
               "IDS_PROD_STATUS=0", "IDS_TYPE=1"]  # fmt: skip
    gdal.GetDriverByName("GRIB").CreateCopy(path, ds, options=options)
    data = open(path, "rb").read()
    lines, pos = [], 0
    for i, (var, level, *_rest) in enumerate(MESSAGES, 1):
        assert data[pos : pos + 4] == b"GRIB"
        lines.append(f"{i}:{pos}:d=2024092400:{var}:{level}:24 hour fcst:ENS=+1")
        pos += struct.unpack(">Q", data[pos + 8 : pos + 16])[0]  # the message's own length
    assert pos == len(data)
    return data, "\n".join(lines) + "\n"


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
            super().__init__(_get=lambda url, headers=None: _ais_day())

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


def test_the_gefs_example_runs_on_real_grib_messages(tmp_path, monkeypatch, capsys):
    from osgeo import gdal

    import databricks.labs.gbx.sample as sample
    from databricks.labs.gbx.sample.gefs import GefsDownloader

    data, idx = _real_grib(str(tmp_path / "source.grib2"))
    asked = []

    def get(url, headers=None):
        if url.endswith(".idx"):
            return idx.encode()
        first, last = headers["Range"][len("bytes=") :].split("-")
        asked.append((int(first), last))
        return data[int(first) : (int(last) + 1 if last else None)]  # a byte range of the real file

    class Offline(GefsDownloader):
        def __init__(self):
            super().__init__(_get=get)

    monkeypatch.setattr(sample, "GefsDownloader", Offline)
    out = tmp_path / "gefs"
    code = ex.GEFS_FILES.replace("/Volumes/main/geo/forecast/gefs", str(out))
    ns: dict = {}
    exec(code, ns)
    files = ns["files"]
    assert len(files) == 2 * 3 * 21
    assert {p.rsplit("/", 1)[1].split("_")[1] for p in files} == {"2024092400", "2024092500"}
    assert (len(data) // len(MESSAGES)) * 4 == os.path.getsize(files[0])  # four of the five messages
    assert asked[-1][1] == ""  # the last message of the file was an open-ended range
    capsys.readouterr()
    exec(ex.GEFS_READ, {"files": files})  # the page's read snippet, on the downloaded file
    assert capsys.readouterr().out.strip() == "4 ['TMP', 'UGRD', 'VGRD', 'PRMSL']"
    ds = gdal.Open(files[0])
    assert [ds.GetRasterBand(i).ReadAsArray()[0, 0] for i in range(1, 5)] == pytest.approx([102.0, 103.0, 104.0, 105.0], abs=1e-3)  # GRIB packs to a few digits
