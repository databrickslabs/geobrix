"""The Parquet CRS helpers of core.crs (GeoParquet reader and writer) and the authority-code cache."""

import json

import pyproj
import pytest

from databricks.labs.gbx.core import crs as core_crs
from databricks.labs.gbx.core.crs import (
    crs_to_projjson,
    parquet_crs_code,
    parquet_srid_of,
    resolve_crs,
)

PJ27 = json.dumps(pyproj.CRS.from_epsg(27700).to_json_dict())
PJ27_NOID = json.dumps(
    {k: v for k, v in pyproj.CRS.from_epsg(27700).to_json_dict().items() if k != "id"}
)
WKT2_27700 = pyproj.CRS.from_epsg(27700).to_wkt("WKT2_2019")
# A Lambert conformal conic no registry holds (odd parallels), as a producer's custom CRS.
LCC = (
    "+proj=lcc +lat_1=33.5 +lat_2=44.7 +lat_0=38.2 +lon_0=-95.3 +x_0=0 +y_0=0 "
    "+datum=NAD83 +units=m +no_defs"
)


@pytest.mark.parametrize(
    "text, srid",
    [
        ("OGC:CRS84", 4326),
        ("OGC:CRS83", 4269),
        ("OGC:CRS27", 4267),
        ("EPSG:4326", 4326),
        ("EPSG:27700", 27700),
        ("ESRI:102100", 102100),
        (PJ27, 27700),
        (PJ27_NOID, 27700),
        (WKT2_27700, 27700),
        ("IGNF:LAMB93", None),
        (LCC, None),
        ("+proj=utm +zone=33 +datum=WGS84", None),
    ],
)
def test_parquet_srid_of(text, srid):
    assert parquet_srid_of(resolve_crs(text)) == srid


def test_parquet_srid_of_none_and_ambiguous_esri():
    class _Crs:
        def __init__(self, auth):
            self._auth = auth

        def to_authority(self, confidence_threshold=70):
            return self._auth

    assert parquet_srid_of(None) is None
    # An int SRID n means EPSG:n first, so an ESRI code that is also an EPSG code has no SRID.
    assert parquet_srid_of(_Crs(("ESRI", "4812"))) is None
    assert parquet_srid_of(_Crs(("IAU_2015", "30100"))) is None
    assert parquet_srid_of(_Crs(("OGC", "AUTO42001"))) is None


def test_crs_to_projjson():
    assert crs_to_projjson(4326)["id"] == {"authority": "OGC", "code": "CRS84"}
    assert crs_to_projjson(4269)["id"] == {"authority": "OGC", "code": "CRS83"}
    assert crs_to_projjson(4267)["id"] == {"authority": "OGC", "code": "CRS27"}
    assert crs_to_projjson(27700)["id"] == {"authority": "EPSG", "code": 27700}
    assert crs_to_projjson(102100)["id"]["authority"] == "ESRI"
    with pytest.raises(ValueError, match="names no CRS"):
        crs_to_projjson(0)


def test_crs_to_projjson_from_text():
    # The writer's SRID-0 path (Settled decision 1): a CRS text with no SRID becomes the inline PROJJSON.
    from databricks.labs.gbx.core.crs import crs_equal

    pj = crs_to_projjson(LCC)
    assert pj["type"] == "ProjectedCRS" and crs_equal(json.dumps(pj), LCC)
    assert crs_to_projjson(WKT2_27700)["id"] == {"authority": "EPSG", "code": 27700}
    assert crs_equal(json.dumps(crs_to_projjson(PJ27_NOID)), "EPSG:27700")


@pytest.mark.parametrize(
    "bad", ["", "   ", "not a crs", "SRID:0", "https://example.com/crs.json"]
)
def test_crs_to_projjson_refuses_text_it_cannot_convert(bad):
    with pytest.raises(ValueError, match="^crs_to_projjson: "):
        crs_to_projjson(bad)


@pytest.mark.parametrize(
    "srid, code",
    [
        (0, "SRID:0"),
        (4326, "OGC:CRS84"),
        (4269, "OGC:CRS83"),
        (4267, "OGC:CRS27"),
        (27700, "EPSG:27700"),
        (3857, "EPSG:3857"),
        (102100, "ESRI:102100"),
    ],
)
def test_parquet_crs_code(srid, code):
    assert parquet_crs_code(srid) == code


def test_parquet_crs_code_refuses_unknown():
    with pytest.raises(ValueError, match="not an EPSG or ESRI code"):
        parquet_crs_code(999999)


@pytest.fixture
def fresh_codes():
    saved = dict(core_crs._AUTHORITY_CODES)
    core_crs._AUTHORITY_CODES.clear()
    yield
    core_crs._AUTHORITY_CODES.clear()
    core_crs._AUTHORITY_CODES.update(saved)


def test_failed_lookup_is_not_cached(fresh_codes, monkeypatch):
    import pyproj.database as db

    real = db.get_codes

    def failing(*args, **kwargs):
        raise RuntimeError("proj.db is not readable yet")

    monkeypatch.setattr(db, "get_codes", failing)
    assert core_crs._authority_codes("EPSG") == frozenset()
    monkeypatch.setattr(db, "get_codes", real)
    assert "27700" in core_crs._authority_codes("EPSG")


def test_epsg_and_esri_do_not_evict_each_other(fresh_codes, monkeypatch):
    import pyproj.database as db

    real = db.get_codes
    calls = []

    def counting(authority, *args, **kwargs):
        calls.append(authority)
        return real(authority, *args, **kwargs)

    monkeypatch.setattr(db, "get_codes", counting)
    core_crs._authority_codes("EPSG")
    core_crs._authority_codes("ESRI")
    before = len(calls)
    core_crs._authority_codes("EPSG")
    core_crs._authority_codes("ESRI")
    assert len(calls) == before
