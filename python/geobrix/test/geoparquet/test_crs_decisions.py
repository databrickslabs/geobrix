"""CRS text in a Parquet / GeoParquet file -> the SRID, the CRS-text column and the findings (spec table 4.4)."""

import json

import pyproj
import pytest

from databricks.labs.gbx.geoparquet import _crs
from databricks.labs.gbx.geoparquet._caps import StaticCaps

PJ27 = json.dumps(pyproj.CRS.from_epsg(27700).to_json_dict())
PJ27_NOID = json.dumps(
    {k: v for k, v in pyproj.CRS.from_epsg(27700).to_json_dict().items() if k != "id"}
)
WKT2 = pyproj.CRS.from_epsg(27700).to_wkt("WKT2_2019")
LCC = json.dumps(
    pyproj.CRS(
        "+proj=lcc +lat_1=33.5 +lat_2=44.7 +lat_0=38.2 +lon_0=-95.3 +x_0=0 +y_0=0 "
        "+datum=NAD83 +units=m +no_defs"
    ).to_json_dict()
)
ALL = StaticCaps()
KV = {"crs_27700": PJ27, "lcc": LCC}

V, A, N = _crs.STATE_VALUE, _crs.STATE_ABSENT, _crs.STATE_NULL

CASES = [
    # (state, text, caps, srid, kind, crs_text, identified, checks of the findings)
    (A, None, ALL, 4326, "default", None, True, {("info", "crs")}),
    (N, None, ALL, 0, "unknown", None, False, {("warn", "crs")}),
    (V, "", ALL, 0, "unknown", None, False, {("warn", "crs")}),
    (V, "OGC:CRS84", ALL, 4326, "auth", None, True, {("info", "crs")}),
    (V, "OGC:CRS83", ALL, 4269, "auth", None, True, {("info", "crs")}),
    (V, "ogc:crs27", ALL, 4267, "auth", None, True, {("info", "crs")}),
    (V, "EPSG:27700", ALL, 27700, "auth", None, True, {("info", "crs")}),
    (V, "epsg:27700", ALL, 27700, "auth", None, True, {("info", "crs")}),
    (V, "ESRI:102100", ALL, 102100, "auth", None, True, {("info", "crs")}),
    (V, "srid:27700", ALL, 27700, "srid", None, True, {("info", "crs")}),
    (V, "SRID:0", ALL, 0, "srid", None, True, {("info", "crs")}),
    (
        V,
        PJ27,
        ALL,
        27700,
        "full",
        PJ27,
        True,
        {("warn", "crs"), ("info", "crs_identify")},
    ),
    (
        V,
        PJ27_NOID,
        ALL,
        27700,
        "full",
        PJ27_NOID,
        True,
        {("warn", "crs"), ("info", "crs_identify")},
    ),
    (
        V,
        WKT2,
        ALL,
        27700,
        "full",
        WKT2,
        True,
        {("warn", "crs"), ("info", "crs_identify")},
    ),
    (
        V,
        "projjson:crs_27700",
        ALL,
        27700,
        "full",
        PJ27,
        True,
        {("warn", "crs"), ("info", "crs_identify")},
    ),
    (V, LCC, ALL, 0, "full", LCC, False, {("warn", "crs"), ("warn", "crs_identify")}),
    (
        V,
        "IGNF:LAMB93",
        ALL,
        0,
        "auth",
        "IGNF:LAMB93",
        False,
        {("warn", "crs_identify")},
    ),
    (
        V,
        "EPSG:999999",
        ALL,
        0,
        "auth",
        "EPSG:999999",
        False,
        {("warn", "crs_identify")},
    ),
    (V, "EPSG:27700", StaticCaps(geometry=frozenset({4326})), 0, "auth", "EPSG:27700", False,
     {("warn", "crs_identify")}),  # fmt: skip
    (
        V,
        "srid:27700",
        StaticCaps(geometry=frozenset({4326})),
        0,
        "srid",
        None,
        False,
        {("warn", "crs_identify")},
    ),
    # a full definition that is exact, but this runtime refuses its SRID: the text stays, the SRID is 0
    (
        V,
        PJ27,
        StaticCaps(geometry=frozenset({4326})),
        0,
        "full",
        PJ27,
        False,
        {("warn", "crs"), ("warn", "crs_identify")},
    ),
    # an OGC code this runtime refuses keeps its code text
    (
        V,
        "OGC:CRS83",
        StaticCaps(geometry=frozenset({4326})),
        0,
        "auth",
        "OGC:CRS83",
        False,
        {("warn", "crs_identify")},
    ),
    # a projjson:<key> whose definition is not exact
    (
        V,
        "projjson:lcc",
        ALL,
        0,
        "full",
        LCC,
        False,
        {("warn", "crs"), ("warn", "crs_identify")},
    ),
    # the prefix is read in any case; the key stays as written
    (
        V,
        "PROJJSON:crs_27700",
        ALL,
        27700,
        "full",
        PJ27,
        True,
        {("warn", "crs"), ("info", "crs_identify")},
    ),
]


@pytest.mark.parametrize(
    "state, text, caps, srid, kind, crs_text, identified, checks", CASES
)
def test_parse_parquet_crs_forms(
    state, text, caps, srid, kind, crs_text, identified, checks
):
    got = _crs.decide_crs("g", state, text, key_values=KV, caps=caps)
    assert (got.srid, got.kind, got.crs_text, got.identified) == (
        srid,
        kind,
        crs_text,
        identified,
    )
    assert {(f.severity, f.check) for f in got.findings} == checks
    assert all(f.message.startswith("column g: ") for f in got.findings)


def test_srid_form_never_calls_resolve_crs(monkeypatch):
    import databricks.labs.gbx.core.crs as core_crs

    def boom(*a, **k):
        raise AssertionError(
            "resolve_crs must not run for srid:<n> (it refuses that form)"
        )

    monkeypatch.setattr(core_crs, "resolve_crs", boom)
    assert _crs.decide_crs("g", V, "srid:27700", key_values={}, caps=ALL).srid == 27700


def test_projjson_key_naming_no_key():
    with pytest.raises(
        _crs.CrsError, match="column g: projjson:nope names no file key.*Fix:"
    ) as err:
        _crs.decide_crs("g", V, "projjson:nope", key_values=KV, caps=ALL)
    assert "source_crs" in str(err.value)


def test_meta_crs_is_the_text_as_written():
    assert (
        _crs.decide_crs("g", A, None, key_values={}, caps=ALL).meta_crs == "OGC:CRS84"
    )
    assert _crs.decide_crs("g", N, None, key_values={}, caps=ALL).meta_crs is None
    assert _crs.decide_crs(
        "g", V, "projjson:crs_27700", key_values=KV, caps=ALL
    ).meta_crs == ("projjson:crs_27700")


@pytest.mark.parametrize(
    "value, column, want",
    [
        (None, "g", None),
        (27700, "g", "EPSG:27700"),
        (102100, "g", "ESRI:102100"),
        ("EPSG:4326", "g", "EPSG:4326"),
        (PJ27, "g", PJ27),
        ({"g": 27700}, "g", "EPSG:27700"),
        ({"other": 27700}, "g", None),
    ],
)
def test_column_source_crs(value, column, want):
    assert _crs.column_source_crs(value, column) == want


@pytest.mark.parametrize("bad", [0, True, "", 999999999])
def test_source_crs_refuses(bad):
    with pytest.raises(_crs.CrsError, match="Fix:"):
        _crs.source_crs_text(bad)


@pytest.mark.parametrize(
    "state, text, file_srid",
    [
        (A, None, 4326),
        (V, "", 0),
        (V, LCC, 0),
        (V, "IGNF:LAMB93", 0),
        (N, None, 0),
        (V, "EPSG:3857", 3857),
    ],
)
def test_source_crs_overrides_each_form(state, text, file_srid):
    # the file's own decision first: not the override's
    before = _crs.decide_crs("g", state, text, key_values={}, caps=ALL)
    assert before.srid == file_srid != 27700
    # then the override, as the plan applies it (_crs.column_source_crs, then a value-state decision)
    override = _crs.column_source_crs({"g": 27700}, "g")
    assert override == "EPSG:27700"
    got = _crs.decide_crs("g", _crs.STATE_VALUE, override, key_values={}, caps=ALL)
    assert (got.srid, got.identified, got.crs_text) == (27700, True, None)


@pytest.mark.parametrize(
    "value, srid, code",
    [
        (4326, 4326, "EPSG:4326"),
        ("4326", 4326, "EPSG:4326"),
        ("EPSG:27700", 27700, "EPSG:27700"),
        ("ESRI:102100", 102100, "ESRI:102100"),
        ("OGC:CRS84", 4326, "OGC:CRS84"),
        ("ogc:crs83", 4269, "OGC:CRS83"),
    ],
)
def test_parse_to_crs(value, srid, code):
    assert _crs.parse_to_crs(value, ALL) == _crs.TargetCrs(srid, code)


@pytest.mark.parametrize(
    "value, match",
    [
        (PJ27, "needs an int SRID"),
        (WKT2, "needs an int SRID"),
        ("EPSG:999999", "to_crs takes"),
        ("IGNF:LAMB93", "to_crs takes"),
    ],
)
def test_parse_to_crs_refuses(value, match):
    with pytest.raises(_crs.CrsError, match=match):
        _crs.parse_to_crs(value, ALL)


def test_parse_to_crs_checks_the_runtime():
    with pytest.raises(_crs.CrsError, match=r"refuses GEOMETRY\(3857\)"):
        _crs.parse_to_crs(3857, StaticCaps(geometry=frozenset({4326})))


def test_a_crs_text_that_is_a_programming_error_is_not_read_as_unparseable(monkeypatch):
    import databricks.labs.gbx.core.crs as core_crs

    def boom(*a, **k):
        raise AttributeError("a bug in core.crs")

    monkeypatch.setattr(core_crs, "resolve_crs", boom)
    with pytest.raises(AttributeError):
        _crs.decide_crs("g", V, "EPSG:27700", key_values={}, caps=ALL)


def test_a_refused_srid_form_does_not_point_at_a_column_that_does_not_exist():
    got = _crs.decide_crs(
        "g", V, "srid:27700", key_values={}, caps=StaticCaps(geometry=frozenset({4326}))
    )
    fix = got.findings[0].fix
    assert "g_srid_proj" not in fix and "source_crs" in fix


def test_an_exact_definition_the_runtime_refuses_says_so():
    got = _crs.decide_crs(
        "g", V, PJ27, key_values={}, caps=StaticCaps(geometry=frozenset({4326}))
    )
    message = [f.message for f in got.findings if f.check == "crs_identify"][0]
    assert "refuses GEOMETRY(27700)" in message and "not identified" not in message


@pytest.mark.parametrize(
    "value, want",
    [
        ("0", None),
        ("27700", "EPSG:27700"),
        (" 4326 ", "EPSG:4326"),
        ("EPSG:27700", "EPSG:27700"),
    ],
)
def test_source_crs_text_digit_strings_follow_the_int_rules(value, want):
    if want is None:
        with pytest.raises(_crs.CrsError, match="Fix:"):
            _crs.source_crs_text(value)
    else:
        assert _crs.source_crs_text(value) == want


def test_source_crs_text_takes_a_numpy_integer():
    np = pytest.importorskip("numpy")
    assert _crs.source_crs_text(np.int64(27700)) == "EPSG:27700"


def test_every_refusal_ends_with_a_fix():
    calls = [
        lambda: _crs.decide_crs("g", V, "projjson:nope", key_values={}, caps=ALL),
        lambda: _crs.source_crs_text(None),
        lambda: _crs.source_crs_text(True),
        lambda: _crs.source_crs_text(0),
        lambda: _crs.source_crs_text(999999999),
        lambda: _crs.source_crs_text("  "),
        lambda: _crs.parse_to_crs(PJ27, ALL),
        lambda: _crs.parse_to_crs("EPSG:999999", ALL),
        lambda: _crs.parse_to_crs("ESRI:4326", ALL),
        lambda: _crs.parse_to_crs(3857, StaticCaps(geometry=frozenset({4326}))),
    ]
    for call in calls:
        with pytest.raises(_crs.CrsError, match="Fix: ."):
            call()
