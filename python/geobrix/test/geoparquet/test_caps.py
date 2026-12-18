"""Runtime capabilities: probe queries, cached per SRID and per session; test stand-ins."""

import pytest

from databricks.labs.gbx.geoparquet import _caps


class _Rows:
    def collect(self):
        return [("geometry(27700)",)]


def _captured_illegal_argument(condition, message):
    """The class a classic refusal raises. Building it needs no JVM; its accessors do, so ``_patch_captured``."""
    from pyspark.errors.exceptions.captured import IllegalArgumentException

    err = IllegalArgumentException.__new__(IllegalArgumentException)
    Exception.__init__(err, message)
    err._gbx_condition, err._gbx_message = condition, message
    return err


@pytest.fixture
def _patch_captured(monkeypatch):
    # CapturedException reads its condition and message through the JVM; a fake has none.
    from pyspark.errors.exceptions.captured import CapturedException

    monkeypatch.setattr(
        CapturedException, "getCondition", lambda self: self._gbx_condition
    )
    monkeypatch.setattr(CapturedException, "__str__", lambda self: self._gbx_message)


class _FakeSpark:
    version = "4.2.0"

    def __init__(self, refuse=(), crash=False, error=None):
        self.refuse, self.crash, self.error, self.calls = set(refuse), crash, error, []

    def sql(self, stmt):
        self.calls.append(stmt)
        if self.crash:
            raise OSError("connection reset")
        if self.error is not None:
            raise self.error
        if any(f"({n})" in stmt for n in self.refuse):
            raise _captured_illegal_argument(
                "ST_INVALID_SRID_VALUE",
                "[ST_INVALID_SRID_VALUE] Invalid or unsupported SRID 999999",
            )
        return _Rows()


def test_runtime_caps_probe_once_per_srid(_patch_captured):
    spark = _FakeSpark(refuse={999999})
    caps = _caps.RuntimeCaps(spark)
    assert caps.geometry_ok(27700) and caps.geometry_ok(27700)
    assert not caps.geometry_ok(999999)
    assert caps.geography_ok(4326)
    assert len(spark.calls) == 3
    assert spark.calls[0] == "SELECT typeof(CAST(NULL AS GEOMETRY(27700))) AS t"
    assert caps.spark_version == "4.2.0"


def test_runtime_caps_never_turns_a_transport_error_into_a_refusal():
    with pytest.raises(OSError):
        _caps.RuntimeCaps(_FakeSpark(crash=True)).geometry_ok(27700)


@pytest.mark.parametrize(
    "condition, message",
    [
        (
            "ST_INVALID_SRID_VALUE",
            "[ST_INVALID_SRID_VALUE] Invalid or unsupported SRID 999999. SQLSTATE: 22023",
        ),
        ("INVALID_CRS_VALUE", "[INVALID_CRS_VALUE] The CRS value is not valid"),
        ("ST_INVALID_CRS_VALUE", "[ST_INVALID_CRS_VALUE] The CRS value is not valid"),
        (None, "Invalid or unsupported SRID 999999"),
    ],
)
def test_a_refused_srid_is_the_real_illegal_argument_exception(
    _patch_captured, condition, message
):
    err = _captured_illegal_argument(condition, message)
    assert not _caps.RuntimeCaps(_FakeSpark(error=err)).geometry_ok(999999)


def test_a_refused_srid_may_be_an_analysis_exception():
    from pyspark.errors import AnalysisException

    err = AnalysisException(
        "[ST_INVALID_SRID_VALUE] Invalid or unsupported SRID 999999"
    )
    assert not _caps.RuntimeCaps(_FakeSpark(error=err)).geometry_ok(999999)


def test_a_refused_type_may_be_a_parse_exception():
    from pyspark.errors import ParseException

    err = ParseException("[PARSE_SYNTAX_ERROR] Syntax error at or near 'GEOMETRY'")
    assert not _caps.RuntimeCaps(_FakeSpark(error=err)).geometry_ok(4326)


def test_a_refused_srid_on_spark_connect():
    pytest.importorskip("grpc")
    from pyspark.errors.exceptions import connect

    err = connect.IllegalArgumentException(
        message="[ST_INVALID_SRID_VALUE] Invalid or unsupported SRID 999999",
        errorClass="ST_INVALID_SRID_VALUE",
    )
    assert not _caps.RuntimeCaps(_FakeSpark(error=err)).geometry_ok(999999)


def test_an_unrelated_illegal_argument_exception_is_re_raised(_patch_captured):
    err = _captured_illegal_argument(
        "INVALID_PARAMETER_VALUE", "[INVALID_PARAMETER_VALUE] something else"
    )
    with pytest.raises(type(err)):
        _caps.RuntimeCaps(_FakeSpark(error=err)).geometry_ok(27700)


def test_an_unrelated_analysis_exception_is_re_raised():
    from pyspark.errors import AnalysisException

    with pytest.raises(AnalysisException):
        _caps.RuntimeCaps(
            _FakeSpark(error=AnalysisException("[TABLE_OR_VIEW_NOT_FOUND] t"))
        ).geometry_ok(27700)


def test_caps_for_is_one_per_session():
    a, b = _FakeSpark(), _FakeSpark()
    assert _caps.caps_for(a) is _caps.caps_for(a)
    assert _caps.caps_for(a) is not _caps.caps_for(b)


def test_static_caps():
    assert _caps.StaticCaps().geometry_ok(999999)
    assert _caps.StaticCaps(geometry=frozenset({4326})).geometry_ok(0)
    assert not _caps.StaticCaps(geometry=frozenset({4326})).geometry_ok(27700)


@pytest.mark.parametrize("caps, srid, ok", [
    (_caps.DBR18_CAPS, 4326, True),
    (_caps.DBR18_CAPS, 4269, False),
    (_caps.DBR18_CAPS, 4267, False),
    (_caps.DBR19_CAPS, 4326, True),
    (_caps.DBR19_CAPS, 4269, True),
    (_caps.DBR19_CAPS, 4267, True),
    (_caps.DBR19_CAPS, 27700, False),
])  # fmt: skip
def test_measured_geography_capabilities(caps, srid, ok):
    assert caps.geography_ok(srid) is ok


def test_runtime_caps_on_local_spark_has_no_geo_types(spark):
    # OSS Spark 4.0 cannot parse GEOMETRY(n): every SRID reads as refused, and the types as absent
    caps = _caps.RuntimeCaps(spark)
    assert caps.geometry_ok(4326) is False
    assert caps.geo_types_ok() is False


def test_geo_types_ok_tells_no_geo_types_from_a_refused_srid(_patch_captured):
    from pyspark.errors import ParseException

    parse = ParseException("[PARSE_SYNTAX_ERROR] Syntax error at or near 'GEOMETRY'")
    assert _caps.RuntimeCaps(_FakeSpark(error=parse)).geo_types_ok() is False
    # SRID 4326 itself refused: the types exist
    assert _caps.RuntimeCaps(_FakeSpark(refuse={4326})).geo_types_ok() is True
    assert _caps.RuntimeCaps(_FakeSpark()).geo_types_ok() is True


def test_geo_types_ok_probes_once_and_lets_a_transport_error_through():
    spark = _FakeSpark()
    caps = _caps.RuntimeCaps(spark)
    assert caps.geo_types_ok() and caps.geo_types_ok() and caps.geometry_ok(4326)
    assert len(spark.calls) == 1
    with pytest.raises(OSError):
        _caps.RuntimeCaps(_FakeSpark(crash=True)).geo_types_ok()


def test_static_caps_geo_types():
    assert _caps.StaticCaps().geo_types_ok() is True
    assert _caps.StaticCaps(geo_types=False).geo_types_ok() is False


@pytest.mark.parametrize(
    "condition, message",
    [
        (
            "ST_INVALID_SRID_VALUE.OUT_OF_RANGE",
            "[ST_INVALID_SRID_VALUE.OUT_OF_RANGE] Invalid or unsupported SRID",
        ),
        (None, "[INVALID_CRS_VALUE.UNKNOWN] The CRS value is not valid"),
    ],
)
def test_a_refusal_may_carry_a_sub_condition(_patch_captured, condition, message):
    err = _captured_illegal_argument(condition, message)
    assert not _caps.RuntimeCaps(_FakeSpark(error=err)).geometry_ok(999999)


def test_caps_for_does_not_keep_a_session_alive():
    import gc
    import weakref

    spark = _FakeSpark()
    caps = _caps.caps_for(spark)
    assert caps.geometry_ok(4326)
    ref = weakref.ref(spark)
    del spark, caps
    gc.collect()
    assert ref() is None


def test_spark_version_is_read_on_first_use_only():
    class Counting(_FakeSpark):
        reads = 0

        @property
        def version(self):
            Counting.reads += 1
            return "4.2.0"

    caps = _caps.RuntimeCaps(Counting())
    assert Counting.reads == 0
    assert caps.spark_version == "4.2.0" and caps.spark_version == "4.2.0"
    assert Counting.reads == 1
