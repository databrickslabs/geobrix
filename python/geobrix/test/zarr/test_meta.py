import base64
import copy
import json
import struct

import numpy as np
import pytest

from databricks.labs.gbx.zarr._meta import (
    cf_decode,
    decode_coord,
    doc_bytes,
    inner_meta_doc,
    parse_v2,
    parse_v3,
    with_shape,
    xarray_fill_form,
)
from databricks.labs.gbx.zarr.errors import ZarrUnsupported


def _doc(store_dir, name):
    return json.loads((store_dir / name / "zarr.json").read_text())


def _with_attrs(meta, attrs):
    return meta.__class__(**{**meta.__dict__, "attrs": attrs})


def test_parse_v3_sharded(era5_v3_sharded):
    m = parse_v3("t2m", _doc(era5_v3_sharded, "t2m"))
    assert (
        m.shape == (48, 73, 144)
        and m.chunks == (12, 37, 72)
        and m.shards == (24, 74, 144)
    )
    assert m.dims == ("time", "latitude", "longitude") and m.dtype == "<f4"
    assert m.shard.cps == (2, 2, 2) and m.shard.index_location == "end"
    assert m.grid_shape == (4, 2, 2) and m.itemsize == 4


def test_parse_v3_unsharded_and_float_fill(era5_v3_unsharded):
    m = parse_v3("t2m", _doc(era5_v3_unsharded, "t2m"))
    assert m.shards is None and m.shard is None and m.chunks == (12, 37, 72)
    # zarr.json stores float NaN as the string "NaN"; the model holds the float
    assert isinstance(m.fill_value, float) and np.isnan(m.fill_value)
    assert m.doc["fill_value"] == "NaN"


def test_parse_v2(era5_v2):
    za = json.loads((era5_v2 / "t2m" / ".zarray").read_text())
    zt = json.loads((era5_v2 / "t2m" / ".zattrs").read_text())
    m = parse_v2("t2m", za, zt)
    assert (
        m.zarr_format == 2
        and m.shards is None
        and m.dims == ("time", "latitude", "longitude")
    )
    assert m.key_encoding.chunk_key((0, 1, 1)) == "0.1.1"
    assert m.dtype == "<f4" and np.isnan(m.fill_value)
    assert "_ARRAY_DIMENSIONS" not in m.attrs and m.attrs["units"] == "K"
    assert m.doc[".zattrs"]["_ARRAY_DIMENSIONS"] == list(m.dims)


def test_with_shape_updates_doc(era5_v3_sharded):
    m = parse_v3("t2m", _doc(era5_v3_sharded, "t2m"))
    m2 = with_shape(m, (72, 73, 144))
    assert m2.shape == (72, 73, 144)
    assert json.loads(doc_bytes(m2)["zarr.json"])["shape"] == [72, 73, 144]
    assert m.doc["shape"] == [48, 73, 144], "the original meta is not mutated"


def test_v2_with_shape_and_doc_bytes(era5_v2):
    za = json.loads((era5_v2 / "t2m" / ".zarray").read_text())
    zt = json.loads((era5_v2 / "t2m" / ".zattrs").read_text())
    m2 = with_shape(parse_v2("t2m", za, zt), (72, 73, 144))
    docs = doc_bytes(m2)
    assert set(docs) == {".zarray", ".zattrs"}
    assert json.loads(docs[".zarray"])["shape"] == [72, 73, 144]
    assert json.loads(docs[".zattrs"])["_ARRAY_DIMENSIONS"] == list(m2.dims)


def test_inner_meta_doc_is_unsharded(era5_v3_sharded):
    m = parse_v3("t2m", _doc(era5_v3_sharded, "t2m"))
    inner = inner_meta_doc(m)
    assert inner["chunk_grid"]["configuration"]["chunk_shape"] == [12, 37, 72]
    assert inner["shape"] == [12, 37, 72]
    assert all(c["name"] != "sharding_indexed" for c in inner["codecs"])
    assert m.doc["chunk_grid"]["configuration"]["chunk_shape"] == [24, 74, 144]


def test_unsupported_dtype_raises():
    doc = {
        "zarr_format": 3,
        "node_type": "array",
        "shape": [2],
        "data_type": "string",
        "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [2]}},
        "chunk_key_encoding": {"name": "default"},
        "fill_value": "",
        "codecs": [],
    }
    with pytest.raises(ZarrUnsupported) as e:
        parse_v3("s", doc)
    assert "Fix:" in str(e.value)


def test_non_regular_chunk_grid_raises(era5_v3_unsharded):
    doc = _doc(era5_v3_unsharded, "t2m")
    doc["chunk_grid"] = {"name": "rectilinear", "configuration": {}}
    with pytest.raises(ZarrUnsupported) as e:
        parse_v3("t2m", doc)
    assert "Fix:" in str(e.value)


def test_cf_decode_scale_offset_fill(era5_v3_sharded):
    m = parse_v3("t2m", _doc(era5_v3_sharded, "t2m"))
    m = m.__class__(
        **{
            **m.__dict__,
            "attrs": {"scale_factor": 0.5, "add_offset": 10.0, "_FillValue": -1},
        }
    )
    out = cf_decode(np.array([0, 2, -1], dtype="<i2"), m)
    assert out[0] == 10.0 and out[1] == 11.0 and np.isnan(out[2])


def test_cf_decode_reads_xarray_base64_fill_attr(era5_v3_unsharded):
    """xarray writes a Zarr v3 float _FillValue attribute as base64 of a little-endian f8."""
    m = parse_v3("t2m", _doc(era5_v3_unsharded, "t2m"))
    b64 = base64.standard_b64encode(struct.pack("<d", -9999.0)).decode()
    out = cf_decode(
        np.array([1.0, -9999.0], dtype="<f4"), _with_attrs(m, {"_FillValue": b64})
    )
    assert out[0] == 1.0 and np.isnan(out[1])
    # the store's own t2m attribute (NaN) decodes without error
    assert np.isnan(cf_decode(np.array([np.nan], dtype="<f4"), m)[0])


def _b64(value, fmt="<d"):
    return base64.standard_b64encode(struct.pack(fmt, value)).decode()


@pytest.mark.parametrize(
    "dtype, given, want",
    [
        ("float32", "NaN", _b64(float("nan"))),
        ("float32", float("nan"), _b64(float("nan"))),
        ("float64", -9999.0, _b64(-9999.0)),
        ("float32", -9999, _b64(-9999.0)),
        ("float32", "Infinity", _b64(float("inf"))),
        ("float32", "-Infinity", _b64(float("-inf"))),
        (
            "float32",
            "0xc61c4000",
            _b64(-10000.0),
        ),  # the v3 spec's big-endian bit pattern
        ("float16", 0.5, _b64(0.5)),
        ("float32", _b64(-9999.0), None),  # already xarray's form: unchanged
        ("float32", None, None),
        ("float32", "not a number", None),  # left for the reader to name
        ("float32", True, None),
        ("int16", -1, None),  # integers keep a plain number
    ],
)
def test_xarray_fill_form_of_a_v3_float_fill_attribute(dtype, given, want):
    """The one place a v3 float ``_FillValue`` attribute gets xarray's base64 form; the
    reader ``_cf_fill_attr`` takes it back. The array's own ``fill_value`` is not touched.
    """
    doc = {
        "zarr_format": 3,
        "node_type": "array",
        "data_type": dtype,
        "fill_value": "NaN" if dtype.startswith("float") else 0,
        "attributes": {"units": "K", "_FillValue": given},
    }
    out = xarray_fill_form(doc)
    if want is None:
        assert out is doc
        return
    assert out["attributes"] == {"units": "K", "_FillValue": want}
    assert out["fill_value"] == doc["fill_value"]
    assert repr(doc["attributes"]["_FillValue"]) == repr(
        given
    )  # the caller's stays theirs
    assert xarray_fill_form(out) is out  # and it is stable
    back = parse_v3("n", {**out, "chunk_grid": _GRID, "codecs": [], "shape": [1]})
    assert back.attrs["_FillValue"] == want


_GRID = {"name": "regular", "configuration": {"chunk_shape": [1]}}


def test_xarray_fill_form_leaves_other_documents_alone():
    v2 = {".zarray": {"fill_value": "NaN"}, ".zattrs": {"_FillValue": "NaN"}}
    group = {
        "zarr_format": 3,
        "node_type": "group",
        "attributes": {"_FillValue": "NaN"},
    }
    plain = {"zarr_format": 3, "node_type": "array", "data_type": "float32"}
    # zarr 3.4.1 writes the data type of a datetime64 array as a dict
    when = {
        "zarr_format": 3,
        "node_type": "array",
        "data_type": {"name": "numpy.datetime64", "configuration": {"unit": "ns"}},
        "attributes": {"_FillValue": "NaN"},
    }
    for doc in (v2, group, plain, when, [1], None):
        assert xarray_fill_form(doc) is doc


def _int_meta(era5_v3_unsharded, attrs):
    doc = copy.deepcopy(_doc(era5_v3_unsharded, "t2m"))
    doc.update(data_type="int16", fill_value=0, attributes=attrs)
    return parse_v3("n", doc)


def test_cf_decode_v3_zarr_fill_value_is_not_a_mask(era5_v3_unsharded):
    """Zarr v3 fill_value is the value of unwritten chunks, not CF missing data (xarray default)."""
    m = _int_meta(era5_v3_unsharded, {})
    assert list(cf_decode(np.array([0, 5], dtype="<i2"), m)) == [0, 5]
    masked = cf_decode(np.array([0, 5], dtype="<i2"), _with_attrs(m, {"_FillValue": 0}))
    assert np.isnan(masked[0]) and masked[1] == 5


def test_cf_decode_v2_zarr_fill_value_masks(era5_v2):
    """Zarr v2 has no _FillValue attribute; xarray treats the array fill_value as the mask."""
    za = json.loads((era5_v2 / "t2m" / ".zarray").read_text())
    za.update(dtype="<i2", fill_value=-1)
    m = parse_v2("n", za, {"_ARRAY_DIMENSIONS": ["time", "latitude", "longitude"]})
    out = cf_decode(np.array([3, -1], dtype="<i2"), m)
    assert out[0] == 3 and np.isnan(out[1])


def _v2_array_store(tmp_path, *, fill_value, attrs):
    """A real Zarr v2 group with one float32 array ``a`` holding [1, -9999, nan, 3]."""
    import zarr

    root = tmp_path / "golden.zarr"
    group = zarr.open_group(str(root), mode="w", zarr_format=2)
    arr = group.create_array(
        "a",
        shape=(4,),
        chunks=(4,),
        dtype="float32",
        fill_value=fill_value,
        compressors=None,
        attributes={"_ARRAY_DIMENSIONS": ["x"], **attrs},
    )
    arr[:] = np.array([1.0, -9999.0, np.nan, 3.0], dtype="float32")
    return root


def _ours_and_xarrays(root):
    """cf_decode of the raw bytes vs what xarray.open_zarr returns for the same store."""
    import xarray as xr
    import zarr

    za = json.loads((root / "a" / ".zarray").read_text())
    zt = json.loads((root / "a" / ".zattrs").read_text())
    raw = zarr.open_array(str(root / "a"), mode="r", zarr_format=2)[:]
    ours = cf_decode(raw, parse_v2("a", za, zt))
    return ours, xr.open_zarr(str(root), consolidated=False)["a"].values


def test_v2_zarr_fill_value_overrides_the_fill_attribute_like_xarray(tmp_path):
    root = _v2_array_store(
        tmp_path, fill_value=float("nan"), attrs={"_FillValue": -9999}
    )
    ours, theirs = _ours_and_xarrays(root)
    np.testing.assert_array_equal(ours, theirs)
    assert ours[1] == -9999.0 and np.isnan(ours[2])  # [1, -9999, nan, 3]


def test_v2_fill_attribute_alone_masks_like_xarray(tmp_path):
    root = _v2_array_store(tmp_path, fill_value=None, attrs={"_FillValue": -9999})
    ours, theirs = _ours_and_xarrays(root)
    np.testing.assert_array_equal(ours, theirs)
    assert np.isnan(ours[1]) and ours[3] == 3.0


@pytest.mark.parametrize(
    "fill_value", [float("nan"), None], ids=["fill_nan", "fill_null"]
)
def test_v2_string_fill_attribute_is_left_raw_like_xarray(tmp_path, fill_value):
    """A v2 attribute is never base64: "-9999" must not reach the v3 decoder (struct.error)."""
    root = _v2_array_store(
        tmp_path, fill_value=fill_value, attrs={"_FillValue": "-9999"}
    )
    ours, theirs = _ours_and_xarrays(root)
    np.testing.assert_array_equal(ours, theirs)
    assert ours[1] == -9999.0


@pytest.mark.parametrize("bad", ["-9999", "YWJjZA=="], ids=["not_base64", "4_bytes"])
def test_v3_float_fill_attribute_that_is_not_a_float64_is_unsupported(
    era5_v3_unsharded, bad
):
    m = parse_v3("t2m", _doc(era5_v3_unsharded, "t2m"))
    with pytest.raises(ZarrUnsupported) as e:
        cf_decode(np.array([1.0], dtype="<f4"), _with_attrs(m, {"_FillValue": bad}))
    assert "Fix:" in str(e.value) and "t2m" in str(e.value)


def test_cf_decode_v2_bool_stays_bool(era5_v2):
    za = json.loads((era5_v2 / "t2m" / ".zarray").read_text())
    za.update(dtype="|b1", fill_value=False)
    m = parse_v2("flag", za, {})
    out = cf_decode(np.array([True, False]), m)
    assert out.dtype == np.dtype("bool") and list(out) == [True, False]


def test_decode_time_and_reject_noleap(era5_v3_sharded):
    t = parse_v3("time", _doc(era5_v3_sharded, "time"))
    vals = decode_coord(np.array([1078872, 1078873], dtype="<i8"), t)
    assert vals.dtype == np.dtype("datetime64[ns]")
    nl = t.__class__(**{**t.__dict__, "attrs": {**t.attrs, "calendar": "noleap"}})
    with pytest.raises(ZarrUnsupported) as e:
        decode_coord(np.array([0], dtype="<i8"), nl)
    assert "decode=False" in str(e.value)


@pytest.mark.parametrize(
    "units,values",
    [
        ("days since 1000-01-01", [0, 1]),  # before 1678: datetime64[ns] cannot hold it
        ("days since 2500-01-01", [0, 1]),  # after 2262
        ("days since 1900-01-01", [10**9]),  # overflows int64 nanoseconds
    ],
)
def test_decode_time_outside_the_ns_range_is_unsupported(
    era5_v3_sharded, units, values
):
    t = parse_v3("time", _doc(era5_v3_sharded, "time"))
    meta = _with_attrs(t, {"units": units, "calendar": "standard"})
    with pytest.raises(ZarrUnsupported) as e:
        decode_coord(np.array(values, dtype="<i8"), meta)
    assert "decode=False" in str(e.value)


def test_decode_coord_leaves_other_coordinates(era5_v3_sharded):
    lat = parse_v3("latitude", _doc(era5_v3_sharded, "latitude"))
    vals = np.array([90.0, 87.5])
    assert decode_coord(vals, lat) is vals


def test_sharding_must_be_the_only_outer_codec(era5_v3_sharded):
    """Zarr allows array->array codecs before and bytes->bytes codecs after an
    array->bytes codec such as sharding_indexed; the shard model has no place for them.
    """
    transpose = {"name": "transpose", "configuration": {"order": [2, 1, 0]}}
    for before, after in (
        ([transpose], []),
        ([], [{"name": "crc32c"}]),
        ([], [{"name": "gzip", "configuration": {"level": 1}}]),
        ([{"name": "crc32c"}], []),  # not even a valid order
    ):
        doc = _doc(era5_v3_sharded, "t2m")
        doc["codecs"] = [*before, *doc["codecs"], *after]
        with pytest.raises(ZarrUnsupported) as e:
            parse_v3("t2m", doc)
        assert "Fix:" in str(e.value) and "sharding_indexed" in str(e.value)


def test_parse_keeps_its_own_copy_of_the_document(era5_v3_sharded, era5_v2):
    doc = _doc(era5_v3_sharded, "t2m")
    m = parse_v3("t2m", doc)
    doc["shape"][0] = 999
    doc["attributes"]["units"] = "changed"
    doc["codecs"][0]["configuration"]["codecs"][0]["configuration"]["endian"] = "big"
    assert m.doc["shape"][0] == 48 and m.attrs["units"] == "K"
    assert m.shard.inner_codecs[0]["configuration"]["endian"] == "little"
    m.attrs["units"] = "edited"  # attrs and doc are independent copies too
    assert m.doc["attributes"]["units"] == "K"

    za = json.loads((era5_v2 / "t2m" / ".zarray").read_text())
    zt = json.loads((era5_v2 / "t2m" / ".zattrs").read_text())
    m2 = parse_v2("t2m", za, zt)
    za["shape"][0] = 999
    zt["units"] = "changed"
    assert m2.doc[".zarray"]["shape"][0] == 48 and m2.attrs["units"] == "K"
    assert m2.doc[".zattrs"]["units"] == "K"


# --- time-unit errors, time fill, use_zarr_fill_value_as_mask ---


def _time_meta(era5_v3_sharded, **attrs):
    t = parse_v3("time", _doc(era5_v3_sharded, "time"))
    return _with_attrs(t, {"units": "hours since 1900-01-01", **attrs})


def test_decode_time_with_an_unknown_unit_is_unsupported_not_a_key_error(
    era5_v3_sharded,
):
    meta = _time_meta(era5_v3_sharded, units="furlongs since 2000-01-01")
    with pytest.raises(ZarrUnsupported) as e:
        decode_coord(np.array([0, 1], dtype="<i8"), meta)
    text = str(e.value)
    assert "furlongs" in text and "'time'" in text
    assert "outside" not in text and "Fix:" in text and "decode=False" in e.value.fix


def test_decode_time_with_a_malformed_reference_date_says_so(era5_v3_sharded):
    for units in ("hours since garbage", "days since 2000-13-45"):
        meta = _time_meta(era5_v3_sharded, units=units)
        with pytest.raises(ZarrUnsupported) as e:
            decode_coord(np.array([0, 1], dtype="<i8"), meta)
        text = str(e.value)
        assert "reference date" in text and "not a date" in text, units
        assert "outside" not in text and "Fix:" in text


def test_decode_time_range_errors_still_say_outside_the_range(era5_v3_sharded):
    for units in ("days since 1000-01-01", "days since 2500-01-01"):
        with pytest.raises(ZarrUnsupported, match="outside the range") as e:
            decode_coord(
                np.array([0, 1], dtype="<i8"),
                _time_meta(era5_v3_sharded, units=units),
            )
        assert "reference date" not in str(e.value)


def test_time_coordinate_fill_values_become_nat_like_xarray(era5_v3_sharded):
    nat = np.datetime64("NaT", "ns")
    # a float coordinate with NaN
    out = decode_coord(np.array([0.0, np.nan, 5.0]), _time_meta(era5_v3_sharded))
    assert np.isnat(out[1]) and out[2] == np.datetime64("1900-01-01T05", "ns")
    # an integer coordinate with a _FillValue attribute (Zarr v3)
    meta = _time_meta(era5_v3_sharded, _FillValue=-1)
    out = decode_coord(np.array([0, -1, 5], dtype="<i8"), meta)
    assert out[0] == np.datetime64("1900-01-01T00", "ns") and np.isnat(out[1])
    assert out.dtype == nat.dtype


def test_time_coordinate_zarr_v2_fill_value_masks_to_nat_unless_turned_off(era5_v2):
    za = json.loads((era5_v2 / "time" / ".zarray").read_text())
    za["fill_value"] = -1
    zt = json.loads((era5_v2 / "time" / ".zattrs").read_text())
    meta = parse_v2("time", za, zt)
    raw = np.array([0, -1, 5], dtype="<i8")
    assert np.isnat(decode_coord(raw, meta)[1])  # xarray's default for Zarr v2
    kept = decode_coord(raw, meta, use_zarr_fill_value_as_mask=False)
    assert kept[1] == np.datetime64("1899-12-31T23", "ns")  # -1 hour: a real time


def test_use_zarr_fill_value_as_mask_follows_xarray(era5_v3_unsharded, era5_v2):
    za = json.loads((era5_v2 / "t2m" / ".zarray").read_text())
    za.update(dtype="<i2", fill_value=0)
    v2 = parse_v2("n", za, {"_ARRAY_DIMENSIONS": ["time", "latitude", "longitude"]})
    values = np.array([0, 5], dtype="<i2")
    assert np.isnan(cf_decode(values, v2)[0])  # None: v2 masks on fill_value
    assert np.isnan(cf_decode(values, v2, use_zarr_fill_value_as_mask=True)[0])
    kept = cf_decode(values, v2, use_zarr_fill_value_as_mask=False)
    assert list(kept) == [0, 5] and kept.dtype == values.dtype

    v3 = _int_meta(era5_v3_unsharded, {})  # int16 with fill_value 0
    assert list(cf_decode(values, v3)) == [0, 5]  # None: v3 never masks on it
    assert np.isnan(cf_decode(values, v3, use_zarr_fill_value_as_mask=True)[0])
    assert list(cf_decode(values, v3, use_zarr_fill_value_as_mask=False)) == [0, 5]


def test_use_zarr_fill_value_as_mask_false_still_reads_the_v3_fill_attribute(
    era5_v3_unsharded,
):
    b64 = base64.standard_b64encode(struct.pack("<d", -9999.0)).decode()
    m = _with_attrs(
        parse_v3("t2m", _doc(era5_v3_unsharded, "t2m")), {"_FillValue": b64}
    )
    values = np.array([1.0, -9999.0], dtype="<f4")
    for flag in (None, False):
        assert np.isnan(cf_decode(values, m, use_zarr_fill_value_as_mask=flag)[1])


@pytest.mark.parametrize("flag", ["yes", 1, 0.0, [True]])
def test_use_zarr_fill_value_as_mask_must_be_a_bool_or_none(era5_v3_unsharded, flag):
    m = _int_meta(era5_v3_unsharded, {})
    with pytest.raises(ValueError, match="use_zarr_fill_value_as_mask") as ei:
        cf_decode(np.array([0], dtype="<i2"), m, use_zarr_fill_value_as_mask=flag)
    assert "Fix: pass True, False or leave it None" in str(ei.value)


# --- exact integers, masks as masks ---------------------------------


def _packed_meta(era5_v3_unsharded, dtype, attrs, fill=0):
    doc = copy.deepcopy(_doc(era5_v3_unsharded, "t2m"))
    doc.update(data_type=dtype, fill_value=fill, attributes=attrs)
    return parse_v3("n", doc)


def test_missing_mask_compares_the_raw_values_with_the_fill_attributes(
    era5_v3_unsharded,
):
    from databricks.labs.gbx.zarr._meta import missing_mask

    m = _packed_meta(
        era5_v3_unsharded, "int16", {"_FillValue": -1, "missing_value": [-2, -3]}
    )
    raw = np.array([-1, 5, -2, -3, 0], dtype="<i2")
    assert list(missing_mask(raw, m)) == [True, False, True, True, False]
    plain = _packed_meta(era5_v3_unsharded, "int16", {})
    assert (
        missing_mask(raw, plain) is None
    )  # nothing to mask: v3 fill_value never masks
    assert list(missing_mask(raw, plain, use_zarr_fill_value_as_mask=True)) == [
        False,
        False,
        False,
        False,
        True,
    ]


def test_missing_mask_nan_fill_masks_nan_and_a_numeric_fill_leaves_nan_alone(
    era5_v3_unsharded,
):
    from databricks.labs.gbx.zarr._meta import missing_mask

    nan_fill = _packed_meta(era5_v3_unsharded, "float32", {"_FillValue": "NaN"}, "NaN")
    values = np.array([1.0, np.nan, -9999.0], dtype="<f4")
    assert list(missing_mask(values, nan_fill)) == [False, True, False]
    numeric = _packed_meta(era5_v3_unsharded, "float32", {"_FillValue": -9999.0}, "NaN")
    # a NaN that is data, with a different fill, is not missing
    assert list(missing_mask(values, numeric)) == [False, False, True]


def test_missing_mask_never_masks_a_bool_array(era5_v2):
    from databricks.labs.gbx.zarr._meta import missing_mask

    za = json.loads((era5_v2 / "t2m" / ".zarray").read_text())
    za.update(dtype="|b1", fill_value=False)
    m = parse_v2("flag", za, {})
    assert missing_mask(np.array([True, False]), m) is None


def test_cf_unpack_keeps_exact_integers_and_returns_the_mask_separately(
    era5_v3_unsharded,
):
    from databricks.labs.gbx.zarr._meta import cf_unpack

    big = 2**53 + 1
    m = _packed_meta(era5_v3_unsharded, "int64", {"_FillValue": -1})
    raw = np.array([big, -1, 7], dtype="<i8")
    values, mask = cf_unpack(raw, m)
    assert (
        values.dtype == np.dtype("int64") and values[0] == big
    )  # exact: not via float64
    assert list(mask) == [False, True, False]
    # packing is decoded to floating point (the mask is still from the raw values)
    packed = _packed_meta(
        era5_v3_unsharded,
        "int16",
        {"_FillValue": -1, "scale_factor": 0.5, "add_offset": 10.0},
    )
    values, mask = cf_unpack(np.array([2, -1], dtype="<i2"), packed)
    assert (
        values.dtype.kind == "f" and values[0] == 11.0 and list(mask) == [False, True]
    )
    # no fill, no packing: the values as stored, no mask
    values, mask = cf_unpack(raw, _packed_meta(era5_v3_unsharded, "int64", {}))
    assert values.dtype == np.dtype("int64") and mask is None


def test_integer_time_coordinates_with_a_fill_decode_exactly(tmp_path):
    """int64 nanoseconds beyond 2**53 must not pass through float64; the fill becomes NaT."""
    import zarr

    raw = np.array(
        [1672531200000000001, -9223372036854775808, 1685620800123456789], dtype="i8"
    )
    want = [1672531200000000001, None, 1685620800123456789]
    for fmt in (2, 3):
        path = tmp_path / f"t{fmt}.zarr"
        g = zarr.open_group(str(path), mode="w", zarr_format=fmt)
        attrs = {"units": "nanoseconds since 1970-01-01", "calendar": "standard"}
        if fmt == 2:
            attrs["_ARRAY_DIMENSIONS"] = ["time"]
        else:
            attrs["_FillValue"] = int(raw[1])
        kw = {"dimension_names": ("time",)} if fmt == 3 else {}
        a = g.create_array(
            "time",
            shape=(3,),
            chunks=(3,),
            dtype="i8",
            fill_value=int(raw[1]),
            attributes=attrs,
            **kw,
        )
        a[:] = raw
        meta = (
            parse_v3("time", json.loads((path / "time" / "zarr.json").read_text()))
            if fmt == 3
            else parse_v2(
                "time",
                json.loads((path / "time" / ".zarray").read_text()),
                json.loads((path / "time" / ".zattrs").read_text()),
            )
        )
        ours = decode_coord(raw, meta)
        assert ours.dtype == np.dtype("datetime64[ns]")
        got = [None if np.isnat(x) else int(x.astype("i8")) for x in ours]
        assert got == want, (fmt, got)
        theirs = xr_time(path)
        np.testing.assert_array_equal(ours, theirs)


def xr_time(path):
    import xarray as xr
    from xarray.backends.zarr import ZarrStore

    return xr.open_dataset(
        ZarrStore.open_group(str(path), mode="r", consolidated=False)
    ).time.values


# --- xarray's _Unsigned and dtype:bool coders, one reinterpretation ----


def _stored(tmp_path, fmt, values, dtype, attrs, name="v"):
    """A one-array store (dimension ``k``) and the array's ``ArrayMeta``."""
    import zarr

    path = (
        tmp_path / f"s{fmt}_{name}_{abs(hash(json.dumps(attrs, sort_keys=True)))}.zarr"
    )
    g = zarr.open_group(str(path), mode="w", zarr_format=fmt)
    attributes, kw = dict(attrs), {}
    if fmt == 2:
        attributes["_ARRAY_DIMENSIONS"] = ["k"]
    else:
        kw["dimension_names"] = ("k",)
    arr = g.create_array(
        name,
        shape=(len(values),),
        chunks=(len(values),),
        dtype=dtype,
        fill_value=None if fmt == 2 else 0,
        attributes=attributes,
        **kw,
    )
    arr[:] = np.asarray(values, dtype=dtype)
    doc = path / name
    meta = (
        parse_v3(name, json.loads((doc / "zarr.json").read_text()))
        if fmt == 3
        else parse_v2(
            name,
            json.loads((doc / ".zarray").read_text()),
            json.loads((doc / ".zattrs").read_text()),
        )
    )
    return path, meta


def _xarray_values(path, name="v"):
    import xarray as xr
    from xarray.backends.zarr import ZarrStore

    store = ZarrStore.open_group(str(path), mode="r", consolidated=False)
    return xr.open_dataset(store)[name].values


@pytest.mark.parametrize("fmt", [2, 3])
def test_an_unsigned_attribute_reinterprets_signed_integers_like_xarray(tmp_path, fmt):
    from databricks.labs.gbx.zarr._meta import cf_reinterpret, cf_unpack

    raw = np.array([-1, -56, 0, 100], dtype="i1")
    path, meta = _stored(tmp_path, fmt, raw, "i1", {"_Unsigned": "true"})
    values, attrs = cf_reinterpret(raw, meta)
    assert values.dtype == np.dtype("u1") and list(values) == [255, 200, 0, 100]
    assert "_Unsigned" not in attrs  # consumed, as xarray moves it to the encoding
    out, mask = cf_unpack(raw, meta)
    assert out.dtype == np.dtype("u1") and mask is None
    np.testing.assert_array_equal(out, _xarray_values(path))


@pytest.mark.parametrize("fmt", [2, 3])
def test_an_unsigned_false_attribute_reinterprets_unsigned_integers(tmp_path, fmt):
    from databricks.labs.gbx.zarr._meta import cf_unpack

    raw = np.array([65535, 5, 7], dtype="u2")
    path, meta = _stored(tmp_path, fmt, raw, "u2", {"_Unsigned": "false"})
    out, mask = cf_unpack(raw, meta)
    assert out.dtype == np.dtype("i2") and list(out) == [-1, 5, 7] and mask is None
    np.testing.assert_array_equal(out, _xarray_values(path))


@pytest.mark.parametrize("fmt", [2, 3])
def test_a_bool_dtype_attribute_makes_booleans_like_xarray(tmp_path, fmt):
    from databricks.labs.gbx.zarr._meta import cf_unpack, missing_mask

    raw = np.array([0, 1, 1, 0], dtype="i1")
    path, meta = _stored(tmp_path, fmt, raw, "i1", {"dtype": "bool"})
    out, mask = cf_unpack(raw, meta)
    assert out.dtype == np.dtype("bool") and list(out) == [False, True, True, False]
    assert mask is None and missing_mask(raw, meta) is None  # a boolean is never masked
    np.testing.assert_array_equal(out, _xarray_values(path))


@pytest.mark.parametrize("fmt", [2, 3])
def test_an_unsigned_array_masks_its_fill_in_the_unsigned_values(tmp_path, fmt):
    """_FillValue -1 on int8 with _Unsigned is 255 once reinterpreted (xarray's rule)."""
    from databricks.labs.gbx.zarr._meta import cf_reinterpret, cf_unpack

    raw = np.array([-1, -56, 0, 100], dtype="i1")
    path, meta = _stored(
        tmp_path, fmt, raw, "i1", {"_Unsigned": "true", "_FillValue": -1}
    )
    values, attrs = cf_reinterpret(raw, meta)
    assert attrs["_FillValue"] == 255 and list(values) == [255, 200, 0, 100]
    out, mask = cf_unpack(raw, meta)
    assert list(mask) == [True, False, False, False] and out.dtype == np.dtype("u1")
    theirs = _xarray_values(path)  # float, NaN where missing
    np.testing.assert_array_equal(np.where(mask, np.nan, out), theirs)


def test_unsigned_is_ignored_where_xarray_ignores_it(tmp_path):
    from databricks.labs.gbx.zarr._meta import cf_unpack

    raw = np.array([-1, 5], dtype="i1")
    for attrs in ({"_Unsigned": True}, {"_Unsigned": "TRUE"}, {"_Unsigned": "false"}):
        path, meta = _stored(
            tmp_path, 3, raw, "i1", attrs
        )  # not "true" on a signed int
        out, _ = cf_unpack(raw, meta)
        assert out.dtype == np.dtype("i1") and list(out) == [-1, 5], attrs
        np.testing.assert_array_equal(out, _xarray_values(path))
    flt = np.array([1.5, -2.0], dtype="f4")
    path, meta = _stored(
        tmp_path, 3, flt, "f4", {"_Unsigned": "true"}
    )  # not an integer
    out, _ = cf_unpack(flt, meta)
    np.testing.assert_array_equal(out, flt)


def test_an_unsigned_fill_that_does_not_fit_is_a_typed_refusal(tmp_path):
    from databricks.labs.gbx.zarr._meta import cf_unpack

    raw = np.array([-1, 5], dtype="i1")
    _, meta = _stored(tmp_path, 3, raw, "i1", {"_Unsigned": "true", "_FillValue": 255})
    with pytest.raises(ZarrUnsupported) as e:
        cf_unpack(raw, meta)  # xarray raises a bare OverflowError for the same array
    assert "_FillValue" in str(e.value) and "Fix:" in str(e.value)
    with pytest.raises(ZarrUnsupported):
        cf_decode(raw, meta)


@pytest.mark.parametrize("fmt", [2, 3])
def test_an_unsigned_time_coordinate_decodes_from_the_unsigned_values(tmp_path, fmt):
    raw = np.array([-1, 10], dtype="i2")
    attrs = {
        "units": "hours since 2000-01-01",
        "calendar": "standard",
        "_Unsigned": "true",
    }
    path, meta = _stored(tmp_path, fmt, raw, "i2", attrs, name="time")
    ours = decode_coord(raw, meta)
    assert str(ours[0]) == "2007-06-23T15:00:00.000000000"  # 65535 hours, not -1
    assert str(ours[1]) == "2000-01-01T10:00:00.000000000"
    np.testing.assert_array_equal(ours, _xarray_values(path, "time"))
    # with a fill expressed in the stored (signed) type: that cell is NaT
    attrs["_FillValue"] = -1
    path, meta = _stored(tmp_path, fmt, raw, "i2", attrs, name="time")
    ours = decode_coord(raw, meta)
    assert np.isnat(ours[0]) and str(ours[1]) == "2000-01-01T10:00:00.000000000"
    np.testing.assert_array_equal(ours, _xarray_values(path, "time"))


@pytest.mark.parametrize("fmt", [2, 3])
def test_a_packed_time_coordinate_with_a_fill_decodes_through_the_packing(
    tmp_path, fmt
):
    raw = np.array([2, -1], dtype="i2")
    attrs = {
        "units": "hours since 2000-01-01",
        "calendar": "standard",
        "scale_factor": 0.5,
        "_FillValue": -1,
    }
    path, meta = _stored(tmp_path, fmt, raw, "i2", attrs, name="time")
    ours = decode_coord(raw, meta)
    assert str(ours[0]) == "2000-01-01T01:00:00.000000000" and np.isnat(ours[1])
    np.testing.assert_array_equal(ours, _xarray_values(path, "time"))


@pytest.mark.parametrize("attr", ["_FillValue", "missing_value"])
@pytest.mark.parametrize("fill", ["NaN", "-9999"])
def test_a_string_fill_matches_nothing_exactly_as_it_does_in_xarray(
    tmp_path, attr, fill
):
    """xarray compares the data with the string, which is never equal: nothing is masked.
    The table's mask must not disagree with the blocks it sits beside."""
    from databricks.labs.gbx.zarr._meta import cf_unpack

    raw = np.array([1.0, np.nan, -9999.0, 2.0], dtype="f4")
    path, meta = _stored(
        tmp_path, 2, raw, "f4", {attr: fill}
    )  # v2: the attribute stays raw
    out, mask = cf_unpack(raw, meta)
    assert mask is None or not mask.any()
    np.testing.assert_array_equal(out, _xarray_values(path))


# --- rank mismatch, scalar fills, byte order, _Unsigned corners ----------


@pytest.mark.parametrize("fmt", [2, 3])
def test_a_shape_and_chunks_of_different_rank_are_a_typed_refusal(
    era5_v2, era5_v3_unsharded, fmt
):
    if fmt == 3:
        doc = _doc(era5_v3_unsharded, "t2m")
        doc["chunk_grid"]["configuration"]["chunk_shape"] = [12, 37]  # 3-D shape
        parse = lambda: parse_v3("t2m", doc)  # noqa: E731
    else:
        za = json.loads((era5_v2 / "t2m" / ".zarray").read_text())
        za["chunks"] = [12, 37]
        zt = json.loads((era5_v2 / "t2m" / ".zattrs").read_text())
        parse = lambda: parse_v2("t2m", za, zt)  # noqa: E731
    with pytest.raises(ZarrUnsupported, match="differ in length") as e:
        parse()
    assert "'t2m'" in str(e.value) and "Fix:" in str(e.value)


def test_an_overflow_that_is_not_about_unsigned_is_not_blamed_on_unsigned(
    era5_v3_unsharded, monkeypatch
):
    """cf_decode words an OverflowError as an _Unsigned fill problem only when _Unsigned is
    applied; any other one reaches the caller as it is."""
    import xarray.conventions

    def boom(*a, **k):
        raise OverflowError("python int too large to convert to C long")

    monkeypatch.setattr(xarray.conventions, "decode_cf_variable", boom)
    plain = _packed_meta(era5_v3_unsharded, "int16", {"_FillValue": -1})
    with pytest.raises(OverflowError, match="too large"):
        cf_decode(np.array([1, -1], dtype="<i2"), plain)
    unsigned = _packed_meta(
        era5_v3_unsharded, "int16", {"_FillValue": -1, "_Unsigned": "true"}
    )
    with pytest.raises(ZarrUnsupported, match="_Unsigned") as e:
        cf_decode(np.array([1, -1], dtype="<i2"), unsigned)
    assert "Fix:" in str(e.value)


@pytest.mark.parametrize(
    "dtype, unsigned", [("i1", "true"), ("u1", "false")], ids=["i1-true", "u1-false"]
)
@pytest.mark.parametrize("fmt", [2, 3])
def test_an_array_valued_fill_beside_unsigned_is_a_typed_refusal(
    tmp_path, fmt, dtype, unsigned
):
    """CF wants one fill; xarray fails with a bare TypeError and a mask would silently
    cover nothing. Every reader refuses with a Fix instead."""
    from databricks.labs.gbx.zarr._meta import cf_unpack, missing_mask

    raw = np.array([1, 5, 7], dtype=dtype)
    _, meta = _stored(
        tmp_path, fmt, raw, dtype, {"_Unsigned": unsigned, "_FillValue": [1, 5]}
    )
    for read in (cf_decode, cf_unpack, missing_mask):
        with pytest.raises(ZarrUnsupported, match="scalar") as e:
            read(raw, meta)
        assert "_FillValue" in str(e.value) and "Fix:" in str(e.value)
    time_attrs = {
        "units": "hours since 2000-01-01",
        "_Unsigned": unsigned,
        "_FillValue": [1, 5],
    }
    _, tmeta = _stored(tmp_path, fmt, raw, dtype, time_attrs, name="time")
    with pytest.raises(ZarrUnsupported, match="scalar"):
        decode_coord(raw, tmeta)


def test_an_array_valued_fill_without_unsigned_still_masks_every_value(tmp_path):
    """Only the _Unsigned conversion needs a single fill; xarray masks a list otherwise."""
    from databricks.labs.gbx.zarr._meta import cf_unpack

    raw = np.array([1, 5, 7], dtype="i1")
    _, meta = _stored(tmp_path, 3, raw, "i1", {"_FillValue": [1, 5]})
    _, mask = cf_unpack(raw, meta)
    assert list(mask) == [True, True, False]
    out = cf_decode(raw, meta)  # xarray's own decoding of the same attributes
    assert np.isnan(out[:2]).all() and out[2] == 7


@pytest.mark.parametrize("fmt", [2, 3])
def test_a_big_endian_unsigned_time_with_a_fill_decodes_like_native(tmp_path, fmt):
    """The fill is converted in the order the values are in: a direct caller may hold
    big-endian values (an engine read is always native)."""
    attrs = {
        "units": "hours since 2000-01-01",
        "calendar": "standard",
        "_Unsigned": "true",
        "_FillValue": -2,
    }
    native = np.array([-2, 10, 20], dtype="<i2")
    _, meta = _stored(tmp_path, fmt, native, "i2", attrs, name="time")
    want = decode_coord(native, meta)
    assert np.isnat(want[0]) and str(want[1]) == "2000-01-01T10:00:00.000000000"
    got = decode_coord(native.astype(">i2"), meta)
    np.testing.assert_array_equal(got, want)


def test_a_big_endian_unsigned_array_is_masked_like_native(tmp_path):
    from databricks.labs.gbx.zarr._meta import cf_unpack, missing_mask

    native = np.array([-2, 10, 20], dtype="<i2")
    _, meta = _stored(
        tmp_path, 3, native, "i2", {"_Unsigned": "true", "_FillValue": -2}
    )
    big = native.astype(">i2")
    assert list(missing_mask(big, meta)) == [True, False, False]
    out, mask = cf_unpack(big, meta)
    assert out.dtype.isnative and list(out) == [65534, 10, 20]
    assert list(mask) == [True, False, False]
    np.testing.assert_array_equal(cf_decode(big, meta), cf_decode(native, meta))


@pytest.mark.parametrize("fmt", [2, 3])
def test_unsigned_false_masks_its_fill_in_the_signed_values_like_xarray(tmp_path, fmt):
    """uint16 [65535, 5, 7] with _Unsigned 'false' reads as int16 [-1, 5, 7]; a fill of -1
    is then the first cell."""
    from databricks.labs.gbx.zarr._meta import cf_reinterpret, cf_unpack

    raw = np.array([65535, 5, 7], dtype="u2")
    path, meta = _stored(
        tmp_path, fmt, raw, "u2", {"_Unsigned": "false", "_FillValue": -1}
    )
    values, attrs = cf_reinterpret(raw, meta)
    assert values.dtype == np.dtype("i2") and attrs["_FillValue"] == -1
    out, mask = cf_unpack(raw, meta)
    assert out.dtype == np.dtype("i2") and list(mask) == [True, False, False]
    theirs = _xarray_values(path)  # float, NaN where missing
    np.testing.assert_array_equal(np.where(mask, np.nan, out), theirs)
    assert np.isnan(theirs[0]) and list(theirs[1:]) == [5, 7]


@pytest.mark.parametrize("fmt", [2, 3])
@pytest.mark.parametrize("fill", [None, -1], ids=["no-fill", "fill"])
def test_unsigned_with_a_scale_factor_masks_the_reinterpreted_values(
    tmp_path, fmt, fill
):
    """_Unsigned and scale_factor together: the mask is found on the unsigned values and
    the numbers are the packed ones, decoded as xarray decodes them."""
    from databricks.labs.gbx.zarr._meta import cf_unpack

    raw = np.array([-1, 5, 100], dtype="i1")  # unsigned: 255, 5, 100
    attrs = {"_Unsigned": "true", "scale_factor": 0.5}
    if fill is not None:
        attrs["_FillValue"] = fill
    path, meta = _stored(tmp_path, fmt, raw, "i1", attrs)
    out, mask = cf_unpack(raw, meta)
    theirs = _xarray_values(path)
    assert out.dtype.kind == "f"
    if fill is None:
        assert mask is None
        np.testing.assert_array_equal(out, theirs)
        assert list(theirs) == [127.5, 2.5, 50.0]  # 255, 5 and 100 times 0.5
    else:
        assert list(mask) == [True, False, False]
        np.testing.assert_array_equal(np.where(mask, np.nan, out), theirs)
        assert np.isnan(theirs[0]) and list(theirs[1:]) == [2.5, 50.0]


@pytest.mark.parametrize("fmt", [2, 3])
@pytest.mark.parametrize(
    "fill, masked",
    [(0, [True, False, False, True]), (1, [False, True, True, False]), (-1, None)],
)
def test_a_bool_dtype_array_is_masked_before_the_cast_in_a_table_not_in_blocks(
    tmp_path, fmt, fill, masked
):
    """An integer array read as booleans (``dtype: "bool"``) whose fill is a
    stored value. The table finds the missing cells on the integers, before the cast, so
    they are NULL; blocks keep xarray's rule, which casts the NaN of a masked cell to True.
    """
    from databricks.labs.gbx.zarr._meta import cf_unpack, missing_mask

    raw = np.array([0, 1, 1, 0], dtype="i1")
    path, meta = _stored(
        tmp_path, fmt, raw, "i1", {"dtype": "bool", "_FillValue": fill}
    )
    out, mask = cf_unpack(raw, meta)
    assert out.dtype == np.dtype("bool") and list(out) == [False, True, True, False]
    if masked is None:  # a fill no cell holds masks nothing
        assert mask is None or not mask.any()
        assert not missing_mask(raw, meta).any()
    else:
        assert list(mask) == masked and list(missing_mask(raw, meta)) == masked
    blocks = cf_decode(raw, meta)
    np.testing.assert_array_equal(blocks, _xarray_values(path))
    assert blocks.dtype == np.dtype("bool")
    if fill != -1:  # the masked cells are True in blocks, whatever they stored
        assert blocks[raw == fill].all()


def test_cf_encode_refuses_times_its_units_cannot_hold(tmp_path):
    """xarray, asked to store :30 times in int64 'hours since', silently switches to
    'minutes since'; the stored numbers would then read as hours. Refused instead."""
    from databricks.labs.gbx.zarr._meta import cf_encode
    from databricks.labs.gbx.zarr.errors import ZarrUnsupported

    attrs = {"units": "hours since 2023-01-01", "calendar": "standard"}
    _, meta = _stored(tmp_path, 3, np.array([0, 1], "i8"), "i8", attrs, name="time")
    hours = np.array(["2023-01-01T01", "2023-01-01T02"], "datetime64[ns]")
    assert list(cf_encode(hours, meta)) == [1, 2]
    with pytest.raises(ZarrUnsupported, match="whole multiples") as e:
        cf_encode(hours + np.timedelta64(30, "m"), meta)
    assert "Fix:" in str(e.value)


@pytest.mark.parametrize(
    "units, values, stored",
    [
        ("hour since 2023-01-01", ["2023-01-01T01", "2023-01-01T02"], [1, 2]),
        ("day since 2023-01-01", ["2023-01-02", "2023-01-05"], [1, 4]),
        ("minute since 2023-01-01", ["2023-01-01T00:01", "2023-01-01T00:05"], [1, 5]),
        ("Hours since 2023-01-01 00:00:00", ["2023-01-01T01", "2023-01-01T02"], [1, 2]),
    ],
)
def test_cf_encode_takes_singular_and_rewritten_time_unit_names(
    tmp_path, units, values, stored
):
    """Xarray reads 'hour' as 'hours' (and rewrites the text); the same unit is
    not a mismatch."""
    from databricks.labs.gbx.zarr._meta import cf_encode

    attrs = {"units": units, "calendar": "standard"}
    _, meta = _stored(tmp_path, 3, np.array([0, 1], "i8"), "i8", attrs, name="time")
    out = cf_encode(np.array(values, "datetime64[ns]"), meta)
    assert list(out) == stored


@pytest.mark.parametrize("fill", [None, int(np.iinfo("i8").min)])
def test_cf_encode_stores_an_all_nat_block_as_the_fill(tmp_path, fill):
    """A block of nothing but missing times is the fill, as a mixed one's NaT is
    (xarray's encoder fails on it). An integer time array with no _FillValue has no cell
    for a missing time (xarray would store the smallest integer, which a read refuses as
    out of range), so NaT is refused there."""
    from databricks.labs.gbx.zarr._meta import cf_encode
    from databricks.labs.gbx.zarr.errors import ZarrUnsupported

    attrs = {"units": "hours since 2023-01-01", "calendar": "standard"}
    if fill is not None:
        attrs["_FillValue"] = fill
    _, meta = _stored(tmp_path, 3, np.array([0, 1], "i8"), "i8", attrs, name="time")
    nat = np.array(["NaT", "NaT"], "datetime64[ns]")
    some = np.array(["2023-01-01T01", "NaT"], "datetime64[ns]")
    if fill is None:
        for values in (nat, some):
            with pytest.raises(ZarrUnsupported, match="NaT") as e:
                cf_encode(values, meta)
            assert "add a _FillValue to the time array" in e.value.fix
        return
    mixed = cf_encode(some, meta)
    assert (
        list(cf_encode(nat, meta)) == [mixed[1], mixed[1]] == [np.iinfo("i8").min] * 2
    )


@pytest.mark.parametrize("units", ["h since 2023-01-01", "hrs since 2023-01-01"])
def test_cf_encode_refuses_time_units_xarray_cannot_read(tmp_path, units):
    """A unit name xarray does not know is a typed refusal, not a KeyError."""
    from databricks.labs.gbx.zarr._meta import cf_encode
    from databricks.labs.gbx.zarr.errors import ZarrUnsupported

    attrs = {"units": units, "calendar": "standard"}
    _, meta = _stored(tmp_path, 3, np.array([0, 1], "i8"), "i8", attrs, name="time")
    with pytest.raises(ZarrUnsupported, match="not CF time units") as e:
        cf_encode(np.array(["2023-01-01T01", "2023-01-01T02"], "datetime64[ns]"), meta)
    assert "Fix:" in str(e.value)


# --- integer times decode without importing xarray and pandas (since 0.6.2) ---------------
#
# A Serverless read task is a fresh Python process: importing xarray (with pandas) to decode one
# integer time coordinate cost 1.0 to 1.7 s of a 3 to 4 s task (measured, Task P). Integer times
# with a plain ISO reference decode with numpy alone; every other case still goes to xarray.

_FAST_UNITS = [
    "hours since 1900-01-01",
    "hours since 1900-01-01 00:00:00",
    "days since 1970-01-01T06:30:15",
    "minutes since 1950-06-15 12:00:00",
    "seconds since 2000-01-01 00:00:00.250",
    "milliseconds since 2000-01-01",
    "microseconds since 2000-01-01 00:00:00.5",
    "nanoseconds since 1970-01-01",
    "hours since 2021-08-26 00:00:00",
]
_INT_DTYPES = ["<i1", "<i2", "<i4", "<i8", "<u1", "<u2", "<u4", ">i4", ">i8"]


def _xarray_times(values, units):
    """What xarray makes of ``values``: the array, or the exception type it raises."""
    from xarray.coding.times import decode_cf_datetime

    try:
        return np.array(
            decode_cf_datetime(values, units, "standard", use_cftime=False)
        ).astype("datetime64[ns]")
    except Exception as e:  # noqa: BLE001 - any refusal is the comparison
        return type(e)


@pytest.mark.parametrize("units", _FAST_UNITS)
@pytest.mark.parametrize("dtype", _INT_DTYPES)
def test_integer_times_decode_as_xarray_decodes_them(era5_v3_sharded, units, dtype):
    info = np.iinfo(np.dtype(dtype))
    probes = [
        [0, 1, 2, 7, 100],
        [info.max],
        [info.min],
        [info.max // 2, 3, 0],
        [-1, 5, 17] if info.min < 0 else [5, 17, 3],
    ]
    meta = _time_meta(era5_v3_sharded, units=units)
    for raw in probes:
        values = np.array([v for v in raw if info.min <= v <= info.max], dtype=dtype)
        want = _xarray_times(values.astype(values.dtype.newbyteorder("=")), units)
        if isinstance(want, type):
            with pytest.raises(ZarrUnsupported):
                decode_coord(values, meta)
        else:
            got = decode_coord(values, meta)
            assert got.dtype == want.dtype == np.dtype("datetime64[ns]")
            np.testing.assert_array_equal(got.view("i8"), want.view("i8"))


def test_integer_times_with_a_fill_value_keep_their_nat(era5_v3_sharded):
    meta = _time_meta(era5_v3_sharded, units="hours since 2021-08-26", _FillValue=-1)
    values = np.array([0, -1, 5], dtype="<i8")
    out = decode_coord(values, meta)
    assert np.isnat(out[1]) and not np.isnat(out[[0, 2]]).any()
    assert out[2] - out[0] == np.timedelta64(5, "h")


def _no_xarray(code: str) -> None:
    import subprocess
    import sys

    done = subprocess.run(
        [sys.executable, "-I", "-c", code], capture_output=True, text=True
    )
    assert done.returncode == 0, done.stderr


def test_decoding_integer_times_loads_neither_xarray_nor_pandas(era5_v3_sharded):
    meta = _time_meta(era5_v3_sharded, units="hours since 2021-08-26 00:00:00")
    code = (
        "import sys\n"
        "import numpy as np\n"
        "from databricks.labs.gbx.zarr._meta import decode_coord, parse_v3\n"
        "import json\n"
        f"doc = json.loads({json.dumps(_doc(era5_v3_sharded, 'time'))!r})\n"
        f"meta = parse_v3('time', doc)\n"
        f"meta = meta.__class__(**{{**meta.__dict__, 'attrs': {meta.attrs!r}}})\n"
        "out = decode_coord(np.arange(5, dtype='<i8'), meta)\n"
        "assert out.dtype == np.dtype('datetime64[ns]')\n"
        "bad = [m for m in ('xarray', 'pandas') if m in sys.modules]\n"
        "assert not bad, bad\n"
    )
    _no_xarray(code)


@pytest.mark.parametrize(
    "values,units,fast",
    [
        (np.arange(3, dtype="<i8"), "hours since 1900-01-01", True),
        (np.arange(3, dtype="<u2"), "days since 1970-01-01 12:00:00.5", True),
        (np.arange(3.0), "hours since 1900-01-01", False),  # floats: xarray rounds them
        (np.arange(3, dtype="<i8"), "hours since 1900-1-1", False),  # not plain ISO
        (np.arange(3, dtype="<i8"), "hours since 1900-01-01 00:00:00 UTC", False),
        (np.arange(3, dtype="<i8"), "days since 1000-01-01", False),  # before 1678
        (np.array([10**9], dtype="<i8"), "days since 1900-01-01", False),  # overflow
        (np.array([], dtype="<i8"), "hours since 1900-01-01", False),
        (np.arange(3, dtype="<i8"), "hours since 2000-13-45", False),  # not a date
    ],
)
def test_only_plain_integer_times_take_the_numpy_path(values, units, fast):
    from databricks.labs.gbx.zarr._meta import _decode_integer_times

    assert (_decode_integer_times(values, units) is not None) is fast


# --- CF decoding with nothing to decode skips xarray (since 0.6.2) ------------------------
#
# The latitude and longitude of a plain ERA5 store carry units and a NaN fill and nothing else: CF
# decoding returns them as they are. That still imported xarray (1.0 to 1.7 s of a fresh Serverless task),
# so an array with no mask, scale, offset or reinterpretation to apply is returned as it is, and every
# other array still goes through xarray.

_CF_ATTRS = [
    {},
    {"units": "degrees_north", "long_name": "latitude"},
    {"_FillValue": float("nan")},
    {"_FillValue": -999},
    {"_FillValue": -999.0},
    {"missing_value": -999.0},
    {"missing_value": float("nan")},
    {"scale_factor": 0.5},
    {"add_offset": 273.15},
    {"scale_factor": 0.5, "add_offset": 1.0, "_FillValue": -1},
    {"_Unsigned": "true"},
    {"dtype": "bool"},
    {"_FillValue": "nope"},
    {"valid_range": [0, 10], "coordinates": "x y"},
]


def _array_meta(era5_v2, dtype, fill, attrs):
    za = json.loads((era5_v2 / "t2m" / ".zarray").read_text())
    za.update(dtype=dtype, fill_value=fill, shape=[6], chunks=[6])
    return parse_v2("v", za, attrs)


_CF_DTYPE_FILLS = [
    (dtype, fill)
    for dtype in ["<f4", "<f8", ">f4", "<i2", "<i4", "|u1", "<u2"]
    for fill in [None, "NaN", 0, -999]
    if np.dtype(dtype).kind == "f" or fill != "NaN"  # an integer array has no NaN fill
] + [
    # fills a float32 cannot hold exactly: xarray compares the cells with the fill in float64, so a cell of
    # float32(-999.9) is not the fill -999.9 and stays as it is
    (dtype, fill)
    for dtype in ["<f4", ">f4"]
    for fill in [-999.9, 0.1, 1e30]
]


def _with_fill_cell(raw, fill):
    """``raw`` with one cell holding ``fill`` as the array's type stores it (float32(-999.9) for -999.9)."""
    if raw.dtype.kind == "f" and isinstance(fill, (int, float)):
        raw = raw.copy()
        raw[4] = fill
    return raw


# xarray warns about the attribute sets that are in the comparison on purpose (several fills, a NaN
# missing_value, _Unsigned on a float): both paths are asked, the warnings are expected
@pytest.mark.filterwarnings("ignore:variable .v. has:Warning")
@pytest.mark.parametrize("dtype,fill", _CF_DTYPE_FILLS)
@pytest.mark.parametrize("flag", [None, True, False])
def test_cf_decode_equals_xarrays_for_every_attribute_set(era5_v2, dtype, fill, flag):
    from databricks.labs.gbx.zarr._meta import _cf_decode_xarray

    kind = np.dtype(dtype).kind
    raw = np.array([0, 1, 5, 120, 7, 3]).astype(np.dtype(dtype))
    if kind == "f":
        raw[2] = np.nan
    raw = _with_fill_cell(raw, fill)
    for attrs in [
        *_CF_ATTRS,
        *([{"_FillValue": fill}] if isinstance(fill, float) else []),
    ]:
        meta = _array_meta(era5_v2, dtype, fill, dict(attrs))

        def run(fn):
            try:
                return fn(raw.copy(), meta, use_zarr_fill_value_as_mask=flag)
            except Exception as e:  # noqa: BLE001 - a refusal is part of the comparison
                return type(e), str(e)

        got, want = run(cf_decode), run(_cf_decode_xarray)
        if isinstance(want, tuple):
            assert got == want, (dtype, fill, flag, attrs)
        else:
            assert isinstance(got, np.ndarray), (dtype, fill, flag, attrs, got)
            assert got.dtype == want.dtype, (dtype, fill, flag, attrs)
            assert got.tobytes() == want.tobytes(), (dtype, fill, flag, attrs)


# The cells missing_mask and cf_unpack call missing must be the cells xarray decodes to NaN (bar a NaN
# that is data: xarray keeps it NaN, the mask leaves it unmasked), including fills a float32 cannot hold.
@pytest.mark.filterwarnings("ignore:variable .v. has:Warning")
@pytest.mark.parametrize("dtype,fill", _CF_DTYPE_FILLS)
@pytest.mark.parametrize("flag", [None, True, False])
def test_the_missing_cells_are_the_cells_xarray_masks(era5_v2, dtype, fill, flag):
    from databricks.labs.gbx.zarr._meta import (
        _cf_decode_xarray,
        cf_unpack,
        missing_mask,
    )

    raw = np.array([0, 1, 5, 120, 7, 3]).astype(np.dtype(dtype))
    if raw.dtype.kind == "f":
        raw[2] = np.nan
    raw = _with_fill_cell(raw, fill)
    data = ~np.isnan(raw) if raw.dtype.kind == "f" else np.ones(raw.shape, bool)
    for attrs in [
        *_CF_ATTRS,
        *([{"_FillValue": fill}] if isinstance(fill, float) else []),
    ]:
        meta = _array_meta(era5_v2, dtype, fill, dict(attrs))
        try:
            want = _cf_decode_xarray(raw.copy(), meta, use_zarr_fill_value_as_mask=flag)
        except (
            Exception
        ):  # noqa: BLE001 - an array xarray refuses has no mask to compare
            continue
        want = np.isnan(want) if want.dtype.kind == "f" else np.zeros(raw.shape, bool)
        for got in (
            missing_mask(raw.copy(), meta, use_zarr_fill_value_as_mask=flag),
            cf_unpack(raw.copy(), meta, use_zarr_fill_value_as_mask=flag)[1],
        ):
            got = np.zeros(raw.shape, bool) if got is None else np.asarray(got)
            assert list(got[data]) == list(want[data]), (dtype, fill, flag, attrs)


def test_a_coordinate_with_only_units_and_a_nan_fill_decodes_without_xarray(era5_v2):
    meta = _array_meta(era5_v2, "<f4", "NaN", {"units": "degrees_east"})
    code = (
        "import sys, json\n"
        "import numpy as np\n"
        "from databricks.labs.gbx.zarr._meta import cf_decode, parse_v2\n"
        f"za = json.loads({json.dumps(json.loads((era5_v2 / 't2m' / '.zarray').read_text()))!r})\n"
        "za.update(dtype='<f4', fill_value='NaN', shape=[6], chunks=[6])\n"
        "meta = parse_v2('v', za, {'units': 'degrees_east'})\n"
        "raw = np.array([1, 2, np.nan, 4, 5, 6], dtype='<f4')\n"
        "out = cf_decode(raw, meta)\n"
        "assert out.dtype == raw.dtype and out.tobytes() == raw.tobytes()\n"
        "bad = [m for m in ('xarray', 'pandas') if m in sys.modules]\n"
        "assert not bad, bad\n"
    )
    assert meta.attrs == {"units": "degrees_east"}
    _no_xarray(code)


# --- the numpy time path against xarray, at its edges (since 0.6.2) -------------------------
#
# The fast path must give what xarray gives, or leave the array to xarray: each case below runs
# decode_coord as shipped and again with the fast path switched off, and the two must agree
# (the values, or the refusal).


from databricks.labs.gbx.zarr._meta import (  # noqa: E402 - the shipped function, before any test patches it
    _decode_integer_times as _REAL_DECODE_INTEGER_TIMES,
)


def _both_ways(monkeypatch, values, meta, flag=None):
    """``(as shipped, by xarray, whether the numpy path decoded it)`` for ``decode_coord``."""
    from databricks.labs.gbx.zarr import _meta

    def run():
        try:
            return decode_coord(values, meta, use_zarr_fill_value_as_mask=flag)
        except Exception as e:  # noqa: BLE001 - a refusal is part of the comparison
            return type(e), str(e)

    real, took = _REAL_DECODE_INTEGER_TIMES, []

    def spy(v, u):
        out = real(v, u)
        took.append(out is not None)
        return out

    monkeypatch.setattr(_meta, "_decode_integer_times", spy)
    got = run()
    monkeypatch.setattr(_meta, "_decode_integer_times", lambda v, u: None)
    return got, run(), any(took)


def _same(got, want, case):
    if isinstance(want, tuple):
        assert got == want, case
    else:
        assert isinstance(got, np.ndarray) and got.dtype == want.dtype, case
        np.testing.assert_array_equal(got.view("i8"), want.view("i8"), err_msg=case)


# the unit strings of the cases below that the numpy path decodes; xarray decodes the rest
_NUMPY_UNITS = {
    "days since 1679-01-01",
    "seconds since 2261-12-31 23:59:59.999999999",
}


@pytest.mark.parametrize(
    "units",
    [
        "days since 1679-01-01",  # the first reference year the numpy path takes
        "days since 1678-12-31",  # just before it: xarray
        "seconds since 2261-12-31 23:59:59.999999999",  # the last, with nine fraction digits
        "days since 2262-01-01",
        "days since 1000-01-01",
        "hours since 2000-01-01 00:00:0.0",  # not zero-padded
        "days since 2000-1-1",
        "hours since 2000-01-01T00:00:00Z",
        "hours since 2000-01-01 00:00:00+05:00",
        "hours since 2000-01-01 00:00:00 UTC",
        "months since 2000-01-01",
        "years since 2000-01-01",
        "Hours since 2000-01-01",
        "hour since 2000-01-01",
        " hours since 2000-01-01",
        "hours since 2001-02-29",  # not a date
    ],
)
@pytest.mark.parametrize("dtype", ["<i8", "<u8", "<i4"])
def test_edge_units_decode_as_xarray_decodes_them(
    era5_v3_sharded, monkeypatch, units, dtype
):
    meta = _time_meta(era5_v3_sharded, units=units)
    info = np.iinfo(np.dtype(dtype))
    for raw in ([0, 1, 365], [info.max], [info.max // 2, 3]):
        values = np.array(raw, dtype=dtype)
        got, want, fast = _both_ways(monkeypatch, values, meta)
        _same(got, want, (units, dtype, raw))
        if raw == [0, 1, 365]:  # small values: only the unit's form decides the path
            assert fast is (units in _NUMPY_UNITS), (units, dtype)


@pytest.mark.parametrize(
    "calendar", ["standard", "Standard", "gregorian", "proleptic_gregorian"]
)
def test_the_standard_calendars_decode_as_xarray_does(
    era5_v3_sharded, monkeypatch, calendar
):
    meta = _time_meta(era5_v3_sharded, calendar=calendar)
    got, want, fast = _both_ways(monkeypatch, np.arange(5, dtype="<i8"), meta)
    _same(got, want, calendar)
    assert fast, calendar


@pytest.mark.parametrize(
    "calendar", ["noleap", "360_day", "julian", "all_leap", "none"]
)
def test_other_calendars_still_refuse(era5_v3_sharded, calendar):
    meta = _time_meta(era5_v3_sharded, calendar=calendar)
    with pytest.raises(ZarrUnsupported, match="calendar"):
        decode_coord(np.arange(5, dtype="<i8"), meta)


@pytest.mark.filterwarnings("ignore:variable .v. has:Warning")
@pytest.mark.parametrize(
    "attrs",
    [
        {"_FillValue": -1},
        {"_FillValue": 0},
        {"missing_value": -1},
        {"missing_value": [-1, 99]},
        {"_FillValue": -1, "missing_value": 99},
        {"_Unsigned": "true"},
        {"_Unsigned": "true", "_FillValue": -1},
        {"_Unsigned": "false"},
        {"scale_factor": 2},
        {"add_offset": 10},
    ],
)
@pytest.mark.parametrize("dtype", ["<i1", "<u1", "<i8", "<u8"])
@pytest.mark.parametrize("flag", [None, True, False])
def test_fills_and_reinterpretation_decode_as_xarray_does(
    era5_v3_sharded, monkeypatch, attrs, dtype, flag
):
    meta = _time_meta(era5_v3_sharded, units="hours since 2021-08-26", **attrs)
    info = np.iinfo(np.dtype(dtype))
    raw = [v for v in (0, 1, 5, 99, info.max, info.min) if info.min <= v <= info.max]
    values = np.array(raw, dtype=dtype)
    got, want, _ = _both_ways(monkeypatch, values, meta, flag)
    _same(got, want, (attrs, dtype, flag))
    # small values with the same attributes: the numpy path takes them (a scale or offset goes through
    # cf_decode first, and whether that leaves integers is xarray's: only the result is compared)
    small = np.array([0, 1, 5, 99], dtype=dtype)
    got, want, fast = _both_ways(monkeypatch, small, meta, flag)
    _same(got, want, (attrs, dtype, flag, "small"))
    if not {"scale_factor", "add_offset"} & set(attrs):
        assert fast, (attrs, dtype)


# A block's fill is one cell holding the array's fill_value. Where CF masking alone turns that cell missing, the
# read says NaN without importing xarray and pandas (``fill_decodes_missing``); it must be what xarray says.
@pytest.mark.filterwarnings("ignore:variable .v. has:Warning")
@pytest.mark.parametrize("dtype,fill", _CF_DTYPE_FILLS)
@pytest.mark.parametrize("flag", [None, True, False])
def test_a_fill_that_decodes_missing_is_what_xarray_decodes(era5_v2, dtype, fill, flag):
    import math

    from databricks.labs.gbx.zarr import _read
    from databricks.labs.gbx.zarr._meta import _cf_decode_xarray, fill_decodes_missing

    extra = [{"_FillValue": fill}] if isinstance(fill, float) else []
    for attrs in [
        *_CF_ATTRS,
        {"_FillValue": 0},
        {"_FillValue": 0.0, "units": "K"},
        *extra,
    ]:
        meta = _array_meta(era5_v2, dtype, fill, dict(attrs))
        if not fill_decodes_missing(meta, flag):
            continue
        probe = np.full((1,), meta.fill_value, dtype=np.dtype(meta.dtype))
        want = _cf_decode_xarray(probe, meta, use_zarr_fill_value_as_mask=flag)[0]
        assert np.isnan(want), (dtype, fill, flag, attrs, want)
        assert _read._fill_text(math.nan) == _read._fill_text(want)


def test_a_v2_numeric_fill_with_no_other_cf_attribute_decodes_missing(era5_v2):
    from databricks.labs.gbx.zarr._meta import fill_decodes_missing

    assert fill_decodes_missing(_array_meta(era5_v2, "<f4", 0, {}), None)
    assert fill_decodes_missing(_array_meta(era5_v2, "<i2", -999, {"units": "K"}), None)
    assert not fill_decodes_missing(
        _array_meta(era5_v2, "<f4", 0, {}), False
    )  # no mask
    assert not fill_decodes_missing(_array_meta(era5_v2, "<f4", "NaN", {}), None)
    assert not fill_decodes_missing(
        _array_meta(era5_v2, "<f4", 0, {"scale_factor": 0.5}), None
    )
    assert not fill_decodes_missing(
        _array_meta(era5_v2, "<f4", 0, {"_FillValue": -1.0}), False
    )
