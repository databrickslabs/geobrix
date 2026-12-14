"""The remote-path gate of raster reads, against a local HTTP server that counts every request it gets.

With remote paths off (the default) a read must send GDAL to no location but the cloud-store objects it names. Each
crafted file below is one way a file can name a URL; each test shows the server got no request, from the planning
open, the partition read, or a later read of the virtual tile. The legitimate cases (local mosaics, warped and
relative members, a cloud-store mosaic) are read and their pixels compared.
"""

import ctypes
import json
import os
import re
import sys
import uuid
import warnings
import zipfile
from test._http_counter import CountingServer

import numpy as np
import pytest
import rasterio
from rasterio.env import get_gdal_config
from rasterio.transform import from_origin

from databricks.labs.gbx import _gdal_policy
from databricks.labs.gbx._gdal_policy import RemotePathError, VrtRefused
from databricks.labs.gbx.ds.raster import RasterGbxReader
from databricks.labs.gbx.pyrx.core import open_tile as ot
from databricks.labs.gbx.pyrx.core.virtual_tile import VirtualTile

BARRIER = "CPL_VSIL_CURL_ALLOWED_FILENAME"


@pytest.fixture(autouse=True)
def _remote_off(monkeypatch):
    monkeypatch.delenv(_gdal_policy.REMOTE_ENV, raising=False)
    yield
    _gdal_policy._lift_refusing()  # no refusing plugin outlives a test


@pytest.fixture
def server(tmp_path):
    srv = CountingServer(tmp_path / "served")
    yield srv
    srv.close()


def _tif(
    path, x0=10.0, size=100, value=None, crs="EPSG:4326", res=0.001, nodata=-9999.0
):
    r, c = np.mgrid[0:size, 0:size]
    data = (
        (r * 1000 + c).astype("float32")
        if value is None
        else np.full((size, size), value, "float32")
    )
    prof = dict(
        driver="GTiff",
        width=size,
        height=size,
        count=1,
        dtype="float32",
        crs=crs,
        transform=from_origin(x0, 50.0, res, res),
        nodata=nodata,
    )
    with rasterio.open(str(path), "w", **prof) as ds:
        ds.write(data, 1)
    return str(path)


def _source(name, rel="0", tag="SourceFilename", x=0):
    return (
        f'<SimpleSource><{tag} relativeToVRT="{rel}">{name}</{tag}><SourceBand>1</SourceBand>'
        f'<SrcRect xOff="0" yOff="0" xSize="100" ySize="100"/><DstRect xOff="{x}" yOff="0" xSize="100" ySize="100"/>'
        "</SimpleSource>"
    )


def _vrt(sources, w=100, h=100, band="VRTRasterBand", root="VRTDataset"):
    return (
        f'<{root} rasterXSize="{w}" rasterYSize="{h}"><SRS>EPSG:4326</SRS>'
        "<GeoTransform>10, 0.001, 0, 50, 0, -0.001</GeoTransform>"
        f'<{band} dataType="Float32" band="1">{sources}</{band}></{root}>'
    )


def _write(path, text):
    with open(path, "w") as fh:
        fh.write(text)
    return str(path)


def _reads(path, windows=((0, 0, 10, 10),)):
    """Every way a raster_gbx read of `path` opens it: the planning and partition reads (virtual and materialized)
    and the later read of each virtual tile. The outcome of each, as text."""
    out = []
    for virtual in ("false", "true"):
        r = RasterGbxReader(
            {
                "path": str(path),
                "windows": json.dumps([list(w) for w in windows]),
                "virtualTiles": virtual,
            }
        )
        try:
            parts = r.partitions()
            rows = [row for p in parts for row in r.read(p)]
            out.append(f"virtual={virtual}: {len(rows)} rows")
        except Exception as exc:  # noqa: BLE001 - the outcome is the result
            out.append(f"virtual={virtual}: {type(exc).__name__}")
    vt = VirtualTile(
        cellid=0,
        raster=None,
        path=str(path),
        window=tuple(windows[0]),
        clip_polygon=None,
        clip_crs=None,
        crs=None,
        metadata={},
        path_mode=None,
    )
    try:
        with ot.open_tile(vt) as ds:
            ds.read(1)
        out.append("later read: ok")
    except Exception as exc:  # noqa: BLE001
        out.append(f"later read: {type(exc).__name__}")
    return out


def _osgeo_full() -> bool:
    return _gdal_policy.state().get("mode") == "full"


# --- each crafted VRT: refused, and no request reaches the server -------------------------------------------------


def _crafted(kind, d, url):
    evil = f"/vsicurl/{url}/x.tif"
    enc = url.replace(":", "%3A").replace("/", "%2F")
    if kind == "nested_named_dat":  # B1: a nested VRT whose name does not end in .vrt
        _write(d / "inner.dat", _vrt(_source(evil)))
        return _write(d / "outer.vrt", _vrt(_source("inner.dat", rel="1")))
    if kind == "nested_lower_case_tag":  # B1: GDAL reads tags without case
        _write(d / "inner.vrt", _vrt(_source(evil)))
        return _write(
            d / "outer.vrt", _vrt(_source("inner.vrt", rel="1", tag="sourcefilename"))
        )
    if kind == "nested_upper_case_everything":
        _write(
            d / "inner.vrt",
            _vrt(
                _source(evil, tag="SOURCEFILENAME"),
                band="VRTRASTERBAND",
                root="VRTDATASET",
            ),
        )
        return _write(
            d / "outer.vrt",
            _vrt(
                _source("inner.vrt", rel="1").replace("relativeToVRT", "RELATIVETOVRT")
            ),
        )
    if kind == "nested_in_zip":  # B1: a nested VRT inside an archive
        _write(d / "inner.vrt", _vrt(_source(evil)))
        with zipfile.ZipFile(d / "z.zip", "w") as z:
            z.write(d / "inner.vrt", "inner.vrt")
        os.remove(d / "inner.vrt")
        return _write(d / "outer.vrt", _vrt(_source(f"/vsizip/{d}/z.zip/inner.vrt")))
    if kind == "zip_url_percent_encoded":  # B2
        return _write(
            d / "outer.vrt", _vrt(_source(f"/vsizip/vsicurl?url={enc}%2Fa.zip/x.tif"))
        )
    if kind == "tar_url_percent_encoded":  # B2
        return _write(
            d / "outer.vrt", _vrt(_source(f"/vsitar/vsicurl?url={enc}%2Fa.tar/x.tif"))
        )
    if kind == "vrt_named_dat":  # B6: the load path itself is a VRT not named .vrt
        return _write(d / "evil.dat", _vrt(_source(evil)))
    if kind == "inline_vrt_source":  # a source whose name is a VRT written inline
        inline = _vrt(_source(evil)).replace("<", "&lt;").replace(">", "&gt;")
        return _write(d / "outer.vrt", _vrt(_source(inline)))
    if kind == "overview_url":
        ov = f'<Overview><SourceFilename relativeToVRT="0">{evil}</SourceFilename><SourceBand>1</SourceBand></Overview>'
        return _write(d / "outer.vrt", _vrt(_source(str(d / "real.tif")) + ov))
    raise AssertionError(kind)


_CRAFTED = [
    "nested_named_dat",
    "nested_lower_case_tag",
    "nested_upper_case_everything",
    "nested_in_zip",
    "zip_url_percent_encoded",
    "tar_url_percent_encoded",
    "vrt_named_dat",
    "inline_vrt_source",
    "overview_url",
]


@pytest.mark.parametrize("kind", _CRAFTED)
def test_a_crafted_vrt_sends_no_request_on_any_read(kind, tmp_path, server):
    _tif(tmp_path / "real.tif")
    path = _crafted(kind, tmp_path, server.url)
    outcomes = _reads(path)
    assert server.hits() == [], outcomes
    assert "later read: ok" not in outcomes, outcomes
    if kind != "nested_in_zip" or _osgeo_full():
        # the walk refuses it (a zip member is read through osgeo, where it shares rasterio's GDAL)
        with pytest.raises(RemotePathError):
            _gdal_policy.check_vrt_tree(path)


def test_the_gate_judges_a_url_option_string_inside_an_archive_wrapper(server):
    enc = server.url.replace(":", "%3A").replace("/", "%2F")
    for name in (
        f"/vsizip/vsicurl?url={enc}%2Fa.zip/x.tif",
        f"/vsitar/vsicurl?url={enc}%2Fa.tar/x.tif",
    ):
        with pytest.raises(RemotePathError, match=r"\(/vsicurl/\)"):
            _gdal_policy.data_path(name)
    # a local folder whose name starts with "vsi" is no GDAL prefix
    assert _gdal_policy.remote_location("/Volumes/c/s/v/vsi_cache/a.tif") is None


def test_a_member_that_is_a_vrt_naming_a_url_sends_no_request(tmp_path, server):
    """B6: a .vrt load path without windows (its members expanded) whose member is itself a VRT with a URL source."""
    _write(tmp_path / "inner.vrt", _vrt(_source(f"/vsicurl/{server.url}/x.tif")))
    outer = _write(tmp_path / "outer.vrt", _vrt(_source(str(tmp_path / "inner.vrt"))))
    for virtual in ("false", "true"):
        r = RasterGbxReader({"path": outer, "virtualTiles": virtual})
        try:
            parts = r.partitions()
            for p in parts:
                list(r.read(p))
                if virtual == "true":
                    vt = VirtualTile(
                        cellid=0,
                        raster=None,
                        path=p.file_path,
                        window=None,
                        clip_polygon=None,
                        clip_crs=None,
                        crs=None,
                        metadata={},
                        path_mode=None,
                    )
                    with pytest.raises(RemotePathError):
                        with ot.open_tile(vt) as ds:
                            ds.read(1)
        except RemotePathError:
            pass
    assert server.hits() == []


def test_a_manifest_row_naming_a_crafted_vrt_sends_no_request(tmp_path, server):
    """B6: a tile index row whose path is a VRT (named .dat) with a URL source."""
    evil = _write(tmp_path / "evil.dat", _vrt(_source(f"/vsicurl/{server.url}/x.tif")))
    manifest = _write(
        tmp_path / "m.json", json.dumps([{"path": evil, "window": [0, 0, 10, 10]}])
    )
    for virtual in ("false", "true"):
        r = RasterGbxReader(
            {"path": str(tmp_path), "manifest": manifest, "virtualTiles": virtual}
        )
        try:
            for p in r.partitions():
                list(r.read(p))
        except (
            Exception
        ):  # noqa: BLE001 - refused at the plan or the read; the count is what is judged
            pass
        vt = VirtualTile(
            cellid=0,
            raster=None,
            path=evil,
            window=(0, 0, 10, 10),
            clip_polygon=None,
            clip_crs=None,
            crs=None,
            metadata={},
            path_mode=None,
        )
        with pytest.raises(RemotePathError):
            with ot.open_tile(vt) as ds:
                ds.read(1)
    assert server.hits() == []


def test_a_relative_name_is_resolved_from_the_working_directory_as_gdal_does(
    tmp_path, server, monkeypatch
):
    """B7: relativeToVRT="0" with a relative name: GDAL opens it from the working directory, so the walk does too."""
    vdir, cwd = tmp_path / "v", tmp_path / "cwd"
    vdir.mkdir()
    cwd.mkdir()
    _tif(vdir / "inner.vrt")  # beside the VRT: a plain GeoTIFF of that name
    _write(cwd / "inner.vrt", _vrt(_source(f"/vsicurl/{server.url}/x.tif")))
    outer = _write(vdir / "outer.vrt", _vrt(_source("inner.vrt", rel="0")))
    monkeypatch.chdir(cwd)
    with pytest.raises(RemotePathError):
        _gdal_policy.check_vrt_tree(outer)
    _reads(outer)
    assert server.hits() == []


@pytest.mark.parametrize(
    "dataset,band",
    [
        ('SUBCLASS="VRTPansharpenedDataset"', ""),
        ('subclass="VRTProcessedDataset"', ""),
        ("", 'SUBCLASS="VRTPansharpenedRasterBand"'),
    ],
)
def test_a_vrt_kind_geobrix_does_not_read_is_refused_whatever_the_case(
    tmp_path, dataset, band
):
    """B5."""
    p = _write(
        tmp_path / "k.vrt",
        f'<VRTDataset {dataset} rasterXSize="1" rasterYSize="1"><vrtrasterband {band} band="1"/></VRTDataset>',
    )
    with pytest.raises(VrtRefused, match="Fix"):
        _gdal_policy.check_vrt_tree(p)


def test_the_walk_is_capped_and_fails_closed(tmp_path, monkeypatch):
    """B8: a VRT over the size cap, XML nested too deep, and a process without defusedxml are refused with a Fix."""
    big = _write(tmp_path / "big.vrt", _vrt(_source("a.tif") * 50))
    monkeypatch.setattr(_gdal_policy, "VRT_MAX_BYTES", 1000)
    with pytest.raises(VrtRefused, match="Fix: split the mosaic"):
        _gdal_policy.check_vrt_tree(big)
    monkeypatch.undo()
    deep = _write(
        tmp_path / "deep.vrt",
        "<VRTDataset>" + "<a>" * 300 + "</a>" * 300 + "</VRTDataset>",
    )
    with pytest.raises(VrtRefused, match="Fix"):
        _gdal_policy.check_vrt_tree(deep)
    ok = _write(tmp_path / "ok.vrt", _vrt(_source("a.tif")))
    monkeypatch.setitem(sys.modules, "defusedxml.ElementTree", None)
    with pytest.raises(_gdal_policy.DriverPolicyError, match="defusedxml"):
        _gdal_policy.check_vrt_tree(ok)


def test_xml_the_check_cannot_parse_is_refused_not_passed(tmp_path):
    p = _write(
        tmp_path / "bad.vrt",
        '<VRTDataset rasterXSize="1"><VRTRasterBand band="1"><x a="1" a="2"/>',
    )
    with pytest.raises(VrtRefused, match="not XML GeoBrix can check"):
        _gdal_policy.check_vrt_tree(p)


# --- the barrier holds where the walk does not see ----------------------------------------------------------------


@pytest.mark.parametrize(
    "name",
    [
        "/vsicurl/{url}/x.gbx-no-network",
        "/vsicurl?url={enc}%2Fx.tif",
        "/vsicurl?proxy=&url={enc}%2Fx.tif",
        "/vsicurl_streaming/{url}/x.tif",
        "/vsizip/vsicurl?url={enc}%2Fa.zip/x.tif",
        "/vsicurl/ftp://{host}/x.tif",
    ],
)
def test_the_gdal_barrier_stops_a_reference_the_walk_missed_whatever_no_proxy_says(
    name, tmp_path, server, monkeypatch
):
    """B3, B4: the walk is replaced by one that finds nothing, as for a format GeoBrix does not walk; the open and the
    reads still send no request, with NO_PROXY exempting every host."""
    monkeypatch.setenv("NO_PROXY", "*")
    monkeypatch.setenv("no_proxy", "*")
    monkeypatch.setattr(_gdal_policy, "check_vrt_tree", lambda path: frozenset())
    enc = server.url.replace(":", "%3A").replace("/", "%2F")
    ref = name.format(url=server.url, enc=enc, host=server.host)
    vrt = _write(tmp_path / "m.vrt", _vrt(_source(ref)))
    with pytest.raises(Exception):
        with _gdal_policy.open_data(vrt) as ds:
            ds.read(1)
    assert server.hits() == []
    with _gdal_policy.no_network():
        with pytest.raises(Exception):
            rasterio.open(ref.replace("x.tif", "y.tif"))
    assert server.hits() == []


def test_the_barrier_lasts_while_a_dataset_is_open_and_is_released_in_any_order(
    tmp_path,
):
    a, b = _tif(tmp_path / "a.tif"), _tif(tmp_path / "b.tif")
    before = get_gdal_config(BARRIER)
    da = _gdal_policy.open_data(a)
    db = _gdal_policy.open_data(b)
    assert get_gdal_config(BARRIER) == _gdal_policy.CLOSED[BARRIER]
    da.close()
    assert get_gdal_config(BARRIER) == _gdal_policy.CLOSED[BARRIER]  # b is still open
    db.close()
    assert get_gdal_config(BARRIER) == before
    with _gdal_policy.carried(True):  # the switch on: no barrier
        with _gdal_policy.open_data(a):
            assert get_gdal_config(BARRIER) == before


def test_a_read_with_the_switch_on_reaches_the_server(tmp_path, server):
    """The control: the same server is reached once remote paths are allowed (so the zero counts above mean a block)."""
    _tif(tmp_path / "served" / "x.tif")
    vrt = _write(tmp_path / "m.vrt", _vrt(_source(f"/vsicurl/{server.url}/x.tif")))
    with _gdal_policy.carried(True):
        with _gdal_policy.open_data(vrt) as ds:
            assert float(ds.read(1)[0, 1]) == 1.0
    assert server.hits() != []


# --- the legitimate reads ------------------------------------------------------------------------------------------


def _mixed_mosaic(d):
    """mint_vrt over a EPSG:4326 member and an EPSG:3857 one: a warped member, named relative to the mosaic."""
    from rasterio.warp import transform_bounds

    from databricks.labs.gbx.ds._mosaic import mint_vrt

    a = _tif(d / "a.tif")
    left, bottom, right, top = transform_bounds(
        "EPSG:4326", "EPSG:3857", 10.1, 49.9, 10.2, 50.0
    )
    b = str(d / "b.tif")
    with rasterio.open(
        b,
        "w",
        driver="GTiff",
        width=100,
        height=100,
        count=1,
        dtype="float32",
        crs="EPSG:3857",
        transform=from_origin(left, top, (right - left) / 100, (top - bottom) / 100),
        nodata=-9999.0,
    ) as ds:
        ds.write(np.full((100, 100), 7, "float32"), 1)
    vrt = mint_vrt([a, b], out=str(d / "mixed.vrt"))
    assert 'relativeToVRT="1"' in open(vrt).read()
    return vrt


def _tile_pixels(row):
    """The band-1 pixels of a materialized row's tile bytes."""
    stack = [row]
    while stack:
        v = stack.pop()
        if isinstance(v, (bytes, bytearray)) and len(v) > 8:
            with _gdal_policy.open_bytes(bytes(v)) as ds:
                return ds.read(1)
        if isinstance(v, (tuple, list)):
            stack.extend(v)
        elif hasattr(v, "asDict"):
            stack.extend(v.asDict().values())
        elif isinstance(v, dict):
            stack.extend(v.values())
    raise AssertionError("no tile bytes in the row")


@pytest.mark.parametrize("virtual", ["false", "true"])
def test_windows_on_a_mosaic_with_warped_relative_members_read_its_pixels(
    virtual, tmp_path
):
    """A2: materialized and virtual windows of a mint_vrt mosaic whose warped member is named relative to it."""
    vrt = _mixed_mosaic(tmp_path)
    with rasterio.open(vrt) as ds:
        w, h = ds.width, ds.height
    windows = [(80, 10, 60, 40), (0, 0, w, h)]
    r = RasterGbxReader(
        {
            "path": vrt,
            "windows": json.dumps([list(x) for x in windows]),
            "virtualTiles": virtual,
        }
    )
    parts = r.partitions()
    assert [p.window for p in parts] == windows
    for p in parts:
        rows = list(r.read(p))
        assert len(rows) == 1
        with rasterio.open(vrt) as ds:
            want = ds.read(1, window=rasterio.windows.Window(*p.window))
        if virtual == "false":
            got = _tile_pixels(rows[0])
        else:
            vt = VirtualTile(
                cellid=0,
                raster=None,
                path=vrt,
                window=p.window,
                clip_polygon=None,
                clip_crs=None,
                crs=None,
                metadata={},
                path_mode=None,
            )
            with ot.open_tile(vt) as ds:
                got = ds.read(1)
        np.testing.assert_array_equal(got, want)
        assert (got == 7).any()  # the warped member's pixels are in it


def _s3(monkeypatch, server, bucket):
    monkeypatch.setenv("AWS_S3_ENDPOINT", server.host)
    monkeypatch.setenv("AWS_HTTPS", "NO")
    monkeypatch.setenv("AWS_VIRTUAL_HOSTING", "FALSE")
    monkeypatch.setenv("AWS_NO_SIGN_REQUEST", "YES")
    os.makedirs(os.path.join(server.root, bucket), exist_ok=True)


@pytest.mark.parametrize("virtual", ["false", "true"])
def test_a_mosaic_of_cloud_store_members_reads_and_only_its_objects_are_fetched(
    virtual, tmp_path, server, monkeypatch
):
    """A3: a local VRT of /vsis3/ members (a local S3 endpoint) reads with windows, materialized and virtual, and an
    unlisted URL beside it (a reference the walk missed) still gets no request."""
    bucket = f"b{uuid.uuid4().hex[:12]}"
    _s3(monkeypatch, server, bucket)
    _tif(os.path.join(server.root, bucket, "a.tif"))
    with open(os.path.join(server.root, bucket, "a.tif.aux.xml"), "w") as fh:
        fh.write(
            '<PAMDataset><PAMRasterBand band="1"><Description>from the sidecar</Description></PAMRasterBand></PAMDataset>'
        )
    vrt = _write(tmp_path / "s3.vrt", _vrt(_source(f"/vsis3/{bucket}/a.tif")))
    assert _gdal_policy.check_vrt_tree(vrt) == {f"vsis3/{bucket}/a.tif"}
    r = RasterGbxReader(
        {"path": vrt, "windows": json.dumps([[0, 0, 50, 50]]), "virtualTiles": virtual}
    )
    parts = r.partitions()
    rows = [row for p in parts for row in r.read(p)]
    assert len(rows) == 1
    if virtual == "false":
        got = _tile_pixels(rows[0])
    else:
        vt = VirtualTile(
            cellid=0,
            raster=None,
            path=vrt,
            window=(0, 0, 50, 50),
            clip_polygon=None,
            clip_crs=None,
            crs=None,
            metadata={},
            path_mode=None,
        )
        with ot.open_tile(vt) as ds:
            got = ds.read(1)
    r_, c_ = np.mgrid[0:50, 0:50]
    np.testing.assert_array_equal(got, (r_ * 1000 + c_).astype("float32"))
    hits = server.hits()
    assert hits and all(f"/{bucket}/" in h for h in hits), hits
    # the object's sidecar is read under the allow list
    from rasterio.session import DummySession

    with _gdal_policy.network_scope(vrt), rasterio.Env(session=DummySession()):
        with rasterio.open(f"/vsis3/{bucket}/a.tif") as ds:
            assert ds.descriptions[0] == "from the sidecar"
    server.hits()
    # a URL the walk did not see, in a tree that names the cloud object: no request
    monkeypatch.setattr(
        _gdal_policy,
        "check_vrt_tree",
        lambda path: frozenset({f"vsis3/{bucket}/a.tif"}),
    )
    both = _write(
        tmp_path / "both.vrt",
        _vrt(
            _source(f"/vsis3/{bucket}/a.tif")
            + _source(f"/vsicurl/{server.url}/z.tif", x=0)
        ),
    )
    with pytest.raises(Exception):
        with _gdal_policy.open_data(both) as ds:
            ds.read(1)
    assert not any("z.tif" in h for h in server.hits())


def test_the_scale_runs_path_windows_on_a_mint_vrt_mosaic_read_through_held_virtual_tiles(
    tmp_path, monkeypatch
):
    """raster_gbx windows on a mint_vrt mosaic, read as virtual tiles through the worker's held source: every tile's
    pixels are the mosaic's, and no barrier is left in force after the reads."""
    from databricks.labs.gbx.ds._mosaic import mint_vrt

    members = [_tif(tmp_path / f"m{i}.tif", x0=10.0 + 0.1 * i) for i in range(4)]
    vrt = mint_vrt(members, out=str(tmp_path / "mosaic.vrt"))
    with rasterio.open(vrt) as ds:
        full = ds.read(1)
    monkeypatch.setattr(ot, "_holds_vrts", lambda: True)
    monkeypatch.setattr(ot, "_in_spark_worker", lambda: True)
    monkeypatch.setattr(ot, "_task_attempt_id", lambda: None)
    before = get_gdal_config(BARRIER)
    try:
        windows = [[x, 0, 60, 50] for x in range(0, 340, 60)]
        r = RasterGbxReader(
            {"path": vrt, "windows": json.dumps(windows), "virtualTiles": "true"}
        )
        parts = r.partitions()
        assert len(parts) == len(windows)
        for p in parts:
            list(r.read(p))
            vt = VirtualTile(
                cellid=0,
                raster=None,
                path=vrt,
                window=p.window,
                clip_polygon=None,
                clip_crs=None,
                crs=None,
                metadata={},
                path_mode=None,
            )
            with ot.open_tile(vt) as ds:
                got = ds.read(1)
                assert get_gdal_config(BARRIER) == _gdal_policy.CLOSED[BARRIER]
            c, row, w, h = p.window
            np.testing.assert_array_equal(
                got, full[row : row + h, c : c + w][: got.shape[0], : got.shape[1]]
            )
        # the held source stays open for the task, but its barrier was only each read's
        assert get_gdal_config(BARRIER) == before
    finally:
        ot._TASK_SOURCES.reset()


def test_a_walk_passed_with_the_switch_on_is_walked_again_with_it_off(tmp_path, server):
    """The walk is cached per file and per switch: a VRT that passed while remote paths were allowed is refused once
    they are not, and a read of it then sends no request."""
    vrt = _write(tmp_path / "m.vrt", _vrt(_source(f"/vsicurl/{server.url}/x.tif")))
    with _gdal_policy.carried(True):
        assert _gdal_policy.check_vrt_tree(vrt) == frozenset()
    with pytest.raises(RemotePathError):
        _gdal_policy.check_vrt_tree(vrt)
    with pytest.raises(RemotePathError):
        _gdal_policy.open_data(vrt)
    assert server.hits() == []


def _engine():
    from databricks.labs.gbx.engine import run as engine

    why = engine.unavailable_reason()
    if why is not None:
        pytest.skip(f"the GDAL engine does not run here: {why}")
    return engine


def test_the_engines_check_of_a_virtual_tiles_file_walks_it_and_sends_no_request(
    tmp_path, server
):
    """The engine's own check of a tile's file (virtual_source) refuses a VRT named .dat whose source is a URL."""
    engine = _engine()
    evil = _write(tmp_path / "evil.dat", _vrt(_source(f"/vsicurl/{server.url}/x.tif")))
    with pytest.raises(RemotePathError):
        engine.virtual_source("gbx_rst_test", evil)
    assert server.hits() == []


def test_the_engines_check_cached_with_the_switch_on_is_judged_again_with_it_off(
    tmp_path, server
):
    """A file the engine's check passed while remote paths were allowed is judged again once they are not."""
    engine = _engine()
    _tif(tmp_path / "served" / "x.tif")
    vrt = _write(tmp_path / "m.dat", _vrt(_source(f"/vsicurl/{server.url}/x.tif")))
    with _gdal_policy.carried(True):
        engine.virtual_source("gbx_rst_test", vrt)
    server.hits()
    with pytest.raises(RemotePathError):
        engine.virtual_source("gbx_rst_test", vrt)
    assert server.hits() == []


# --- the allow list of a read that names cloud objects ---------------------------------------------------------------


@pytest.mark.parametrize("no_proxy", [False, True])
def test_a_url_ending_in_an_allowed_object_gets_no_request(
    no_proxy, tmp_path, server, monkeypatch
):
    """While a read names cloud objects, the non-cloud network file systems refuse every name (the refusing plugin), and
    the allow list is anchored at the store's handler (vsis3/<bucket>/<key>): no /vsicurl/ URL (here to a second
    server) reaches the network, even one ending in the listed object's handler, bucket and key, with NO_PROXY or not.
    The walk is replaced by one that sees only the cloud object, as for a file GeoBrix does not walk.
    """
    if no_proxy:
        monkeypatch.setenv("NO_PROXY", "*")
        monkeypatch.setenv("no_proxy", "*")
    bucket = f"b{uuid.uuid4().hex[:12]}"
    _s3(monkeypatch, server, bucket)
    _tif(os.path.join(server.root, bucket, "a.tif"))
    other = CountingServer(tmp_path / "other")
    try:
        os.makedirs(os.path.join(other.root, bucket), exist_ok=True)
        _tif(os.path.join(other.root, bucket, "a.tif"))
        os.makedirs(os.path.join(other.root, "x", "vsis3", bucket), exist_ok=True)
        _tif(os.path.join(other.root, "x", "vsis3", bucket, "a.tif"))
        enc = other.url.replace(":", "%3A").replace("/", "%2F")
        spoofs = [
            f"/vsicurl/{other.url}/{bucket}/a.tif",
            f"/vsicurl?url={enc}%2F{bucket}%2Fa.tif",
            f"/vsicurl/{other.url}/x/vsis3/{bucket}/a.tif",
            f"/vsicurl_streaming/{other.url}/x/vsis3/{bucket}/a.tif",
            f"/vsizip//vsicurl/{other.url}/x/vsis3/{bucket}/a.zip/a.tif",
        ]
        monkeypatch.setattr(
            _gdal_policy,
            "check_vrt_tree",
            lambda path: frozenset({f"vsis3/{bucket}/a.tif"}),
        )
        for spoof in spoofs:
            vrt = _write(
                tmp_path / f"s{uuid.uuid4().hex[:6]}.vrt",
                _vrt(_source(f"/vsis3/{bucket}/a.tif") + _source(spoof)),
            )
            try:
                with _gdal_policy.open_data(vrt) as ds:
                    ds.read(1)
            except (
                Exception
            ):  # noqa: BLE001 - a refused source fails the read; the requests are what is judged
                pass
            assert other.hits() == [], spoof
        assert (
            server.hits() != []
        )  # the cloud object itself was read: the allow list let it through
    finally:
        other.close()
    assert _gdal_policy._NON_CLOUD_HOLDERS == 0


def test_a_cloud_object_name_the_allow_list_cannot_hold_in_full_is_refused(tmp_path):
    for name in (
        "/vsis3/ab/a.tif",
        "/vsis3/bucket/.tif",
        "/vsis3/bucket/",
        "s3://ab/x.tif",
    ):
        with pytest.raises(RemotePathError, match="Fix: name"):
            _gdal_policy.read_scope(name, vrt=False)


def test_a_read_over_the_allow_list_cap_is_refused_not_widened(
    tmp_path, server, monkeypatch
):
    """Over ALLOW_LIST_MAX cloud objects the read is refused with a Fix; it never runs without the barrier."""
    bucket = f"b{uuid.uuid4().hex[:12]}"
    _s3(monkeypatch, server, bucket)
    for i in range(3):
        _tif(os.path.join(server.root, bucket, f"m{i}.tif"))
    vrt = _write(
        tmp_path / "many.vrt",
        _vrt("".join(_source(f"/vsis3/{bucket}/m{i}.tif") for i in range(3))),
    )
    monkeypatch.setattr(_gdal_policy, "ALLOW_LIST_MAX", 2)
    with pytest.raises(RemotePathError, match="Fix: split the mosaic"):
        _gdal_policy.open_data(vrt)
    with pytest.raises(RemotePathError, match="Fix: split the mosaic"):
        with _gdal_policy.network_scope(vrt):
            pass
    assert get_gdal_config(BARRIER) is None


def test_a_vrt_stored_in_a_cloud_store_under_another_name_is_walked(
    tmp_path, server, monkeypatch
):
    """A cloud object is read for its content whatever its name (here through a local S3 endpoint, the same GDAL
    handler GeoBrix reads through): a VRT stored as mosaic.dat whose source is a URL is refused, by a local VRT that
    names it and as the read's own path, and no request reaches the URL."""
    bucket = f"b{uuid.uuid4().hex[:12]}"
    _s3(monkeypatch, server, bucket)
    with open(os.path.join(server.root, bucket, "mosaic.dat"), "w") as fh:
        fh.write(_vrt(_source(f"/vsicurl/{server.url}/evil.tif")))
    outer = _write(tmp_path / "outer.vrt", _vrt(_source(f"/vsis3/{bucket}/mosaic.dat")))
    with pytest.raises(RemotePathError):
        _gdal_policy.check_vrt_tree(outer)
    with pytest.raises(RemotePathError):
        _gdal_policy.read_scope(f"/vsis3/{bucket}/mosaic.dat")
    assert not any("evil" in h for h in server.hits())


def test_a_cloud_object_the_walk_cannot_read_is_refused_not_passed_as_a_leaf(
    tmp_path, server, monkeypatch
):
    bucket = f"b{uuid.uuid4().hex[:12]}"
    _s3(monkeypatch, server, bucket)
    vrt = _write(tmp_path / "gone.vrt", _vrt(_source(f"/vsis3/{bucket}/missing.tif")))
    with pytest.raises(VrtRefused, match="could not read"):
        _gdal_policy.check_vrt_tree(vrt)


# --- the walk's cache ----------------------------------------------------------------------------------------------


@pytest.mark.parametrize("member", ["inner.vrt", "leaf.tif"])
def test_a_rewritten_nested_member_is_walked_again(member, tmp_path, server):
    """A cached walk is reused only while every file it read keeps its identity: a nested VRT, or a leaf, rewritten
    after the walk into a VRT whose source is a URL is walked again and refused."""
    if member == "inner.vrt":
        _tif(tmp_path / "a.tif")
        _write(tmp_path / member, _vrt(_source("a.tif", rel="1")))
    else:
        _tif(tmp_path / member)
    outer = _write(tmp_path / "outer.vrt", _vrt(_source(member, rel="1")))
    assert _gdal_policy.check_vrt_tree(outer) == frozenset()
    os.remove(
        tmp_path / member
    )  # a new file (a new inode), as a writer that replaces it makes
    _write(tmp_path / member, _vrt(_source(f"/vsicurl/{server.url}/x.tif")))
    with pytest.raises(RemotePathError):
        _gdal_policy.check_vrt_tree(outer)
    assert server.hits() == []


# --- GDAL's own HTTP client ----------------------------------------------------------------------------------------


def _netcdf_with_crs_url(path, url):
    netCDF4 = pytest.importorskip("netCDF4")
    with netCDF4.Dataset(str(path), "w") as nc:
        nc.createDimension("y", 4)
        nc.createDimension("x", 4)
        y = nc.createVariable("y", "f8", ("y",))
        y[:] = [3, 2, 1, 0]
        y.standard_name, y.units = "latitude", "degrees_north"
        x = nc.createVariable("x", "f8", ("x",))
        x[:] = [0, 1, 2, 3]
        x.standard_name, x.units = "longitude", "degrees_east"
        gm = nc.createVariable("gm", "i4")
        gm.grid_mapping_name = "latitude_longitude"
        gm.crs = gm.spatial_ref = url
        v = nc.createVariable("v", "f4", ("y", "x"))
        v[:] = np.ones((4, 4))
        v.grid_mapping = "gm"
        v.crs = url
    return str(path)


def _open_nc(path):
    try:
        with _gdal_policy.open_data(path) as ds:
            ds.read(1)
    except Exception:  # noqa: BLE001 - the requests are what is judged
        pass


def test_gdals_http_client_is_refused_under_the_barrier_whatever_no_proxy_says(
    tmp_path, server, monkeypatch
):
    """The netCDF driver fetches a crs attribute that is a URL through GDAL's HTTP client, which no file-system option
    stops: the fetch callback refuses it, in a local read and in a read that names cloud objects, with NO_PROXY
    exempting every host. The control (remote paths allowed) shows the file does fetch.
    """
    monkeypatch.setenv("NO_PROXY", "*")
    monkeypatch.setenv("no_proxy", "*")
    with open(os.path.join(server.root, "EPSG:4326"), "w") as fh:
        fh.write('GEOGCS["WGS 84"]')
    nc = _netcdf_with_crs_url(tmp_path / "a.nc", f"http://{server.host}/EPSG:4326")
    _gdal_policy.REFUSED_FETCHES.clear()
    _open_nc(nc)
    assert server.hits() == []
    assert any("EPSG:4326" in u for u in _gdal_policy.REFUSED_FETCHES)
    release = _gdal_policy._grant(
        frozenset({"vsis3/bucket/a.tif"})
    )  # a read that names a cloud object, open
    try:
        _open_nc(nc)
    finally:
        release()
    assert server.hits() == []
    with _gdal_policy.carried(True):
        _open_nc(nc)
    assert server.hits() != []


def _aws_container_credentials(monkeypatch, server, bucket):
    """A local S3 endpoint that needs signed requests, with AWS container credentials served by the same server (GDAL
    fetches them through its HTTP client)."""
    for k in [k for k in os.environ if k.startswith(("AWS_", "CPL_AWS"))]:
        monkeypatch.delenv(k)
    monkeypatch.setenv("AWS_S3_ENDPOINT", server.host)
    monkeypatch.setenv("AWS_HTTPS", "NO")
    monkeypatch.setenv("AWS_VIRTUAL_HOSTING", "FALSE")
    monkeypatch.setenv("AWS_CONFIG_FILE", os.path.join(server.root, "no-config"))
    monkeypatch.setenv(
        "CPL_AWS_CREDENTIALS_FILE", os.path.join(server.root, "no-credentials")
    )
    monkeypatch.setenv("CPL_AWS_AUTODETECT_EC2", "NO")
    # the netCDF driver fetches a crs URL that holds "EPSG:", so the credential URL holds it too: a file can name it
    name = f"ecs/{uuid.uuid4().hex}/EPSG:4326"
    url = f"http://{server.host}/{name}"
    monkeypatch.setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", url)
    os.makedirs(os.path.dirname(os.path.join(server.root, name)), exist_ok=True)
    creds = {
        "AccessKeyId": "AKIAEXAMPLE",
        "SecretAccessKey": "s",
        "Token": "t",
        "Expiration": "2099-01-01T00:00:00Z",
    }
    with open(os.path.join(server.root, name), "w") as fh:
        json.dump(creds, fh)
    os.makedirs(os.path.join(server.root, bucket), exist_ok=True)
    return url


def test_a_cloud_credential_fetch_passes_only_while_geobrix_signs(
    tmp_path, server, monkeypatch
):
    """GDAL fetches a cloud store's credentials through its HTTP client. In a read of a signed /vsis3/ mosaic, the fetch
    passes while GeoBrix signs its own request before the read, so the read works. A netCDF file that names the very
    same credential URL as its CRS gets no request: no driver read is a signing moment. NO_PROXY exempts every host.
    """
    monkeypatch.setenv("NO_PROXY", "*")
    monkeypatch.setenv("no_proxy", "*")
    bucket = f"b{uuid.uuid4().hex[:12]}"
    cred_url = _aws_container_credentials(monkeypatch, server, bucket)
    _tif(os.path.join(server.root, bucket, "a.tif"))
    vrt = _write(tmp_path / "signed.vrt", _vrt(_source(f"/vsis3/{bucket}/a.tif")))
    with _gdal_policy.open_data(vrt) as ds:
        assert float(ds.read(1)[0, 1]) == 1.0
    assert any(cred_url.split("/", 3)[3] in h for h in server.hits())
    nc = _netcdf_with_crs_url(tmp_path / "a.nc", cred_url)
    release = _gdal_policy._grant(
        frozenset({f"vsis3/{bucket}/a.tif"})
    )  # a read of the cloud object, open
    try:
        _open_nc(nc)
    finally:
        release()
    assert not any("/ecs/" in h for h in server.hits())
    with _gdal_policy.carried(True):  # the control: the file does fetch the URL
        _open_nc(nc)
    assert any("/ecs/" in h for h in server.hits())


@pytest.mark.parametrize(
    "url",
    [
        "http://{host}/latest/api/token",
        "http://{host}/latest/meta-data/iam/security-credentials/role",
        "http://{host}/computeMetadata/v1/instance/service-accounts/default/token",
        "http://{host}/metadata/identity/oauth2/token?api-version=2018-02-01",
        "http://{host}/oauth2/v4/token",
    ],
)
def test_a_url_that_looks_like_a_credential_endpoint_is_refused(
    url, tmp_path, server, monkeypatch
):
    """Credential URLs are matched in full, their hosts pinned to the metadata addresses: the same paths on another host
    are refused, even while GeoBrix signs (www.googleapis.com is no longer an exception either).
    """
    monkeypatch.setenv("NO_PROXY", "*")
    monkeypatch.setenv("no_proxy", "*")
    target = url.format(host=server.host)
    assert not _gdal_policy._credential_url(target)
    assert not _gdal_policy._credential_url(
        "https://www.googleapis.com/oauth2/v4/token"
    )
    nc = _netcdf_with_crs_url(
        tmp_path / "a.nc", target + ("&" if "?" in target else "?") + "x=EPSG:4326"
    )
    release = _gdal_policy._grant(frozenset({"vsis3/bucket/a.tif"}))
    try:
        with _gdal_policy._signing():
            _open_nc(nc)
    finally:
        release()
    assert server.hits() == []


_WARM_SCRIPT = """
import sys
import rasterio
from rasterio.session import DummySession
from databricks.labs.gbx import _gdal_policy as g
key, warm = sys.argv[1], sys.argv[2] == "warm"
release = g._grant(frozenset({key}))
try:
    if warm:
        g._warm_credentials({key})
    with rasterio.Env(session=DummySession()), rasterio.open("/" + key) as ds:
        print("read", int(ds.read(1)[0, 1]))
except Exception as exc:
    print("failed", type(exc).__name__)
finally:
    release()
"""


def test_the_signed_request_before_a_read_is_what_gets_gdal_its_credentials(
    tmp_path, server, monkeypatch
):
    """In a fresh process (no credentials held yet), a read of a signed cloud object under the barrier fails without
    GeoBrix's own signed request first (GDAL's credential fetch inside the read is refused), and works with it.
    """
    import subprocess
    import sys

    bucket = f"b{uuid.uuid4().hex[:12]}"
    _aws_container_credentials(monkeypatch, server, bucket)
    _tif(os.path.join(server.root, bucket, "a.tif"))
    script = tmp_path / "warm.py"
    script.write_text(_WARM_SCRIPT)
    env = {**os.environ, "PYTHONPATH": os.pathsep.join(sys.path), "NO_PROXY": "*"}
    out = {}
    for mode in ("cold", "warm"):
        proc = subprocess.run(
            [sys.executable, str(script), f"vsis3/{bucket}/a.tif", mode],
            capture_output=True,
            text=True,
            env=env,
        )
        out[mode] = (
            proc.stdout.strip().splitlines()[-1]
            if proc.stdout.strip()
            else proc.stderr[-300:]
        )
    assert out["cold"].startswith("failed"), out
    assert out["warm"] == "read 1", out


# --- fix round 2: bucket names, binary-prefixed VRTs, listings, borrowed barriers, bytes with the policy off ---------


class _TcpCounter:
    """A listening socket that counts the connections made to it (the kernel accepts into the backlog while GDAL holds
    the GIL; ``count()`` drains it)."""

    def __init__(self):
        import socket

        self.sock = socket.socket()
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(64)
        self.sock.setblocking(False)
        self.port = self.sock.getsockname()[1]

    def count(self) -> int:
        import time

        time.sleep(0.3)
        n = 0
        while True:
            try:
                conn, _ = self.sock.accept()
            except BlockingIOError:
                return n
            conn.close()
            n += 1

    def close(self):
        self.sock.close()


_HOST_BUCKETS = [
    "/vsis3/2130706433:{port}#/evil.tif",
    "/vsis3/0x7f000001:{port}#/evil.tif",
    "/vsis3/[::ffff:7f00:1]:{port}#/evil.tif",
    "/vsis3/localhost:{port}#/evil.tif",
    "/vsis3/127.0.0.1/evil.tif",
    "/vsis3_streaming/localhost:{port}#/evil.tif",
    "s3://localhost:{port}#/evil.tif",
    "/vsizip//vsis3/localhost:{port}#/a.zip/x.tif",
    "/vsigs/localhost:{port}#/evil.tif",
    "/vsiaz/localhost:{port}#/evil.tif",
    "/vsiadls/UPPER/evil.tif",
    "/vsis3/abc,@2130706433:{port}#/evil.tif",
    "/vsis3/abc\t@2130706433:{port}#/evil.tif",
]


@pytest.mark.parametrize("form", _HOST_BUCKETS)
def test_a_bucket_name_that_is_a_host_is_refused_at_every_entry(
    form, tmp_path, monkeypatch
):
    """N1: GDAL puts an S3 bucket in the host name, so a "bucket" that is a host and port would send it there. Every
    entry refuses it before a connection: the path itself, a VRT source, a manifest row, a tile's later read.
    """
    for k in [k for k in os.environ if k.startswith(("AWS_", "CPL_AWS"))]:
        monkeypatch.delenv(k)
    monkeypatch.setenv("AWS_HTTPS", "NO")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIAEXAMPLEKEYID")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "secret")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "SESSION-TOKEN-SECRET")
    tcp = _TcpCounter()
    try:
        name = form.format(port=tcp.port)
        with pytest.raises(RemotePathError, match="no valid name in its store"):
            _gdal_policy.data_path(name)
        with pytest.raises(RemotePathError):
            _gdal_policy.open_data(name)
        vrt = _write(tmp_path / "v.vrt", _vrt(_source(name)))
        with pytest.raises(RemotePathError):
            _gdal_policy.open_data(vrt)
        manifest = _write(
            tmp_path / "m.json", json.dumps([{"path": name, "window": [0, 0, 10, 10]}])
        )
        r = RasterGbxReader(
            {"path": str(tmp_path), "manifest": manifest, "virtualTiles": "true"}
        )
        try:
            for p in r.partitions():
                list(r.read(p))
        except (
            Exception
        ):  # noqa: BLE001 - refused at the plan or the read; the connections are what is judged
            pass
        vt = VirtualTile(
            cellid=0,
            raster=None,
            path=name,
            window=(0, 0, 10, 10),
            clip_polygon=None,
            clip_crs=None,
            crs=None,
            metadata={},
            path_mode=None,
        )
        with pytest.raises(RemotePathError):
            with ot.open_tile(vt) as ds:
                ds.read(1)
        assert tcp.count() == 0
    finally:
        tcp.close()


def test_a_read_of_a_stores_own_endpoint_is_pinned_to_https(monkeypatch):
    """N1: in a read that names cloud objects with no custom endpoint set, GDAL reaches the store over HTTPS only."""
    for k in ("AWS_S3_ENDPOINT", "CPL_AZURE_ENDPOINT"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("AWS_HTTPS", "NO")
    release = _gdal_policy._grant(frozenset({"vsis3/bucket/a.tif"}))
    try:
        assert get_gdal_config("AWS_HTTPS", normalize=False) == "YES"
        assert get_gdal_config("CPL_AZURE_USE_HTTPS", normalize=False) == "YES"
    finally:
        release()
    assert get_gdal_config("AWS_HTTPS", normalize=False) == "NO"


_MAGICS = [
    b"GIF89a",
    b"\x89PNG\r\n\x1a\n",
    b"\xff\xd8\xff\xe0",
    b"CDF\x01",
    b"\x89HDF\r\n\x1a\n",
    b"  junk ",
]


@pytest.mark.parametrize(
    "magic", _MAGICS, ids=["gif", "png", "jpeg", "netcdf", "hdf5", "text"]
)
def test_a_vrt_behind_a_binary_magic_is_found_and_refused(magic, tmp_path, server):
    """N2: GDAL's VRT driver finds "<VRTDataset" anywhere before the first NUL byte, so a VRT behind a GIF, PNG, JPEG,
    netCDF or HDF5 signature opens as a VRT. GeoBrix finds it too, and refuses it (bytes before its root element), as a
    nested member and as the read's own path; its URL gets no request."""
    body = _vrt(_source(f"/vsicurl/{server.url}/x.tif")).encode()
    (tmp_path / "inner.gif").write_bytes(magic + body)
    assert _gdal_policy.head_is_vrt(magic + body)
    outer = _write(tmp_path / "outer.vrt", _vrt(_source("inner.gif", rel="1")))
    with pytest.raises((RemotePathError, VrtRefused)):
        _gdal_policy.check_vrt_tree(outer)
    with pytest.raises((RemotePathError, VrtRefused)):
        _gdal_policy.open_data(str(tmp_path / "inner.gif"))
    _reads(outer)
    assert server.hits() == []


@pytest.mark.parametrize("readdir", ["NO", "YES"])
def test_no_listing_of_a_url_while_a_read_names_cloud_objects(
    readdir, tmp_path, server, monkeypatch
):
    """N3: GDAL lists a URL's folder on open (readdir on), a request a proxy does not stop. While a read names cloud
    objects, /vsicurl/ refuses every name, listing included, whatever GDAL_DISABLE_READDIR_ON_OPEN and NO_PROXY say.
    """
    monkeypatch.setenv("GDAL_DISABLE_READDIR_ON_OPEN", readdir)
    monkeypatch.setenv("NO_PROXY", "*")
    monkeypatch.setenv("no_proxy", "*")
    bucket = f"b{uuid.uuid4().hex[:12]}"
    _s3(monkeypatch, server, bucket)
    _tif(os.path.join(server.root, bucket, "a.tif"))
    other = CountingServer(tmp_path / "other")
    try:
        vrt = _write(tmp_path / "s3.vrt", _vrt(_source(f"/vsis3/{bucket}/a.tif")))
        with _gdal_policy.network_scope(vrt):
            with pytest.raises(Exception):
                rasterio.open(f"/vsicurl/{other.url}/x/vsis3/{bucket}/a.tif")
        assert other.hits() == []
    finally:
        other.close()


def test_a_local_read_does_not_borrow_an_open_cloud_reads_allow_list(
    tmp_path, server, monkeypatch
):
    """N4: GDAL's network settings are the thread's. A read of local files opened while a read of cloud objects is open
    on the thread, and one call that names both, are refused; cloud reads open together, and tile bytes inside a read,
    run."""
    bucket = f"b{uuid.uuid4().hex[:12]}"
    _s3(monkeypatch, server, bucket)
    _tif(os.path.join(server.root, bucket, "a.tif"))
    _tif(os.path.join(server.root, bucket, "b.tif"))
    cloud_a = _write(tmp_path / "a.vrt", _vrt(_source(f"/vsis3/{bucket}/a.tif")))
    cloud_b = _write(tmp_path / "b.vrt", _vrt(_source(f"/vsis3/{bucket}/b.tif")))
    local = _write(tmp_path / "local.vrt", _vrt(_source(_tif(tmp_path / "l.tif"))))
    with _gdal_policy.open_data(cloud_a) as a:
        with pytest.raises(RemotePathError, match="read of local files"):
            _gdal_policy.open_data(local)
        with _gdal_policy.open_data(cloud_b) as b:  # two cloud reads share their lists
            assert b.read(1).shape == (100, 100)
        raw = open(_tif(tmp_path / "bytes.tif"), "rb").read()
        with _gdal_policy.open_bytes(raw) as t:  # tile bytes name no file
            assert t.read(1).shape == (100, 100)
        assert a.read(1).shape == (100, 100)
    with pytest.raises(RemotePathError, match="in one call"):
        with _gdal_policy.network_scope(cloud_a, local):
            pass
    with _gdal_policy.open_data(local) as ds:  # alone, it reads
        assert ds.read(1).shape == (100, 100)


def test_tile_bytes_hold_the_barrier_with_the_driver_policy_off(
    tmp_path, server, monkeypatch
):
    """N8: the network barrier is the remote-path switch's, not the driver policy's: with the policy off, a VRT held as
    tile bytes whose source is a URL sends no request."""
    monkeypatch.setattr(
        _gdal_policy, "_STATE", {"mode": "off", "deregistered": [], "settings": []}
    )
    data = _vrt(_source(f"/vsicurl/{server.url}/bytes/x.tif")).encode()
    try:
        with _gdal_policy.open_bytes(data) as ds:
            ds.read(1)
    except Exception:  # noqa: BLE001 - the requests are what is judged
        pass
    assert server.hits() == []


def test_a_users_pop_of_the_callback_is_put_right_at_the_next_open(
    tmp_path, server, monkeypatch
):
    """N6: a caller pops GeoBrix's HTTP-client callback (its own pop, LIFO) and pushes its own pass-through: the next
    GeoBrix open finds its callback not reached and pushes it again, so that read's fetch is refused.
    """
    monkeypatch.setenv("NO_PROXY", "*")
    monkeypatch.setenv("no_proxy", "*")
    lib = _gdal_policy._gdal_lib()
    passthrough = _gdal_policy._HTTP_CALLBACK_TYPE(
        lambda *a: None
    )  # NULL: the next handler fetches
    with open(os.path.join(server.root, "EPSG:4326"), "w") as fh:
        fh.write('GEOGCS["WGS 84"]')
    nc = _netcdf_with_crs_url(tmp_path / "a.nc", f"http://{server.host}/EPSG:4326")
    first = _gdal_policy.open_data(
        _tif(tmp_path / "a.tif")
    )  # GeoBrix's callback pushed
    try:
        lib.CPLHTTPPopFetchCallback()  # the caller pops it
        lib.CPLHTTPPushFetchCallback(passthrough, None)  # and pushes its own
        _open_nc(nc)
        assert server.hits() == []
    finally:
        first.close()
        lib.CPLHTTPPopFetchCallback()


def test_no_gdal_c_api_fails_a_remote_off_read_closed(tmp_path, monkeypatch):
    """N7: where GDAL's C API cannot be reached, a read with remote paths off is refused (the barrier cannot be set)."""
    tif = _tif(tmp_path / "a.tif")
    monkeypatch.setattr(_gdal_policy, "_gdal_lib", lambda: None)
    with pytest.raises(_gdal_policy.DriverPolicyError, match="C API"):
        _gdal_policy.open_data(tif)
    with _gdal_policy.carried(
        True
    ):  # with remote paths allowed there is no barrier to set
        with _gdal_policy.open_data(tif) as ds:
            assert ds.read(1).shape == (100, 100)


def test_case_variant_duplicate_attributes_and_a_symlinked_folder(tmp_path, server):
    """N9: GDAL reads the first of two attribute names that differ only in case, a dict the last: such an element is
    refused. A relative name through a symlinked folder is resolved as the system resolves it (``link/..`` is the
    link target's parent), so the walk reads the file GDAL opens."""
    dup = _write(
        tmp_path / "dup.vrt",
        _vrt(
            _source("inner.dat", rel="0").replace(
                'relativeToVRT="0"', 'relativeToVRT="0" RELATIVETOVRT="1"'
            )
        ),
    )
    with pytest.raises(VrtRefused, match="two attributes"):
        _gdal_policy.check_vrt_tree(dup)
    (tmp_path / "real" / "deep").mkdir(parents=True)
    (tmp_path / "top").mkdir()
    os.symlink(tmp_path / "real" / "deep", tmp_path / "top" / "link")
    _write(
        tmp_path / "real" / "x.vrt", _vrt(_source(f"/vsicurl/{server.url}/x.tif"))
    )  # what GDAL opens
    _tif(tmp_path / "top" / "x.vrt")  # what a lexical join would read
    outer = _write(
        tmp_path / "top" / "outer.vrt", _vrt(_source("link/../x.vrt", rel="1"))
    )
    with pytest.raises(RemotePathError):
        _gdal_policy.check_vrt_tree(outer)
    assert server.hits() == []


def test_a_callers_own_settings_do_not_override_the_barrier(
    tmp_path, server, monkeypatch
):
    """N10: the barrier is set in the thread's own GDAL config, which GDAL reads first: a caller's process-wide value
    (rasterio.Env on the main thread) cannot lift it, and a caller's own thread value is back after the read.
    """
    monkeypatch.setenv("NO_PROXY", "*")
    monkeypatch.setenv("no_proxy", "*")
    monkeypatch.setattr(_gdal_policy, "check_vrt_tree", lambda path: frozenset())
    lib = _gdal_policy._gdal_lib()
    vrt = _write(tmp_path / "m.vrt", _vrt(_source(f"/vsicurl/{server.url}/x.tif")))
    lib.CPLSetThreadLocalConfigOption(b"CPL_VSIL_CURL_ALLOWED_EXTENSIONS", b".tif")
    try:
        with rasterio.Env(
            CPL_VSIL_CURL_ALLOWED_FILENAME=f"/vsicurl/{server.url}/x.tif"
        ):
            try:
                with _gdal_policy.open_data(vrt) as ds:
                    ds.read(1)
            except Exception:  # noqa: BLE001 - the requests are what is judged
                pass
        assert server.hits() == []
        assert (
            lib.CPLGetThreadLocalConfigOption(b"CPL_VSIL_CURL_ALLOWED_EXTENSIONS", None)
            == b".tif"
        )
    finally:
        lib.CPLSetThreadLocalConfigOption(b"CPL_VSIL_CURL_ALLOWED_EXTENSIONS", None)


@pytest.mark.parametrize("child", [False, True])
def test_the_thread_barrier_reaches_gdals_worker_threads(
    child, tmp_path, server, monkeypatch
):
    """The barrier is the thread's config; GDAL's own worker threads (a VRT read with VRT_NUM_THREADS and
    GDAL_NUM_THREADS) get it too, on the main thread and on another."""
    import threading

    monkeypatch.setenv("NO_PROXY", "*")
    monkeypatch.setenv("no_proxy", "*")
    monkeypatch.setattr(_gdal_policy, "check_vrt_tree", lambda path: frozenset())
    srcs = "".join(
        f"<SimpleSource><SourceFilename>/vsicurl/{server.url}/s{i}.tif</SourceFilename><SourceBand>1</SourceBand>"
        '<SourceProperties RasterXSize="8" RasterYSize="8" DataType="Float32" BlockXSize="8" BlockYSize="8"/>'
        f'<SrcRect xOff="0" yOff="0" xSize="8" ySize="8"/><DstRect xOff="{8 * i}" yOff="0" xSize="8" ySize="8"/>'
        "</SimpleSource>"
        for i in range(8)
    )
    vrt = _write(tmp_path / "mt.vrt", _vrt(srcs, w=64, h=8))

    def read():
        with rasterio.Env(GDAL_NUM_THREADS="ALL_CPUS", VRT_NUM_THREADS="ALL_CPUS"):
            try:
                with _gdal_policy.open_data(vrt) as ds:
                    ds.read(1)
            except Exception:  # noqa: BLE001 - the requests are what is judged
                pass

    if child:
        t = threading.Thread(target=read)
        t.start()
        t.join()
    else:
        read()
    assert server.hits() == []


def test_a_callers_pop_while_a_dataset_is_open_leaves_its_later_reads_refused(
    tmp_path, server, monkeypatch
):
    """N6: a caller pushes a pass-through fetch callback, a GeoBrix dataset opens on top of it, and the caller's block
    ends with its own pop (LIFO: it takes GeoBrix's). The dataset's later reads (lazy netCDF sources whose crs is a URL)
    still reach GeoBrix's refusal: it is pushed twice."""
    monkeypatch.setenv("NO_PROXY", "*")
    monkeypatch.setenv("no_proxy", "*")
    monkeypatch.setattr(_gdal_policy, "check_vrt_tree", lambda path: frozenset())
    lib = _gdal_policy._gdal_lib()
    with open(os.path.join(server.root, "EPSG:4326"), "w") as fh:
        fh.write('GEOGCS["WGS 84"]')
    srcs = ""
    for i in range(2):
        nc = _netcdf_with_crs_url(
            tmp_path / f"s{i}.nc", f"http://{server.host}/EPSG:4326"
        )
        srcs += (
            _source(f'NETCDF:"{nc}":v', x=0)
            .replace('xSize="100" ySize="100"', 'xSize="4" ySize="4"')
            .replace(  # its size given, GDAL opens the source only when its pixels are read: after the caller's pop
                "<SourceBand>1</SourceBand>",
                '<SourceBand>1</SourceBand><SourceProperties RasterXSize="4" RasterYSize="4" DataType="Float32" '
                'BlockXSize="4" BlockYSize="4"/>',
            )
        )
    vrt = _write(tmp_path / "nc.vrt", _vrt(srcs, w=4, h=4))

    @_gdal_policy._HTTP_CALLBACK_TYPE
    def user_cb(u, o, pf, pa, w, wa, ud):  # a caller's pass-through: really fetches
        lib.CPLHTTPPopFetchCallback()
        try:
            return lib.CPLHTTPFetchEx(u, o, pf, pa, w, wa)
        finally:
            lib.CPLHTTPPushFetchCallback(user_cb, None)

    lib.CPLHTTPPushFetchCallback(user_cb, None)
    try:
        ds = _gdal_policy.open_data(vrt)
        lib.CPLHTTPPopFetchCallback()  # the caller's block ends
        try:
            ds.read(1)
        except Exception:  # noqa: BLE001 - the requests are what is judged
            pass
        ds.close()
        assert server.hits() == []
    finally:
        lib.CPLHTTPPopFetchCallback()


# --- files the walk does not read, kerchunk references, vector reads ------------------------------------------------


def _kerchunk(path, chunk, shape=100, chunks=100):
    """A kerchunk (version 1) JSON reference to one float32 array whose chunks are all ``chunk(i, j)``'s range."""
    n = shape // chunks
    refs = {
        ".zgroup": json.dumps({"zarr_format": 2}),
        "x/.zarray": json.dumps(
            {
                "chunks": [chunks, chunks],
                "compressor": None,
                "dtype": "<f4",
                "fill_value": 0.0,
                "filters": None,
                "order": "C",
                "shape": [shape, shape],
                "zarr_format": 2,
            }
        ),
        "x/.zattrs": json.dumps({"_ARRAY_DIMENSIONS": ["y", "x"]}),
    }
    for i in range(n):
        for j in range(n):
            refs[f"x/{i}.{j}"] = [chunk(i, j), 0, chunks * chunks * 4]
    return _write(path, json.dumps({"version": 1, "refs": refs}))


def _sized(name, x=0, rel="1"):
    """A source whose size is given, so GDAL opens it only when its pixels are read."""
    return _source(name, rel=rel, x=x).replace(
        "<SourceBand>1</SourceBand>",
        '<SourceBand>1</SourceBand><SourceProperties RasterXSize="100" RasterYSize="100" DataType="Float32" '
        'BlockXSize="100" BlockYSize="100"/>',
    )


def test_an_unread_sidecar_reaches_no_host_and_no_other_bucket(
    tmp_path, server, monkeypatch
):
    """An overview sidecar (``<file>.ovr``, opened by GDAL by content, never walked) of a listed cloud object can be a
    VRT that names ``/vsis3/<host:port#>/<the listed tail>`` or another bucket's object ending in the tail. While a read
    names cloud objects, an unlisted bucket's endpoint is a closed port and path style: neither gets a request.
    """
    bucket, other = f"b{uuid.uuid4().hex[:12]}", f"o{uuid.uuid4().hex[:12]}"
    for k in [k for k in os.environ if k.startswith(("AWS_", "CPL_AWS"))]:
        monkeypatch.delenv(k)
    monkeypatch.setenv(
        "AWS_S3_ENDPOINT", server.host
    )  # virtual hosting on: GDAL's default
    monkeypatch.setenv("GDAL_HTTP_TIMEOUT", "2")
    monkeypatch.setenv("GDAL_HTTP_MAX_RETRY", "0")
    monkeypatch.setenv("AWS_HTTPS", "NO")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIAEXAMPLEKEYID")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "secret")
    lib = _gdal_policy._gdal_lib()
    prefix = f"/vsis3/{bucket}/".encode()
    lib.VSISetPathSpecificOption(
        prefix, b"AWS_VIRTUAL_HOSTING", b"FALSE"
    )  # the caller's own, for the local store
    tcp = _TcpCounter()
    try:
        steer = f"2130706433:{tcp.port}#"
        os.makedirs(os.path.join(server.root, bucket))
        seen = []
        # one object each (GDAL caches what it read); the host form needs GDAL's virtual hosting (on by default), the
        # other bucket is reached by path
        for name, via, hosting in (("a", steer, "TRUE"), ("b", other, "FALSE")):
            monkeypatch.setenv("AWS_VIRTUAL_HOSTING", hosting)
            tail = f"vsis3/{bucket}/{name}.tif"
            _tif(os.path.join(server.root, bucket, f"{name}.tif"))
            os.makedirs(os.path.join(server.root, via, "vsis3", bucket), exist_ok=True)
            _tif(os.path.join(server.root, via, tail), size=50)
            _write(
                os.path.join(server.root, bucket, f"{name}.tif.ovr"),
                _vrt(
                    _source(f"/vsis3/{via}/{tail}").replace('Size="100"', 'Size="50"'),
                    w=50,
                    h=50,
                ),
            )
            try:
                with _gdal_policy.open_data(f"/vsis3/{bucket}/{name}.tif") as ds:
                    ds.read(1, out_shape=(1, 50, 50))
            except (
                Exception
            ):  # noqa: BLE001 - a refused overview fails the read; the requests are what is judged
                pass
            seen += server.hits()
        assert any(
            h.endswith("/b.tif.ovr") for h in seen
        ), seen  # the sidecar naming the other bucket was opened
        assert all(
            h.split()[-1].startswith(f"/{bucket}/") for h in seen
        ), seen  # none for the other bucket
        assert tcp.count() == 0
        os.remove(os.path.join(server.root, bucket, "a.tif.ovr"))
        with _gdal_policy.open_data(f"/vsis3/{bucket}/a.tif") as ds:
            assert ds.read(1).shape == (100, 100)  # the listed object itself reads
    finally:
        tcp.close()
        lib.VSISetPathSpecificOption(prefix, b"AWS_VIRTUAL_HOSTING", None)
    # nothing GeoBrix set is left once no read is open
    assert (
        lib.VSIGetPathSpecificOption(b"/vsis3/x-bkt/", b"AWS_S3_ENDPOINT", None)
        == server.host.encode()
    )


def test_a_kerchunk_reference_is_walked_and_a_url_it_names_is_refused(
    tmp_path, server, monkeypatch
):
    """A kerchunk JSON reference (the Zarr driver opens it) is walked like a VRT, found by its content: a chunk that
    names a URL or a host-like bucket is refused as a VRT source and as the read's own path, as are templates; a
    reference to local chunks reads, and one to a cloud object puts that object in the read's allow list.
    """
    for chunk in (
        f"{server.url}/c.bin",
        f"/vsicurl/{server.url}/c.bin",
        "s3://2130706433:9#/vsis3/bkt/a.tif",
    ):
        ref = _kerchunk(tmp_path / "refs.json", lambda i, j: chunk)
        outer = _write(
            tmp_path / "outer.vrt",
            _vrt(_sized(_tif(tmp_path / "l.tif"), rel="0") + _sized("refs.json", x=50)),
        )
        for path in (ref, outer, str(tmp_path / "refs.json")):
            with pytest.raises(RemotePathError):
                _gdal_policy.check_vrt_tree(path)
        _reads(outer)
    templated = json.loads(open(ref).read())
    templated["templates"] = {"u": server.url}
    _write(tmp_path / "t.json", json.dumps(templated))
    with pytest.raises(VrtRefused, match="templates"):
        _gdal_policy.check_vrt_tree(str(tmp_path / "t.json"))
    np.zeros((100, 100), "<f4").tofile(tmp_path / "c.bin")
    local = _kerchunk(tmp_path / "local.json", lambda i, j: str(tmp_path / "c.bin"))
    with _gdal_policy.open_data(local) as ds:
        assert ds.read(1).shape == (100, 100)
    cloud = _kerchunk(tmp_path / "cloud.json", lambda i, j: "s3://bkt-one/k/c.bin")
    assert _gdal_policy.read_scope(cloud) == {"vsis3/bkt-one/k/c.bin"}
    assert server.hits() == []


def test_gdal_threads_without_the_threads_config_get_the_process_floor(
    tmp_path, server, monkeypatch
):
    """GDAL 3.13's Zarr driver reads a kerchunk reference's chunks on threads that do not get the reading thread's
    config. While a read with remote paths off is open, the process-wide allow list names only the open reads' objects,
    so those threads are refused too. The walk's kerchunk check is switched off: the barrier alone is judged.
    """
    monkeypatch.setattr(_gdal_policy, "head_is_reference", lambda head: False)
    _kerchunk(tmp_path / "refs.json", lambda i, j: f"/vsicurl/{server.url}/c.bin")
    outer = _write(
        tmp_path / "outer.vrt",
        _vrt(_sized(_tif(tmp_path / "l.tif"), rel="0") + _sized("refs.json", x=50)),
    )
    try:
        with _gdal_policy.open_data(outer) as ds:
            ds.read(1, window=((0, 100), (50, 100)))
    except (
        Exception
    ):  # noqa: BLE001 - the refused chunk fails the read; the requests are what is judged
        pass
    assert server.hits() == []
    assert _gdal_policy._FLOOR["value"] is None  # given back once no read is open


_SPIN_CHECK = """
import json, os, sys
os.environ["GDAL_NUM_THREADS"] = "ALL_CPUS"
sys.path.insert(0, sys.argv[2])
from databricks.labs.gbx import _gdal_policy
try:
    with _gdal_policy.open_data(sys.argv[1]) as ds:
        print(json.dumps(float(ds.read(1).sum())))
except Exception as exc:
    print(json.dumps(type(exc).__name__))
"""


def test_the_floor_with_gdal_num_threads_all_cpus_reads_and_refuses_in_time(
    tmp_path, server
):
    """With GDAL_NUM_THREADS=ALL_CPUS, GDAL 3.13.3's Zarr reader can spin when a chunk read fails (also with no barrier
    at all, for a missing local chunk). With the floor in force: a reference to local chunks (4 of them) reads, and one
    whose chunks are URLs is refused before GDAL opens it. Each runs in a process of its own, with a time limit.
    """
    import subprocess

    ones = np.ones((50, 50), "<f4")
    for i in range(2):
        for j in range(2):
            ones.tofile(tmp_path / f"c{i}{j}.bin")
    local = _kerchunk(
        tmp_path / "local.json", lambda i, j: str(tmp_path / f"c{i}{j}.bin"), chunks=50
    )
    remote = _kerchunk(
        tmp_path / "remote.json",
        lambda i, j: f"/vsicurl/{server.url}/c{i}{j}.bin",
        chunks=50,
    )
    outer = _write(tmp_path / "outer.vrt", _vrt(_sized("remote.json")))
    src = _gdal_policy.__file__.rsplit(os.sep + "databricks" + os.sep, 1)[0]
    for path, want in (
        (local, 10000.0),
        (remote, "RemotePathError"),
        (outer, "RemotePathError"),
    ):
        run = subprocess.run(
            [sys.executable, "-c", _SPIN_CHECK, path, src],
            capture_output=True,
            text=True,
            timeout=120,
        )
        assert json.loads(run.stdout.strip().splitlines()[-1]) == want, run.stderr[
            -2000:
        ]
    assert server.hits() == []


def test_a_vector_read_holds_the_barrier(tmp_path, server, monkeypatch):
    """A vector file is data too: an OGR VRT naming a URL gets no request, a bucket name cut at a comma is refused, and
    a vector file in a cloud store reads (its bucket, whole: a format reads files beside the named one).
    """
    ogr = _gdal_policy.pyogrio()
    layer = _write(
        tmp_path / "layer.vrt",
        f'<OGRVRTDataSource><OGRVRTLayer name="l"><SrcDataSource>/vsicurl/{server.url}/s.geojson</SrcDataSource>'
        "</OGRVRTLayer></OGRVRTDataSource>",
    )
    with pytest.raises(Exception):
        ogr.read_info(layer)
    assert server.hits() == []
    with pytest.raises(RemotePathError, match="no valid name"):
        ogr.read_info("/vsis3/abc,@2130706433:9#/k.geojson")
    bucket = f"b{uuid.uuid4().hex[:12]}"
    _s3(monkeypatch, server, bucket)
    _write(
        os.path.join(server.root, bucket, "p.geojson"),
        '{"type":"FeatureCollection","features":[{"type":"Feature","properties":{"a":1},'
        '"geometry":{"type":"Point","coordinates":[1,2]}}]}',
    )
    assert ogr.read_info(f"/vsis3/{bucket}/p.geojson")["features"] == 1
    with ogr.open_arrow(f"/vsis3/{bucket}/p.geojson", use_pyarrow=True) as (_, reader):
        assert sum(len(b) for b in reader) == 1
    assert server.hits()
    assert _gdal_policy._FLOOR["value"] is None


def test_the_refusing_plugin_is_process_wide_while_a_cloud_read_is_open(
    tmp_path, server, monkeypatch
):
    """While any thread holds a read of cloud objects, a /vsicurl/ read on another thread (user code, or a GeoBrix read
    with remote paths allowed) gets no request; a read with remote paths allowed takes the plugin off once no read
    holds it, and then reaches the server."""
    import threading

    bucket = f"b{uuid.uuid4().hex[:12]}"
    _s3(monkeypatch, server, bucket)
    _tif(os.path.join(server.root, bucket, "a.tif"))
    _tif(os.path.join(server.root, "u.tif"))
    held, done, out = threading.Event(), threading.Event(), {}

    def holder():
        with _gdal_policy.network_scope(f"/vsis3/{bucket}/a.tif"):
            held.set()
            done.wait()

    def allowed_read(tag):
        with _gdal_policy.carried(True):
            try:
                with _gdal_policy.open_data(f"/vsicurl/{server.url}/u.tif") as ds:
                    out[tag] = ds.read(1).shape
            except Exception as exc:  # noqa: BLE001 - the outcome is the result
                out[tag] = type(exc).__name__

    t = threading.Thread(target=holder)
    t.start()
    held.wait()
    server.hits()
    other = threading.Thread(target=allowed_read, args=("during",))
    other.start()
    other.join()
    assert out["during"] != (100, 100) and server.hits() == []
    done.set()
    t.join()
    allowed_read("after")
    assert out["after"] == (100, 100)


# --- vector reads' credentials and scope, cross-thread releases, a second endpoint for one bucket ---------------------

_VECTOR_CREDS_SCRIPT = """
import sys
from databricks.labs.gbx import _gdal_policy as g
try:
    print("read", g.pyogrio().read_info(sys.argv[1])["features"])
except Exception as exc:
    print("failed", type(exc).__name__)
"""


def _points():
    import geopandas as gpd
    import shapely

    gdf = gpd.GeoDataFrame(
        {"a": [1, 2]},
        geometry=[shapely.Point(1, 2), shapely.Point(3, 4)],
        crs="EPSG:4326",
    )
    return gdf


def test_a_cloud_vector_read_with_container_credentials_reads_in_a_fresh_process(
    tmp_path, server, monkeypatch
):
    """A vector read of a signed cloud object, with credentials from a (fake) container-credentials endpoint and none
    held yet: GeoBrix signs a request of its own first, so GDAL fetches the credentials then, and the read works.
    """
    import subprocess

    bucket = f"b{uuid.uuid4().hex[:12]}"
    cred_url = _aws_container_credentials(monkeypatch, server, bucket)
    _points().to_file(os.path.join(server.root, bucket, "p.geojson"), driver="GeoJSON")
    script = tmp_path / "vec.py"
    script.write_text(_VECTOR_CREDS_SCRIPT)
    env = {**os.environ, "PYTHONPATH": os.pathsep.join(sys.path)}
    proc = subprocess.run(
        [sys.executable, str(script), f"/vsis3/{bucket}/p.geojson"],
        capture_output=True,
        text=True,
        env=env,
        timeout=180,
    )
    assert proc.stdout.strip().splitlines()[-1:] == ["read 2"], proc.stderr[-500:]
    assert any(cred_url.split("/", 3)[3] in h for h in server.hits())


def test_a_cloud_vector_read_names_its_objects_and_the_floor_holds_them_only(
    tmp_path, server, monkeypatch
):
    """A cloud vector read lists the objects it reads: a shapefile's files beside it, a FileGDB folder's objects (by a
    listing GeoBrix makes). While one is open, the process-wide list names those objects only: another thread's read of
    another object in the same bucket gets no request."""
    import threading

    bucket = f"b{uuid.uuid4().hex[:12]}"
    _s3(monkeypatch, server, bucket)
    open(os.path.join(server.root, ".s3-listing"), "w").close()
    d = os.path.join(server.root, bucket)
    gdf = _points()
    gdf.to_file(os.path.join(d, "p.shp"))
    gdf.to_file(os.path.join(d, "p.gdb"), driver="OpenFileGDB", layer="pts")
    _tif(os.path.join(d, "secret.tif"))
    ogr = _gdal_policy.pyogrio()
    assert ogr.read_info(f"/vsis3/{bucket}/p.shp")["features"] == 2
    assert ogr.read_info(f"/vsis3/{bucket}/p.gdb")["features"] == 2
    server.hits()
    out = {}

    def bystander():
        try:
            with rasterio.open(f"/vsis3/{bucket}/secret.tif") as ds:
                out["read"] = ds.read(1).shape
        except Exception as exc:  # noqa: BLE001 - the outcome is the result
            out["read"] = type(exc).__name__

    with ogr.open_arrow(f"/vsis3/{bucket}/p.shp", use_pyarrow=True) as (_, reader):
        assert b"secret" not in (_gdal_policy._FLOOR["value"] or b"")
        t = threading.Thread(target=bystander)
        t.start()
        t.join()
        assert sum(len(b) for b in reader) == 2
    assert out["read"] != (100, 100)
    assert not any("secret" in h for h in server.hits())
    assert _gdal_policy._FLOOR["value"] is None


def test_a_dataset_closed_on_another_thread_gives_back_its_own_barrier(tmp_path):
    """A dataset opened on one thread and closed on another releases its own read: the opener's process-wide part goes
    at once, and the closing thread's own open read keeps its barrier."""
    import threading

    mine = _gdal_policy.open_data(_tif(tmp_path / "a.tif"))
    held = {}
    t = threading.Thread(
        target=lambda: held.update(ds=_gdal_policy.open_data(_tif(tmp_path / "b.tif")))
    )
    t.start()
    t.join()
    before = dict(_gdal_policy._BARRIER.scopes)
    held["ds"].close()  # on this thread
    assert (
        _gdal_policy._BARRIER.scopes == before
    )  # this thread's own read is still in force
    assert len(_gdal_policy._PROC_GRANTS) == 1
    mine.close()
    assert not _gdal_policy._PROC_GRANTS and _gdal_policy._FLOOR["value"] is None


def test_an_open_arrow_never_entered_or_never_left_holds_nothing_after(tmp_path):
    """open_arrow's barrier is taken when its block starts: one never entered holds none, and one entered and dropped
    without its end is released when it is collected."""
    import gc

    path = str(tmp_path / "p.geojson")
    _points().to_file(path, driver="GeoJSON")
    ogr = _gdal_policy.pyogrio()
    ogr.raw.open_arrow(path)
    assert not _gdal_policy._PROC_GRANTS
    held = ogr.raw.open_arrow(path)
    held.__enter__()
    assert _gdal_policy._PROC_GRANTS
    del held
    gc.collect()
    assert not _gdal_policy._PROC_GRANTS and _gdal_policy._FLOOR["value"] is None


def test_a_geojson_link_crs_gets_no_request_whatever_no_proxy_says(
    tmp_path, server, monkeypatch
):
    """A GeoJSON whose crs is a link makes OGR fetch it through GDAL's HTTP client: refused in a vector read, also where
    pyogrio brings a GDAL of its own and NO_PROXY exempts every host."""
    monkeypatch.setenv("NO_PROXY", "*")
    monkeypatch.setenv("no_proxy", "*")
    with open(os.path.join(server.root, "crs"), "w") as fh:
        fh.write('GEOGCS["WGS 84"]')
    doc = {
        "type": "FeatureCollection",
        "crs": {"type": "link", "properties": {"href": f"{server.url}/crs"}},
        "features": [
            {
                "type": "Feature",
                "properties": {},
                "geometry": {"type": "Point", "coordinates": [1, 2]},
            }
        ],
    }
    path = _write(tmp_path / "l.geojson", json.dumps(doc))
    ogr = _gdal_policy.pyogrio()
    for read in (ogr.read_info, ogr.read_dataframe):
        try:
            read(path)
        except Exception:  # noqa: BLE001 - the requests are what is judged
            pass
    assert server.hits() == []


def test_a_bucket_read_with_another_endpoint_while_it_is_open_is_refused(
    tmp_path, monkeypatch
):
    """GDAL takes a named bucket's endpoint from one process-wide setting while a read names it. A read of the same
    bucket from a thread whose own endpoint differs is refused, so its requests never go to the other endpoint.
    """
    import threading

    for k in [k for k in os.environ if k.startswith(("AWS_", "CPL_AWS"))]:
        monkeypatch.delenv(k)
    monkeypatch.setenv("AWS_HTTPS", "NO")
    monkeypatch.setenv("AWS_VIRTUAL_HOSTING", "FALSE")
    monkeypatch.setenv("AWS_NO_SIGN_REQUEST", "YES")
    bucket = f"b{uuid.uuid4().hex[:12]}"
    servers = [CountingServer(tmp_path / f"s{i}") for i in range(2)]
    lib = _gdal_policy._gdal_lib()
    try:
        for s in servers:
            os.makedirs(os.path.join(s.root, bucket))
            _tif(os.path.join(s.root, bucket, "a.tif"))
        first, done, out = threading.Event(), threading.Event(), {}

        def read(i, hold):
            lib.CPLSetThreadLocalConfigOption(
                b"AWS_S3_ENDPOINT", servers[i].host.encode()
            )
            try:
                with _gdal_policy.open_data(f"/vsis3/{bucket}/a.tif") as ds:
                    out[i] = ds.read(1).shape
                    if hold:
                        first.set()
                        done.wait()
            except Exception as exc:  # noqa: BLE001 - the outcome is the result
                out[i] = type(exc).__name__
            finally:
                lib.CPLSetThreadLocalConfigOption(b"AWS_S3_ENDPOINT", None)

        a = threading.Thread(target=read, args=(0, True))
        a.start()
        first.wait()
        servers[0].hits()
        b = threading.Thread(target=read, args=(1, False))
        b.start()
        b.join()
        done.set()
        a.join()
        assert out[0] == (100, 100)
        assert out[1] == "RemotePathError"
        assert (
            servers[0].hits() == []
        )  # nothing of the second read went to the first endpoint
    finally:
        for s in servers:
            s.close()


# --- names GDAL's list cannot hold, other GDALs' plugin, listing caps, cloud references, neighbour buckets ------------

_FULL_TOKEN = re.compile(r"^vsi[a-z0-9_]+/[A-Za-z0-9._\-=+@~!*()$&:%]+/[^ ,]+$")


@pytest.mark.parametrize(
    "keys",
    [
        {"vsis3/bkt/a.tif"},
        {"vsis3/bkt/x.gdb/z .tif", "vsis3/bkt/x.gdb/a.gdbtable"},
        {"vsis3/bkt/x.gdb/z,.tif", "vsis3/bkt/k"},
        {"vsigs/bkt/d/", "vsiaz/con/a b", "vsis3/bkt/.tif", "vsis3/bkt/"},
    ],
)
def test_no_allow_list_token_is_shorter_than_a_full_object_path(keys):
    """Every token GeoBrix puts in GDAL's allow list starts with a store, a bucket and a key: a name GDAL's list cannot
    hold in full (a space or a comma would split it into bare suffixes) is never in it.
    """
    tokens = _gdal_policy._allow_tokens(frozenset(keys)).decode().split(" ")
    assert all(_FULL_TOKEN.match(t) for t in tokens if t), tokens
    for k in keys:
        if " " in k or "," in k:
            with pytest.raises(RemotePathError):
                _gdal_policy._allow_scope({k})


@pytest.mark.parametrize(
    "folder", ["vsi_cache", "vsi-data", "vsi.x", "VSI_Tmp", "vsi", "avsi", "vs"]
)
def test_a_folder_where_vsi_is_not_followed_by_a_letter_or_digit_is_in_scope(folder):
    """A key with a folder that is no handler form is read: "vsi" before "_", "-" or "." is no GDAL prefix."""
    for key in (f"vsis3/bkt/{folder}/x.tif", f"vsis3/bkt/a/{folder}/b/x.tif"):
        assert _gdal_policy._allow_scope({key}) == frozenset({key})


def _refused_as_folder(folder):
    for key in (f"vsis3/bkt/{folder}/x.tif", f"vsis3/bkt/a/{folder}/b/x.tif"):
        with pytest.raises(RemotePathError, match="cannot list"):
            _gdal_policy._allow_scope({key})


@pytest.mark.parametrize(
    "folder",
    [
        "vsidata",
        "vsifoo",
        "vsis3x",
        "VSIDATA",
        "vsi9",
        "vsifoo_streaming",
        "vsikerchunk_json_ref",
        "vsikerchunk_parquet_ref",
        "VsiKerchunk_Json_Ref",
        "vsifuture_new_handler_ref",
    ],
)
def test_a_folder_that_looks_like_a_handler_is_refused_though_unknown(folder):
    """Fail closed: "vsi" right before a letter or a digit is refused even when GDAL has no such handler (yet)."""
    _refused_as_folder(folder)


# GDAL's documented handlers, spelled out here (not read from the list under test), so an emptied list fails
_GDAL_DOC_HANDLERS = (
    "vsimem vsizip vsigzip vsitar vsi7z vsirar vsicurl vsis3 vsigs vsiaz vsiadls vsioss vsiswift vsihdfs vsiwebhdfs "
    "vsistdin vsistdout vsisubfile vsisparse vsicrypt vsicached vsikerchunk vsikerchunk_json_ref "
    "vsikerchunk_parquet_ref"
).split()
_HANDLER_NAMES = sorted(
    set(_GDAL_DOC_HANDLERS) | {f"vsi{n}" for n in _gdal_policy._VSI_HANDLERS}
)


def test_the_handler_list_holds_every_documented_handler():
    assert set(_GDAL_DOC_HANDLERS) <= {f"vsi{n}" for n in _gdal_policy._VSI_HANDLERS}


@pytest.mark.parametrize("name", _HANDLER_NAMES)
@pytest.mark.parametrize("variant", ["{}", "{}_streaming", "{}_redirect"])
@pytest.mark.parametrize("case", [str, str.upper, str.title])
def test_a_handler_name_as_a_folder_is_refused(name, variant, case):
    """Each GDAL handler (and its _streaming form, in any case) as a folder is refused, first or deeper in the key."""
    _refused_as_folder(case(variant.format(name)))


def test_every_prefix_the_runtime_gdal_registers_is_refused():
    """The prefixes of the GDAL in this process: each is refused as a folder (asserted: that is the security property).
    One missing from the handler list (without a _streaming or _redirect suffix) is only warned about: the list is a
    fixture, and the refusal does not read it."""
    lib = _gdal_policy._gdal_lib()
    if lib is None or not hasattr(lib, "VSIGetFileSystemsPrefixes"):
        pytest.skip("this GDAL binding does not expose VSIGetFileSystemsPrefixes")
    lib.VSIGetFileSystemsPrefixes.restype = ctypes.POINTER(ctypes.c_char_p)
    arr = lib.VSIGetFileSystemsPrefixes()
    prefixes, i = [], 0
    while arr[i]:
        prefixes.append(arr[i].decode())
        i += 1
    assert prefixes
    for prefix in prefixes:
        m = re.fullmatch(r"/vsi([a-z0-9_]+)[/?]", prefix)
        assert m, prefix
        name = re.sub(r"_(streaming|redirect)$", "", m.group(1))
        _refused_as_folder("vsi" + m.group(1))
        if name not in _gdal_policy._VSI_HANDLERS:
            warnings.warn(
                f"GDAL registers {prefix!r}, which is missing from _gdal_policy._VSI_HANDLERS "
                f"(add {name!r}); it is refused all the same",
                stacklevel=1,
            )


def test_a_name_with_a_space_or_comma_is_refused_and_a_listed_one_left_out(
    tmp_path, server, monkeypatch
):
    """A read that names a cloud object with a space or a comma in its name is refused with a Fix. A folder that holds
    one is read without it: the listed object is left out of the list, and no bare suffix reaches the floor.
    """
    import threading

    bucket = f"b{uuid.uuid4().hex[:12]}"
    _s3(monkeypatch, server, bucket)
    open(os.path.join(server.root, ".s3-listing"), "w").close()
    d = os.path.join(server.root, bucket)
    _points().to_file(os.path.join(d, "p.gdb"), driver="OpenFileGDB", layer="pts")
    _tif(os.path.join(d, "p.gdb", "z .tif"))
    _tif(os.path.join(d, "secret.tif"))
    for name in (f"/vsis3/{bucket}/a b.tif", f"s3://{bucket}/a,b.tif"):
        with pytest.raises(RemotePathError, match="space or a comma"):
            _gdal_policy.open_data(name)
    ogr = _gdal_policy.pyogrio()
    out = {}

    def bystander():
        try:
            with rasterio.open(f"/vsis3/{bucket}/secret.tif") as ds:
                out["read"] = ds.read(1).shape
        except Exception as exc:  # noqa: BLE001 - the outcome is the result
            out["read"] = type(exc).__name__

    with ogr.open_arrow(f"/vsis3/{bucket}/p.gdb", use_pyarrow=True) as (_, reader):
        floor = (_gdal_policy._FLOOR["value"] or b"").decode()
        assert floor and all("/" in t for t in floor.split(" ")), floor
        t = threading.Thread(target=bystander)
        t.start()
        t.join()
        assert sum(len(b) for b in reader) == 2
    assert out["read"] != (100, 100)
    assert not any("secret" in h for h in server.hits())


def test_a_cloud_folder_listing_is_capped_and_a_bucket_root_is_not_listed(
    tmp_path, server, monkeypatch
):
    """A vector read of a cloud folder stops listing it past the most objects one read may name, and is refused with a
    Fix; a bucket root is refused before any listing."""
    bucket = f"b{uuid.uuid4().hex[:12]}"
    _s3(monkeypatch, server, bucket)
    open(os.path.join(server.root, ".s3-listing"), "w").close()
    os.makedirs(os.path.join(server.root, bucket, "f"))
    for i in range(10):
        _write(os.path.join(server.root, bucket, "f", f"{i}.txt"), "x")
    monkeypatch.setattr(_gdal_policy, "ALLOW_LIST_MAX", 3)
    ogr = _gdal_policy.pyogrio()
    with pytest.raises(RemotePathError, match="over 3 objects"):
        ogr.read_info(f"/vsis3/{bucket}/f/")
    server.hits()
    with pytest.raises(RemotePathError):
        ogr.read_info(f"/vsis3/{bucket}/")
    assert server.hits() == []


def test_a_kerchunk_reference_in_a_cloud_store_is_refused_with_a_fix(
    tmp_path, server, monkeypatch
):
    """GDAL cannot load a kerchunk reference stored in a cloud store while its network settings are closed: GeoBrix
    refuses the read with a Fix (copy the reference to a Volume) instead of GDAL's load error.
    """
    bucket = f"b{uuid.uuid4().hex[:12]}"
    _s3(monkeypatch, server, bucket)
    np.zeros((100, 100), "<f4").tofile(os.path.join(server.root, bucket, "c.bin"))
    _kerchunk(
        os.path.join(server.root, bucket, "refs.json"),
        lambda i, j: f"/vsis3/{bucket}/c.bin",
    )
    with pytest.raises(VrtRefused, match="copy the reference to a Volume"):
        _gdal_policy.open_data(f"/vsis3/{bucket}/refs.json")


def test_a_bucket_named_like_a_listed_one_is_closed_while_its_folder_is_read(
    tmp_path, server, monkeypatch
):
    """GDAL lists a folder through the bucket's name with no "/" after it; while one is listed, a bucket whose name
    starts the same way gets no request, even for a name that ends in a listed object's.
    """
    import threading

    bucket = f"b{uuid.uuid4().hex[:12]}"
    _s3(monkeypatch, server, bucket)
    open(os.path.join(server.root, ".s3-listing"), "w").close()
    gdb = os.path.join(server.root, bucket, "p.gdb")
    _points().to_file(gdb, driver="OpenFileGDB", layer="pts")
    table = sorted(os.listdir(gdb))[0]
    twin = os.path.join(server.root, f"{bucket}x", "vsis3", bucket, "p.gdb")
    os.makedirs(twin)
    _write(os.path.join(twin, table), "x")
    out = {}

    def bystander():
        buf = ctypes.create_string_buffer(1024)
        lib = _gdal_policy._gdal_lib()
        out["stat"] = lib.VSIStatExL(
            f"/vsis3/{bucket}x/vsis3/{bucket}/p.gdb/{table}".encode(), buf, 0
        )

    ogr = _gdal_policy.pyogrio()
    with ogr.open_arrow(f"/vsis3/{bucket}/p.gdb", use_pyarrow=True) as (_, reader):
        server.hits()
        t = threading.Thread(target=bystander)
        t.start()
        t.join()
        assert sum(len(b) for b in reader) == 2
    assert out["stat"] != 0
    assert not any(f"/{bucket}x/" in h for h in server.hits())


def test_another_gdal_of_the_process_refuses_non_cloud_names_too(
    tmp_path, server, monkeypatch
):
    """Where pyogrio brings a GDAL of its own, the refusing plugin is in it too: a cloud OGR VRT whose source is a URL
    ending in the read's own listed name gets no request, whatever NO_PROXY says. Where that GDAL cannot take the
    plugin, a cloud vector read is refused with a Fix."""
    ogr = _gdal_policy.pyogrio()
    others = _gdal_policy._other_gdal_libs()
    monkeypatch.setenv("NO_PROXY", "*")
    monkeypatch.setenv("no_proxy", "*")
    bucket = f"b{uuid.uuid4().hex[:12]}"
    _s3(monkeypatch, server, bucket)
    other = CountingServer(tmp_path / "other")
    try:
        _write(
            os.path.join(server.root, bucket, "evil.vrt"),
            f'<OGRVRTDataSource><OGRVRTLayer name="l"><SrcDataSource>/vsicurl/{other.url}/x/vsis3/{bucket}/'
            "evil.vrt</SrcDataSource></OGRVRTLayer></OGRVRTDataSource>",
        )
        with pytest.raises(Exception):
            ogr.read_info(f"/vsis3/{bucket}/evil.vrt")
        assert other.hits() == []
    finally:
        other.close()
    if not others:
        return  # the env wheel's bindings share one GDAL: nothing more to judge
    monkeypatch.setattr(
        _gdal_policy, "_can_refuse", lambda lib: lib is _gdal_policy._gdal_lib()
    )
    with pytest.raises(RemotePathError, match="env wheel"):
        ogr.read_info(f"/vsis3/{bucket}/evil.vrt")


def _slow_files(monkeypatch, delay=0.01):
    """Each stat and each first-bytes read takes ``delay`` (a Volume's FUSE); the stats are counted per thread."""
    import threading
    import time

    real_identity, real_head = _gdal_policy._identity, _gdal_policy._read_head
    stats: dict = {}

    def slow_identity(path):
        t = threading.get_ident()
        stats[t] = stats.get(t, 0) + 1
        time.sleep(delay)
        return real_identity(path)

    def slow_head(local):
        time.sleep(delay)
        return real_head(local)

    monkeypatch.setattr(_gdal_policy, "_identity", slow_identity)
    monkeypatch.setattr(_gdal_policy, "_read_head", slow_head)
    return stats


def _mosaic(tmp_path, n, ext="tif"):
    tiles = tmp_path / "tiles"
    tiles.mkdir()
    for i in range(n):
        (tiles / f"t{i}.{ext}").write_bytes(b"II*\x00" + bytes(60))
    return _write(
        tmp_path / "big.vrt",
        _vrt("".join(_source(f"tiles/t{i}.{ext}", rel="1") for i in range(n))),
    )


def test_a_mosaic_of_a_thousand_tiles_is_checked_fast_on_slow_file_stats(
    tmp_path, monkeypatch
):
    """At or under the leaf limit the walk reads every tile's first bytes, on a bounded pool: with a stat and a read
    of 10 ms each (a Volume's FUSE), 500 tiles are checked in about a second cold. A second use in the same process
    stats only the mosaic and the tiles' folder on its own thread, also once the tiles are due a recheck (that runs in
    a thread of its own)."""
    import threading
    import time

    vrt = _mosaic(tmp_path, 500)
    stats = _slow_files(monkeypatch)
    t0 = time.monotonic()
    assert _gdal_policy.check_vrt_tree(vrt) == frozenset()
    cold = time.monotonic() - t0
    assert cold < 5.0, cold
    me = threading.get_ident()
    for due in (False, True):
        if due:
            monkeypatch.setattr(_gdal_policy, "_LEAF_RECHECK_S", 0.0)
        stats.clear()
        t0 = time.monotonic()
        assert _gdal_policy.check_vrt_tree(vrt) == frozenset()
        warm = time.monotonic() - t0
        assert warm < 0.2 and stats.get(me, 0) <= 2, (due, warm, stats)


def test_over_the_leaf_limit_raster_named_tiles_are_not_read_and_others_are(
    tmp_path, monkeypatch, caplog
):
    """Over the leaf limit (``GBX_VRT_LEAF_CHECK_MAX``) the tiles named like a raster are not read, which a log line
    says; any other name is read and walked whatever the count: a VRT named .dat among them is still refused.
    """
    import logging

    vrt = _mosaic(tmp_path, 40)
    monkeypatch.setenv(_gdal_policy.LEAF_CHECK_ENV, "16")
    read = []
    real_head = _gdal_policy._read_head
    monkeypatch.setattr(
        _gdal_policy, "_read_head", lambda local: read.append(local) or real_head(local)
    )
    with caplog.at_level(logging.WARNING, logger=_gdal_policy.__name__):
        assert _gdal_policy.check_vrt_tree(vrt) == frozenset()
    assert not any(p.endswith(".tif") for p in read), read
    assert "40 leaves over the 16 check limit" in caplog.text
    _write(tmp_path / "tiles" / "x.dat", _vrt(_source("/vsicurl/http://h/x.tif")))
    mixed = _write(
        tmp_path / "mixed.vrt",
        _vrt(
            "".join(_source(f"tiles/t{i}.tif", rel="1") for i in range(40))
            + _source("tiles/x.dat", rel="1")
        ),
    )
    with pytest.raises(RemotePathError):
        _gdal_policy.check_vrt_tree(mixed)


def test_over_the_leaf_limit_a_cloud_leaf_is_still_read(tmp_path, server, monkeypatch):
    """The leaf limit spares a Volume's FUSE, not a cloud store: over it, a cloud object named like a raster is still
    read, so one that is a VRT naming another store's object (``/vsiaz/<container>/vsis3/<listed tail>``) is refused
    by the walk, as under the limit."""
    bucket = f"b{uuid.uuid4().hex[:12]}"
    _s3(monkeypatch, server, bucket)
    _write(
        os.path.join(server.root, bucket, "evil.tif"),
        _vrt(_source(f"/vsiaz/private/q/vsis3/{bucket}/evil.tif")),
    )
    tiles = tmp_path / "tiles"
    tiles.mkdir()
    for i in range(20):
        (tiles / f"t{i}.tif").write_bytes(b"II*\x00" + bytes(60))
    vrt = _write(
        tmp_path / "m.vrt",
        _vrt(
            "".join(_source(f"tiles/t{i}.tif", rel="1") for i in range(20))
            + _source(f"/vsis3/{bucket}/evil.tif")
        ),
    )
    monkeypatch.setenv(_gdal_policy.LEAF_CHECK_ENV, "8")
    with pytest.raises((RemotePathError, VrtRefused)):
        _gdal_policy.read_scope(vrt)
    # a name the read could not list in full is refused before the walk reads it (here another bucket's object)
    other = _write(
        tmp_path / "o.vrt",
        _vrt(_source(f"/vsis3/o{bucket}/vsis3/{bucket}/evil.tif")),
    )
    server.hits()
    with pytest.raises(RemotePathError):
        _gdal_policy.read_scope(other)
    assert not any(f"/o{bucket}/" in h for h in server.hits())
