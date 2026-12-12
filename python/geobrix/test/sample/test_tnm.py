"""Offline tests of the National Map 1 m tile listing and of DemDownloader.download_1m (the API and the files are faked)."""

import json
import os

import pytest

pyspark = pytest.importorskip("pyspark")
np = pytest.importorskip("numpy")
from pyspark.sql import SparkSession  # noqa: E402

from databricks.labs.gbx.sample import _volume_io as V  # noqa: E402
from databricks.labs.gbx.sample import tnm  # noqa: E402
from databricks.labs.gbx.sample.dem import DemDownloader  # noqa: E402

BASE = "https://prd-tnm.s3.amazonaws.com/StagedProducts/Elevation/1m/Projects"


@pytest.fixture(scope="module")
def spark():
    s = (
        SparkSession.builder.master("local[2]")
        .appName("tnm-test")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield s
    s.stop()


def item(project, x, y, published="2020-01-01", size=1000, utm=13, bbox=None):
    name = f"USGS_1M_{utm}_x{x}y{y}_{project}.tif"
    bb = bbox or (-104.0, 32.0, -103.9, 32.1)
    return {
        "downloadURL": f"{BASE}/{project}/TIFF/{name}",
        "sizeInBytes": size,
        "publicationDate": published,
        "boundingBox": {"minX": bb[0], "minY": bb[1], "maxX": bb[2], "maxY": bb[3]},
    }


class Api:
    """A fake Access API: answers by cell, can time out a cell a number of times, and records every request."""

    def __init__(self, by_cell=None, timeouts=None, always_down=None, page=100):
        self.by_cell = by_cell or {}
        self.timeouts = dict(timeouts or {})  # (rounded cell) -> n timeouts left
        self.always_down = always_down or (lambda cell: False)
        self.requests = []

    def __call__(self, url, params, timeout):
        cell = tuple(round(float(v), 3) for v in params["bbox"].split(","))
        self.requests.append((cell, params["offset"]))
        assert params["datasets"] == tnm.TNM_1M_DATASET and url == tnm.TNM_PRODUCTS_URL
        if self.always_down(cell):
            raise TimeoutError("504")
        if self.timeouts.get(cell, 0) > 0:
            self.timeouts[cell] -= 1
            raise TimeoutError("read timed out")
        items = self.by_cell.get(cell, [])
        off, mx = params["offset"], params["max"]
        return {"total": len(items), "items": items[off : off + mx]}


def client(api, **kw):
    kw.setdefault("sleep", lambda s: None)
    return tnm.TnmClient(get_json=api, **kw)


def test_cells_cover_the_bbox():
    cells = tnm._cells((0, 0, 0.9, 0.5), 0.4)
    assert (
        len(cells) == 6 and cells[0] == (0, 0, 0.4, 0.4) and cells[-1][2:] == (0.9, 0.5)
    )


def test_tiles_are_listed_over_cells_and_the_newest_project_wins():
    old = item("NM_Lea_2012", 48, 366, "2013-05-01", 10)
    new = item("NM_Lea_2018_D18", 48, 366, "2019-03-01", 20)
    other = item("NM_Lea_2018_D18", 49, 366, "2019-03-01", 30)
    api = Api(
        {
            (-104.0, 32.0, -103.6, 32.4): [old, other],
            (-103.6, 32.0, -103.2, 32.4): [new, other],
        }
    )
    res = client(api).tiles((-104.0, 32.0, -103.2, 32.4))
    assert [t.name for t in res.tiles] == [
        "USGS_1M_13_x48y366_NM_Lea_2018_D18.tif",
        "USGS_1M_13_x49y366_NM_Lea_2018_D18.tif",
    ]
    assert res.tiles[0].size == 20 and res.tiles[0].project == "NM_Lea_2018_D18"
    assert res.failed_cells == []


def test_pages_are_followed():
    items = [item("P", x, 1) for x in range(7)]
    api = Api({(0.0, 0.0, 0.3, 0.3): items})
    res = client(api, page_size=3).tiles((0, 0, 0.3, 0.3))
    assert len(res.tiles) == 7
    assert [r[1] for r in api.requests] == [0, 3, 6]


def test_a_cell_that_times_out_is_retried_with_a_backoff():
    sleeps = []
    cell = (0.0, 0.0, 0.4, 0.4)
    api = Api({cell: [item("P", 1, 1)]}, timeouts={cell: 2})
    c = tnm.TnmClient(get_json=api, sleep=sleeps.append, backoff=3.0)
    assert len(c.tiles((0, 0, 0.4, 0.4)).tiles) == 1
    assert sleeps == [3.0, 6.0] and len(api.requests) == 3


def test_a_cell_that_keeps_timing_out_is_cut_in_four():
    # 12 of 64 cells timing out is the case the API gives for a big AOI: the whole cell is down, its quarters answer
    big = (0.0, 0.0, 0.4, 0.4)
    api = Api(
        {
            (0.0, 0.0, 0.2, 0.2): [item("P", 1, 1)],
            (0.2, 0.2, 0.4, 0.4): [item("P", 2, 2)],
        },
        always_down=lambda cell: cell == big,
    )
    res = client(api, attempts=2).tiles((0, 0, 0.4, 0.4))
    assert sorted(t.x for t in res.tiles) == [1, 2] and res.failed_cells == []


def test_a_cell_that_never_answers_raises_unless_incomplete_is_allowed():
    api = Api(
        {(0.4, 0.0, 0.8, 0.4): [item("P", 5, 5)]}, always_down=lambda c: c[0] < 0.4
    )
    c = client(api, attempts=2, min_cell_deg=0.2)
    with pytest.raises(tnm.TnmIncomplete, match="lower bound"):
        c.tiles((0, 0, 0.8, 0.4))
    res = client(api, attempts=2, min_cell_deg=0.2).tiles(
        (0, 0, 0.8, 0.4), allow_incomplete=True
    )
    assert [t.x for t in res.tiles] == [5]
    assert res.failed_cells and all(f[0] < 0.4 for f in res.failed_cells)


def test_a_permanent_error_does_not_cut_the_cell():
    import requests

    resp = requests.Response()
    resp.status_code = 400

    def bad(url, params, timeout):
        raise requests.HTTPError("400", response=resp)

    res = tnm.TnmClient(get_json=bad, sleep=lambda s: None).tiles(
        (0, 0, 0.4, 0.4), allow_incomplete=True
    )
    assert res.failed_cells == [(0.0, 0.0, 0.4, 0.4)]


def test_a_body_that_is_not_the_answer_is_retried():
    n = []

    def odd(url, params, timeout):
        n.append(1)
        if len(n) == 1:
            raise ValueError("not json")
        return {"total": 1, "items": [item("P", 1, 1)]}

    assert (
        len(
            tnm.TnmClient(get_json=odd, sleep=lambda s: None)
            .tiles((0, 0, 0.4, 0.4))
            .tiles
        )
        == 1
    )


def test_non_tif_products_are_ignored():
    meta = {"downloadURL": f"{BASE}/P/metadata/x.xml", "sizeInBytes": 5}
    api = Api({(0.0, 0.0, 0.4, 0.4): [meta, item("P", 1, 1)]})
    assert len(client(api).tiles((0, 0, 0.4, 0.4)).tiles) == 1


# --- DemDownloader ---------------------------------------------------------


def write_tif(path, seed=0):
    import rasterio
    from rasterio.transform import from_origin

    data = np.arange(64 * 64, dtype="float32").reshape(64, 64) + seed
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=64,
        height=64,
        count=1,
        dtype="float32",
        crs="EPSG:26913",
        transform=from_origin(500000, 3600000, 1, 1),
    ) as ds:
        ds.write(data, 1)
    return path


class FakeFiles:
    """Stands in for the download: copies a prepared GeoTIFF, can fall short."""

    def __init__(self, src, short_first=0):
        from types import SimpleNamespace

        self.src, self.calls, self.short_first = src, [], short_first
        self.probe = lambda url, allowed_hosts=None: SimpleNamespace(
            size=os.path.getsize(src)
        )

    def __call__(self, url, outpath, allowed_hosts=None, **kw):
        self.calls.append(url)
        data = open(self.src, "rb").read()
        if len(self.calls) <= self.short_first:
            data = data[:500]
        with open(outpath, "wb") as fh:
            fh.write(data)
        return outpath


class FakeTnm:
    def __init__(self, tiles, failed=()):
        self._res = tnm.TnmResult(list(tiles), list(failed))

    def tiles(self, bbox, allow_incomplete=False):
        return self._res


def _tiles(src, n=3):
    size = int(
        os.path.getsize(src) * 1.2
    )  # the API states a size well over the file's (measured: about 20%)
    out = []
    for k in range(n):
        out.append(tnm._tile_of(item("NM_Lea_2018_D18", 40 + k, 366, size=size)))
    return out


def test_discover_1m_returns_one_row_per_tile(spark, tmp_path):
    src = write_tif(str(tmp_path / "s.tif"))
    rows = (
        DemDownloader()
        .discover_1m((0, 0, 1, 1), spark=spark, _tnm=FakeTnm(_tiles(src)))
        .collect()
    )
    assert len(rows) == 3
    r = rows[0]
    assert (r["utm_zone"], r["x"], r["y"], r["project"]) == (
        13,
        40,
        366,
        "NM_Lea_2018_D18",
    )
    assert r["href"].startswith(BASE) and r["size_bytes"] == int(
        os.path.getsize(src) * 1.2
    )
    assert r["item_id"] == "USGS_1M_13_x40y366_NM_Lea_2018_D18"


def test_download_1m_copies_whole_files_with_a_manifest_and_a_rerun_fetches_nothing(
    spark, tmp_path
):
    src = write_tif(str(tmp_path / "s.tif"))
    out = str(tmp_path / "dem")
    fake = FakeFiles(src)
    d = DemDownloader()
    df = d.download_1m(
        (0, 0, 1, 1),
        out,
        workers=2,
        spark=spark,
        _tnm=FakeTnm(_tiles(src)),
        _fetch=fake,
    )
    rows = df.collect()
    assert len(rows) == 3 and all(r["is_out_file_valid"] for r in rows)
    for r in rows:  # a whole copy, as published
        assert open(r["out_file_path"], "rb").read() == open(src, "rb").read()
    doc = json.load(open(os.path.join(out, V.MANIFEST_NAME)))["entries"]
    assert {e["status"] for e in doc.values()} == {"ok"} and len(doc) == 3
    again = FakeFiles(src)
    d.download_1m(
        (0, 0, 1, 1), out, spark=spark, _tnm=FakeTnm(_tiles(src)), _fetch=again
    )
    assert again.calls == []


def test_download_1m_retries_a_short_file_and_a_persistent_one_raises_after_the_rest(
    spark, tmp_path, monkeypatch
):
    src = write_tif(str(tmp_path / "s.tif"))
    monkeypatch.setattr(
        "databricks.labs.gbx.sample._http_assets._sleep", lambda s: None
    )
    out = str(tmp_path / "dem")
    fake = FakeFiles(
        src, short_first=1
    )  # the first answer is cut short at 500 bytes: size check fails, tried again
    rows = (
        DemDownloader()
        .download_1m(
            (0, 0, 1, 1), out, spark=spark, _tnm=FakeTnm(_tiles(src, 1)), _fetch=fake
        )
        .collect()
    )
    assert rows[0]["is_out_file_valid"] and len(fake.calls) == 2

    down = FakeFiles(src, short_first=99)
    with pytest.raises(V.FetchFailed):
        DemDownloader().download_1m(
            (0, 0, 1, 1),
            str(tmp_path / "dem2"),
            spark=spark,
            _tnm=FakeTnm(_tiles(src, 2)),
            _fetch=down,
        )
    doc = json.load(open(tmp_path / "dem2" / V.MANIFEST_NAME))["entries"]
    assert {e["status"] for e in doc.values()} == {
        "failed"
    }  # the manifest says what failed


def test_download_1m_refuses_an_incomplete_listing_by_default(spark, tmp_path):
    from databricks.labs.gbx.sample.tnm import TnmClient

    class Incomplete(TnmClient):
        def __init__(self):
            super().__init__(
                get_json=lambda u, p, t: (_ for _ in ()).throw(TimeoutError("504")),
                sleep=lambda s: None,
                attempts=1,
            )

    with pytest.raises(tnm.TnmIncomplete):
        DemDownloader().download_1m(
            (0, 0, 0.3, 0.3), str(tmp_path / "o"), spark=spark, _tnm=Incomplete()
        )


def test_the_existing_10m_path_is_untouched():
    assert DemDownloader().collection == "3dep-seamless" and callable(
        DemDownloader().download
    )
