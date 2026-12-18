"""Offline tests of the National Map 1 m tile listing and of DemDownloader.download_1m (the API and the files are faked)."""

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


def test_tiles_are_listed_over_cells_and_the_newest_reissue_of_a_project_wins():
    old = item("NM_Lea_2018_D17", 48, 366, "2013-05-01", 10)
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
    doc = V.load_entries(out)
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
    doc = V.load_entries(str(tmp_path / "dem2"))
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


# --- fix round 1 ---------------------------------------------------------


def test_cells_run_at_once_with_a_bounded_pool_and_a_progress_line_each(capsys):
    import threading
    import time

    state = {"active": 0, "peak": 0}
    lock = threading.Lock()

    def slow(url, params, timeout):
        with lock:
            state["active"] += 1
            state["peak"] = max(state["peak"], state["active"])
        time.sleep(0.05)
        with lock:
            state["active"] -= 1
        return {"total": 0, "items": []}

    c = tnm.TnmClient(get_json=slow, sleep=lambda s: None, workers=3)
    c.tiles((0, 0, 2.0, 0.8))  # 10 cells
    assert 2 <= state["peak"] <= 3
    out = capsys.readouterr().out
    assert "cell 1 of 10" in out and "cell 10 of 10" in out


def test_a_cell_asked_again_at_the_end_can_come_back():
    cell = (0.0, 0.0, 0.4, 0.4)
    calls = []

    def flaky(url, params, timeout):
        calls.append(1)
        if len(calls) <= 2:  # the whole first pass (2 attempts) fails
            raise TimeoutError("504")
        return {"total": 1, "items": [item("P", 1, 1)]}

    c = tnm.TnmClient(
        get_json=flaky, sleep=lambda s: None, attempts=2, min_cell_deg=0.4
    )
    res = c.tiles(cell)
    assert len(res.tiles) == 1 and res.failed_cells == []


def test_a_cell_deadline_stops_the_cutting_and_the_total_deadline_stops_new_cells():
    now = [0.0]

    def down(url, params, timeout):
        now[0] += 400.0  # every try costs 400 s
        raise TimeoutError("504")

    c = tnm.TnmClient(
        get_json=down,
        sleep=lambda s: None,
        attempts=1,
        workers=1,
        cell_deadline_s=500.0,
        deadline_s=1500.0,
        clock=lambda: now[0],
    )
    res = c.tiles((0, 0, 1.2, 0.4), allow_incomplete=True)  # 3 cells
    assert (
        res.failed_cells
    )  # not an endless cut: a handful of requests, not 21 chains per cell
    assert now[0] <= 400.0 * 12


def test_the_bucket_listing_gives_the_tiles_of_chosen_states_with_their_real_sizes():
    ns = 'xmlns="http://s3.amazonaws.com/doc/2006-03-01/"'
    pre = tnm.S3_PROJECTS_PREFIX

    def get(url, params, timeout):
        p = params["prefix"]
        if params.get("delimiter"):
            names = ["TX_Pecos_Dallas_2018_D19", "NM_Lea_2018_D18", "AL_11County_B23"]
            return (
                f"<ListBucketResult {ns}><IsTruncated>false</IsTruncated>"
                + "".join(
                    f"<CommonPrefixes><Prefix>{pre}{n}/</Prefix></CommonPrefixes>"
                    for n in names
                )
                + "</ListBucketResult>"
            )
        assert "TX_Pecos" in p  # only the chosen states' projects are listed
        tiles = [(63, 353), (63, 355), (64, 354)]
        return (
            f"<ListBucketResult {ns}><IsTruncated>false</IsTruncated>"
            + "".join(
                f"<Contents><Key>{p}USGS_1M_13_x{x}y{y}_TX_Pecos_Dallas_2018_D19.tif</Key>"
                f"<LastModified>2026-02-14T08:02:46.000Z</LastModified><Size>{1000 + x}</Size></Contents>"
                for x, y in tiles
            )
            + "</ListBucketResult>"
        )

    idx = tnm.S3Index(("TX",), get_text=get, sleep=lambda s: None)
    got = idx.tiles([(-103.6, 31.85, -103.45, 31.95)])
    # x63y355 lies north of the AOI; the other two meet it; y is the north edge of its 10 km square
    assert [(t.x, t.y, t.size) for t in got] == [(63, 353, 1063), (64, 354, 1064)]
    assert got[0].href.startswith(tnm.S3_BASE + pre)


def test_a_cell_the_api_never_answers_is_read_from_the_bucket_when_asked():
    class Idx:
        def tiles(self, boxes):
            self.boxes = boxes
            return [tnm._tile_of(item("TX_Pecos_Dallas_2018_D19", 63, 353, size=7))]

    idx = Idx()

    def down(url, params, timeout):
        raise TimeoutError("504")

    c = tnm.TnmClient(
        get_json=down,
        sleep=lambda s: None,
        attempts=1,
        min_cell_deg=0.4,
        workers=1,
        s3_fallback_states=("TX",),
        s3=idx,
    )
    res = c.tiles((0, 0, 0.4, 0.4))
    assert (
        [t.x for t in res.tiles] == [63]
        and res.failed_cells == []
        and idx.boxes == [(0.0, 0.0, 0.4, 0.4)]
    )


def test_a_legacy_named_tile_joins_the_square_of_a_current_one():
    cur = tnm._tile_of(item("TX_A_2018_D19", 63, 353, "2019-01-01"))
    old = tnm._tile_of(
        {
            "downloadURL": f"{BASE}/TX_A_2018/TIFF/USGS_one_meter_x63y353_TX_A_2018.tif",
            "sizeInBytes": 1,
            "publicationDate": "2013-01-01",
        }
    )
    assert old.x == 63 and old.utm_zone is None and old.project == "TX_A_2018"
    assert [t.name for t in tnm.newest_per_square([old, cur])] == [cur.name]
    newer_old = tnm._tile_of(
        {
            "downloadURL": f"{BASE}/TX_A_2018/TIFF/USGS_one_meter_x63y353_TX_A_2018.tif",
            "sizeInBytes": 1,
            "publicationDate": "2021-01-01",
        }
    )
    assert [t.name for t in tnm.newest_per_square([newer_old, cur])] == [newer_old.name]


def test_a_square_across_a_state_line_keeps_the_tile_of_each_state():
    """3DEP publishes a square on a state line once per state's project, each with data on its own side only (Loving
    County's north edge: TX_Pecos_Dallas_2018 and NM_SouthEast_2018 share x60y355). Keeping only the newest would leave
    the Texas side of the square with no 1 m height; a newer project of the same state still replaces the older one.
    """
    tx = tnm._tile_of(item("TX_Pecos_Dallas_2018_D19", 60, 355, "2021-11-18"))
    nm = tnm._tile_of(item("NM_SouthEast_2018_D19", 60, 355, "2022-05-28"))
    tx_new = tnm._tile_of(
        item("TX_Pecos_Dallas_2018_D24", 60, 355, "2025-01-01")
    )  # the same project, delivered again
    assert [t.name for t in tnm.newest_per_square([tx, nm])] == sorted(
        [tx.name, nm.name]
    )
    assert [t.name for t in tnm.newest_per_square([tx, nm, tx_new])] == sorted(
        [nm.name, tx_new.name]
    )
    assert (
        tnm.state_of("NM_SouthEast_2018_D19") == "NM" and tnm.state_of("legacy") is None
    )
    assert tnm.project_of_name(tx.name) == "TX_Pecos_Dallas_2018_D19"


def test_a_tile_of_another_state_in_the_square_is_never_marked_superseded(
    spark, tmp_path
):
    src = write_tif(str(tmp_path / "s.tif"))
    out = str(tmp_path / "dem")
    size = os.path.getsize(src)
    tx = tnm._tile_of(item("TX_Pecos_Dallas_2018_D19", 60, 355, "2021-11-18", size))
    nm = tnm._tile_of(item("NM_SouthEast_2018_D19", 60, 355, "2022-05-28", size))
    d = DemDownloader()
    for got in ([tx], [nm]):
        d.download_1m(
            (0, 0, 1, 1),
            out,
            spark=spark,
            _tnm=FakeTnm(got),
            _fetch=FakeFiles(src),
            remove_superseded=True,
            part=(0, 1),
        )
    ent = V.load_entries(out)
    assert ent[tx.name]["status"] == "ok" and ent[nm.name]["status"] == "ok"
    assert os.path.exists(os.path.join(out, tx.name)) and os.path.exists(
        os.path.join(out, nm.name)
    )


def test_a_polygon_aoi_drops_tiles_outside_it(spark, tmp_path):
    src = write_tif(str(tmp_path / "s.tif"))
    inside = tnm._tile_of(
        item("P", 63, 353, bbox=(-103.6, 31.85, -103.5, 31.9), size=1)
    )
    outside = tnm._tile_of(
        item("P", 64, 354, bbox=(-103.2, 32.3, -103.1, 32.4), size=1)
    )
    seen = {}

    class T:
        def tiles(self, box, allow_incomplete=False):
            seen["box"] = box
            return tnm.TnmResult([inside, outside], [])

    poly = {
        "type": "Polygon",
        "coordinates": [
            [
                [-103.7, 31.8],
                [-103.4, 31.8],
                [-103.4, 32.0],
                [-103.7, 32.0],
                [-103.7, 31.8],
            ]
        ],
    }
    rows = DemDownloader().discover_1m(poly, spark=spark, _tnm=T()).collect()
    assert [r["x"] for r in rows] == [63] and seen["box"] == (
        -103.7,
        31.8,
        -103.4,
        32.0,
    )
    again = (
        DemDownloader()
        .download_1m(
            poly, str(tmp_path / "o"), spark=spark, _tnm=T(), _fetch=FakeFiles(src)
        )
        .collect()
    )
    assert len(again) == 1


def test_items_and_part_split_one_aoi_across_tasks_with_their_own_manifests(
    spark, tmp_path
):
    src = write_tif(str(tmp_path / "s.tif"))
    out = str(tmp_path / "dem")
    d = DemDownloader()
    listed = d.discover_1m((0, 0, 1, 1), spark=spark, _tnm=FakeTnm(_tiles(src, 5)))
    got = []
    for k in range(2):
        fake = FakeFiles(src)
        rows = d.download_1m(
            None,
            out,
            items=listed,
            part=(k, 2),
            spark=spark,
            _fetch=fake,
            _tnm=pytest.fail,  # nothing is listed again
        ).collect()
        got += [r["item_id"] for r in rows]
    assert (
        sorted(got) == sorted(r["item_id"] for r in listed.collect()) and len(got) == 5
    )
    assert sorted(os.listdir(os.path.join(out, V.MANIFEST_DIR))) == [
        "part-0-of-2.json",
        "part-1-of-2.json",
    ]
    assert len(V.load_entries(out)) == 5


def test_a_tile_a_reissue_of_its_project_replaces_is_marked_superseded_and_can_be_removed(
    spark, tmp_path
):
    src = write_tif(str(tmp_path / "s.tif"))
    out = str(tmp_path / "dem")
    size = os.path.getsize(src)
    old = tnm._tile_of(item("TX_P_2020_D20", 63, 353, "2013-01-01", size))
    new = tnm._tile_of(
        item("TX_P_2020_D21", 63, 353, "2021-01-01", size)
    )  # the same project, delivered again
    d = DemDownloader()
    d.download_1m(
        (0, 0, 1, 1),
        out,
        spark=spark,
        _tnm=FakeTnm([old]),
        _fetch=FakeFiles(src),
        part=(0, 1),
    )
    d.download_1m(
        (0, 0, 1, 1),
        out,
        spark=spark,
        _tnm=FakeTnm([new]),
        _fetch=FakeFiles(src),
        part=(0, 1),
    )
    ent = V.load_entries(out)
    assert ent[old.name]["status"] == "superseded" and ent[new.name]["status"] == "ok"
    assert os.path.exists(os.path.join(out, old.name))
    d.download_1m(
        (0, 0, 1, 1),
        out,
        spark=spark,
        _tnm=FakeTnm([new]),
        _fetch=FakeFiles(src),
        remove_superseded=True,
        part=(0, 1),
    )
    assert not os.path.exists(os.path.join(out, old.name))


# --- a tampered manifest never removes anything outside the folder ----------


def _tamper(out, entries):
    d = os.path.join(out, V.MANIFEST_DIR)
    os.makedirs(d, exist_ok=True)
    import json as _json

    doc = {
        "entries": {
            k: {
                "path": k,
                "size": 1,
                "sha256": None,
                "status": "ok",
                "updated": "2026-01-01T00:00:00.000000Z",
            }
            for k in entries
        },
        "runs": {},
    }
    with open(os.path.join(d, "evil.json"), "w") as fh:
        _json.dump(doc, fh)


def test_manifest_keys_that_leave_the_folder_are_dropped_on_load(tmp_path):
    out = str(tmp_path / "dem")
    _tamper(
        out,
        [
            "/etc/passwd",
            "../outside.tif",
            "a/../../b.tif",
            "ok/USGS_1M_13_x1y2_P.tif",
            "",
        ],
    )
    assert list(V.load_entries(out)) == ["ok/USGS_1M_13_x1y2_P.tif"]
    assert (
        not V.safe_key("C:/x.tif")
        and not V.safe_key("\\evil")
        and V.safe_key("2024/a.tif")
    )


def test_superseded_removal_cannot_reach_outside_the_folder(spark, tmp_path):
    src = write_tif(str(tmp_path / "s.tif"))
    out = tmp_path / "dem"
    outside = tmp_path / "outside"
    outside.mkdir()
    victim_abs = outside / "USGS_1M_13_x63y353_TX_Abs_2012.tif"
    victim_dots = outside / "USGS_1M_13_x63y353_TX_Dots_2012.tif"
    victim_link = outside / "USGS_1M_13_x63y353_TX_Link_2012.tif"
    for v in (victim_abs, victim_dots, victim_link):
        v.write_bytes(b"precious")
    out.mkdir()
    os.symlink(
        victim_link, out / "USGS_1M_13_x63y353_TX_Link_2012.tif"
    )  # inside the folder, points outside
    _tamper(
        str(out),
        [
            str(victim_abs),
            "../outside/USGS_1M_13_x63y353_TX_Dots_2012.tif",
            "USGS_1M_13_x63y353_TX_Link_2012.tif",
        ],
    )
    new = tnm._tile_of(
        item("TX_New_2020", 63, 353, "2021-01-01", int(os.path.getsize(src) * 1.2))
    )
    DemDownloader().download_1m(
        (0, 0, 1, 1),
        str(out),
        spark=spark,
        _tnm=FakeTnm([new]),
        _fetch=FakeFiles(src),
        remove_superseded=True,
    )
    assert all(
        v.read_bytes() == b"precious" for v in (victim_abs, victim_dots, victim_link)
    )
    assert os.path.islink(
        out / "USGS_1M_13_x63y353_TX_Link_2012.tif"
    )  # the link itself stays too
    assert os.path.exists(out / new.name)


# --- fix round 2 ---------------------------------------------------------


def _zoned(project, zone, x, y, published="2020-01-01", size=1):
    it = item(project, x, y, published, size, utm=zone)
    return tnm._tile_of(it)


def test_two_utm_zones_with_the_same_x_and_y_are_both_kept_and_not_fetched_again(
    spark, tmp_path
):
    src = write_tif(str(tmp_path / "s.tif"))
    out = str(tmp_path / "dem")
    size = int(os.path.getsize(src) * 1.2)
    z13 = _zoned("TX_A_2019", 13, 40, 360, size=size)
    z14 = _zoned("TX_B_2020", 14, 40, 360, "2021-01-01", size=size)
    assert z13.square != z14.square
    d = DemDownloader()
    first = FakeFiles(src)
    d.download_1m(
        (0, 0, 1, 1),
        out,
        spark=spark,
        _tnm=FakeTnm([z13, z14]),
        _fetch=first,
        part=(0, 1),
        remove_superseded=True,
    )
    assert (
        len(first.calls) == 2
        and os.path.exists(os.path.join(out, z13.name))
        and os.path.exists(os.path.join(out, z14.name))
    )
    again = FakeFiles(src)
    d.download_1m(
        (0, 0, 1, 1),
        out,
        spark=spark,
        _tnm=FakeTnm([z13, z14]),
        _fetch=again,
        part=(0, 1),
        remove_superseded=True,
    )
    assert again.calls == []  # both still current, neither marked superseded
    ent = V.load_entries(out)
    assert {ent[z13.name]["status"], ent[z14.name]["status"]} == {"ok"}
    # a fresh delivery in zone 14 does not replace the zone 13 file that the manifest holds
    only14 = _zoned(
        "TX_B_2020_D23", 14, 40, 360, "2023-01-01", size=size
    )  # TX_B_2020 delivered again
    d.download_1m(
        (0, 0, 1, 1),
        out,
        spark=spark,
        _tnm=FakeTnm([only14]),
        _fetch=FakeFiles(src),
        part=(0, 1),
        remove_superseded=True,
    )
    assert (
        os.path.exists(os.path.join(out, z13.name))
        and V.load_entries(out)[z13.name]["status"] == "ok"
    )
    assert V.load_entries(out)[z14.name]["status"] == "superseded"


def test_a_legacy_name_joins_a_zone_only_when_one_zone_has_that_x_and_y():
    old = tnm._tile_of(
        {
            "downloadURL": f"{BASE}/P/TIFF/USGS_one_meter_x40y360_P.tif",
            "sizeInBytes": 1,
            "publicationDate": "2013-01-01",
        }
    )
    a, b = _zoned("P", 13, 40, 360, "2019-01-01"), _zoned(
        "P", 14, 40, 360, "2019-01-01"
    )
    got = [t.name for t in tnm.newest_per_square([old, a, b])]
    assert (
        old.name in got and a.name in got and b.name in got
    )  # two zones: the legacy tile joins neither
    assert old.name not in [
        t.name for t in tnm.newest_per_square([old, a])
    ]  # one zone: it does, and loses


def test_the_second_pass_does_not_cut_a_cell_below_the_minimum():
    requests_seen = []

    def down(url, params, timeout):
        requests_seen.append(params["bbox"])
        raise TimeoutError("504")

    c = tnm.TnmClient(
        get_json=down,
        sleep=lambda s: None,
        attempts=1,
        workers=1,
        cell_deg=0.2,
        min_cell_deg=0.1,
    )
    res = c.tiles((0, 0, 0.2, 0.2), allow_incomplete=True)
    assert (
        len(requests_seen) == 1 + 4 + 4
    )  # the cell, its four quarters, then each quarter once more: no cut of those
    assert (
        all(abs((f[2] - f[0]) - 0.1) < 1e-9 for f in res.failed_cells)
        and len(res.failed_cells) == 4
    )


def test_a_size_that_is_not_a_number_is_no_size():
    bad = item("P", 1, 1)
    bad["sizeInBytes"] = "n/a"
    assert tnm._tile_of(bad).size is None


def test_the_bucket_listing_is_capped_and_refuses_no_states():
    for states in ((), None, ""):
        with pytest.raises(ValueError, match="needs states"):
            tnm.S3Index(states)
    with pytest.raises(ValueError, match="s3_fallback_states is empty"):
        tnm.TnmClient(s3_fallback_states=())
    ns = 'xmlns="http://s3.amazonaws.com/doc/2006-03-01/"'

    def endless(
        url, params, timeout
    ):  # a listing that is always truncated, with the same token
        return f"<ListBucketResult {ns}><IsTruncated>true</IsTruncated><NextContinuationToken>t</NextContinuationToken></ListBucketResult>"

    idx = tnm.S3Index("all", get_text=endless, max_pages=5, sleep=lambda s: None)
    with pytest.raises(OSError, match="passed its cap"):
        idx.projects()
    now = [0.0]
    slow = tnm.S3Index(
        "all",
        get_text=endless,
        deadline_s=10,
        clock=lambda: now.__setitem__(0, now[0] + 6) or now[0],
        sleep=lambda s: None,
    )
    with pytest.raises(OSError, match="passed its cap"):
        slow.projects()


def test_the_tnm_call_goes_through_the_host_checks_and_is_size_capped(monkeypatch):
    from databricks.labs.gbx.core import _http

    seen = {}

    class Resp:
        def raise_for_status(self):
            pass

        def iter_content(self, n):
            yield b"x" * (1024 * 1024)
            yield b"y" * (1024 * 1024)

        def __enter__(self):
            return self

        def __exit__(self, *a):
            pass

    def follow(session, url, hosts, timeout, headers=None):
        seen["url"], seen["hosts"] = url, hosts
        return Resp(), None

    monkeypatch.setattr(_http, "_follow", follow)
    with pytest.raises(OSError, match="over 1000000 bytes"):
        tnm._guarded_get(
            tnm.TNM_PRODUCTS_URL,
            {"a": 1},
            5,
            tnm.TNM_ALLOWED_HOSTS,
            max_bytes=1_000_000,
        )
    assert seen["hosts"] == tnm.TNM_ALLOWED_HOSTS and seen["url"].startswith(
        tnm.TNM_PRODUCTS_URL + "?a=1"
    )


def test_remove_tile_refuses_a_path_outside_the_folder_a_link_and_a_foreign_name(
    tmp_path,
):
    from databricks.labs.gbx.sample import dem

    out = tmp_path / "dem"
    out.mkdir()
    outside = tmp_path / "USGS_1M_13_x1y2_P.tif"
    outside.write_bytes(b"keep")
    link = out / "USGS_1M_13_x3y4_P.tif"
    os.symlink(outside, link)
    other = out / "notes.txt"
    other.write_text("keep")
    assert dem._remove_tile(str(outside), str(out)) is False
    assert dem._remove_tile(str(out / ".." / outside.name), str(out)) is False
    assert dem._remove_tile(str(link), str(out)) is False
    assert dem._remove_tile(str(other), str(out)) is False
    assert (
        outside.read_bytes() == b"keep"
        and other.read_text() == "keep"
        and os.path.islink(link)
    )
    inside = out / "USGS_1M_13_x5y6_P.tif"
    inside.write_bytes(b"x")
    assert dem._remove_tile(str(inside), str(out)) is True and not inside.exists()


def test_two_projects_of_one_state_that_each_cover_part_of_a_square_both_land():
    """Southern Ward, x64y348: TX_Pecos_Dallas_2018 covers the north of the square and TX_WestTexas_2018 the south (131 MB
    and 153 MB of a full square's 300). Keeping one per state left a 3 km strip with no 1 m height. A different project is
    never a replacement; only the same project delivered again (`_D19` then `_D24`) is.
    """
    north = tnm._tile_of(item("TX_Pecos_Dallas_2018_D19", 64, 348, "2021-11-18"))
    south = tnm._tile_of(item("TX_WestTexas_2018_D19", 64, 348, "2020-06-01"))
    assert [t.name for t in tnm.newest_per_square([north, south])] == sorted(
        [north.name, south.name]
    )
    again = tnm._tile_of(item("TX_WestTexas_2018_D24", 64, 348, "2024-06-01"))
    assert [t.name for t in tnm.newest_per_square([north, south, again])] == sorted(
        [north.name, again.name]
    )
    assert (
        tnm.project_family("TX_WestTexas_2018_D24")
        == tnm.project_family("TX_WestTexas_2018_D19")
        == "TX_WestTexas_2018"
    )
    assert tnm.project_family("TX_Pecos_Dallas_2018_D19") != tnm.project_family(
        "TX_WestTexas_2018_D19"
    )


def test_a_tile_of_another_project_of_the_same_state_is_never_marked_superseded(
    spark, tmp_path
):
    src = write_tif(str(tmp_path / "s.tif"))
    out = str(tmp_path / "dem")
    size = os.path.getsize(src)
    north = tnm._tile_of(item("TX_Pecos_Dallas_2018_D19", 64, 348, "2021-11-18", size))
    south = tnm._tile_of(item("TX_WestTexas_2018_D19", 64, 348, "2020-06-01", size))
    d = DemDownloader()
    for got in ([north], [north, south]):
        d.download_1m(
            (0, 0, 1, 1),
            out,
            spark=spark,
            _tnm=FakeTnm(got),
            _fetch=FakeFiles(src),
            part=(0, 1),
            remove_superseded=True,
        )
    ent = V.load_entries(out)
    assert ent[north.name]["status"] == "ok" and ent[south.name]["status"] == "ok"
    assert os.path.exists(os.path.join(out, north.name)) and os.path.exists(
        os.path.join(out, south.name)
    )
