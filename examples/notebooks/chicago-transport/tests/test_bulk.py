"""Census bulk: the URL forms and the resumable, size-checked download (a fake server of bytes)."""

import pytest

from chicago import bulk

BLOB = bytes(range(256)) * 40  # 10,240 bytes


def _server(blob=BLOB, log=None):
    def _get(url, *, headers=None, data=None):
        a, b = headers["Range"].split("=")[1].split("-")
        if log is not None:
            log.append((int(a), int(b)))
        return blob[int(a) : int(b) + 1]

    return _get, (lambda url: {"Content-Length": str(len(blob))})


def test_lodes_urls():
    assert (
        bulk.lodes_url("IL", 2023, "od_main")
        == "https://lehd.ces.census.gov/data/lodes/LODES8/il/od/il_od_main_JT00_2023.csv.gz"
    )
    assert bulk.lodes_url("in", 2022, "od_aux").endswith("/in/od/in_od_aux_JT00_2022.csv.gz")
    assert bulk.lodes_url("il", 2023, "wac").endswith("/il/wac/il_wac_S000_JT00_2023.csv.gz")
    assert bulk.lodes_url("il", 2023, "rac").endswith("/il/rac/il_rac_S000_JT00_2023.csv.gz")
    assert bulk.lodes_url("IL", 2023, "xwalk") == "https://lehd.ces.census.gov/data/lodes/LODES8/il/il_xwalk.csv.gz"
    with pytest.raises(ValueError):
        bulk.lodes_url("il", 2023, "nope")


def test_acs_table_url():
    assert bulk.acs_tables_url(2024, "B25024") == (
        "https://www2.census.gov/programs-surveys/acs/summary_file/2024/table-based-SF/data/5YRData/acsdt5y2024-b25024.dat"
    )


def test_fetch_downloads_in_ranges_and_checks_the_size(tmp_path):
    log = []
    get, head = _server(log=log)
    out = bulk.fetch("https://x/f.bin", str(tmp_path / "d" / "f.bin"), _get=get, _head=head, chunk_bytes=4096)
    assert open(out, "rb").read() == BLOB
    assert log == [(0, 4095), (4096, 8191), (8192, 10239)]
    assert not (tmp_path / "d" / "f.bin.part").exists()


def test_fetch_resumes_a_partial_file(tmp_path):
    out = tmp_path / "f.bin"
    (tmp_path / "f.bin.part").write_bytes(BLOB[:5000])
    log = []
    get, head = _server(log=log)
    bulk.fetch("https://x/f.bin", str(out), _get=get, _head=head, chunk_bytes=4096)
    assert out.read_bytes() == BLOB and log[0][0] == 5000


def test_fetch_keeps_a_finished_file(tmp_path):
    out = tmp_path / "f.bin"
    out.write_bytes(BLOB)

    def never(url, **kw):
        raise AssertionError("no request for a finished file")

    assert bulk.fetch(
        "https://x/f.bin", str(out), _get=never, _head=lambda u: {"content-length": str(len(BLOB))}
    ) == str(out)


def test_a_short_answer_is_an_error_not_a_silent_truncation(tmp_path):
    get, head = _server()
    short = lambda url, *, headers=None, data=None: get(url, headers=headers)[:-1]  # noqa: E731
    with pytest.raises(IOError):
        bulk.fetch("https://x/f.bin", str(tmp_path / "f.bin"), _get=short, _head=head, chunk_bytes=4096)
    assert not (tmp_path / "f.bin").exists()
