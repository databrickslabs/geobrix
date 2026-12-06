"""Listing a GeoParquet path and reading footers: hidden files, filters, cloud URIs, size gates and bad files."""

import pytest

from databricks.labs.gbx.geoparquet import _files
from databricks.labs.gbx.geoparquet._footer import FooterError, decode_footer

pytestmark = pytest.mark.usefixtures("no_backoff_sleep")

CAP = 64 * 1024 * 1024


def _folder(tmp_path, fixtures_dir):
    good = (fixtures_dir / "b_geom_epsg_27700.parquet").read_bytes()
    (tmp_path / "part-0.parquet").write_bytes(good)
    (tmp_path / "sub").mkdir()
    (tmp_path / "sub" / "part-1.parquet").write_bytes(good)
    (tmp_path / "_SUCCESS").write_bytes(b"")
    (tmp_path / "_committed_123").write_bytes(b"{}")
    (tmp_path / ".gbx_scratch").mkdir()
    (tmp_path / ".gbx_scratch" / "x.parquet").write_bytes(good)
    return good


def test_list_skips_hidden_and_applies_the_filter(tmp_path, fixtures_dir):
    _folder(tmp_path, fixtures_dir)
    got = _files.list_parquet_files(str(tmp_path))
    assert [p.split(str(tmp_path))[1] for p in got] == [
        "/part-0.parquet",
        "/sub/part-1.parquet",
    ]
    only = _files.list_parquet_files(str(tmp_path), r".*/sub/.*")
    assert len(only) == 1 and only[0].endswith("sub/part-1.parquet")
    with pytest.raises(FileNotFoundError):
        _files.list_parquet_files(str(tmp_path), r".*nothing$")


def test_list_and_read_a_cloud_uri(tmp_path, fixtures_dir, monkeypatch):
    from pyarrow import fs as pafs

    good = _folder(tmp_path, fixtures_dir)
    monkeypatch.setattr(
        _files, "_cloud_fs", lambda uri: (pafs.LocalFileSystem(), str(tmp_path))
    )
    got = _files.list_parquet_files("s3://bucket/roads")
    assert sorted(p.rsplit("/", 1)[1] for p in got) == [
        "part-0.parquet",
        "part-1.parquet",
    ]
    assert all(p.startswith("s3://") for p in got)

    monkeypatch.setattr(
        _files,
        "_cloud_fs",
        lambda uri: (pafs.LocalFileSystem(), str(tmp_path / "part-0.parquet")),
    )
    data = _files.read_footer_bytes("s3://bucket/roads/part-0.parquet", cap_bytes=CAP)
    n = int.from_bytes(good[-8:-4], "little")
    assert data == good[-8 - n : -8]


def test_read_footer_bytes_matches_the_tail(fixtures_dir):
    p = fixtures_dir / "b_gpq11_projjson_27700_bbox.parquet"
    data = p.read_bytes()
    got = _files.read_footer_bytes(str(p), cap_bytes=CAP)
    decode_footer(got)
    assert data.endswith(got + len(got).to_bytes(4, "little") + b"PAR1")


def test_footer_bytes_refuses_bad_files(tmp_path, fixtures_dir):
    good = (fixtures_dir / "b_geom_epsg_27700.parquet").read_bytes()
    cases = {
        "empty.parquet": (b"", "0 bytes"),
        "notes.txt": (b"this is not parquet at all", "magic PAR1"),
        "truncated.parquet": (good[:300], "magic PAR1"),
        "badlen.parquet": (
            good[:-8] + (10**8).to_bytes(4, "little") + b"PAR1",
            "larger than the file",
        ),
    }
    for name, (data, match) in cases.items():
        p = tmp_path / name
        p.write_bytes(data)
        with pytest.raises(FooterError, match=match) as e:
            _files.read_footer_bytes(str(p), cap_bytes=CAP)
        assert name in str(e.value)


def test_footer_over_the_cap_is_refused(fixtures_dir):
    p = fixtures_dir / "b_geom_epsg_27700.parquet"
    with pytest.raises(FooterError, match="over the 100-byte cap"):
        _files.read_footer_bytes(str(p), cap_bytes=100)
