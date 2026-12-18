"""Listing a GeoParquet path and reading footers: hidden files, filters, cloud URIs, size gates and bad files."""

import io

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


def _fake_cloud(monkeypatch, root, seen=None):
    """A ``_cloud_fs`` that resolves a URI as pyarrow's ``from_uri`` does: abfss paths start with the container, every
    scheme drops the authority from the path. It serves ``root`` as the object store and refuses an abfss URI that lost
    its account host or an s3 URI that lost its query options."""
    from urllib.parse import urlsplit

    from pyarrow import fs as pafs

    def fake(uri):
        u = urlsplit(uri)
        if seen is not None:
            seen.append(uri)
        if u.scheme == "abfss":
            assert "@" in u.netloc and u.netloc.endswith(".dfs.core.windows.net"), uri
            inner = u.netloc.split("@")[0] + u.path
        else:
            assert u.netloc, uri
            inner = u.netloc + u.path
        return pafs.SubTreeFileSystem(str(root), pafs.LocalFileSystem()), inner

    monkeypatch.setattr(_files, "_cloud_fs", fake)


@pytest.mark.parametrize(
    "uri, store",
    [
        ("s3://bucket/roads", "bucket/roads"),
        ("s3://bucket/roads/", "bucket/roads"),
        ("s3://bucket/roads?region=us-west-2", "bucket/roads"),
        ("abfss://cont@acct.dfs.core.windows.net/data/roads", "cont/data/roads"),
        ("gs://bucket/a/b", "bucket/a/b"),
    ],
)
def test_list_and_read_a_cloud_uri(tmp_path, fixtures_dir, monkeypatch, uri, store):
    root = tmp_path / "store"
    folder = root / store
    folder.mkdir(parents=True)
    good = _folder(folder, fixtures_dir)
    _fake_cloud(monkeypatch, root)

    got = _files.list_parquet_files(uri)

    from urllib.parse import urlsplit

    u = urlsplit(uri)
    prefix = f"{u.scheme}://{u.netloc}{u.path.rstrip('/')}"
    suffix = f"?{u.query}" if u.query else ""
    assert got == [
        f"{prefix}/part-0.parquet{suffix}",
        f"{prefix}/sub/part-1.parquet{suffix}",
    ]
    n = int.from_bytes(good[-8:-4], "little")
    for (
        listed
    ) in (
        got
    ):  # a listed path reads back through the same URI resolution, to the same file
        assert _files.read_footer_bytes(listed, cap_bytes=CAP) == good[-8 - n : -8]

    only = _files.list_parquet_files(uri, r".*/sub/.*")
    assert len(only) == 1 and "/sub/part-1.parquet" in only[0]


def test_list_a_cloud_file_uri_is_that_uri(tmp_path, fixtures_dir, monkeypatch):
    root = tmp_path / "store"
    (root / "bucket").mkdir(parents=True)
    (root / "bucket" / "one.parquet").write_bytes(
        (fixtures_dir / "b_geom_epsg_27700.parquet").read_bytes()
    )
    _fake_cloud(monkeypatch, root)
    assert _files.list_parquet_files("s3://bucket/one.parquet") == [
        "s3://bucket/one.parquet"
    ]


@pytest.mark.parametrize(
    "uri",
    ["s3a://bucket/key", "s3n://bucket/key", "wasbs://c@acct.blob.core.windows.net/k"],
)
def test_unsupported_cloud_scheme_gets_a_fix(uri):
    with pytest.raises(ValueError, match=r"Fix: .*s3://.*abfss://.*gs://.*Volume") as e:
        _files.list_parquet_files(uri)
    assert uri in str(e.value)
    with pytest.raises(ValueError, match="Fix:"):
        _files.read_footer_bytes(uri, cap_bytes=CAP)


@pytest.mark.parametrize(
    "path, cloud",
    [
        ("s3://bucket/key", True),
        ("abfss://c@a.dfs.core.windows.net/k", True),
        ("gs://b/k", True),
        ("dbfs:/Volumes/c/s/v/x.parquet", False),
        ("file:///tmp/x.parquet", False),
        ("file:/tmp/x.parquet", False),
        ("/Volumes/c/s/v/x.parquet", False),
        ("relative/x.parquet", False),
    ],
)
def test_is_cloud_uri(path, cloud):
    assert _files.is_cloud_uri(path) is cloud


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


def test_footer_read_touches_only_the_tail(fixtures_dir):
    data = (fixtures_dir / "b_geom_epsg_27700.parquet").read_bytes()
    n = int.from_bytes(data[-8:-4], "little")

    class Counting(io.BytesIO):
        read_bytes = 0

        def read(self, size=-1):
            out = super().read(size)
            self.read_bytes += len(out)
            return out

    fh = Counting(data)
    got = _files.read_footer_from(fh, len(data), CAP, "x.parquet")
    assert got == data[-8 - n : -8]
    assert fh.read_bytes == 8 + n < len(data)


def test_footer_read_is_retried_on_transient_errors(
    tmp_path, fixtures_dir, monkeypatch
):
    p = tmp_path / "x.parquet"
    p.write_bytes((fixtures_dir / "b_geom_epsg_27700.parquet").read_bytes())
    real = _files.read_footer_from
    calls = []

    def flaky(fh, size, cap_bytes, label):
        calls.append(1)
        if len(calls) < 3:
            raise FileNotFoundError(label)
        return real(fh, size, cap_bytes, label)

    monkeypatch.setattr(_files, "read_footer_from", flaky)
    assert _files.read_footer_bytes(str(p), cap_bytes=CAP)
    assert len(calls) == 3


def test_a_bad_footer_is_not_retried(tmp_path, monkeypatch):
    p = tmp_path / "bad.parquet"
    p.write_bytes(b"this is not parquet at all")
    calls = []
    real = _files.read_footer_from
    monkeypatch.setattr(
        _files, "read_footer_from", lambda *a: calls.append(1) or real(*a)
    )
    with pytest.raises(FooterError):
        _files.read_footer_bytes(str(p), cap_bytes=CAP)
    assert len(calls) == 1
