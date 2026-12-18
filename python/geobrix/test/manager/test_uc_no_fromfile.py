"""gbx_rst_fromfile has no Unity Catalog function: DBSQL 2026.49 refuses a catalog object that reads FILE contents
(FILE_ACCESS_IN_CATALOG_OBJECT.READ) when it is created, so one such CREATE stopped the whole install.
"""

import re

import pytest

from databricks.labs.gbx import manifest, uc

VOLUME_DIR = "/Volumes/c/s/v/dir"
WHEEL = "geobrix-0.6.1+env6-py3-none-any.whl"
GONE = ("gbx_rst_fromfile", "gbx__fromfile_head", "gbx__fromfile_window")
CREATE_GONE = re.compile(
    r"CREATE (?:OR REPLACE )?FUNCTION [^(]*\.(%s)\(" % "|".join(GONE)
)


class _Spark:
    """Records each statement; answers the verify lookup with every name the install created."""

    def __init__(self):
        self.stmts = []

    def sql(self, query):
        self.stmts.append(query)
        rows = []
        if "information_schema.routines" in query:
            made = [
                re.search(r"FUNCTION [^(]*?\.?`?(gbx_\w+)`?\(", s).group(1).lower()
                for s in self.stmts
                if s.startswith("CREATE")
            ]
            rows = [
                {"routine_name": n, "comment": f"geobrix {uc._public_version()}: x"}
                for n in made
            ]
        return type("R", (), {"collect": lambda _s, r=rows: r})()


def _creates(stmts):
    return [s for s in stmts if CREATE_GONE.search(s)]


def test_a_dry_run_install_creates_none_of_the_fromfile_objects():
    stmts = uc.install("cat", "sch", VOLUME_DIR, dry_run=True)
    assert stmts and _creates(stmts) == []
    assert not any(n + "(" in s for s in stmts for n in GONE)


def test_a_dry_run_install_with_stubs_names_no_fromfile_helper():
    stmts = uc.install("cat", "sch", VOLUME_DIR, dry_run=True, stubs=True)
    assert not any(h + "(" in s for s in stmts for h in GONE[1:])


def test_install_with_a_session_sends_none_of_the_fromfile_objects(monkeypatch):
    from databricks.labs.gbx.ds import _listing

    monkeypatch.setenv("DATABRICKS_ENV_VERSION", "6")
    monkeypatch.setattr(
        _listing,
        "list_files",
        lambda path, filter_regex=".*", **_kw: [
            f"{path}/{n}" for n in [WHEEL] if re.match(filter_regex, f"{path}/{n}")
        ],
    )
    spark = _Spark()
    stmts = uc.install("cat", "sch", VOLUME_DIR, spark=spark)
    assert stmts and spark.stmts[: len(stmts)] == stmts
    assert _creates(spark.stmts) == []
    assert not any(h in s for s in spark.stmts for h in GONE[1:])


def test_the_row_has_no_uc_level_and_says_where_it_runs():
    fn = manifest.load().functions["gbx_rst_fromfile"]
    assert "L4" not in fn.levels and fn.uc_note is None
    assert "notebook" in fn.stub and "job" in fn.stub
    assert "uc" not in fn.surfaces


def test_only_names_the_function_as_a_session_one():
    with pytest.raises(ValueError, match="no UC function.*run in a session only"):
        uc.install("cat", "sch", VOLUME_DIR, only=["gbx_rst_fromfile"], dry_run=True)


def test_the_stub_is_the_only_uc_form_and_reads_no_file():
    (stub,) = uc.install(
        "cat", "sch", VOLUME_DIR, only=["gbx_rst_fromfile"], stubs=True, dry_run=True
    )
    assert "raise_error" in stub and "LANGUAGE SQL" in stub
    assert "AS FILE" not in stub and "AS BINARY" not in stub
