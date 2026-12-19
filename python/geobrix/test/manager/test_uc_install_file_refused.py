"""gbx.uc.install on a Databricks SQL version that refuses a catalog object reading a FILE (2026.49 and later).

The CREATE of gbx_rst_fromfile and its helpers is refused with FILE_ACCESS_IN_CATALOG_OBJECT. The install skips that one
function with a warning and creates every other; any other error still raises.
"""

import pytest

from databricks.labs.gbx import uc

REFUSAL = (
    "[FILE_ACCESS_IN_CATALOG_OBJECT.READ] File access in the view or function is limited to reading BLOBs. "
    "SQLSTATE: 0A000"
)
OTHER = ["gbx_rst_pixelwidth", "gbx_rst_pixelheight"]
FROMFILE = "gbx_rst_fromfile"


class _Spark:
    """Records each statement; a CREATE that mentions `refuse` raises `error`."""

    def __init__(self, refuse, error):
        self.stmts, self.refuse, self.error = [], refuse, error

    def sql(self, s):
        self.stmts.append(s)
        if s.startswith("CREATE") and any(r in s.split("(", 1)[0] for r in self.refuse):
            raise Exception(self.error)  # noqa: TRY002 - what a refused CREATE raises


@pytest.fixture
def verified(monkeypatch):
    monkeypatch.setattr(uc, "_require_env6", lambda: None)
    monkeypatch.setattr(uc, "_single_wheel", lambda d: f"{d}/geobrix-env6.whl")
    seen = []
    monkeypatch.setattr(uc, "verify", lambda spark, cat, sch, names: seen.extend(names))
    return seen


def _created(spark):
    return [s for s in spark.stmts if s.startswith("CREATE")]


def test_a_refused_fromfile_create_is_skipped_with_one_warning(verified, capsys):
    spark = _Spark(["gbx__fromfile_window", "gbx__fromfile_head", FROMFILE], REFUSAL)
    uc.install("c", "s", "/Volumes/c/s/v", spark=spark, only=[FROMFILE] + OTHER)
    out = capsys.readouterr().out
    warnings = [ln for ln in out.splitlines() if "skipped" in ln]
    assert len(warnings) == 1
    assert FROMFILE in warnings[0] and "FILE_ACCESS_IN_CATALOG_OBJECT" in warnings[0]
    assert "Fix:" in warnings[0] and "2026.48" in warnings[0]
    created = "\n".join(_created(spark))
    for name in OTHER:
        assert f".{name}" in created  # every other function was created
    # nothing of fromfile after the refused CREATE: the function itself was never sent
    assert not any(
        f".{FROMFILE}(" in s.split("\n", 1)[0]
        for s in spark.stmts
        if s.startswith("CREATE")
    )
    # the verify names exclude the skipped function and its helpers, and keep the rest
    assert FROMFILE not in verified and "gbx__fromfile_head" not in verified
    assert "gbx__fromfile_window" not in verified
    assert set(OTHER) <= set(verified)


def test_without_a_refusal_fromfile_is_created_and_verified(verified, capsys):
    spark = _Spark([], REFUSAL)
    uc.install("c", "s", "/Volumes/c/s/v", spark=spark, only=[FROMFILE] + OTHER)
    assert "skipped" not in capsys.readouterr().out
    assert {FROMFILE, "gbx__fromfile_head", "gbx__fromfile_window", *OTHER} <= set(
        verified
    )


def test_another_error_on_the_fromfile_create_raises(verified):
    spark = _Spark(["gbx__fromfile_window"], "[SOME_OTHER_ERROR] nope")
    with pytest.raises(Exception, match="SOME_OTHER_ERROR"):
        uc.install("c", "s", "/Volumes/c/s/v", spark=spark, only=[FROMFILE] + OTHER)


def test_the_refusal_on_any_other_function_still_raises(verified):
    spark = _Spark(["gbx_rst_pixelwidth"], REFUSAL)
    with pytest.raises(Exception, match="FILE_ACCESS_IN_CATALOG_OBJECT"):
        uc.install("c", "s", "/Volumes/c/s/v", spark=spark, only=[FROMFILE] + OTHER)
