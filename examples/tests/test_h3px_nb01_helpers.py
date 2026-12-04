"""NB01's NASS and Census helpers, on tiny synthetic files and a fake Spark (no workspace, no network).

The notebook's cells run the helpers' own source: cell 11 holds `iowa_corn_yields` (the stream filter over the NASS
Quick Stats gz), `kept_nass_file` (the skip check against the table's recorded name and size), `nass_file_url` (the
link parser for the dated file name) and `stage_nass_file` (the size-checked fetch with three tries, on a stub `requests`
and a fake `fetch_files`); cell 13 holds
`shapefile_zip_valid` (the Census county zip check). Only the function definitions and the constant they read are
extracted with `ast`, because the cells' top level calls Spark and `dbutils`. Run:
  gbx:test:notebooks --path test_h3px_nb01_helpers.py
"""

import ast
import datetime as dt
import gzip
import json
import os
import pathlib
import re
import zipfile

import pytest

NOTEBOOK = pathlib.Path(__file__).resolve().parents[1] / "notebooks" / "h3-pixels-crop-yield" / "01_download.ipynb"
CONFIG_NB = NOTEBOOK.with_name("config_nb.ipynb")
YIELD = "CORN, GRAIN - YIELD, MEASURED IN BU / ACRE"


def _cell_with(marker):
    cells = json.loads(NOTEBOOK.read_text())["cells"]
    return next("".join(c["source"]) for c in cells if c["cell_type"] == "code" and marker in "".join(c["source"]))


def _namespace(marker, funcs, consts=(), **extra):
    """Exec only the named functions (and constants) of the cell holding `marker`, with `extra` as the cell's globals."""
    tree = ast.parse(_cell_with(marker))
    keep = [n for n in tree.body
            if (isinstance(n, ast.FunctionDef) and n.name in funcs)
            or (isinstance(n, ast.Assign) and any(isinstance(t, ast.Name) and t.id in consts for t in n.targets))]
    assert len(keep) == len(funcs) + len(consts), "a helper or constant moved out of its cell"
    ns = {"os": os, "re": re, "gzip": gzip, "zipfile": zipfile, **extra}
    exec(compile(ast.Module(keep, []), str(NOTEBOOK), "exec"), ns)  # noqa: S102 - the notebook's own definitions
    return ns


# ---- iowa_corn_yields --------------------------------------------------------------------------------------------

COLS = ["SOURCE_DESC", "SECTOR_DESC", "SHORT_DESC", "AGG_LEVEL_DESC", "STATE_ALPHA", "STATE_ANSI", "ASD_CODE", "ASD_DESC",
        "COUNTY_ANSI", "REFERENCE_PERIOD_DESC", "YEAR", "VALUE"]


def _row(short=YIELD, agg="COUNTY", source="SURVEY", state="IA", state_ansi="19", asd="10", asd_desc="NORTHWEST",
         county="001", period="YEAR", year="2023", value="198.5"):
    vals = {"SOURCE_DESC": source, "SECTOR_DESC": "CROPS", "SHORT_DESC": short, "AGG_LEVEL_DESC": agg,
            "STATE_ALPHA": state, "STATE_ANSI": state_ansi, "ASD_CODE": asd, "ASD_DESC": asd_desc,
            "COUNTY_ANSI": county, "REFERENCE_PERIOD_DESC": period, "YEAR": year, "VALUE": value}
    return "\t".join(vals[c] for c in COLS)


def _gz(tmp_path, rows):
    path = tmp_path / "qs.txt.gz"
    with gzip.open(path, "wt", encoding="utf-8") as fh:
        fh.write("\n".join(["\t".join(COLS), *rows]) + "\n")
    return str(path)


def _yields():
    return _namespace("def iowa_corn_yields", ("iowa_corn_yields",), ("NASS_YIELD",))["iowa_corn_yields"]


def test_a_county_yield_is_kept_with_its_fips_year_value_and_district(tmp_path):
    path = _gz(tmp_path, [_row(county="153", year="2022", value="1,234.5", asd="30", asd_desc="NORTH CENTRAL"),
                          _row(county="5", year="2023", value="201", state_ansi="9", asd="90", asd_desc="SOUTHEAST")])
    assert _yields()(path) == [("19153", 2022, 1234.5, 30, "North Central"), ("09005", 2023, 201.0, 90, "Southeast")]


def test_rows_that_are_not_an_iowa_county_annual_survey_yield_are_dropped(tmp_path):
    keep = _row(county="001", value="180.0")
    drops = [
        _row(state="NE", state_ansi="31"),                                # another state
        _row(short="SOYBEANS - YIELD, MEASURED IN BU / ACRE"),            # another commodity
        _row(short="CORN, GRAIN - PRODUCTION, MEASURED IN BU"),           # another statistic
        _row(agg="STATE", county=""),                                     # state level
        _row(agg="AGRICULTURAL DISTRICT", county=""),                     # district level
        _row(period="YEAR - AUG FORECAST"),                               # not the annual figure
        _row(source="CENSUS"),                                            # not the survey
        _row(value="(D)"),                                                # suppressed
        _row(value="(NA)"),                                               # no value
        _row(value=" "),                                                  # blank value
        _row(county="", value="170.0"),                                   # OTHER (COMBINED) COUNTIES has no code
        _row(value="-5"),                                                # not a plain number
    ]
    assert [r[0] for r in _yields()(_gz(tmp_path, [*drops, keep]))] == ["19001"]


def test_the_state_argument_picks_the_state(tmp_path):
    path = _gz(tmp_path, [_row(), _row(state="NE", state_ansi="31", county="003", value="150.0")])
    assert [r[0] for r in _yields()(path, state="NE")] == ["31003"]
    assert [r[0] for r in _yields()(path)] == ["19001"]


def test_a_file_with_no_yield_rows_gives_nothing(tmp_path):
    assert _yields()(_gz(tmp_path, [_row(short="OATS - YIELD, MEASURED IN BU / ACRE")])) == []


# ---- kept_nass_file ----------------------------------------------------------------------------------------------


class _Rows:
    def __init__(self, props):
        self._props = props

    def collect(self):
        return [{"key": k, "value": v} for k, v in self._props.items()]


class _Catalog:
    def __init__(self, exists):
        self._exists = exists

    def tableExists(self, name):
        assert name == "nass_county_yield"
        return self._exists


class _Years:
    def __init__(self, years):
        self._years = years

    def collect(self):
        return [{"year": y} for y in self._years]


class _Spark:
    def __init__(self, exists=True, props=None, years=(2023,)):
        self.catalog = _Catalog(exists)
        self._props = props or {}
        self._years = years

    def sql(self, stmt):
        if stmt == "SELECT DISTINCT year FROM nass_county_yield":
            return _Years(self._years)
        assert stmt == "SHOW TBLPROPERTIES nass_county_yield"
        return _Rows(self._props)


def _nass_published():
    """`nass_published`, read from the config notebook's own cell."""
    cells = json.loads(CONFIG_NB.read_text())["cells"]
    src = next("".join(c["source"]) for c in cells if c["cell_type"] == "code" and "def nass_published" in "".join(c["source"]))
    node = next(n for n in ast.parse(src).body if isinstance(n, ast.FunctionDef) and n.name == "nass_published")
    ns = {}
    exec(compile(ast.Module([node], []), str(CONFIG_NB), "exec"), ns)  # noqa: S102 - the notebook's own definition
    return ns["nass_published"]


def _kept(nass_file, spark, force=False, seasons=(2023,)):
    ns = _namespace("def kept_nass_file", ("kept_nass_file", "nass_release_due"), NASS_FILE=str(nass_file), FORCE_REBUILD=force,
                    spark=spark, SEASONS=list(seasons), dt=dt, nass_published=_nass_published())
    return ns["kept_nass_file"]()


def _staged(tmp_path, nbytes=10):
    f = tmp_path / "qs_crops.txt.gz"
    f.write_bytes(b"x" * nbytes)
    return f


def test_a_whole_staged_file_that_built_the_table_is_kept(tmp_path):
    f = _staged(tmp_path, 10)
    spark = _Spark(props={"gbx.source_name": "qs.crops_20261101.txt.gz", "gbx.source_bytes": "10"})
    assert _kept(f, spark) == ("qs.crops_20261101.txt.gz", 10)


@pytest.mark.parametrize("why", ["force", "no table", "no file", "no name", "no size", "size differs"])
def test_the_staged_file_is_not_kept_unless_everything_agrees(tmp_path, why):
    f = _staged(tmp_path, 10)
    props = {"gbx.source_name": "qs.crops_20261101.txt.gz", "gbx.source_bytes": "10"}
    force, exists = why == "force", why != "no table"
    if why == "no file":
        f.unlink()
    if why == "no name":
        del props["gbx.source_name"]
    if why == "no size":
        del props["gbx.source_bytes"]
    if why == "size differs":
        props["gbx.source_bytes"] = "11"  # the table was built from a larger file, so this one was cut short
    assert _kept(f, _Spark(exists, props), force) is None


def test_a_table_that_lacks_a_season_year_is_not_kept(tmp_path, capsys):
    f = _staged(tmp_path, 10)
    props = {"gbx.source_name": "qs.crops_20261101.txt.gz", "gbx.source_bytes": "10"}
    assert _kept(f, _Spark(props=props, years=(2022, 2023)), seasons=(2022, 2023)) == ("qs.crops_20261101.txt.gz", 10)
    assert _kept(f, _Spark(props=props, years=(2023,)), seasons=(2022, 2023)) is None  # 2022 is new: fetch the file again
    assert "[2022]" in capsys.readouterr().out
    assert _kept(f, _Spark(props=props, years=(2018, 2022, 2023)), seasons=(2023,)) is not None  # extra years are fine


def test_a_season_that_is_not_published_yet_does_not_refetch_the_file(tmp_path, capsys):
    f = _staged(tmp_path, 10)
    props = {"gbx.source_name": "qs.crops_20261101.txt.gz", "gbx.source_bytes": "10"}
    # 2099 yields come out in February 2100, so the file staged today cannot hold them
    assert _kept(f, _Spark(props=props, years=(2023, 2024)), seasons=(2024, 2099)) == ("qs.crops_20261101.txt.gz", 10)
    assert capsys.readouterr().out == ""


def test_a_pending_season_that_was_published_after_the_file_was_staged_refetches_it(tmp_path, capsys):
    f = _staged(tmp_path, 10)
    stamp = dt.datetime(2020, 6, 1).timestamp()
    os.utime(f, (stamp, stamp))  # staged in June 2020; the 2020 county yields came out in February 2021
    props = {"gbx.source_name": "qs.crops_20200601.txt.gz", "gbx.source_bytes": "10"}
    assert _kept(f, _Spark(props=props, years=(2019,)), seasons=(2019, 2020)) is None
    assert "[2020]" in capsys.readouterr().out


@pytest.mark.parametrize("year, staged, today, due", [
    (2025, dt.date(2025, 12, 1), dt.date(2026, 3, 1), True),    # staged before the release, checked after it
    (2025, dt.date(2026, 2, 1), dt.date(2026, 3, 1), False),    # staged on the release day: the file has it
    (2025, dt.date(2025, 12, 1), dt.date(2026, 1, 31), False),  # not released yet
    (2025, dt.date(2026, 2, 1), dt.date(2026, 2, 1), False),
    (2025, dt.date(2025, 12, 1), dt.date(2026, 2, 1), True),    # the release day itself
])
def test_a_season_is_due_once_its_release_day_has_passed_since_the_file_was_staged(year, staged, today, due):
    release_due = _namespace("def nass_release_due", ("nass_release_due",), dt=dt)["nass_release_due"]
    assert release_due(year, staged, today) is due


# ---- nass_published (config_nb) ----------------------------------------------------------------------------------


def test_every_season_with_yields_is_published():
    assert _nass_published()([2023, 2024, 2025], {2018, 2023, 2024, 2025}) == ([2023, 2024, 2025], [])


def test_a_trailing_season_with_no_yields_is_pending():
    assert _nass_published()([2023, 2024, 2025, 2026], {2023, 2024, 2025}) == ([2023, 2024, 2025], [2026])
    assert _nass_published()([2026], {2023, 2024, 2025}) == ([], [2026])


def test_a_season_missing_before_the_latest_year_is_an_error():
    with pytest.raises(ValueError, match=r"\[2024\]"):
        _nass_published()([2023, 2024, 2025], {2023, 2025})
    with pytest.raises(ValueError, match=r"\[2024\]"):
        _nass_published()([2024, 2026], {2023, 2025})  # a gap, even with a pending year after it


def test_an_empty_table_publishes_nothing():
    assert _nass_published()([2023, 2024], set()) == ([], [2023, 2024])


# ---- nass_year_looks_right ---------------------------------------------------------------------------------------


def _looks_right():
    return _namespace("def nass_year_looks_right", ("nass_year_looks_right",))["nass_year_looks_right"]


@pytest.mark.parametrize("counties, lo, hi, ok", [
    (99, 150.0, 240.0, True),   # a full year
    (93, 105.0, 211.0, True),   # a year with a few counties unpublished
    (50, 60.0, 300.0, True),    # the edges are inside
    (49, 150.0, 240.0, False),  # too few counties
    (100, 150.0, 240.0, False),  # Iowa has 99
    (99, 49.9, 240.0, False),   # a yield below 50
    (99, 150.0, 300.1, False),  # a yield above 300
])
def test_a_year_of_county_yields_must_look_like_iowa_corn(counties, lo, hi, ok):
    assert _looks_right()(counties, lo, hi) is ok


# ---- shapefile_zip_valid -----------------------------------------------------------------------------------------

MEMBERS = ("county.shp", "county.shx", "county.dbf", "county.prj")


def _zip(path, members=MEMBERS):
    with zipfile.ZipFile(path, "w", zipfile.ZIP_STORED) as z:
        for m in members:
            z.writestr(m, b"dummy-bytes-" + m.encode())
    return str(path)


def _valid():
    return _namespace("def shapefile_zip_valid", ("shapefile_zip_valid",))["shapefile_zip_valid"]


def test_a_zip_with_the_four_shapefile_members_is_valid(tmp_path):
    assert _valid()(_zip(tmp_path / "ok.zip")) is True


@pytest.mark.parametrize("missing", [".shp", ".shx", ".dbf", ".prj"])
def test_a_zip_missing_a_member_is_not_valid(tmp_path, missing):
    path = _zip(tmp_path / "short.zip", [m for m in MEMBERS if not m.endswith(missing)])
    assert _valid()(path) is False


def test_a_zip_with_a_corrupt_member_is_not_valid(tmp_path):
    path = pathlib.Path(_zip(tmp_path / "bad.zip"))
    path.write_bytes(path.read_bytes().replace(b"dummy-bytes-county.dbf", b"DUMMY-bytes-county.dbf"))  # the CRC no longer matches
    assert _valid()(str(path)) is False


def test_a_file_that_is_not_a_zip_or_is_empty_or_absent_is_not_valid(tmp_path):
    junk, empty = tmp_path / "junk.zip", tmp_path / "empty.zip"
    junk.write_bytes(b"<html>403 Forbidden</html>")
    empty.write_bytes(b"")
    assert [_valid()(str(p)) for p in (junk, empty, tmp_path / "absent.zip")] == [False, False, False]


# ---- nass_file_url and stage_nass_file ---------------------------------------------------------------------------

DATASETS_URL = "https://www.nass.usda.gov/datasets/"
LINK = "/sites/default/files/datasets/qs.crops_20261201.txt.gz"
URL = "https://www.nass.usda.gov" + LINK


class _Requests:
    """A stub `requests`: the datasets page, and the Content-Length of the file's HEAD."""

    def __init__(self, page="", length="1000"):
        self.page, self.length, self.calls, self.checked = page, length, [], False

    def get(self, url, timeout):
        self.calls.append(("get", url))
        stub = self
        return type("Page", (), {"text": self.page, "raise_for_status": lambda self: setattr(stub, "checked", True)})()

    def head(self, url, allow_redirects, timeout):
        self.calls.append(("head", url))
        return type("Head", (), {"headers": {"Content-Length": self.length}})()


def _fetch_ns(requests, valid=(True,), tmp_path=None, force=False, funcs=("nass_file_url", "stage_nass_file")):
    """The cell's fetch helpers on a stub `requests` and a fake `fetch_files` that answers `valid`, one per try."""
    calls, answers = [], iter(valid)

    def fetch_files(rows, out_dir, whole, hosts, force, spark, label):
        calls.append({"rows": rows, "dir": out_dir, "whole": whole, "hosts": hosts, "force": force, "label": label})
        ok = next(answers)
        return type("Got", (), {"first": lambda self: {"is_out_file_valid": ok}})()

    ns = _namespace("def nass_file_url", funcs, requests=requests, NASS_DATASETS_URL=DATASETS_URL, NASS_DIR=str(tmp_path),
                    NASS_FILE=f"{tmp_path}/qs_crops.txt.gz", FORCE_REBUILD=force, fetch_files=fetch_files, spark=None)
    return ns, calls


def test_the_dated_crops_link_on_the_datasets_page_becomes_an_absolute_url(tmp_path):
    page = f'<a href="/sites/default/files/datasets/qs.animals_20261201.txt.gz">a</a> <a href="{LINK}">crops</a> <a href="/x.zip">z</a>'
    req = _Requests(page)
    ns, _ = _fetch_ns(req, tmp_path=tmp_path)
    assert ns["nass_file_url"]() == URL
    assert req.calls == [("get", DATASETS_URL)] and req.checked


@pytest.mark.parametrize("page", ["<html>nothing here</html>", '<a href="/sites/default/files/datasets/qs.crops_2026.txt.gz">short date</a>'])
def test_a_page_without_a_dated_crops_link_fails_with_the_fix_named(tmp_path, page):
    ns, _ = _fetch_ns(_Requests(page), tmp_path=tmp_path)
    with pytest.raises(AssertionError, match=r"no qs\.crops_<date>\.txt\.gz link on"):
        ns["nass_file_url"]()


def test_the_staged_file_is_whole_only_at_the_size_the_server_gave(tmp_path):
    ns, calls = _fetch_ns(_Requests(f'<a href="{LINK}">c</a>', length="10"), tmp_path=tmp_path)
    ns["stage_nass_file"]()
    assert len(calls) == 1 and calls[0]["rows"] == [("qs.crops_20261201.txt.gz", "crops", URL, "qs_crops.txt.gz")]
    assert calls[0]["dir"] == str(tmp_path) and calls[0]["hosts"] == ("www.nass.usda.gov",) and calls[0]["label"] == "NASS"
    whole = calls[0]["whole"]
    target = tmp_path / "qs_crops.txt.gz"
    assert whole(str(target)) is False  # not there yet
    target.write_bytes(b"x" * 9)
    assert whole(str(target)) is False  # a cut-short transfer
    target.write_bytes(b"x" * 10)
    assert whole(str(target)) is True


def test_a_short_body_is_fetched_again_and_only_the_first_try_may_force(tmp_path):
    ns, calls = _fetch_ns(_Requests(f'<a href="{LINK}">c</a>'), valid=(False, True), tmp_path=tmp_path, force=True)
    assert ns["stage_nass_file"]().first()["is_out_file_valid"] is True
    assert [c["force"] for c in calls] == [True, False]


def test_three_short_bodies_fail_the_cell(tmp_path):
    ns, calls = _fetch_ns(_Requests(f'<a href="{LINK}">c</a>'), valid=(False, False, False), tmp_path=tmp_path)
    with pytest.raises(RuntimeError, match="did not download whole in 3 tries"):
        ns["stage_nass_file"]()
    assert len(calls) == 3


@pytest.mark.parametrize("length", ["", "chunked"])
def test_a_missing_or_odd_content_length_stops_before_any_fetch(tmp_path, length):
    ns, calls = _fetch_ns(_Requests(f'<a href="{LINK}">c</a>', length=length), tmp_path=tmp_path)
    with pytest.raises(AssertionError, match="no Content-Length"):
        ns["stage_nass_file"]()
    assert calls == []


# ---- STAGE_FIELD_DETECTION ----------------------------------------------------------------------------------------------------


def _settings_cell():
    cells = json.loads(CONFIG_NB.read_text())["cells"]
    return next("".join(c["source"]) for c in cells if "USER SETTINGS" in "".join(c["source"]))


def test_field_detection_inputs_are_staged_by_default_and_a_preset_value_wins():
    cell = _settings_cell()
    start = cell.index("STAGE_FIELD_DETECTION =")
    line = cell[start:cell.index("\n", start)]
    ns = {}
    exec(line, ns)
    assert ns["STAGE_FIELD_DETECTION"] is True
    ns = {"STAGE_FIELD_DETECTION": False}  # set before `%run ./config_nb`
    exec(line, ns)
    assert ns["STAGE_FIELD_DETECTION"] is False


@pytest.mark.parametrize("marker", ["StacClient(catalog=S2_STAC_URL", "ftw_published_assets(bbox, season)", "# True colour:"])
def test_the_sentinel2_ftw_and_true_colour_cells_run_only_when_the_setting_is_on(marker):
    src = _cell_with(marker)
    gate = src.index("if STAGE_FIELD_DETECTION:")
    assert gate < src.index(marker)  # the work sits inside the gate
    tail = src[gate:]
    assert "\nelse:\n    print(" in tail and "STAGE_FIELD_DETECTION is False" in tail.split("\nelse:\n")[1]
    ast.parse(src)  # the indentation is still one valid cell


def test_the_expected_datasets_follow_the_setting():
    src = _cell_with("expected = {")
    assert 'expected |= {"sentinel2", "ftw_published"} if STAGE_FIELD_DETECTION else set()' in src
