"""The data-cubes example notebooks: the helpers that decide whether a step is kept or rebuilt.

``config_nb`` gives every notebook of the series ``stamp``, ``tree_digest``, ``persist`` and
``stamped_dir``. A kept table or folder carries the stamp of what it was built from, so a changed
input, a changed parameter or an interrupted build rebuilds it. These rows pin that, on the local
Delta session, by running the notebook's own helper cell.
"""

import json
import os
import pathlib

import pytest

CONFIG_NB = (
    pathlib.Path(__file__).resolve().parents[4]
    / "examples/notebooks/data-cubes/config_nb.ipynb"
)

pytestmark = pytest.mark.skipif(
    not CONFIG_NB.exists(), reason="the example notebook is not in this checkout"
)


def _helper_cell():
    for c in json.loads(CONFIG_NB.read_text())["cells"]:
        src = "".join(c["source"])
        if c["cell_type"] == "code" and "def persist(" in src:
            return src
    raise AssertionError("config_nb has no cell that defines persist")


@pytest.fixture
def gates(spark_delta, tmp_path):
    """The helper cell's namespace on the local session, with FORCE_RELOAD False; tables are dropped after."""
    ns = {"spark": spark_delta, "FORCE_RELOAD": False}
    exec(compile(_helper_cell(), str(CONFIG_NB), "exec"), ns)
    ns["tmp"] = tmp_path
    made = []
    ns["table"] = lambda name: made.append(name) or name
    yield ns
    for t in made:
        spark_delta.sql(f"DROP TABLE IF EXISTS {t}")


class Counter:
    """A make() that counts its calls and can be told to die."""

    def __init__(self, spark, rows=3, fail=False):
        self.spark, self.rows, self.fail, self.calls = spark, rows, fail, 0

    def __call__(self):
        self.calls += 1
        if self.fail:
            raise RuntimeError("the build died")
        return self.spark.range(self.rows)


def test_a_stamp_changes_with_any_part(gates):
    stamp = gates["stamp"]
    base = stamp("wells", (-104.5, 30.5, -100.5, 33.5), 28753)
    assert stamp("wells", (-104.5, 30.5, -100.5, 33.5), 28753) == base
    assert stamp("wells", (-104.5, 30.5, -100.5, 33.6), 28753) != base  # the box
    assert (
        stamp("wells", (-104.5, 30.5, -100.5, 33.5), 28754) != base
    )  # the source count
    assert stamp((-104.5, 30.5, -100.5, 33.5), "wells", 28753) != base  # the order
    assert isinstance(base, str) and len(base) == 16


def test_a_table_is_kept_only_for_the_same_stamp(gates, spark_delta):
    persist, table = gates["persist"], gates["table"]("gate_kept")
    make = Counter(spark_delta)
    df, built = persist(table, make, "a")
    assert built and make.calls == 1 and df.count() == 3
    df, built = persist(table, make, "a")
    assert not built and make.calls == 1 and df.count() == 3  # same stamp: kept
    df, built = persist(table, make, "b")
    assert built and make.calls == 2  # a changed input: rebuilt
    assert gates["table_stamp"](table) == "b"


def test_force_reload_rebuilds_a_kept_table(gates, spark_delta):
    persist, table = gates["persist"], gates["table"]("gate_force")
    make = Counter(spark_delta)
    persist(table, make, "a")
    gates["FORCE_RELOAD"] = True
    _, built = persist(table, make, "a")
    assert built and make.calls == 2


def test_a_table_without_a_stamp_is_rebuilt(gates, spark_delta):
    """A table from an older run, or one written by hand, says nothing about its input."""
    persist, table = gates["persist"], gates["table"]("gate_legacy")
    spark_delta.range(5).write.saveAsTable(table)
    make = Counter(spark_delta)
    df, built = persist(table, make, "a")
    assert built and df.count() == 3


def test_an_interrupted_rebuild_never_keeps_the_old_stamp(gates, spark_delta):
    """A built, B dies mid-build, A again: the table must be rebuilt, not kept as A."""
    persist, table = gates["persist"], gates["table"]("gate_interrupted")
    good = Counter(spark_delta, rows=3)
    persist(table, good, "a")
    with pytest.raises(RuntimeError, match="died"):
        persist(table, Counter(spark_delta, fail=True), "b")
    assert gates["table_stamp"](table) is None
    again = Counter(spark_delta, rows=4)
    df, built = persist(table, again, "a")
    assert built and again.calls == 1 and df.count() == 4


def test_a_folder_is_built_once_per_stamp(gates):
    stamped_dir, root = gates["stamped_dir"], gates["tmp"] / "out"
    calls = []

    def build(path):
        calls.append(path)
        (pathlib.Path(path) / "sub").mkdir(parents=True)
        (pathlib.Path(path) / "sub" / f"f{len(calls)}").write_text("x")

    assert stamped_dir(str(root), "a", build) is True
    assert stamped_dir(str(root), "a", build) is False  # kept
    assert len(calls) == 1
    assert stamped_dir(str(root), "b", build) is True  # changed input
    assert [p.name for p in (root / "sub").iterdir()] == [
        "f2"
    ]  # rebuilt from an empty folder


def test_a_partial_folder_is_repaired(gates):
    """A copy that died leaves files and no stamp: the next run removes them and builds again."""
    stamped_dir, root = gates["stamped_dir"], gates["tmp"] / "out"

    def dying(path):
        (pathlib.Path(path)).mkdir(parents=True)
        (pathlib.Path(path) / "half").write_text("x")
        raise RuntimeError("the copy died")

    with pytest.raises(RuntimeError, match="died"):
        stamped_dir(str(root), "a", dying)
    assert not pathlib.Path(f"{root}.stamp").exists()

    def whole(path):
        (pathlib.Path(path)).mkdir(parents=True)
        (pathlib.Path(path) / "whole").write_text("y")

    assert stamped_dir(str(root), "a", whole) is True  # same stamp, yet rebuilt
    assert [p.name for p in root.iterdir()] == ["whole"]


class _Rmtree:
    """A stand-in for ``shutil`` whose rmtree stops half way (``dies``) or removes nothing (``silent``)."""

    def __init__(self, mode):
        self.mode = mode

    def rmtree(self, path, ignore_errors=False):
        if self.mode == "dies":
            first = sorted(pathlib.Path(path).rglob("*"))[0]
            first.unlink()
            raise KeyboardInterrupt("stopped during the removal")


def _build_whole(path):
    pathlib.Path(path).mkdir(parents=True, exist_ok=True)
    (pathlib.Path(path) / "a").write_text("x")
    (pathlib.Path(path) / "b").write_text("y")


def test_a_removal_that_stopped_half_way_is_never_kept(gates):
    """The old stamp is present, the folder is half deleted, and the next run has the old stamp again."""
    stamped_dir, root = gates["stamped_dir"], gates["tmp"] / "out"
    stamped_dir(str(root), "a", _build_whole)
    real = gates["shutil"]
    gates["shutil"] = _Rmtree("dies")
    with pytest.raises(KeyboardInterrupt):
        stamped_dir(
            str(root), "b", _build_whole
        )  # the input changed: the old folder is removed first
    gates["shutil"] = real
    assert len(list(root.iterdir())) == 1  # half of it is gone
    assert (
        stamped_dir(str(root), "a", _build_whole) is True
    )  # the old stamp matches, yet it is built again
    assert sorted(p.name for p in root.iterdir()) == ["a", "b"]


def test_a_removal_that_removes_nothing_raises(gates):
    stamped_dir, root = gates["stamped_dir"], gates["tmp"] / "out"
    stamped_dir(str(root), "a", _build_whole)
    gates["shutil"] = _Rmtree("silent")
    with pytest.raises(RuntimeError, match="could not remove"):
        stamped_dir(str(root), "b", _build_whole)
    assert not pathlib.Path(f"{root}.stamp").exists()


def test_a_folder_with_files_but_no_stamp_is_rebuilt(gates):
    stamped_dir, root = gates["stamped_dir"], gates["tmp"] / "out"
    root.mkdir()
    (root / "old").write_text("x")

    def build(path):
        pathlib.Path(path).mkdir(parents=True, exist_ok=True)
        (pathlib.Path(path) / "new").write_text("y")

    assert stamped_dir(str(root), "a", build) is True
    assert [p.name for p in root.iterdir()] == ["new"]


def test_force_reload_rebuilds_a_kept_folder(gates):
    stamped_dir, root = gates["stamped_dir"], gates["tmp"] / "out"
    n = []

    def build(path):
        n.append(1)
        pathlib.Path(path).mkdir(parents=True, exist_ok=True)

    stamped_dir(str(root), "a", build)
    gates["FORCE_RELOAD"] = True
    assert stamped_dir(str(root), "a", build) is True and len(n) == 2


def test_the_tree_digest_follows_the_files(gates):
    tree_digest, root = gates["tree_digest"], gates["tmp"] / "cube"
    (root / "TMP").mkdir(parents=True)
    (root / "TMP" / "0.0.0").write_bytes(b"abcd")
    first = tree_digest(str(root))
    assert tree_digest(str(root)) == first
    (root / "TMP" / "0.0.1").write_bytes(b"ab")  # a chunk is added: a longer cube
    added = tree_digest(str(root))
    assert added != first
    (root / "TMP" / "0.0.1").write_bytes(b"abc")  # a chunk of another size
    assert tree_digest(str(root)) not in (first, added)
    same_size = tree_digest(str(root))
    os.utime(
        root / "TMP" / "0.0.1", (1_000_000_000, 1_000_000_000)
    )  # copied again: same names and sizes
    assert tree_digest(str(root)) != same_size
    assert tree_digest(str(root / "missing")) == tree_digest(str(gates["tmp"] / "none"))


NOTEBOOK_01 = CONFIG_NB.parent / "01_energy_assets_hrrr.ipynb"
NOTEBOOK_02 = CONFIG_NB.parent / "02_crop_fields_gridmet.ipynb"


def _code_of(notebook):
    """The Python code cells of ``notebook`` (magics left out), joined."""
    cells = json.loads(notebook.read_text())["cells"]
    return "\n".join(
        "".join(c["source"])
        for c in cells
        if c["cell_type"] == "code"
        and not "".join(c["source"]).lstrip().startswith("%")
    )


def _stamp_inputs(notebook=NOTEBOOK_01):
    """Each ``stamp("<label>", ...)`` call of ``notebook`` as label -> the source text of its other arguments."""
    import ast

    found = {}
    for c in json.loads(notebook.read_text())["cells"]:
        if c["cell_type"] != "code":
            continue
        src = "".join(c["source"])
        if src.lstrip().startswith("%"):
            continue
        for node in ast.walk(ast.parse(src)):
            if (
                isinstance(node, ast.Call)
                and getattr(node.func, "id", None) == "stamp"
                and node.args
                and isinstance(node.args[0], ast.Constant)
            ):
                found[node.args[0].value] = " | ".join(
                    ast.unparse(a) for a in node.args[1:]
                )
    return found


@pytest.mark.parametrize(
    "label, needs",
    [
        ("wells", ["box", "arcgis_state(WELLSHL_URL, box)"]),
        ("pipelines", ["box", "arcgis_state"]),
        ("cube", ["box", "hours", "tree_digest(cube_path)"]),
        ("wells_t", ["cube_stamp", "wells_src", "bilinear", "tag:uri"]),
        ("cells_t", ["cube_stamp", "pipes_src", "cells", "tag:uri"]),
        ("hour", ["one_hour", "names"]),
        ("hour_table", ["tree_digest(hour_store)"]),
        ("pyramid", ["tms", "cube_stamp"]),
    ],
)
def test_each_stamp_of_the_notebook_names_its_inputs(label, needs):
    """Dropping one input from a stamp would keep a stale result; this pins what feeds each one."""
    inputs = _stamp_inputs()
    assert label in inputs, f"the notebook has no stamp({label!r}, ...)"
    for need in needs:
        assert need in inputs[label], f"stamp({label!r}) no longer includes {need}"


@pytest.mark.parametrize(
    "label, needs",
    [
        ("csb", ["CSB_ZIP_URL", "'19'", "http_state(CSB_ZIP_URL)"]),
        ("fields", ["csb_src", "county", "seasons", "CORN"]),
        ("gridmet", ["http_state(u)", "urls"]),
        ("cube", ["gridmet_src", "iowa", "seasons", "variables"]),
        ("field_days", ["cube_stamp", "fields_stamp", "STATS", "SEASON", "tag:crops"]),
        ("pyramid", ["native", "cube_stamp", "tmmx", "last", "SEASON"]),
    ],
)
def test_each_stamp_of_notebook_02_names_its_inputs(label, needs):
    """The same pin for the corn-field notebook: a stamp that drops an input keeps a stale table or store."""
    inputs = _stamp_inputs(NOTEBOOK_02)
    assert label in inputs, f"notebook 02 has no stamp({label!r}, ...)"
    for need in needs:
        assert need in inputs[label], f"stamp({label!r}) no longer includes {need}"


def test_the_cube_of_notebook_02_is_stamped_with_its_files_last():
    """The cube table's stamp is its inputs and the digest of its files, written after the write and the tag, and the
    steps after it read that stamp."""
    code = _code_of(NOTEBOOK_02)
    gate = "table_stamp(cube_table) != stamp(cube_src, tree_digest(cube_root))"
    write = "set_table_stamp(cube_table, stamp(cube_src, tree_digest(cube_root)))"
    assert gate in code and write in code
    assert code.index("gbx_zarr_tag(") < code.index(
        write
    )  # the stamp is the last step of the build
    assert "cube_stamp = table_stamp(cube_table)" in code


NOTEBOOK_03 = CONFIG_NB.parent / "03_shipping_ais_era5.ipynb"


@pytest.mark.parametrize(
    "label, needs",
    [
        ("ais_day", ["url", "box", "VESSEL_TYPES", "THIN_MINUTES", "http_state(url)"]),
        ("ais", ["day_stamps"]),
        ("era5", ["BUCKET", "STORE", "VARIABLES", "start", "end", "box"]),
        ("cube", ["era5_src", "tree_digest(cube_path)"]),
        (
            "exposure",
            ["cube_stamp", "ais_src", "bilinear", "linear", "PT1H", "tag:helene"],
        ),
        ("vessel_hours", ["exposure_stamp"]),
    ],
)
def test_each_stamp_of_notebook_03_names_its_inputs(label, needs):
    """The same pin for the shipping notebook: a stamp that drops an input keeps a stale cut, table or ship-hour row."""
    inputs = _stamp_inputs(NOTEBOOK_03)
    assert label in inputs, f"notebook 03 has no stamp({label!r}, ...)"
    args = {
        a.lstrip("*").strip("'\"") for a in inputs[label].split(" | ")
    }  # each argument whole, not a substring
    for need in needs:
        assert (
            need in args
        ), f"stamp({label!r}) no longer includes {need}: {sorted(args)}"


def test_each_step_of_notebook_03_is_gated_on_its_stamp():
    """Each kept step of notebook 03 goes through a helper of config_nb, keyed on the stamp above it, and the cube table
    is stamped last, after the register and the tag."""
    code = _code_of(NOTEBOOK_03)
    assert "stamped_dir(day_dir, day_stamp, copy_day)" in code  # each AIS day
    assert "stamped_dir(cube_path, era5_src, copy_cut)" in code  # the ERA5 cut
    assert "table_stamp(cube_table) != cube_stamp" in code
    write = "set_table_stamp(cube_table, cube_stamp)"
    assert code.index("gbx_zarr_register(") < code.index(write)
    assert code.index("gbx_zarr_tag(") < code.index(write)
    assert "persist(exposure_table, sample_positions, exposure_stamp" in code
    assert (
        'persist(vessel_hours_table, ship_hours, stamp("vessel_hours", exposure_stamp)'
        in code
    )


NOTEBOOK_04 = CONFIG_NB.parent / "04_forecast_gefs.ipynb"


@pytest.mark.parametrize(
    "label, needs",
    [
        ("gefs", ["BUCKET", "f'{run:%Y-%m-%dT%H}'", "MEMBERS", "LEADS", "MESSAGES"]),
        (
            "cube",
            [
                "[run_stamp(r) for r in RUNS]",
                "WINDOW",
                "VARIABLES",
                "DIMS",
                "CHUNKS",
                "ATTRS",
                "FIRST",
            ],
        ),
        (
            "tiles",
            ["[run_stamp(r) for r in runs]", "WINDOW", "VARIABLES", "separatebands"],
        ),
        ("append", ["run_stamp(NEXT_RUN)"]),
        ("pyramid", ["cube_stamp", "table_id", "WebMercatorQuad", "prmsl", "SHARDS"]),
        ("ports", ["cube_stamp", "PORTS", "bilinear", "FIRST"]),
        ("ensemble", ["ports_stamp"]),
    ],
)
def test_each_stamp_of_notebook_04_names_its_inputs(label, needs):
    """The same pin for the forecast notebook: a stamp that drops an input keeps a stale run, store, pyramid or table."""
    inputs = _stamp_inputs(NOTEBOOK_04)
    assert label in inputs, f"notebook 04 has no stamp({label!r}, ...)"
    args = {  # each argument whole; a string constant without its quotes
        a[1:-1] if a[:1] in "'\"" and a[-1:] == a[:1] else a
        for a in inputs[label].split(" | ")
    }
    for need in needs:
        assert (
            need in args
        ), f"stamp({label!r}) no longer includes {need}: {sorted(args)}"


def test_each_step_of_notebook_04_is_gated_on_its_stamp():
    """Each kept step of notebook 04 goes through a helper of config_nb. The GRIB tiles are a stamped table, the store
    is stamped last after its create and its tag, the append adds its own stamp after it lands, and the append's write
    id comes from that stamp.
    """
    code = _code_of(NOTEBOOK_04)
    assert (
        "resumable_dir(run_dir(run), run_stamp(run), build)" in code
    )  # each run's files: a stopped fetch keeps its whole files
    helper = code[code.index("def resumable_dir(") : code.index("def fetch_run(")]
    assert (
        "if FORCE_RELOAD or held is not None:" in helper
    )  # only a folder of other input is emptied
    import re

    call = re.search(
        r"\n\s+build\(path\)\n", helper
    ).start()  # the call, not the comment
    assert helper.index("os.remove(marker)") < call  # the old stamp first
    assert call < helper.index('open(marker, "w")')  # and the stamp last
    assert (
        "n_new, new_bytes = run_shards(len(RUNS))" in code
    )  # the append's shards counted from their folders
    assert "persist(table, lambda: gefs_tiles(runs), stamp(" in code  # a file read once
    assert (
        "tiles = tiles_of(tiles_table, ALL_RUNS)" in code
    )  # one table of the three runs' tiles
    assert "runs_of(tiles_of(tiles_table, ALL_RUNS), [NEXT_RUN])" in code
    assert (
        "table_stamp(cube_table) not in (cube_stamp, appended_stamp)" in code
    )  # the create is kept before and after the append
    create = "set_table_stamp(cube_table, cube_stamp)"
    assert code.index('mode="create"') < code.index(create)
    assert code.index("gbx_zarr_tag(") < code.index(create)
    assert (
        "appended_stamp = f\"{cube_stamp}+{stamp('append', run_stamp(NEXT_RUN))}\""
        in code
    )
    assert "table_stamp(cube_table) != appended_stamp" in code
    append = "set_table_stamp(cube_table, appended_stamp)"
    assert code.index('mode="append"') < code.index(append)
    assert "write_id=hashlib.sha256(appended_stamp.encode())" in code
    assert 'stamped_dir(pyramid, stamp("pyramid", cube_stamp, table_id' in code
    assert "persist(ports_table, port_members, ports_stamp" in code
    assert (
        'persist(ensemble_table, port_ensemble, stamp("ensemble", ports_stamp)' in code
    )


def test_notebook_04_checks_times_in_utc_in_any_session_zone():
    """The checks compare UTC wall times, so a session in another zone runs them unchanged; nothing refuses it."""
    code = _code_of(NOTEBOOK_04)
    assert (
        "timestampadd(MICROSECOND, unix_micros(`{column}`), TIMESTAMP_NTZ'1970-01-01 00:00:00')"
        in code
    )  # from the instant, not a wall-clock round trip
    assert "convert_timezone" not in code
    assert "spark.sql.session.timeZone is UTC" not in code  # no refusal
    for where in (
        'utc("init_time").alias("init_time"), "lead_time", "member").collect()',  # check_tiles
        'groupBy(utc("init_time").alias("init_time"), lead_hours',  # the valid-hour pairs
        'hour_rows.select(utc("init_time").alias("init_time"), lead_hours',
    ):  # after the append
        assert where in code, where
    assert (
        'F.unix_micros("init_time") == widest["init_us"]' in code
    )  # the widest hour found by instant


def _utc_helper(notebook=NOTEBOOK_04):
    """The ``utc`` function of ``notebook``, as the notebook defines it."""
    import textwrap

    from pyspark.sql import functions as F

    code = _code_of(notebook)
    start = code.index("def utc(column):")
    end = code.index("TIMESTAMP_NTZ'1970-01-01 00:00:00')\")", start)
    block = code[code.rindex("\n", 0, start) + 1 : code.index("\n", end) + 1]
    scope = {"F": F}
    exec(textwrap.dedent(block), scope)
    return scope["utc"]


@pytest.mark.parametrize(
    "when",
    [
        "2024-09-26T18:00:00",  # the notebook's valid hour: EDT in New York
        "2024-11-03T05:30:00",  # 01:30 EDT, before the clocks go back
        "2024-11-03T06:00:00",  # 01:00 EST: the hour that repeats, a GEFS cycle
        "2024-11-03T06:30:00",  # 01:30 EST, the same wall time as 05:30Z
    ],
)
def test_the_notebook_04_utc_helper_gives_the_utc_hour_in_a_new_york_session(
    spark_delta, when
):
    """A New York session: utc() of an instant is its UTC wall time, in the repeated hour too, and a check that
    compares it with the naive UTC datetime passes, as the notebook's checks do."""
    import datetime as dt

    from pyspark.sql import functions as F

    utc = _utc_helper()
    want = dt.datetime.fromisoformat(when)
    seconds = int(want.replace(tzinfo=dt.timezone.utc).timestamp())
    before = spark_delta.conf.get("spark.sql.session.timeZone")
    spark_delta.conf.set("spark.sql.session.timeZone", "America/New_York")
    try:
        df = spark_delta.range(1).select(
            F.timestamp_seconds(F.lit(seconds)).alias("init_time")
        )
        got = df.select(utc("init_time").alias("t")).first()["t"]
        assert got == want, f"utc({when}Z) in New York gave {got}"
        assert (
            df.select(F.unix_seconds("init_time")).first()[0] == seconds
        )  # the instant itself
    finally:
        spark_delta.conf.set("spark.sql.session.timeZone", before)


def _all_cells_of(notebook):
    """Every code cell of ``notebook``, the %sql cells too, joined."""
    cells = json.loads(notebook.read_text())["cells"]
    return "\n".join("".join(c["source"]) for c in cells if c["cell_type"] == "code")


def test_notebook_01_groups_and_prints_times_in_utc_in_any_session_zone():
    """The coldest hour, the in-place check, the printed times and the daily figures take each time's UTC wall time,
    or its instant, so a session in another zone gives the same outputs."""
    code = _all_cells_of(NOTEBOOK_01)
    assert (
        "timestampadd(MICROSECOND, unix_micros(`{column}`), TIMESTAMP_NTZ'1970-01-01 00:00:00')"
        in code
    )
    for where in (
        'utc("time").alias("time_utc"), "mean_t2m").first()',  # the coldest hour
        'one_hour = coldest["time_utc"].strftime(',
        'wells_t.where(F.unix_micros("time") == coldest["time_us"])',  # the in-place check, by instant
        'utc("time").alias("time_utc"), "t2m", "u10", "v10", "cube_version").show(4)',
        "date(timestampadd(MICROSECOND, unix_micros(time), TIMESTAMP_NTZ'1970-01-01 00:00:00')) AS day",
        "AS first_start_utc",
        "AS last_end_utc",
        "AS coldest_hour_utc",
    ):
        assert where in code, where
    for gone in ("date(time)", 'F.lit(coldest["time"])', 'coldest["time"].strftime'):
        assert gone not in code, gone


def test_the_notebook_01_utc_day_is_the_utc_day_in_a_chicago_session(spark_delta):
    """03:00Z on 2021-02-15 is 21:00 on 02-14 in Chicago: the daily figures must still count it on 02-15."""
    import datetime as dt

    from pyspark.sql import functions as F

    utc = _utc_helper(NOTEBOOK_01)
    seconds = int(dt.datetime(2021, 2, 15, 3, tzinfo=dt.timezone.utc).timestamp())
    before = spark_delta.conf.get("spark.sql.session.timeZone")
    spark_delta.conf.set("spark.sql.session.timeZone", "America/Chicago")
    try:
        df = spark_delta.range(1).select(
            F.timestamp_seconds(F.lit(seconds)).alias("time")
        )
        row = df.select(
            F.to_date(utc("time")).alias("day"), F.to_date("time").alias("local_day")
        ).first()
        assert row["day"] == dt.date(2021, 2, 15)
        assert row["local_day"] == dt.date(
            2021, 2, 14
        )  # what date(time) gave in this session
    finally:
        spark_delta.conf.set("spark.sql.session.timeZone", before)


def test_notebook_04_reads_the_blocks_of_the_store_in_one_collect():
    """Each collect of a read frame runs a Spark job, so the store-reads step collects the blocks once."""
    code = _code_of(NOTEBOOK_04)
    assert '.where(F.col("variable").isin(VARIABLES)).collect())' in code
    assert 'blocks.where(F.col("variable") == v).collect()' not in code


def test_config_nb_reads_the_start_file_once(tmp_path):
    """The helper cell takes RUN_T0 from the start file and removes it, so a later run of the cell alone never takes an
    old start time."""
    path = "/tmp/gbx_data_cubes_t0"
    held = open(path).read() if os.path.exists(path) else None
    try:
        with open(path, "w") as fh:
            fh.write("1234.5")
        ns = {"spark": None, "FORCE_RELOAD": False}
        exec(compile(_helper_cell(), str(CONFIG_NB), "exec"), ns)
        assert ns["RUN_T0"] == 1234.5
        assert not os.path.exists(path)
        ns = {"spark": None, "FORCE_RELOAD": False}
        exec(compile(_helper_cell(), str(CONFIG_NB), "exec"), ns)
        assert ns["RUN_T0"] > 1234.5  # no file: the time the cell ran
    finally:
        if held is not None:
            with open(path, "w") as fh:
                fh.write(held)
        elif os.path.exists(path):
            os.remove(path)
