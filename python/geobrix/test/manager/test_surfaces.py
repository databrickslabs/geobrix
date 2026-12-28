"""The generated surfaces: one golden rendering per output kind, the drift gate on the committed tree,
and the runtime of the generated Python API (first call registers; SQL defaults fill skipped optionals).
"""

import importlib.util
import sys
from pathlib import Path

import pytest

from databricks.labs.gbx import manifest

REPO = Path(__file__).resolve().parents[4]
FIX = Path(__file__).with_name("fixtures") / "surfaces"


def _tool(name):
    path = REPO / "scripts" / "manifest" / f"{name}.py"
    spec = importlib.util.spec_from_file_location(f"gbx_manifest_{name}", path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_python_entry_golden():
    surfaces = _tool("surfaces")
    fn = manifest.load().functions["gbx_st_makevalid"]
    assert surfaces.render_python_entry(fn) == (FIX / "st_makevalid.py.txt").read_text()


def test_doc_block_golden():
    surfaces = _tool("surfaces")
    fn = manifest.load().functions["gbx_st_makevalid"]
    assert surfaces.render_doc_block(fn) == (FIX / "st_makevalid.mdx.txt").read_text()


def test_readme_keeps_the_vizx_badge_outside_the_generated_region():
    readme = (REPO / "README.md").read_text()
    begin, end = readme.index("<!-- BEGIN GENERATED counts -->"), readme.index(
        "<!-- END GENERATED counts -->"
    )
    assert "badge/VizX-" in readme and "badge/VizX-" not in readme[begin:end]


def test_the_committed_tree_has_no_drift():
    findings = _tool("gen_surfaces").check()
    assert findings == [], "\n".join(findings)


def test_a_hand_edit_inside_a_region_is_drift(monkeypatch):
    gen = _tool("gen_surfaces")
    target = REPO / "python/geobrix/src/databricks/labs/gbx/gridx/bng/functions.py"
    edited = target.read_text().replace(
        "def bng_eastnorthasbng(", "def bng_eastnorthasbng_x(", 1
    )
    real = gen.read
    monkeypatch.setattr(gen, "read", lambda p: edited if p == target else real(p))
    assert any("gridx/bng/functions.py" in f for f in gen.check("python"))


def test_middle_optional_none_takes_the_sql_default(spark):
    """A synthetic row with two optionals (no manifest row is touched, nothing registers): the first left as
    None before the second is set gets its SQL default; a trailing None is not sent."""
    import dataclasses

    from databricks.labs.gbx import _api
    from databricks.labs.gbx.manifest import Param

    base = manifest.load().functions["gbx_st_makevalid"]
    fn = dataclasses.replace(
        base,
        params=(
            Param("geom", ("BINARY", "STRING"), "GEOMETRY"),
            Param("mode", ("STRING",), "STRING", "'linework'", py="lit"),
            Param("tolerance", ("DOUBLE",), "DOUBLE", "0.0"),
        ),
        min_args=1,
    )
    middle = [str(c) for c in _api._columns(fn, ("g", None, 2.0), fill_all=False)]
    assert len(middle) == 3 and "linework" in middle[1] and "2.0" in middle[2], middle
    trailing = _api._columns(fn, ("g", "ogc", None), fill_all=False)
    assert len(trailing) == 2


def test_a_table_function_takes_literal_constants_and_casts_its_table(spark):
    """`rst_bng_rasterize_tvf` through the Python API: the constants are hinted as the plain values the call
    renders into its SQL (a Column or a wrong count is a TypeError, a numpy scalar is its value), and the table's
    columns are cast to the types the function declares (an INT key reaches its `key string`).
    """
    import inspect

    import numpy as np

    from databricks.labs.gbx import _api, register
    from databricks.labs.gbx.rasterx import functions as rx

    params = inspect.signature(rx.rst_bng_rasterize_tvf).parameters
    assert [params[n].annotation for n in ("xmin", "xmax", "width", "height")] == [
        float,
        float,
        int,
        int,
    ]
    register(spark, only=["gbx_rst_bng_rasterize_tvf"])
    df = spark.createDataFrame(
        [(7, "TQ3080", 1.0), (7, "TQ3180", 2.0)], "key int, cellid string, value double"
    )
    canvas = (
        np.float64(530000.0),
        180000.0,
        np.float64(533000.0),
        182000.0,
        np.int64(3),
        2,
    )
    (row,) = rx.rst_bng_rasterize_tvf(df, *canvas).collect()
    assert row["key"] == "7" and row["raster"]
    with pytest.raises(TypeError, match="needs 6 arguments"):
        _api.table_by(df, "gbx_rst_bng_rasterize_tvf", 1.0)
    with pytest.raises(TypeError, match="at most 6"):
        _api.table_by(df, "gbx_rst_bng_rasterize_tvf", *canvas, 1)
    with pytest.raises(TypeError, match="is a constant of the call"):
        from pyspark.sql import functions as F

        rx.rst_bng_rasterize_tvf(df, F.col("key"), *canvas[1:])


def test_first_python_call_registers_through_the_manager_on_connect(
    monkeypatch, capsys
):
    from databricks.labs.gbx import _api, manager
    from databricks.labs.gbx.manager import messages

    from .connect_stub import ConnectStub

    spark = ConnectStub()
    seen = []

    def fake_register(s, target="session", only=None, **kw):
        seen.append(tuple(only))
        messages.reminder(s)
        return {n: object() for n in only}

    monkeypatch.setattr(manager, "register", fake_register)
    _api.ensure(spark, "gbx_bng_eastnorthasbng")
    _api.ensure(spark, "gbx_bng_eastnorthasbng")
    assert seen == [("gbx_bng_eastnorthasbng",)]
    assert capsys.readouterr().out.count("geobrix 0.6: ") == 1


# --- the generator's less-travelled paths ---------------------------------------------------------------


def test_docs_section_first_insertion_keeps_prose_and_drops_the_parameter_list():
    gen = _tool("gen_surfaces")
    section = (
        "<Tier both/> <Impl udtf/>\n\nIntro.\n\n"
        "**Signature:** `f(a)` — does X.\n\n"
        "**Parameters:**\n- `a` - thing\n\nMore.\n"
    )
    out = gen._docs_section(section, "<!--REGION-->\n")
    assert out.startswith("<!--REGION-->\n")
    assert out.index("<Impl udtf/>") > out.index("<!--REGION-->")
    assert "Does X." in out and "More." in out and "Intro." in out
    assert "**Parameters:**" not in out and "Signature" not in out


def test_docs_section_keeps_a_parameters_paragraph_that_is_not_the_signatures():
    """A **Parameters:** paragraph elsewhere (in a note, say) is hand-written prose: it stays, and check()
    names it, rather than the generator deleting it."""
    gen = _tool("gen_surfaces")
    section = (
        "<Tier both/>\n\n**Signature:** `f(a)` — does X.\n\nMid.\n\n"
        ":::note\n**Parameters:**\n- `a` - kept\n:::\n"
    )
    assert "- `a` - kept" in gen._docs_section(section, "<!--R-->\n")


def test_check_names_a_hand_written_parameters_paragraph_beside_a_region():
    gen = _tool("gen_surfaces")
    page = gen.REPO / "docs/docs/api/availability.mdx"
    text = "{/* END GENERATED gbx_x */}\n\n**Parameters:**\n- `a` - thing\n\n### next\n"
    (found,) = gen._hand_parameters(page, text)
    assert "hand-written **Parameters:**" in found and "gbx_x" in found
    assert gen._hand_parameters(page, "{/* END GENERATED gbx_x */}\n\nProse.\n") == []


def _check_with(monkeypatch, edit):
    gen = _tool("gen_surfaces")
    target = REPO / "python/geobrix/src/databricks/labs/gbx/gridx/bng/functions.py"
    real = gen.read
    monkeypatch.setattr(
        gen, "read", lambda p: edit(real(p)) if p == target else real(p)
    )
    return gen.check("python")


def test_check_names_a_hand_written_def_that_repeats_a_generated_one(monkeypatch):
    found = _check_with(
        monkeypatch,
        lambda t: t + "\n\ndef bng_eastnorthasbng(easting):\n    return easting\n",
    )
    assert any("bng_eastnorthasbng is defined twice" in f for f in found)


def test_check_names_a_module_that_stopped_importing_api(monkeypatch):
    found = _check_with(
        monkeypatch,
        lambda t: t.replace("from databricks.labs.gbx import _api  # noqa: F401\n", ""),
    )
    assert any("does not import _api" in f for f in found)


def test_check_names_a_missing_generated_region(monkeypatch):
    gen = _tool("gen_surfaces")
    found = _check_with(monkeypatch, lambda t: t.replace(gen.S.PY_BEGIN, "# gone"))
    assert any("a generated region or docs section is missing" in f for f in found)


def test_availability_renders_reader_and_writer_rows():
    import dataclasses

    surfaces = _tool("surfaces")
    man = manifest.load()
    both = manifest.DataSource(
        "gtiff_gdal", "reader_writer", "scala", "x:y", "api/readers", "0.2.0"
    )
    reader = dataclasses.replace(both, name="ogr", kind="reader")
    out = surfaces.render_availability(
        dataclasses.replace(man, datasources=(both, reader))
    )[1]
    assert (
        "| `gtiff_gdal` | 0.6.0 or earlier | ✓ | ✓ | scala | [api/readers](../api/readers) |"
        in out
    )
    assert "| `ogr` | 0.6.0 or earlier | ✓ |  | scala |" in out


def test_doc_block_says_since_from_the_baseline_and_lists_changes():
    import dataclasses

    surfaces = _tool("surfaces")
    fn = manifest.load().functions["gbx_st_makevalid"]
    new = dataclasses.replace(fn, since="0.6.1")
    assert surfaces.render_doc_block(new).startswith(
        "Since GeoBrix 0.6.1.\n\n<Surfaces "
    )
    old = dataclasses.replace(fn, since="0.5.0")
    assert surfaces.render_doc_block(old).startswith("<Surfaces ")
    chg = dataclasses.replace(
        fn, since="0.5.0", changed=(manifest.Change("0.6.2", "Rows keep their order."),)
    )
    assert surfaces.render_doc_block(chg).startswith(
        "Changed in GeoBrix 0.6.2: Rows keep their order.\n\n<Surfaces "
    )


def test_availability_has_a_since_column_for_functions_and_formats():
    import dataclasses

    surfaces = _tool("surfaces")
    man = manifest.load()
    fns, ds = surfaces.render_availability(man)
    rows = {
        ln.split("|")[1].strip(): ln for ln in fns.splitlines() if ln.startswith("| `")
    }
    assert "| Function | Since |" in fns
    assert rows["`gbx_tile_id`"].split("|")[2].strip() == "0.6.1"
    assert rows["`gbx_rst_clip`"].split("|")[2].strip() == "0.6.0 or earlier"
    new = dataclasses.replace(man.datasources[0], since="0.6.2", name="new_gbx")
    out = surfaces.render_availability(
        dataclasses.replace(man, datasources=(*man.datasources, new))
    )[1]
    assert "| Format | Since |" in out
    assert "| `new_gbx` | 0.6.2 |" in out
    assert "| `cog_gbx` | 0.6.0 or earlier |" in out


def test_a_changed_entry_needs_a_version_a_note_and_version_order():
    parse = manifest._parse_changed
    assert parse("f", None) == ()
    assert parse("f", [{"in": "0.6.2", "note": "n"}]) == (
        manifest.Change("0.6.2", "n"),
    )
    for bad in (
        [{"in": "0.6", "note": "n"}],
        [{"in": "0.6.2", "note": " "}],
        [{"in": "0.6.2"}],
        [{"in": "0.6.10", "note": "a"}, {"in": "0.6.9", "note": "b"}],
        {"in": "0.6.2", "note": "n"},
    ):
        with pytest.raises(ValueError, match="changed"):
            parse("f", bad)
    assert manifest.version_key("0.6.10") > manifest.version_key("0.6.9")


def test_availability_marks_a_uc_tick_that_has_a_platform_note():
    surfaces = _tool("surfaces")
    out = surfaces.render_availability(manifest.load())[0]
    rows = {
        ln.split("|")[1].strip(): ln for ln in out.splitlines() if ln.startswith("| `")
    }
    assert "| ✓ | ✓ † |" in rows["`gbx_rst_fromfile`"]
    assert "†" not in rows["`gbx_rst_clip`"]
    assert (
        "† On Databricks SQL 2026.49 and later" in out
        and "[Limitations](../limitations#file-contents-in-unity-catalog-functions)"
        in out
    )


def test_a_uc_note_needs_text_a_page_anchor_and_a_uc_function():
    parse = manifest._parse_uc_note
    assert parse("f", None, True) is None
    assert (
        parse("f", {"text": "t", "see": "limitations#a"}, True).see == "limitations#a"
    )
    for bad in (
        {"text": "t"},
        {"text": "", "see": "p#a"},
        {"text": "t", "see": "p"},
        "t",
    ):
        with pytest.raises(ValueError, match="uc_note"):
            parse("f", bad, True)
    with pytest.raises(ValueError, match="needs a row with a Unity Catalog"):
        parse("f", {"text": "t", "see": "p#a"}, False)


def test_check_names_a_uc_note_with_a_dead_link():
    import dataclasses

    chk = _tool("check_surfaces")
    fn = manifest.load().functions["gbx_rst_fromfile"]
    assert chk.uc_note_findings([fn]) == []
    for see, word in (
        ("nowhere#x", "no docs page"),
        ("limitations#nope", "no heading"),
    ):
        bad = dataclasses.replace(fn, uc_note=manifest.UcNote("t", see))
        assert any(word in f for f in chk.uc_note_findings([bad]))


def test_a_datasource_row_parses(monkeypatch):
    import json
    from types import SimpleNamespace

    raw = json.loads(
        (
            REPO / "python/geobrix/src/databricks/labs/gbx/manifest/functions.json"
        ).read_text()
    )
    raw["datasources"] = [
        {
            "name": "gtiff_gdal",
            "kind": "reader",
            "impl": "scala",
            "ref": "x:y",
            "page": "api/readers",
            "since": "0.2.0",
        }
    ]
    monkeypatch.setattr(manifest, "json", SimpleNamespace(loads=lambda _t: raw))
    (d,) = manifest.load.__wrapped__().datasources
    assert (d.name, d.kind, d.status) == ("gtiff_gdal", "reader", "stable")


def test_a_migrated_row_stays_in_the_function_info_section_that_holds_it():
    surfaces = _tool("surfaces")
    existing = {
        "functions": {
            "_package_rasterx": "-",
            "gbx_rst_a": {"x": 1},
            "_package_rasterx_h3": "-",
            "gbx_rst_h3_b": {"x": 2},
            "_package_gridx_custom": "-",
            "gbx_custom_c": {"x": 3},
        }
    }
    merged = surfaces.merge_function_info(
        existing,
        {
            "gbx_rst_h3_b": {"x": 20},
            "gbx_custom_c": {"x": 30},
            "gbx_rst_new": {"x": 4},
        },
    )["functions"]
    keys = list(merged)
    assert keys.index("gbx_rst_h3_b") > keys.index("_package_rasterx_h3")
    assert keys.index("gbx_rst_h3_b") < keys.index("_package_gridx_custom")
    assert keys.index("gbx_custom_c") > keys.index("_package_gridx_custom")
    assert merged["gbx_rst_new"] == {"x": 4}
    assert keys.index("gbx_rst_new") < keys.index(
        "_package_rasterx_h3"
    )  # a new rst name


def test_first_statement_respects_quotes_and_comments():
    surfaces = _tool("surfaces")
    sql = "SELECT gbx_f('a;b', 'c--d') -- note; here\nFROM t; SELECT gbx_g(1)"
    assert surfaces.first_statement(sql) == "SELECT gbx_f('a;b', 'c--d') FROM t"


def test_neutral_paths_shows_a_checkout_path_as_a_volume_path_and_keeps_the_file_name():
    surfaces = _tool("surfaces")
    text = f"x '{REPO}/src/test/resources/a/b.clr') y"
    assert (
        surfaces.neutral_paths(text)
        == "x '/Volumes/<catalog>/<schema>/<volume>/b.clr') y"
    )
    assert (
        surfaces.neutral_paths(f'"{REPO}/c.tif"')
        == '"/Volumes/<catalog>/<schema>/<volume>/c.tif"'
    )
    assert (
        surfaces.neutral_paths("SELECT '/Volumes/c/s/v/d.tif'")
        == "SELECT '/Volumes/c/s/v/d.tif'"
    )


def test_a_hand_example_with_a_checkout_path_ships_a_volume_path(monkeypatch):
    surfaces = _tool("surfaces")
    man = manifest.load()
    name = "gbx_st_makevalid"
    monkeypatch.setattr(
        surfaces,
        "hand_written_sql_examples",
        lambda: {name: f"SELECT {name}(x) FROM '{REPO}/src/test/resources/a/b.tif'"},
    )
    ex = surfaces.function_info_entries(man)[name]["examples"]
    assert "/Volumes/<catalog>/<schema>/<volume>/b.tif" in ex and str(REPO) not in ex


def test_a_hand_example_written_as_an_fstring_of_constants_is_read():
    """The custom-grid examples are f-strings of a shared grid literal and path; they show on the function's
    page like any other hand-written example, never the oracle fixture's `gbx_example` statement.
    """
    surfaces = _tool("surfaces")
    hand = surfaces.hand_written_sql_examples()
    stmt = hand["gbx_rst_custom_rastertogridavg"]
    assert (
        "LATERAL gbx_rst_custom_rastertogridavg(" in stmt and "gbx_custom_grid(" in stmt
    )
    assert "{" not in stmt
    info = surfaces.function_info_entries(manifest.load())
    assert all(
        "gbx_example" not in info[n]["examples"]
        for n in info
        if n.startswith("gbx_rst_custom_rastertogrid")
        and not n.endswith(
            "_partial"
        )  # the partial's example is its oracle row, as the H3 partial's is
    )


def test_an_aggregate_example_needs_literal_per_group_arguments():
    import dataclasses

    from databricks.labs.gbx.bench import oracles

    surfaces = _tool("surfaces")
    fn = manifest.load().functions["gbx_rst_bng_rasterize_agg"]
    row = next(c for c in oracles.TABLES[fn.oracle] if c.fn == fn.sql_name)
    bad = dataclasses.replace(
        row, args=(row.args[0], oracles.Build("x"), *row.args[2:])
    )
    with pytest.raises(ValueError, match="not a literal"):
        surfaces.example_sql(fn, bad)


def test_jar_functions_lists_only_the_names_the_jar_compute_runs_on_the_jvm():
    surfaces = _tool("surfaces")
    out = surfaces.render_jar_functions(manifest.load())
    rows = [line for line in out.splitlines() if line.startswith('| <Link id="gbx_')]
    assert out.startswith(
        f"{len(rows)} functions run on the JVM when the JAR is present."
    )
    assert (
        '| <Link id="gbx_rst_boundingbox" />`gbx_rst_boundingbox` | RasterX | A virtual tile runs in Python. |'
        in rows
    )
    assert (
        '| <Link id="gbx_bng_kringexplode" />`gbx_bng_kringexplode` | GridX |  |'
        in rows
    )
    # an L1 block the level table orders after L3 (or leaves out), and a function with no JVM form, are not listed
    # (since tilexyz was promoted, every L1 block is ordered first: `never` may be empty)
    from databricks.labs.gbx.manager import levels

    never = [
        f.sql_name
        for f in manifest.load().functions.values()
        if "L1" in f.levels and "L1" not in levels.order(f)
    ]
    jvm_first = {
        f.sql_name
        for f in manifest.load().functions.values()
        if "L1" in f.levels and levels.order(f)[0] == "L1"
    }
    assert {r.split("`")[1] for r in rows} == jvm_first
    assert not any(
        f"`{n}`" in out for n in (*never, "gbx_rst_merge", "gbx_rst_maketiles")
    )


def test_a_scala_tag_links_to_its_jar_functions_row_or_to_the_page():
    """A function's Scala tag (`<Surfaces ... scala jar="<anchor>" />`) names the anchor of its row on the
    jar-functions page; a Scala form the default never picks has no row there, so its tag names no anchor.
    """
    import dataclasses
    import re

    surfaces = _tool("surfaces")
    man = manifest.load()
    rows = set(
        re.findall(r'<Link id="(gbx_\w+)" />', surfaces.render_jar_functions(man))
    )
    tagged = [
        f
        for f in man.functions.values()
        if f.status == "stable" and "scala" in f.surfaces
    ]
    assert tagged and rows
    for fn in tagged:
        props = surfaces.surfaces_props(fn)
        if fn.sql_name in rows:
            assert f'jar="{fn.sql_name}"' in props, fn.sql_name
        else:
            assert "jar=" not in props, fn.sql_name
    # the anchor goes with the Scala tag only, and every anchor a tag names is a row on the page
    named = {
        m
        for f in man.functions.values()
        if f.status == "stable"
        for m in re.findall(r'jar="(\w+)"', surfaces.surfaces_props(f))
    }
    assert named <= rows
    assert 'jar="gbx_rst_boundingbox"' in surfaces.surfaces_props(
        man.functions["gbx_rst_boundingbox"]
    )
    assert "jar=" not in surfaces.surfaces_props(man.functions["gbx_st_makevalid"])
    # the page lists stable rows only, so a non-stable function's tag names no anchor either
    beta = dataclasses.replace(man.functions["gbx_rst_boundingbox"], status="beta")
    assert "jar=" not in surfaces.surfaces_props(beta)


def test_check_names_a_jar_functions_page_that_stopped_importing_link(monkeypatch):
    """The generated row anchors are `<Link id>`, so the jar-functions page must import Link."""
    gen = _tool("gen_surfaces")
    real = gen.read
    monkeypatch.setattr(
        gen,
        "read",
        lambda p: (
            real(p).replace(gen.S.JAR_FUNCTIONS_LINK_IMPORT, "")
            if p == gen.JAR_FUNCTIONS
            else real(p)
        ),
    )
    found = gen.check("jar-functions")
    assert any("does not import Link" in f for f in found)


def test_rasterio_matrix_covers_every_raster_function_once():
    rm = _tool("rasterio_matrix")
    man = manifest.load()
    rows = [n for n in man.functions if n.startswith("gbx_rst_")]
    assert rm.findings(man) == []
    text = rm.render(man)
    for n in rows:
        assert f"`rst_{n[len('gbx_rst_'):]}`" in text, n
    covered, derived, mapped = rm.counts(man)
    assert covered == len(rows) and derived + mapped == covered


def test_rasterio_matrix_gate_names_a_function_with_no_group(monkeypatch):
    rm = _tool("rasterio_matrix")
    man = manifest.load()
    monkeypatch.setattr(
        rm,
        "GROUPS",
        tuple((g, f.replace("fromfile", ""), e) for g, f, e in rm.GROUPS),
    )
    assert any(
        "gbx_rst_fromfile has no capability group" in f for f in rm.findings(man)
    )


def test_rasterio_matrix_gate_names_a_group_that_lists_a_missing_function(
    monkeypatch,
):
    rm = _tool("rasterio_matrix")
    man = manifest.load()
    monkeypatch.setattr(rm, "GROUPS", rm.GROUPS + (("Extra", "no_such_function", ()),))
    assert any("rst_no_such_function" in f for f in rm.findings(man))
