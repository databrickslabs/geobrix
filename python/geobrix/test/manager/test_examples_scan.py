"""What each example shows: the notebook scan, the example manifest and the generated "What this shows" blocks.

`resources/examples.yaml` lists the example series. `scripts/sage/scan.py` reads their notebooks and bundle files.
`scripts/sage/blocks.py` writes the block that says what a series calls, into the series README and its docs page.
These tests pin the scan rules, the block layout and the drift check.
"""

import importlib.util
import re
import shutil
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[4]
FIXTURES = Path(__file__).resolve().parent / "fixtures" / "examples_scan" / "series"
DOCS_URL = "https://databrickslabs.github.io/geobrix/docs/"


def _tool(name):
    # The tools import each other by module name, so load them under the names `from X import` resolves.
    sage = str(REPO / "scripts" / "sage")
    if sage not in sys.path:
        sys.path.insert(0, sage)
    path = REPO / "scripts" / "sage" / f"{name}.py"
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="module")
def scan():
    return _tool("scan")


@pytest.fixture(scope="module")
def blocks(scan):
    _tool("capabilities")
    return _tool("blocks")


@pytest.fixture(scope="module")
def caps():
    return _tool("capabilities").load()


def _scan_file(scan, name):
    return scan.scan_series(FIXTURES / name)


# --- the scan ----------------------------------------------------------------------------------------------------


def test_sql_names_are_found_in_sql_cells_and_spark_sql_strings(scan):
    u = _scan_file(scan, "sql_and_strings.ipynb")
    assert set(u.functions) == {
        "gbx_rst_width",
        "gbx_rst_clip",
        "gbx_rst_metadata",
        "gbx_bng_cellarea",
    }
    assert u.python_calls == ()


def test_markdown_comments_and_docstrings_are_ignored(scan):
    u = _scan_file(scan, "sql_and_strings.ipynb")
    for ignored in (
        "gbx_rst_ndvi",
        "gbx_rst_height",
        "gbx_rst_srid",
        "gbx_rst_numbands",
    ):
        assert ignored not in u.functions
    assert "gtiff_gbx" not in u.formats
    d = _scan_file(scan, "unknown_and_docstrings.ipynb")
    assert "gbx_rst_pixelcount" not in d.functions


def test_python_api_calls_are_scanned(scan):
    """A notebook that calls the Python API only (no SQL string) still names the functions it calls."""
    u = _scan_file(scan, "python_api_only.ipynb")
    # `rx.rst_clip` after `import ... as rx`, `rasterx.functions.rst_ndvi`, a nested alias, a direct import
    assert {
        "gbx_rst_clip",
        "gbx_rst_ndvi",
        "gbx_bng_cellarea",
        "gbx_st_makevalid",
        "gbx_rst_width",
    } <= set(u.functions)
    assert "rasterx.functions.rst_clip" in u.python_calls
    assert "rasterx.functions.rst_ndvi" in u.python_calls
    assert "gridx.bng.functions.bng_cellarea" in u.python_calls
    assert "vectorx.functions.st_makevalid" in u.python_calls
    assert "rasterx.functions.rst_width" in u.python_calls


def test_python_api_calls_credit_the_right_guide(scan, blocks, caps):
    """Review focus 2: the guide of a function called through the Python API gets the credit."""
    u = _scan_file(scan, "python_api_only.ipynb")
    credited = {g.id: n for g, n in blocks.credit(u, caps)}
    assert caps.owner_of_function("gbx_rst_clip").id in credited
    assert caps.owner_of_function("gbx_bng_cellarea").id in credited
    assert caps.owner_of_function("gbx_st_makevalid").id in credited
    # helpers that are not functions credit the guide of their package
    assert next(g.id for g in caps.guides if "vizx" in g.packages) in credited
    assert next(g.id for g in caps.guides if "stac" in g.packages) in credited


def test_imports_are_shared_between_cells_and_notebooks(scan, tmp_path):
    """`rx` imported in one cell (or in the `%run` config notebook) resolves in the cells that use it."""
    for name in ("shared_config_nb.ipynb", "shared_alias_use.ipynb"):
        shutil.copy(FIXTURES / name, tmp_path / name)
    u = scan.scan_series(tmp_path)
    assert u.functions == ("gbx_rst_numbands",)
    assert u.helpers == ("vizx.plot_file",)
    # a single notebook cannot see the imports of another one
    assert scan.scan_series(tmp_path / "shared_alias_use.ipynb").functions == ()


def test_helpers_that_are_not_functions_are_named_with_their_package(scan):
    u = _scan_file(scan, "python_api_only.ipynb")
    assert "vizx.plot_raster" in u.python_calls
    assert "stac.StacClient" in u.python_calls
    assert "rasterx.helpers.bin_points_tiled" in u.python_calls
    assert "uc.install" in u.python_calls
    assert {"vizx", "stac", "rasterx", "uc"} <= set(u.packages)
    # register and a module reference are not helpers
    assert not any(c.startswith("register") for c in u.python_calls)
    assert "rasterx.functions" not in u.python_calls


def test_private_names_are_not_public_helpers(scan, tmp_path):
    """A call into `vizx._basemap._add_kwargs` is not part of the public API and is not listed."""
    (tmp_path / "nb.py").write_text(
        "from databricks.labs.gbx import vizx\n"
        "from databricks.labs.gbx.vizx import _basemap\n"
        "from databricks.labs.gbx.vizx._basemap import _resolve_basemap_source\n"
        "vizx._basemap._add_kwargs()\n"
        "_basemap._add_kwargs()\n"
        "_resolve_basemap_source()\n"
        "vizx.plot_raster(df)\n"
    )
    u = scan.scan_series(tmp_path)
    assert u.helpers == ("vizx.plot_raster",)
    assert u.python_calls == ("vizx.plot_raster",)


def test_a_rebound_alias_is_not_a_helper(scan, tmp_path):
    """`rx` is the series-wide alias of `rasterx.functions`, but a unit that assigns `rx` itself is not calling it."""
    (tmp_path / "config_nb.py").write_text(
        "from databricks.labs.gbx.rasterx import functions as rx\n"
        "rx.rst_width(tile)\n"
    )
    (tmp_path / "layer.py").write_text(
        "import re\n"
        "def first_file(names, pattern):\n"
        "    rx = re.compile(pattern)\n"
        "    return [n for n in names if rx.search(n)]\n"
    )
    u = scan.scan_series(tmp_path)
    assert u.functions == ("gbx_rst_width",)
    assert u.helpers == ()
    assert not any(c.endswith(".search") for c in u.python_calls)


def test_only_public_callables_of_the_package_are_helpers(scan, tmp_path):
    """A name the package does not export, a constant and a module are dropped; functions and classes stay."""
    (tmp_path / "nb.py").write_text(
        "from databricks.labs.gbx import sample, vizx\n"
        "from databricks.labs.gbx.rasterx import functions as rx\n"
        "sample.fetch_files(x)\n"  # re-exported function
        "sample.CsbDownloader()\n"  # re-exported class
        "sample.gridmet.TIME_DIM\n"  # a constant
        "sample.stage4.TO_MM\n"  # a constant
        "vizx.no_such_plot(df)\n"  # not defined anywhere
        "rx.search(name)\n"  # not a function of the module
    )
    u = scan.scan_series(tmp_path)
    assert u.helpers == ("sample.CsbDownloader", "sample.fetch_files")
    assert u.python_calls == ("sample.CsbDownloader", "sample.fetch_files")


def test_a_function_a_package_exports_lazily_through_a_named_module_is_a_helper(
    scan, tmp_path
):
    """`geoparquet` lists its exports as `_EXPORTS = {name: (_FUNCTIONS, name)}`, with the module in a constant."""
    (tmp_path / "nb.py").write_text(
        "from databricks.labs.gbx.geoparquet import gbx_geoparquet_read, GeoParquetError\n"
        "gbx_geoparquet_read(spark, path)\n"
        "raise GeoParquetError('x')\n"
    )
    u = scan.scan_series(tmp_path)
    assert u.helpers == ("geoparquet.GeoParquetError", "geoparquet.gbx_geoparquet_read")
    assert u.packages == ("geoparquet",)


def test_the_committed_series_name_no_constant_or_unknown_helper(scan):
    """Every helper the example series list resolves to a callable of the package source."""
    for series in (REPO / "examples" / "notebooks").iterdir():
        if series.is_dir():
            for h in scan.scan_series(series).helpers:
                assert scan.is_public_callable(h.split(".")), (series.name, h)


def _write(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


def test_the_scan_reads_only_tracked_files_of_a_git_repository(scan, tmp_path):
    """A git-ignored scratch folder, or an untracked file, never changes what a series calls."""
    import subprocess

    if shutil.which("git") is None:
        pytest.skip("git is not installed")
    repo = tmp_path / "repo"
    series = repo / "series"
    _write(series / "run.sql", "SELECT gbx_rst_clip(tile, g) FROM t;\n")
    _write(series / "_probes" / "probe.sql", "SELECT gbx_rst_width(tile) FROM t;\n")
    _write(series / "scratch.sql", "SELECT gbx_rst_height(tile) FROM t;\n")
    _write(repo / ".gitignore", "_probes/\n")
    git = ["git", "-C", str(repo)]
    subprocess.run(git + ["init", "-q"], check=True)
    subprocess.run(git + ["add", ".gitignore", "series/run.sql"], check=True)
    # tracked: run.sql; ignored: _probes; untracked and not ignored: scratch.sql
    assert scan.scan_series(series).functions == ("gbx_rst_clip",)
    subprocess.run(git + ["add", "series/scratch.sql"], check=True)
    assert scan.scan_series(series).functions == ("gbx_rst_clip", "gbx_rst_height")


def test_without_git_the_scan_skips_folders_that_start_with_an_underscore(
    scan, tmp_path
):
    _write(tmp_path / "run.sql", "SELECT gbx_rst_clip(tile, g) FROM t;\n")
    _write(tmp_path / "_probes" / "probe.sql", "SELECT gbx_rst_width(tile) FROM t;\n")
    assert scan.scan_series(tmp_path).functions == ("gbx_rst_clip",)


def test_functions_only_in_agent_text_are_offered_not_called(scan, tmp_path):
    (tmp_path / "genie").mkdir()
    spec = tmp_path / "genie" / "agent_spec.py"
    spec.write_text(
        'INSTRUCTIONS = "Use gbx_rst_width(tile) and gbx_rst_clip(tile, g) to answer."\n'
    )
    (tmp_path / "run.sql").write_text("SELECT gbx_rst_clip(tile, g) FROM t;\n")
    u = scan.scan_series(tmp_path, offered=[spec])
    assert u.functions == ("gbx_rst_clip",)  # executed in run.sql
    assert u.offered == ("gbx_rst_width",)  # only named in the agent text
    # without the designation the instruction text counts as a call
    assert scan.scan_series(tmp_path).functions == ("gbx_rst_clip", "gbx_rst_width")


def test_offered_functions_have_their_own_line_in_the_block(
    scan, blocks, caps, tmp_path
):
    spec = tmp_path / "agent_spec.py"
    spec.write_text('X = "gbx_rst_width"\n')
    (tmp_path / "run.sql").write_text("SELECT gbx_rst_clip(tile, g) FROM t;\n")
    u = scan.scan_series(tmp_path, offered=[spec])
    text = blocks.render(_series(blocks), u, caps)
    assert "Offered to the Genie agent: `gbx_rst_width`." in text
    called = next(ln for ln in text.splitlines() if "`gbx_rst_clip`" in ln)
    assert "gbx_rst_width" not in called


def test_formats_are_found_in_strings_and_sql_only(scan):
    u = _scan_file(scan, "formats.ipynb")
    assert set(u.formats) == {"gtiff_gbx", "shapefile_gbx", "geojson_gbx"}


def test_unknown_gbx_names_are_reported_not_credited(scan):
    u = _scan_file(scan, "unknown_and_docstrings.ipynb")
    assert u.functions == ()
    assert u.unknown == ("gbx_rst_does_not_exist",)


def test_bundle_py_and_sql_files_are_scanned_and_tests_are_not(scan):
    u = scan.scan_series(FIXTURES)
    assert {"gbx_rst_pixelwidth", "gbx_rst_pixelheight", "gbx_rst_skewy"} <= set(
        u.functions
    )
    assert "gbx_rst_rotation" not in u.functions  # a module docstring
    assert "gbx_rst_skewx" not in u.functions  # a SQL comment
    assert "gbx_rst_upperleftx" not in u.functions  # under tests/


def test_the_scan_is_stable(scan):
    assert scan.scan_series(FIXTURES) == scan.scan_series(FIXTURES)
    u = scan.scan_series(FIXTURES)
    assert list(u.functions) == sorted(u.functions)


# --- the example manifest ----------------------------------------------------------------------------------------

SILVER = {
    "crop-yield",
    "wireless-coverage",
    "raster-genie",
    "uc-functions",
}
LISTINGS = {
    "crop-yield",
    "chicago-transport",
    "wireless-coverage",
    "raster-genie",
    "eo-series",
    "helios",
    "orthomosaic",
    "xview",
    "zarr-weather-features",
    "bigdata-formats",
    "strata",
    "uc-functions",
}


@pytest.fixture(scope="module")
def examples(blocks):
    return blocks.load_examples()


def test_the_manifest_lists_every_example_once(examples):
    ids = [s.id for s in examples]
    assert len(ids) == len(set(ids))
    assert set(ids) == LISTINGS | {"h3-rasterize", "strata-app"}
    rows = {s.path for s in examples}
    hint = (
        "add a row to resources/examples.yaml (and a README.md for a notebook folder)"
    )
    notebooks = sorted(
        p
        for p in (REPO / "examples" / "notebooks").iterdir()
        if p.is_dir() and not p.name.startswith(".")
    )
    apps = sorted(
        p
        for p in (REPO / "examples" / "apps").iterdir()
        if p.is_dir() and not p.name.startswith(".")
    )
    for folder in notebooks + apps:
        rel = folder.relative_to(REPO).as_posix()
        assert rel in rows, f"{rel} has no example row: {hint}"
    for folder in notebooks:
        rel = folder.relative_to(REPO).as_posix()
        assert (folder / "README.md").is_file(), f"{rel} has no README.md: {hint}"


def test_the_extras_belong_to_their_listing(examples):
    by_id = {s.id: s for s in examples}
    assert by_id["h3-rasterize"].part_of == "wireless-coverage"
    assert by_id["strata-app"].part_of == "strata"
    assert {s.id for s in examples if not s.part_of} == LISTINGS


def test_the_listing_facts_follow_the_plan(examples):
    by_id = {s.id: s for s in examples}
    assert by_id["crop-yield"].industry == "agriculture"
    assert by_id["wireless-coverage"].industry == "telecom"
    assert by_id["helios"].industry == "energy-utilities"
    assert by_id["chicago-transport"].industry == "transportation"
    for sid in (
        "raster-genie",
        "eo-series",
        "orthomosaic",
        "xview",
        "zarr-weather-features",
        "bigdata-formats",
        "uc-functions",
    ):
        assert by_id[sid].industry == "horizontals", sid
    for s in examples:
        if s.part_of:
            continue
        assert s.tier == ("silver" if s.id in SILVER else "bronze"), s.id


def test_every_path_page_and_screenshot_exists(examples):
    for s in examples:
        assert (REPO / s.path).is_dir(), s.id
        assert (REPO / s.path / "README.md").is_file(), s.id
        assert (REPO / "docs" / "docs" / f"{s.docs_page}.mdx").is_file(), s.id
        assert (REPO / s.screenshot).is_file(), f"{s.id}: {s.screenshot}"
        for link in s.links:
            assert (REPO / "docs" / "docs" / f"{link}.mdx").is_file(), f"{s.id}: {link}"
        assert s.compute and s.products and s.run and s.title, s.id


# --- the block ---------------------------------------------------------------------------------------------------


def _series(blocks, **kw):
    base = dict(
        id="fixture",
        title="Fixture",
        path="series",
        docs_page="notebooks/fixture",
        type="notebook-series",
        industry="horizontals",
        other_industries=(),
        products=("Unity Catalog",),
        run=("Import the notebooks.", "Run them in order."),
        compute="Serverless environment 6",
        tier="bronze",
        screenshot="series/shot.png",
        links=(),
        part_of="",
    )
    base.update(kw)
    return blocks.Series(**base)


def test_the_block_has_the_fixed_headings(scan, blocks, caps):
    u = scan.scan_series(FIXTURES)
    text = blocks.render(_series(blocks), u, caps)
    heads = re.findall(r"^#{2,3} (.+)$", text, re.M)
    assert heads == [
        "What this shows",
        "Capabilities",
        "Functions called",
        "Formats",
        "Compute and products",
        "How to run",
    ]
    assert "Tested with" not in text  # no evidence recorded for this series: no line
    tested = blocks.render(_series(blocks, tested_with="1.2.3"), u, caps)
    assert tested.rstrip().endswith("Tested with GeoBrix 1.2.3.")


def test_each_capability_links_to_its_guides_first_docs_page(scan, blocks, caps):
    u = scan.scan_series(FIXTURES / "python_api_only.ipynb")
    guide = caps.owner_of_function("gbx_rst_clip")
    page = (guide.docs or guide.also_docs)[0]
    readme = blocks.render(_series(blocks), u, caps, flavor="readme")
    mdx = blocks.render(_series(blocks), u, caps, flavor="mdx")
    assert f"[{guide.title}]({DOCS_URL}{page})" in readme
    assert f"[{guide.title}](../{page})" in mdx
    assert DOCS_URL not in mdx


def test_the_functions_line_lists_every_function_once_sorted(scan, blocks, caps):
    u = scan.scan_series(FIXTURES / "sql_and_strings.ipynb")
    text = blocks.render(_series(blocks), u, caps)
    line = next(ln for ln in text.splitlines() if "`gbx_rst_clip`" in ln)
    names = re.findall(r"`(gbx_[a-z0-9_]+)`", line)
    assert names == sorted(set(names)) == sorted(u.functions)


def test_the_block_states_only_what_the_scan_found(scan, blocks, caps):
    u = scan.scan_series(FIXTURES / "sql_and_strings.ipynb")
    text = blocks.render(_series(blocks), u, caps)
    assert "### Formats" not in text  # the series reads no *_gbx format: no section
    assert "gtiff_gbx" not in text
    assert "gbx_rst_ndvi" not in text


def test_an_empty_section_is_left_out(scan, blocks, caps):
    empty = _series(blocks)
    text = blocks.render(empty, scan.Usage(), caps)
    heads = re.findall(r"^#{2,3} (.+)$", text, re.M)
    assert heads == ["What this shows", "Compute and products", "How to run"]
    assert "No GeoBrix" not in text
    # A section that has something stays: only the formats are empty here.
    u = scan.scan_series(FIXTURES / "sql_and_strings.ipynb")
    heads = re.findall(r"^#{2,3} (.+)$", blocks.render(empty, u, caps), re.M)
    assert "Functions called" in heads and "Formats" not in heads


def test_shows_is_printed_under_the_heading_after_the_part_of_line(scan, blocks, caps):
    parent = _series(
        blocks, id="parent", title="Parent series", docs_page="notebooks/parent"
    )
    child = _series(
        blocks,
        part_of="parent",
        shows="The app shows the platform. It reads what GeoBrix built.",
    )
    text = blocks.render(child, scan.Usage(), caps, parent=parent, flavor="mdx")
    lines = [ln for ln in text.splitlines() if ln]
    assert lines[0] == "## What this shows"
    assert lines[1].startswith("This example is part of the [Parent series]")
    assert lines[2] == "The app shows the platform. It reads what GeoBrix built."
    plain = blocks.render(_series(blocks), scan.Usage(), caps)
    assert "The app shows" not in plain  # a series without `shows` prints no note


def test_the_example_manifest_sets_shows_for_the_strata_app(blocks):
    row = next(s for s in blocks.load_examples() if s.id == "strata-app")
    assert "Lakehouse//RT (Public Preview)" in row.shows
    assert "raster_values_at_points" in row.shows
    for sentence in re.split(r"(?<=[.!?])\s+", row.shows):
        assert len(sentence.split()) <= 25, sentence
    assert not any(s.shows for s in blocks.load_examples() if s.id != "strata-app")


def test_a_part_of_series_names_its_parent(scan, blocks, caps):
    u = scan.scan_series(FIXTURES / "formats.ipynb")
    parent = _series(
        blocks, id="parent", title="Parent series", docs_page="notebooks/parent"
    )
    child = _series(blocks, part_of="parent")
    text = blocks.render(child, u, caps, parent=parent, flavor="mdx")
    assert "[Parent series](../notebooks/parent)" in text


def test_the_block_obeys_the_sentence_length_rule(scan, blocks, caps):
    u = scan.scan_series(FIXTURES)
    text = blocks.render(_series(blocks), u, caps)
    for ln in text.splitlines():
        if ln.startswith(("#", "- [", "- `")) or "`gbx_" in ln:
            continue
        for sentence in re.split(r"(?<=[.!?])\s+", ln):
            assert len(sentence.split()) <= 25, sentence


# --- apply: the markers, the write and the drift check -----------------------------------------------------------


@pytest.fixture()
def tree(tmp_path):
    shutil.copytree(FIXTURES, tmp_path / "series")
    (
        tmp_path / "series" / "unknown_and_docstrings.ipynb"
    ).unlink()  # it calls a name that is not a function
    (tmp_path / "series" / "shot.png").write_bytes(b"x")
    (tmp_path / "series" / "README.md").write_text(
        "# Fixture series\n\nIntro line.\n\n## Files\n\nA table.\n"
    )
    page = tmp_path / "docs" / "docs" / "notebooks"
    page.mkdir(parents=True)
    (page / "fixture.mdx").write_text(
        "---\ntitle: Fixture\n---\n\n# Fixture\n\nIntro.\n\n## Files\n\nA table.\n"
    )
    return tmp_path


def _apply(blocks, caps, tree, write):
    return blocks.apply(write, repo=tree, examples=[_series(blocks)], caps=caps)


def test_apply_reports_a_missing_block_and_writes_it_before_the_first_section(
    blocks, caps, tree
):
    findings = _apply(blocks, caps, tree, write=False)
    assert len(findings) == 2 and all("What this shows" in f for f in findings)
    assert (
        _apply(blocks, caps, tree, write=True) == []
    )  # --write brings both files up to date
    readme = (tree / "series" / "README.md").read_text()
    mdx = (tree / "docs" / "docs" / "notebooks" / "fixture.mdx").read_text()
    assert (
        "<!-- BEGIN GENERATED what-this-shows -->" in readme
        and "<!-- END GENERATED what-this-shows -->" in readme
    )
    assert (
        "{/* BEGIN GENERATED what-this-shows:" in mdx
        and "{/* END GENERATED what-this-shows */}" in mdx
    )
    assert (
        readme.index("Intro line.")
        < readme.index("## What this shows")
        < readme.index("## Files")
    )
    assert DOCS_URL in readme and DOCS_URL not in mdx
    assert mdx.startswith("---\ntitle: Fixture\n---\n")
    assert _apply(blocks, caps, tree, write=False) == []


def test_apply_write_is_idempotent(blocks, caps, tree):
    _apply(blocks, caps, tree, write=True)
    first = [
        p.read_text()
        for p in (
            tree / "series" / "README.md",
            tree / "docs" / "docs" / "notebooks" / "fixture.mdx",
        )
    ]
    _apply(blocks, caps, tree, write=True)
    again = [
        p.read_text()
        for p in (
            tree / "series" / "README.md",
            tree / "docs" / "docs" / "notebooks" / "fixture.mdx",
        )
    ]
    assert first == again


def test_a_block_that_drifts_from_the_notebooks_is_found(blocks, caps, tree):
    _apply(blocks, caps, tree, write=True)
    # a notebook starts calling one more function: the committed block is now stale
    nb = tree / "series" / "sql_and_strings.ipynb"
    nb.write_text(nb.read_text().replace("gbx_rst_metadata", "gbx_rst_rotation"))
    findings = _apply(blocks, caps, tree, write=False)
    assert len(findings) == 2
    assert all("out of date" in f and "gbx:sage:gen" in f for f in findings)
    assert _apply(blocks, caps, tree, write=True) == []
    assert _apply(blocks, caps, tree, write=False) == []


def test_a_hand_edit_inside_the_block_is_found(blocks, caps, tree):
    _apply(blocks, caps, tree, write=True)
    readme = tree / "series" / "README.md"
    readme.write_text(
        readme.read_text().replace("Serverless environment 6", "A bigger cluster")
    )
    findings = _apply(blocks, caps, tree, write=False)
    assert len(findings) == 1 and "README.md" in findings[0]


def test_unknown_gbx_names_are_a_finding(blocks, caps, tree):
    (tree / "series" / "bad.sql").write_text(
        "SELECT gbx_rst_not_a_function(tile) FROM t;\n"
    )
    _apply(blocks, caps, tree, write=True)
    findings = _apply(blocks, caps, tree, write=False)
    assert any(
        "gbx_rst_not_a_function" in f and "not in the manifest" in f for f in findings
    )


# --- the repository ----------------------------------------------------------------------------------------------


def test_the_committed_blocks_match_the_notebooks(blocks):
    """Fails when a notebook or bundle changes and the README and docs page block was not regenerated."""
    assert blocks.apply(False) == []


def test_every_series_has_its_block_in_both_files(blocks, examples):
    for s in examples:
        readme = (REPO / s.path / "README.md").read_text()
        page = (REPO / "docs" / "docs" / f"{s.docs_page}.mdx").read_text()
        assert readme.count("BEGIN GENERATED what-this-shows") == 1, s.id
        assert page.count("BEGIN GENERATED what-this-shows") == 1, s.id


def test_tested_with_comes_from_the_executed_notebooks(examples):
    """A "Tested with" version must equal the version the committed notebooks recorded; no record, no line."""
    import json

    for s in examples:
        versions = set()
        for nb in sorted((REPO / s.path).glob("*.ipynb")):
            run = json.loads(nb.read_text()).get("metadata", {}).get("geobrix_run")
            if run and run.get("version"):
                versions.add(run["version"].split("+")[0])
        if s.tested_with:
            assert versions == {
                s.tested_with
            }, f"{s.id}: notebooks recorded {sorted(versions)}"
        else:
            assert (
                not versions
            ), f"{s.id}: notebooks recorded {sorted(versions)}; set tested_with"


def test_the_sample_downloaders_belong_to_the_data_sources_guide(caps):
    owner = next(g for g in caps.guides if "sample" in g.packages)
    assert owner.id == "geobrix-guide-imagery-data-sources"


TABBED = (
    "---\ntitle: Fixture\n---\n\nimport Tabs from '@theme/Tabs';\n\n# Fixture\n\nIntro.\n\n"
    "```jsx\n<Tabs>\n```\n\n"
    '<Tabs groupId="g">\n<TabItem value="a" label="A" default>\n\n## First tab\n\nText.\n\n</TabItem>\n'
    '<TabItem value="b" label="B">\n\n## Second tab\n\n</TabItem>\n</Tabs>\n'
)


def _block_text(blocks):
    return blocks._place("", "mdx", "## What this shows\n\nBody.\n")[0].rstrip("\n")


def test_a_tabbed_page_gets_the_block_above_its_first_tabs(blocks):
    new, state = blocks._place(TABBED, "mdx", "## What this shows\n\nBody.\n")
    assert state == "missing"
    begin = new.index("{/* BEGIN GENERATED what-this-shows")
    assert new.index("Intro.") < begin < new.index('<Tabs groupId="g">')
    assert new.index("```jsx") < begin  # a `<Tabs` inside a code fence is not the tabs
    assert begin < new.index("<TabItem")
    assert blocks._place(new, "mdx", "## What this shows\n\nBody.\n") == (
        new,
        "current",
    )


def test_a_block_inside_the_first_tab_is_moved_above_the_tabs(blocks):
    block = _block_text(blocks)
    inside = TABBED.replace(
        '<TabItem value="a" label="A" default>\n\n',
        '<TabItem value="a" label="A" default>\n\n' + block + "\n\n",
    )
    assert inside.index("BEGIN GENERATED") > inside.index("<Tabs groupId")
    new, state = blocks._place(inside, "mdx", "## What this shows\n\nBody.\n")
    assert state == "stale"
    assert new.index("BEGIN GENERATED") < new.index('<Tabs groupId="g">')
    assert new.count("BEGIN GENERATED") == 1
    assert new.index("## First tab") > new.index("END GENERATED")
    assert blocks._place(new, "mdx", "## What this shows\n\nBody.\n")[1] == "current"


BODY = "## What this shows\n\nBody.\n"


def test_a_page_block_goes_before_its_named_line(blocks):
    page = (
        "# T\n\nIntro.\n\n## How it's built\n\nText.\n\n## Run it yourself\n\nMore.\n"
    )
    new, state = blocks._place(page, "mdx", BODY, anchor="## Run it yourself")
    assert state == "missing"
    assert (
        new.index("## How it's built")
        < new.index("## What this shows")
        < new.index("## Run it yourself")
    )
    again, state = blocks._place(new, "mdx", BODY, anchor="## Run it yourself")
    assert (again, state) == (new, "current")


def test_a_block_elsewhere_is_moved_before_its_named_line(blocks):
    begin, end = blocks._markers("mdx")
    page = (
        f"# T\n\n{begin}\n{BODY}{end}\n\n## How it's built\n\nText.\n\n"
        "## Run it yourself\n"
    )
    new, state = blocks._place(page, "mdx", BODY, anchor="## Run it yourself")
    assert state == "stale"
    assert new.index("## How it's built") < new.index(begin)


def test_a_named_line_the_page_lacks_fails_instead_of_moving_the_block(blocks):
    with pytest.raises(ValueError, match="Run it yourself"):
        blocks._place("# T\n\n## Other\n", "mdx", BODY, anchor="## Run it yourself")


def test_a_named_line_inside_a_code_fence_does_not_count(blocks):
    page = "# T\n\n```md\n## Run it yourself\n```\n"
    with pytest.raises(ValueError):
        blocks._place(page, "mdx", BODY, anchor="## Run it yourself")


def test_without_a_named_line_the_block_goes_above_the_first_heading_or_tabs(blocks):
    new, _ = blocks._place(
        "# T\n\nIntro.\n\n<Tabs>\n\n## In a tab\n", "mdx", BODY, anchor=""
    )
    assert new.index("## What this shows") < new.index("<Tabs>")


def test_the_strata_page_block_sits_before_run_it_yourself(blocks):
    rows = {s.id: s for s in blocks.load_examples()}
    assert rows["strata"].docs_block_before == "## Run it yourself"
    assert rows["strata-app"].docs_block_before == ""


def test_the_docs_pages_carry_the_block_above_their_tabs():
    for page in sorted((REPO / "docs" / "docs").glob("notebooks/*.mdx")) + sorted(
        (REPO / "docs" / "docs").glob("examples/*.mdx")
    ):
        text = page.read_text()
        if "BEGIN GENERATED what-this-shows" not in text:
            continue
        first_tabs = [
            m.start()
            for m in re.finditer(r"^<Tabs", text, re.M)
            if text[: m.start()].count("```") % 2 == 0
        ]
        if first_tabs:
            assert (
                text.index("BEGIN GENERATED what-this-shows") < first_tabs[0]
            ), page.name
