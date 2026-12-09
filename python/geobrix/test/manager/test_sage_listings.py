"""The catalog listings: 35 reports and field files written by `gbx:sage:gen --out`, and the command's `--check` gate.

The listings are the library, ten example series and the 24 capability guides. A report holds only facts of the
repository: every name comes from the manifest and the capability inventory, every link resolves to a docs page or a
repository path, and nothing internal appears. These tests pin the headings, the fields, the tiers and the drift gate.
"""

import importlib.util
import json
import re
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[4]
SITE = "https://databrickslabs.github.io/geobrix/"
GITHUB = "https://github.com/databrickslabs/geobrix"
HEADINGS = ["### What it is", "### Who it's for", "### How to use it", "### Origin"]
SILVER = {
    "geobrix-library",
    "geobrix-example-crop-yield",
    "geobrix-example-vapor-eyes",
    "geobrix-example-wireless-coverage",
    "geobrix-example-raster-genie",
    "geobrix-example-uc-functions",
}
PRODUCT_SLUGS = {
    "genie",
    "databricks-apps",
    "agent-bricks",
    "mlflow",
    "model-serving",
    "ai-gateway",
    "vector-search",
    "lakebase",
    "dbsql",
    "unity-catalog",
    "lakeflow",
    "spark",
    "delta-lake",
    "delta-sharing",
    "clean-rooms",
    "aibi-dashboards",
    "ai-functions",
    "genie-code",
    "claude-code",
    "claude",
    "cursor",
    "github-copilot",
    "mcp",
    "other",
}
INDUSTRIES = {
    "agriculture",
    "oil-and-gas-upstream",
    "telecom",
    "energy-utilities",
    "horizontals",
}
TYPES = {
    "demo",
    "app",
    "agent",
    "accelerator",
    "template",
    "reference_architecture",
    "video",
    "guide",
}
# Words that point at a workspace, a person's setup or the catalog's own ids: none may reach a public report.
INTERNAL = re.compile(
    r"(cloud\.databricks|azuredatabricks|\.gcp\.databricks|adb-\d|e2-demo|logfood|oauth|\.databrickscfg|"
    r"@databricks|mjohns|[\w.]+@[\w.]+\.\w+|/Users/|/Workspace/|dbutils\.secrets|dapi[0-9a-f]|slack\.com|atlassian|"
    r"jira|\bsage\b|buildpad)",
    re.I,
)
URL = re.compile(r"https?://[^\s)>\]\"'`,]+")


def _tool(name):
    # The tools import each other by module name, so load them under the names `import X` resolves.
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
def mods():
    for name in ("capabilities", "scan", "blocks", "listings"):
        _tool(name)
    gen = _tool("gen")
    return type(
        "Mods",
        (),
        {n: sys.modules[n] for n in ("capabilities", "scan", "blocks", "listings")}
        | {"gen": gen},
    )


@pytest.fixture(scope="module")
def built(mods):
    return mods.listings.build_all()


@pytest.fixture(scope="module")
def by_id(built):
    return {x.id: x for x in built}


@pytest.fixture(scope="module")
def caps(mods):
    return mods.capabilities.load()


def _links_of(text):
    return [u.rstrip(".") for u in URL.findall(text)]


def _resolves(url):
    """A docs page of the site, the site's llms index, the repository, or a path of the repository."""
    if url == SITE.rstrip("/") or url == SITE:
        return True
    if url == GITHUB:
        return True
    if url.startswith(SITE + "docs/"):
        page = url[len(SITE + "docs/") :].split("#")[0]
        return (REPO / "docs" / "docs" / f"{page}.mdx").is_file()
    if url.startswith(SITE):
        return (REPO / "docs" / "static" / url[len(SITE) :]).is_file()
    for kind in ("tree", "blob"):
        prefix = f"{GITHUB}/{kind}/main/"
        if url.startswith(prefix):
            return (REPO / url[len(prefix) :]).exists()
    return False


# --- the set ----------------------------------------------------------------------------------------------------


def test_there_are_35_listings_with_unique_client_refs(built):
    assert len(built) == 35
    refs = [x.client_ref for x in built]
    assert len(set(refs)) == 35
    assert all(x.client_ref == x.id for x in built)
    assert sum(1 for x in built if x.id == "geobrix-library") == 1
    assert sum(1 for x in built if x.id.startswith("geobrix-example-")) == 10
    assert sum(1 for x in built if x.id.startswith("geobrix-guide-")) == 24


def test_a_series_that_is_part_of_another_has_no_listing(by_id):
    assert "geobrix-example-genie-map" not in by_id
    assert "geobrix-example-h3-rasterize" not in by_id


def test_a_part_is_folded_into_its_listing(by_id):
    vapor = by_id["geobrix-example-vapor-eyes"].report
    assert "Genie Map" in vapor
    assert (
        "geobrix-vapor-eyes" not in vapor
    )  # the tracker id is a field, not report text
    assert "H3 Rasterize" in by_id["geobrix-example-wireless-coverage"].report
    assert by_id["geobrix-example-vapor-eyes"].fields[
        "products"
    ] and "databricks-apps" in (by_id["geobrix-example-vapor-eyes"].fields["products"])


def test_reports_have_the_four_headings(built):
    for x in built:
        positions = [x.report.find(h) for h in HEADINGS]
        assert all(p >= 0 for p in positions), f"{x.id}: missing a heading {positions}"
        assert positions == sorted(positions), f"{x.id}: headings out of order"
        assert x.report.startswith(
            HEADINGS[0]
        ), f"{x.id}: the report starts with the first section"


def test_the_first_line_of_a_report_is_the_card_line(built):
    for x in built:
        body = x.report.split(HEADINGS[0], 1)[1].strip().splitlines()[0]
        assert body == x.fields["tagline"], x.id


# --- fields ------------------------------------------------------------------------------------------------------


def test_fields_follow_the_catalog_guide(built):
    for x in built:
        f = x.fields
        assert 0 < len(f["tagline"]) <= 90, (x.id, len(f["tagline"]))
        assert len(x.title) <= 120
        assert f["type"] in TYPES
        assert f["audience"] == "customer_facing"
        assert f["sme_community"] == "geospatial"
        assert f["industry"] in INDUSTRIES
        assert (
            set(f["other_industries"]) <= INDUSTRIES
            and f["industry"] not in f["other_industries"]
        )
        assert f["products"] and set(f["products"]) <= PRODUCT_SLUGS, (
            x.id,
            f["products"],
        )
        assert (
            f["tags"]
            and all(t == t.lower() for t in f["tags"])
            and len(f["tags"]) <= 10
        )
        assert "builders" not in f
        assert len(x.report) <= 20000, x.id


def test_types_and_industries(by_id, built):
    assert by_id["geobrix-library"].fields["type"] == "accelerator"
    assert by_id["geobrix-library"].fields["industry"] == "horizontals"
    for x in built:
        if x.id.startswith("geobrix-guide-"):
            assert x.fields["type"] == "guide" and x.fields["industry"] == "horizontals"
    expected = {
        "crop-yield": "agriculture",
        "vapor-eyes": "oil-and-gas-upstream",
        "wireless-coverage": "telecom",
        "raster-genie": "horizontals",
        "eo-series": "horizontals",
        "helios": "energy-utilities",
        "orthomosaic": "horizontals",
        "xview": "horizontals",
        "zarr-weather-features": "horizontals",
        "uc-functions": "horizontals",
    }
    for sid, industry in expected.items():
        assert by_id[f"geobrix-example-{sid}"].fields["industry"] == industry
    assert by_id["geobrix-example-vapor-eyes"].fields["other_industries"] == [
        "energy-utilities"
    ]


def test_silver_is_exactly_the_agreed_set(built):
    silver = {x.id for x in built if x.level}
    assert silver == SILVER
    for x in built:
        if x.level:
            assert x.level == {
                "tier": "silver",
                "confirmed": ["many_users", "maintained", "quality", "help"],
            }


def test_the_tracker_id_is_on_vapor_eyes_only(built):
    with_id = {
        x.id: x.fields["dbdemos_tracker_id"]
        for x in built
        if "dbdemos_tracker_id" in x.fields
    }
    assert with_id == {"geobrix-example-vapor-eyes": "geobrix-vapor-eyes"}


def test_every_guide_has_a_tagline_in_the_listing_text(mods, caps):
    text = mods.listings.read_text()
    assert {g.id for g in caps.guides} <= set(text["guides"])


# --- the reports -------------------------------------------------------------------------------------------------


def test_a_guide_report_names_everything_the_guide_covers(built, caps):
    by_id = {x.id: x for x in built}
    for g in caps.guides:
        report = by_id[g.id].report
        for fn in g.functions:
            assert f"`{fn}`" in report, f"{g.id}: {fn}"
        for ds in g.datasources:
            assert f"`{ds}`" in report, f"{g.id}: {ds}"
        for pkg in g.packages:
            assert f"databricks.labs.gbx.{pkg}" in report, f"{g.id}: {pkg}"
        for page in g.docs + g.also_docs:
            assert SITE + "docs/" + page in report, f"{g.id}: {page}"
        assert f"`{g.skill}`" in report and "GeoBrix skills plugin" in report


def test_a_guide_report_names_the_examples_that_show_it(built, caps, mods):
    by_id = {x.id: x for x in built}
    shown = {}
    examples = {s.id: s for s in mods.blocks.load_examples()}
    for s in examples.values():
        parent = examples.get(s.part_of) if s.part_of else None
        usage = mods.scan.scan_series(REPO / s.path)
        for guide, _ in mods.blocks.credit(usage, caps):
            shown.setdefault(guide.id, set()).add((parent or s).title)
    assert shown, "no guide is credited by any example"
    for gid, titles in shown.items():
        for title in titles:
            assert title in by_id[gid].report, f"{gid}: {title}"


def test_the_library_report_maps_the_24_guides(by_id, caps):
    report = by_id["geobrix-library"].report
    for g in caps.guides:
        assert g.title in report
        assert SITE + "docs/" + (g.docs or g.also_docs)[0] in report


def test_an_example_report_names_what_it_calls(by_id, mods):
    usage = mods.scan.scan_series(REPO / "examples/notebooks/xview")
    report = by_id["geobrix-example-xview"].report
    assert usage.functions
    for fn in usage.functions:
        assert f"`{fn}`" in report
    assert "Tested with GeoBrix 0.6.0" in report


def test_reports_only_link_resolving_pages(built):
    for x in built:
        urls = set(_links_of(x.report)) | set(x.links)
        assert urls
        bad = sorted(u for u in urls if not _resolves(u))
        assert not bad, f"{x.id}: {bad}"
        assert len(x.links) <= 20 and len(set(x.links)) == len(x.links)
        assert all(u.startswith("https://") for u in x.links)


def test_reports_hold_nothing_internal(built):
    for x in built:
        for text in (x.report, x.title, json.dumps(x.fields), " ".join(x.links)):
            m = INTERNAL.search(text)
            assert not m, f"{x.id}: {m.group(0)}"
        for u in _links_of(x.report):
            assert u.split("/")[2] in {"databrickslabs.github.io", "github.com"}, (
                x.id,
                u,
            )


def test_reports_state_no_invented_usage_figures(built):
    figure = re.compile(
        r"\b\d[\d,.]*\+?\s*(k\b|users|customers|downloads|stars|installs|teams|clients|deployments|views|monthly)",
        re.I,
    )
    for x in built:
        assert not figure.search(x.report), (x.id, figure.search(x.report).group(0))
        assert (
            "customer build" not in x.report.lower()
            or "no customer" in x.report.lower()
        )


def test_origin_names_no_one_and_no_customer(built):
    for x in built:
        origin = x.report.split(HEADINGS[3], 1)[1]
        assert "Built by the GeoBrix maintainers" in origin
        assert "No customer" in origin


def test_how_to_use_says_reuse_and_tested(built):
    for x in built:
        how = x.report.split(HEADINGS[2], 1)[1].split(HEADINGS[3], 1)[0]
        assert re.search(r"Reuse: (as-is|needs adaptation|pattern only)", how), x.id
        assert "business user" in how.lower(), x.id
        assert re.search(r"Last tested|Tested with|Generated from", how), x.id


# --- the command -------------------------------------------------------------------------------------------------


def test_out_writes_a_report_and_fields_file_per_listing_and_the_readme(
    mods, built, tmp_path
):
    assert mods.gen.main(["--out", str(tmp_path)]) == 0
    md = sorted(p.stem for p in (tmp_path / "listings").glob("*.md"))
    js = sorted(p.stem for p in (tmp_path / "listings").glob("*.json"))
    assert md == js == sorted(x.id for x in built)
    assert (tmp_path / "README.md").is_file()
    row = json.loads(
        (tmp_path / "listings" / "geobrix-example-vapor-eyes.json").read_text()
    )
    assert set(row) == {"title", "links", "client_ref", "fields", "level"}
    assert row["client_ref"] == "geobrix-example-vapor-eyes"
    bronze = json.loads(
        (tmp_path / "listings" / "geobrix-example-xview.json").read_text()
    )
    assert "level" not in bronze


def test_check_passes_on_fresh_output_and_fails_on_drift(mods, tmp_path, capsys):
    assert mods.gen.main(["--out", str(tmp_path)]) == 0
    assert mods.gen.main(["--check", "--out", str(tmp_path)]) == 0
    report = tmp_path / "listings" / "geobrix-library.md"
    report.write_text(report.read_text() + "\nedited by hand\n")
    assert mods.gen.main(["--check", "--out", str(tmp_path)]) == 1
    assert "geobrix-library.md" in capsys.readouterr().out
    report.unlink()
    assert mods.gen.main(["--check", "--out", str(tmp_path)]) == 1


def test_check_reports_a_listing_that_no_longer_exists(mods, tmp_path, capsys):
    assert mods.gen.main(["--out", str(tmp_path)]) == 0
    (tmp_path / "listings" / "geobrix-guide-gone.md").write_text("x")
    assert mods.gen.main(["--check", "--out", str(tmp_path)]) == 1
    assert "geobrix-guide-gone.md" in capsys.readouterr().out


def test_check_gates_the_blocks_in_the_repository(mods, monkeypatch, capsys):
    monkeypatch.setattr(
        mods.blocks,
        "apply",
        lambda write, **kw: ["examples/x/README.md: block is out of date"],
    )
    assert mods.gen.main(["--check"]) == 1
    assert "examples/x/README.md" in capsys.readouterr().out


def test_the_readme_template_is_generic():
    text = (REPO / "scripts" / "sage" / "geobrix_sage_README.md").read_text()
    assert "gbx-sage-gen.sh" in text
    # The catalog's own name and the command name are public; hosts, people and ids are not.
    scrubbed = re.sub(
        r"(?i)buildpad|geobrix-sage|gbx:sage:gen|gbx-sage-gen|scripts/sage|sage/",
        "",
        text,
    )
    assert not INTERNAL.search(scrubbed)
    assert not re.search(r"https?://(?!databrickslabs\.github\.io|github\.com)", text)


def test_merge_takes_a_generator(mods):
    a = mods.scan.Usage(functions=("gbx_rst_clip",), helpers=("vizx.plot_raster",))
    b = mods.scan.Usage(functions=("gbx_rst_width",), helpers=("stac.StacClient",))
    merged = mods.scan.merge(u for u in (a, b))
    assert merged.functions == ("gbx_rst_clip", "gbx_rst_width")
    assert merged.helpers == ("stac.StacClient", "vizx.plot_raster")


def test_the_vector_guides_name_the_vector_skill(by_id):
    for gid in (
        "geobrix-guide-geometry-validity-cleaning",
        "geobrix-guide-crs-antimeridian",
        "geobrix-guide-surfaces-subdivide-migration",
    ):
        assert "`geobrix-vector`" in by_id[gid].report, gid
    assert "`geobrix`" in by_id["geobrix-guide-vizx-maps"].report
    assert "`geobrix-vector`" not in by_id["geobrix-guide-vizx-maps"].report
