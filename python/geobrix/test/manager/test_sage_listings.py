"""The catalog listings: 37 reports and field files written by `gbx:sage:gen --out`, and the command's `--check` gate.

The listings are the library, twelve example series and the 25 capability guides. A report holds only facts of the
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
    r"jira|\b"
    r"sa"
    r"ge\b|build"
    r"pad)",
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


def test_every_listing_has_a_unique_client_ref(built):
    assert len(built) == 38
    refs = [x.client_ref for x in built]
    assert len(set(refs)) == 38
    assert all(x.client_ref == x.id for x in built)
    assert sum(1 for x in built if x.id == "geobrix-library") == 1
    assert sum(1 for x in built if x.id.startswith("geobrix-example-")) == 12
    assert sum(1 for x in built if x.id.startswith("geobrix-guide-")) == 25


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
            and len(f["tags"]) <= 15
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
        "bigdata-formats": "horizontals",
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
        # The plugin is not published yet: no report names a skill.
        assert "skills plugin" not in report and "Skill:" not in report, g.id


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


def test_origin_says_who_built_it_and_makes_no_negative_claim(built):
    for x in built:
        origin = x.report.split(HEADINGS[3], 1)[1]
        assert "Built by the GeoBrix maintainers." in origin
        assert "No customer" not in origin and "no customer" not in origin
        assert "earlier idea" not in origin


def test_the_genie_map_origin_names_the_public_session_and_no_customer(by_id):
    origin = by_id["geobrix-example-vapor-eyes"].report.split(HEADINGS[3], 1)[1]
    assert "Data + AI Summit 2026" in origin
    assert SITE + "docs/examples/genie-map" in origin
    for name in ("S&P", "Boguski", "Johns"):
        assert name not in by_id["geobrix-example-vapor-eyes"].report
    for sid in ("crop-yield", "helios", "xview"):
        assert "Summit" not in by_id[f"geobrix-example-{sid}"].report


@pytest.fixture(scope="module")
def published(mods):
    text = mods.listings.read_text()
    text["skills_plugin_published"] = True
    return {x.id: x for x in mods.listings.build_all(text=text)}


def test_the_skills_plugin_is_named_only_when_it_is_published(
    mods, by_id, published, caps
):
    assert mods.listings.read_text()["skills_plugin_published"] is False
    for x in by_id.values():
        assert "skills plugin" not in x.report and "Skill:" not in x.report, x.id
    for g in caps.guides:
        report = published[g.id].report
        assert (
            f"The skill `{g.skill}` of the GeoBrix skills plugin covers this guide"
            in report
        )
    library = published["geobrix-library"].report
    assert "The skills named above belong to the GeoBrix skills plugin." in library
    for g in caps.guides:
        assert f"Skill: `{g.skill}`." in library
    assert "`geobrix-vector`" in published["geobrix-guide-crs-antimeridian"].report


def test_prerequisites_follow_each_readme(by_id):
    genie = by_id["geobrix-example-raster-genie"].report
    for needle in (
        "genie/seed_agent.py",
        "GENIE_SPACE_ID",
        "GENIE_SPACE_ID_PRECOMPUTED",
        "0.6.1 or newer",
        "CREATE SCHEMA",
        "CREATE VOLUME",
        "Planetary Computer, NIFC, WorldPop and Census",
    ):
        assert needle in genie, needle
    crop = by_id["geobrix-example-crop-yield"].report
    for needle in (
        "Earthdata Login token",
        "GRACE-DA",
        "about 46 minutes",
        "140 GB",
        "0.6.1 or newer",
    ):
        assert needle in crop, needle
    vapor = by_id["geobrix-example-vapor-eyes"].report
    for needle in (
        "earthdata_token",
        "notebook 03 only",
        "Mapbox access token",
        "SQL warehouse",
    ):
        assert needle in vapor, needle
    assert "xView account" in by_id["geobrix-example-xview"].report
    assert "Old Orchard" in by_id["geobrix-example-orthomosaic"].report
    assert "gbx.uc.install" in by_id["geobrix-example-uc-functions"].report


def test_a_business_user_claim_stays_within_the_readmes(by_id, built):
    for x in built:
        line = next(ln for ln in x.report.splitlines() if "business user" in ln.lower())
        assert "run it without help?" in line, x.id
        answer = line.split("?", 1)[1].strip()
        assert answer.startswith("No."), (x.id, answer)


def test_function_less_guides_do_not_talk_about_functions(by_id):
    for gid in (
        "geobrix-guide-lakeflow-pipelines",
        "geobrix-guide-geoparquet-tables",
        "geobrix-guide-sql-warehouses-genie",
    ):
        report = by_id[gid].report
        assert "Calling the functions" not in report, gid
        assert "every function" not in report, gid
    assert (
        "Building a pipeline takes" in by_id["geobrix-guide-lakeflow-pipelines"].report
    )
    sql = by_id["geobrix-guide-sql-warehouses-genie"].report
    assert "`ask`" in sql and "`apply_space`" in sql  # the helpers of the genie package
    assert "`pmtiles_info`" in by_id["geobrix-guide-vector-tiles-pmtiles"].report


def test_the_lakeflow_guide_links_the_connector_folder(by_id):
    x = by_id["geobrix-guide-lakeflow-pipelines"]
    assert f"{GITHUB}/tree/main/connectors/lakeflow" in x.links
    assert f"{GITHUB}/tree/main/connectors/lakeflow" in x.report


def test_guides_name_their_key_search_terms(by_id):
    expected = {
        "geobrix-guide-crs-antimeridian": ["custom CRS", "antimeridian", "EPSG"],
        "geobrix-guide-spectral-indices-terrain": [
            "terrain",
            "slope",
            "hillshade",
            "viewshed",
            "NDVI",
        ],
        "geobrix-guide-raster-processing": ["map algebra", "reproject"],
        "geobrix-guide-bng": ["British National Grid", "UK"],
        "geobrix-guide-vector-formats": ["Shapefile", "GeoPackage"],
    }
    for gid, words in expected.items():
        report = by_id[gid].report
        for w in words:
            assert w in report, (gid, w)


def test_the_library_reuse_note_links_the_memory_page(by_id):
    report = by_id["geobrix-library"].report
    assert f"{SITE}docs/serverless-and-memory" in report
    assert "Memory limits differ per compute" in report
    assert "{memory_link}" not in report


def test_the_public_files_name_no_internal_catalog(mods):
    words = ("build" "pad", "geobrix-" "sage")
    files = list((REPO / "scripts" / "sage").glob("*")) + [
        REPO / "scripts" / "commands" / "gbx-sage-gen.sh",
        REPO / "scripts" / "commands" / "gbx-sage-gen.md",
        REPO / "resources" / "listings.yaml",
    ]
    for f in files:
        if f.is_file() and f.suffix in (".py", ".sh", ".md", ".yaml"):
            low = f.read_text().lower()
            for w in words:
                assert w not in low, f"{f.relative_to(REPO)} names {w}"


def test_the_command_script_is_executable():
    import os

    assert os.access(REPO / "scripts" / "commands" / "gbx-sage-gen.sh", os.X_OK)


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
    # The command name is public; hosts, people and ids are not.
    scrubbed = re.sub(r"gbx:sage:gen|gbx-sage-gen|scripts/sage|sage/", "", text)
    assert not INTERNAL.search(scrubbed)
    assert not re.search(r"https?://(?!databrickslabs\.github\.io|github\.com)", text)


def test_merge_takes_a_generator(mods):
    a = mods.scan.Usage(functions=("gbx_rst_clip",), helpers=("vizx.plot_raster",))
    b = mods.scan.Usage(functions=("gbx_rst_width",), helpers=("stac.StacClient",))
    merged = mods.scan.merge(u for u in (a, b))
    assert merged.functions == ("gbx_rst_clip", "gbx_rst_width")
    assert merged.helpers == ("stac.StacClient", "vizx.plot_raster")


def test_the_vector_guides_name_the_vector_skill(published):
    by_id = published
    for gid in (
        "geobrix-guide-geometry-validity-cleaning",
        "geobrix-guide-crs-antimeridian",
        "geobrix-guide-surfaces-subdivide-migration",
    ):
        assert "`geobrix-vector`" in by_id[gid].report, gid
    assert "`geobrix`" in by_id["geobrix-guide-vizx-maps"].report
    assert "`geobrix-vector`" not in by_id["geobrix-guide-vizx-maps"].report


def test_every_hand_written_list_item_is_text(mods):
    text = mods.listings.read_text()
    items = [text["library"]["prerequisites"], text["library"]["what"]]
    for row in text["examples"].values():
        items += [row["prerequisites"], row["what"], row["tags"]]
    for row in text["guides"].values():
        items.append(row["terms"])
    for group in items:
        assert all(isinstance(i, str) for i in group), group
