"""The capability inventory: every function, reader/writer, package and docs page belongs to one guide.

`resources/capabilities.yaml` lists the capability guides. These tests pin the coverage guard: a new
function, data source or package fails until a guide names it, and a guide can never name one twice.
"""

import copy
import dataclasses
import importlib.util
import sys
from pathlib import Path
from types import MappingProxyType

import pytest

from databricks.labs.gbx import manifest

REPO = Path(__file__).resolve().parents[4]
SKILLS = {
    "geobrix",
    "geobrix-raster",
    "geobrix-grids",
    "geobrix-tiles",
    "geobrix-formats",
    "geobrix-vector",
    "geobrix-uc",
    "geobrix-lakeflow",
}


def _tool(name):
    path = REPO / "scripts" / "sage" / f"{name}.py"
    spec = importlib.util.spec_from_file_location(f"gbx_sage_{name}", path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="module")
def caps_mod():
    return _tool("capabilities")


@pytest.fixture(scope="module")
def man():
    return manifest.load()


@pytest.fixture()
def raw(caps_mod):
    return copy.deepcopy(caps_mod.read_raw())


def _with_function(man, name, family="vector-scalar"):
    """A manifest copy that also carries one more function (a clone of an existing row).

    vector-scalar is not a family selector in the inventory: a new row there stays unmapped until a guide names it.
    """
    base = next(f for f in man.functions.values() if f.family == family)
    fns = dict(man.functions)
    fns[name] = dataclasses.replace(base, sql_name=name)
    return dataclasses.replace(man, functions=MappingProxyType(fns))


def test_the_current_manifest_is_fully_covered(caps_mod, man):
    assert caps_mod.coverage_findings(man) == []


def test_every_function_is_in_exactly_one_guide(caps_mod, man):
    caps = caps_mod.load()
    seen = {}
    for g in caps.guides:
        for fn in g.functions:
            assert fn not in seen, f"{fn} is in {seen[fn]} and {g.id}"
            seen[fn] = g.id
    assert set(seen) == set(man.functions)
    assert len(seen) == 265


def test_every_python_datasource_is_in_exactly_one_guide(caps_mod, man):
    caps = caps_mod.load()
    owners = {}
    for g in caps.guides:
        for ds in g.datasources:
            assert ds not in owners, f"{ds} is in {owners[ds]} and {g.id}"
            owners[ds] = g.id
    assert set(owners) == {d.name for d in man.datasources if d.impl == "python"}
    assert len(owners) == 15


def test_every_public_package_is_in_exactly_one_guide(caps_mod):
    caps = caps_mod.load()
    owners = {}
    for g in caps.guides:
        for pkg in g.packages:
            assert pkg not in owners, f"{pkg} is in {owners[pkg]} and {g.id}"
            owners[pkg] = g.id
    assert set(owners) == set(caps_mod.PACKAGES)
    assert list(caps_mod.PACKAGES) == (
        "rasterx gridx vectorx vizx pmtiles tiles geoparquet zarr stac earthdata models genie sample drivers uc".split()
    )
    src = REPO / "python" / "geobrix" / "src" / "databricks" / "labs" / "gbx"
    for pkg in caps_mod.PACKAGES:
        assert (src / pkg).is_dir(), pkg


def test_there_are_25_guides_with_stable_ids(caps_mod):
    caps = caps_mod.load()
    assert len(caps.guides) == 25
    ids = [g.id for g in caps.guides]
    assert len(set(ids)) == 25
    assert all(i.startswith("geobrix-guide-") for i in ids)
    assert "geobrix-guide-vector-formats" in ids
    for g in caps.guides:
        assert g.title and g.summary and g.tags
        assert all(t == t.lower() for t in g.tags)


def test_every_guide_has_a_skill_and_a_docs_page(caps_mod):
    caps = caps_mod.load()
    for g in caps.guides:
        assert g.skill in SKILLS, g.id
        assert g.docs or g.also_docs, g.id
    assert {g.skill for g in caps.guides} <= SKILLS


def test_a_family_selector_expands_to_the_family(caps_mod, man):
    raw = {
        "guides": [
            {
                "id": "geobrix-guide-x",
                "title": "t",
                "summary": "s",
                "skill": "geobrix",
                "docs": ["api/overview"],
                "functions": [{"family": "raster-to-grid"}],
            }
        ]
    }
    guides, findings = caps_mod.resolve(raw, man)
    want = {n for n, f in man.functions.items() if f.family == "raster-to-grid"}
    assert len(want) == 37
    assert set(guides[0].functions) == want
    assert not [f for f in findings if "raster-to-grid" in f]


def test_an_explicit_name_wins_over_a_family_selector(caps_mod, man):
    raw = {
        "guides": [
            {
                "id": "a",
                "title": "t",
                "summary": "s",
                "skill": "geobrix",
                "docs": [],
                "functions": [{"family": "raster-file-op"}],
            },
            {
                "id": "b",
                "title": "t",
                "summary": "s",
                "skill": "geobrix",
                "docs": [],
                "functions": ["gbx_rst_viewshed"],
            },
        ]
    }
    guides, _ = caps_mod.resolve(raw, man)
    by = {g.id: set(g.functions) for g in guides}
    assert by["b"] == {"gbx_rst_viewshed"}
    assert by["a"] == {"gbx_rst_cog_convert", "gbx_rst_buildoverviews"}


def test_a_glob_loses_to_an_explicit_name_and_beats_a_family(caps_mod, man):
    raw = {
        "guides": [
            {
                "id": "fam",
                "title": "t",
                "summary": "s",
                "skill": "geobrix",
                "docs": [],
                "functions": [{"family": "vector-scalar"}],
            },
            {
                "id": "glob",
                "title": "t",
                "summary": "s",
                "skill": "geobrix",
                "docs": [],
                "functions": ["gbx_st_s*"],
            },
            {
                "id": "name",
                "title": "t",
                "summary": "s",
                "skill": "geobrix",
                "docs": [],
                "functions": ["gbx_st_snap"],
            },
        ]
    }
    guides, _ = caps_mod.resolve(raw, man)
    by = {g.id: set(g.functions) for g in guides}
    assert by["name"] == {"gbx_st_snap"}
    assert "gbx_st_split" in by["glob"] and "gbx_st_snap" not in by["glob"]
    assert "gbx_st_makevalid" in by["fam"] and "gbx_st_split" not in by["fam"]


def test_an_unmapped_function_fails_naming_it_and_the_file(caps_mod, man):
    synthetic = _with_function(man, "gbx_st_zz_new_function")
    findings = caps_mod.coverage_findings(synthetic)
    text = "\n".join(findings)
    assert "gbx_st_zz_new_function" in text
    assert "resources/capabilities.yaml" in text
    assert len(findings) >= 1


def test_an_unmapped_datasource_fails(caps_mod, man):
    ds = dataclasses.replace(man.datasources[0], name="brandnew_gbx")
    synthetic = dataclasses.replace(man, datasources=man.datasources + (ds,))
    text = "\n".join(caps_mod.coverage_findings(synthetic))
    assert "brandnew_gbx" in text and "resources/capabilities.yaml" in text


def test_a_function_claimed_twice_fails(caps_mod, man, raw):
    raw["guides"][0]["functions"].append("gbx_st_snap")
    raw["guides"][1]["functions"].append("gbx_st_snap")
    text = "\n".join(caps_mod.coverage_findings(man, raw))
    assert "gbx_st_snap" in text and "more than one guide" in text


def test_a_name_that_is_not_in_the_manifest_fails(caps_mod, man, raw):
    raw["guides"][0]["functions"].append("gbx_st_no_such_function")
    text = "\n".join(caps_mod.coverage_findings(man, raw))
    assert "gbx_st_no_such_function" in text


def test_an_unknown_family_and_a_dead_glob_fail(caps_mod, man, raw):
    raw["guides"][0]["functions"].append({"family": "no-such-family"})
    raw["guides"][0]["functions"].append("gbx_zzz_*")
    text = "\n".join(caps_mod.coverage_findings(man, raw))
    assert "no-such-family" in text and "gbx_zzz_*" in text


def test_an_unknown_docs_page_fails(caps_mod, man, raw):
    raw["guides"][0]["docs"].append("api/no-such-page")
    text = "\n".join(caps_mod.coverage_findings(man, raw))
    assert "api/no-such-page" in text


def test_a_docs_page_in_two_guides_fails_unless_also_docs(caps_mod, man, raw):
    page = raw["guides"][0]["docs"][0]
    other = raw["guides"][1]
    other["docs"].append(page)
    text = "\n".join(caps_mod.coverage_findings(man, raw))
    assert page in text
    other["docs"].remove(page)
    other.setdefault("also_docs", []).append(page)
    assert caps_mod.coverage_findings(man, raw) == []


def test_a_docs_page_no_guide_names_fails(caps_mod, man, raw):
    page = "api/vizx"
    for g in raw["guides"]:
        g["docs"] = [p for p in g.get("docs", []) if p != page]
        g["also_docs"] = [p for p in g.get("also_docs", []) if p != page]
    text = "\n".join(caps_mod.coverage_findings(man, raw))
    assert page in text


def test_a_bad_skill_and_a_bad_package_fail(caps_mod, man, raw):
    raw["guides"][0]["skill"] = "geobrix-nope"
    raw["guides"][1]["packages"] = list(raw["guides"][1].get("packages", [])) + [
        "notapackage"
    ]
    text = "\n".join(caps_mod.coverage_findings(man, raw))
    assert "geobrix-nope" in text and "notapackage" in text


def test_a_package_in_two_guides_fails(caps_mod, man, raw):
    raw["guides"][0]["packages"] = list(raw["guides"][0].get("packages", [])) + ["vizx"]
    text = "\n".join(caps_mod.coverage_findings(man, raw))
    assert "vizx" in text and "more than one guide" in text


def test_load_raises_with_the_findings_when_the_inventory_is_incomplete(
    caps_mod, man, raw
):
    raw["guides"][0]["docs"].append("api/no-such-page")
    with pytest.raises(caps_mod.CapabilitiesError, match="api/no-such-page"):
        caps_mod.load(man, raw)


def test_every_package_directory_is_public_or_internal(caps_mod):
    dirs = caps_mod._package_dirs()
    assert set(dirs) == set(caps_mod.PACKAGES) | set(caps_mod.INTERNAL_PACKAGES)
    assert not set(caps_mod.PACKAGES) & set(caps_mod.INTERNAL_PACKAGES)


def test_a_new_package_directory_fails_naming_it_and_the_file(caps_mod, man):
    dirs = caps_mod._package_dirs() + ["brandnewpkg"]
    findings = caps_mod.coverage_findings(man, package_dirs=dirs)
    text = "\n".join(findings)
    assert "brandnewpkg" in text
    assert "resources/capabilities.yaml" in text and "INTERNAL_PACKAGES" in text


def test_a_partial_docs_page_is_not_a_page(caps_mod):
    pages = caps_mod._doc_pages()
    assert pages
    assert not [p for p in pages if p.rsplit("/", 1)[-1].startswith("_")]


def test_the_format_and_root_pages_have_an_owner(caps_mod):
    caps = caps_mod.load()
    owned = {p: g.id for g in caps.guides for p in g.docs}
    for page in (
        "choosing-a-format",
        "readers-writers",
        "limitations",
        "common-functions",
        "databricks-spatial",
    ):
        assert page in owned, page
    assert owned["limitations"] == "geobrix-guide-get-started"


class _SqlSession:
    """A stand-in session for the SQL-function probe: records its statements, and refuses CREATE when told to."""

    def __init__(self, refuse=None):
        self.statements = []
        self.refuse = refuse

    def sql(self, text):
        self.statements.append(text)
        if self.refuse and text.startswith("CREATE"):
            raise self.refuse


def test_the_sql_function_probe_runs_its_real_body_once_per_session():
    from databricks.labs.gbx.manager import capabilities

    ok = _SqlSession()
    assert capabilities.sql_functions_why(ok) == ""
    assert capabilities.sql_functions_supported(ok) is True
    assert ok.statements[0].startswith(
        "CREATE OR REPLACE TEMPORARY FUNCTION gbx__probe_sqlfn()"
    )
    assert ok.statements[1] == "DROP TEMPORARY FUNCTION IF EXISTS gbx__probe_sqlfn"
    assert len(ok.statements) == 2  # the answer is kept for the session

    no = _SqlSession(refuse=RuntimeError("SQL UDFs are not supported\nmore detail"))
    why = capabilities.sql_functions_why(no)
    assert why == "RuntimeError: SQL UDFs are not supported"
    assert capabilities.sql_functions_supported(no) is False
    assert len(no.statements) == 1  # probed once; the refusal is kept too
