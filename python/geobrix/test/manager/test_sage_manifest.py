"""The catalog manifest `resources/catalog/sage/assets.yaml`: its format, its source and the `gbx:sage:gen` drift gate.

The manifest lists the entries marked `managed: true` in `resources/listings.yaml`. These tests pin the format the
catalog reads (version, domain, field types, allowed asset types, https links that resolve), keep anything internal out
of it, and fail when the committed file differs from what the generator writes.
"""

import copy
import importlib.util
import re
import sys
from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[4]
MANIFEST = REPO / "resources" / "catalog" / "sage" / "assets.yaml"
KEBAB = re.compile(r"^[a-z0-9]+(-[a-z0-9]+)*$")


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
def cm():
    for name in ("capabilities", "scan", "blocks", "listings"):
        _tool(name)
    return _tool("catalog_manifest")


@pytest.fixture(scope="module")
def doc():
    return yaml.safe_load(MANIFEST.read_text())


@pytest.fixture
def good(doc):
    return copy.deepcopy(doc)


# --- the committed manifest --------------------------------------------------------------------------------------


def test_the_committed_manifest_is_valid(cm, doc):
    assert cm.validate(doc) == []


def test_the_manifest_has_the_agreed_header_and_shape(doc):
    text = MANIFEST.read_text()
    assert text.startswith("#")
    assert "gbx:sage:gen" in text.split("\nversion:")[0]
    assert doc["version"] == 1 and doc["domain"] == "geobrix"
    assert set(doc) == {"version", "domain", "assets"}


def test_the_skills_plugin_is_a_managed_asset(doc):
    (asset,) = [a for a in doc["assets"] if a["external_ref"] == "geobrix-skills"]
    assert asset["asset_type"] == "codebase"
    assert (
        asset["resource_url"]
        == "https://github.com/databrickslabs/geobrix/tree/main/skills/geobrix"
    )
    assert asset["is_customer_facing"] is True
    assert {"geobrix", "agent-skills"} <= set(asset["tags"])


def test_every_catalog_entry_carries_the_geobrix_tag(cm):
    """All GeoBrix entries share one tag, managed or not, so one filter finds them in the catalog."""
    entries = (
        yaml.safe_load((cm.REPO / "resources" / "listings.yaml").read_text()) or {}
    ).get("assets") or []
    missing = [a["external_ref"] for a in entries if "geobrix" not in a["tags"]]
    assert missing == []


def test_the_manifest_holds_exactly_the_managed_listings(cm, doc):
    text = cm.read_text()
    managed = [a["external_ref"] for a in text["assets"] if a.get("managed", False)]
    assert managed and [a["external_ref"] for a in doc["assets"]] == managed


def test_an_unmanaged_entry_stays_out_of_the_manifest(cm):
    text = copy.deepcopy(cm.read_text())
    extra = dict(text["assets"][0], external_ref="geobrix-extra")
    extra.pop("managed", None)
    text["assets"].append(extra)
    refs = [a["external_ref"] for a in cm.managed_assets(text)]
    assert "geobrix-extra" not in refs and "geobrix-skills" in refs


def test_the_manifest_holds_nothing_internal(cm):
    assert cm.internal_words(MANIFEST.read_text()) == []


# --- the drift gate ----------------------------------------------------------------------------------------------


def test_check_is_clean(cm):
    assert cm.apply(write=False) == []


def test_check_reports_a_missing_or_changed_manifest(cm, tmp_path):
    missing = tmp_path / "assets.yaml"
    assert cm.apply(write=False, path=missing)
    cm.apply(write=True, path=missing)
    assert missing.read_text() == MANIFEST.read_text()
    assert cm.apply(write=False, path=missing) == []
    missing.write_text(missing.read_text() + "# drift\n")
    assert cm.apply(write=False, path=missing)


def test_render_is_deterministic_and_round_trips(cm):
    assets = cm.managed_assets(cm.read_text())
    first = cm.render(assets)
    assert first == cm.render(assets)
    parsed = yaml.safe_load(first)
    assert parsed["assets"] == [
        {k: v for k, v in a.items() if k != "managed"} for a in assets
    ]


# --- the validator rejects what the catalog would drop or duplicate ----------------------------------------------


def _asset(d):
    return d["assets"][0]


@pytest.mark.parametrize(
    "mutate, needle",
    [
        (lambda d: d.update(version=2), "version"),
        (lambda d: d.update(domain="other"), "domain"),
        (lambda d: _asset(d).update(asset_type="collection"), "asset_type"),
        (lambda d: _asset(d).update(asset_type="Codebase"), "asset_type"),
        (lambda d: _asset(d).update(external_ref="Geobrix_Skills"), "external_ref"),
        (lambda d: _asset(d).pop("name"), "name"),
        (lambda d: _asset(d).update(name=""), "name"),
        (lambda d: _asset(d).update(description="Too short."), "description"),
        (lambda d: _asset(d).update(is_customer_facing="yes"), "is_customer_facing"),
        (lambda d: _asset(d).update(tags=["Geobrix"]), "tags"),
        (lambda d: _asset(d).update(tags=["geobrix", "geobrix"]), "tags"),
        (lambda d: _asset(d).update(tags="geobrix"), "tags"),
        (
            lambda d: _asset(d).update(
                resource_url="http://github.com/databrickslabs/geobrix/tree/main/skills/geobrix"
            ),
            "resource_url",
        ),
        (
            lambda d: _asset(d).update(
                resource_url="https://databrickslabs.github.io/geobrix/docs/api/overview"
            ),
            "overview",
        ),
        (
            lambda d: _asset(d).update(
                resource_url="https://databrickslabs.github.io/geobrix/docs/no-such-page"
            ),
            "resource_url",
        ),
        (
            lambda d: _asset(d).update(
                resource_url="https://github.com/databrickslabs/geobrix/tree/main/no/such/path"
            ),
            "resource_url",
        ),
        (
            lambda d: _asset(d).update(resource_url="https://example.com/x"),
            "resource_url",
        ),
        (lambda d: _asset(d).update(owner="someone"), "owner"),
        (lambda d: d["assets"].append(copy.deepcopy(_asset(d))), "duplicate"),
        (
            lambda d: _asset(d).update(
                description=_asset(d)["description"] + " a@b.co"
            ),
            "internal",
        ),
        (
            lambda d: _asset(d).update(
                description=_asset(d)["description"] + " See databricks-field-eng."
            ),
            "internal",
        ),
    ],
)
def test_the_validator_rejects(cm, good, mutate, needle):
    mutate(good)
    findings = cm.validate(good)
    assert findings and any(needle in f for f in findings), findings


def test_the_validator_accepts_a_docs_page(cm, good):
    _asset(good).update(
        resource_url="https://databrickslabs.github.io/geobrix/docs/serverless-and-memory"
    )
    assert cm.validate(good) == []


# --- the generator runs from the command ---------------------------------------------------------------------------


def test_gen_check_includes_the_manifest(cm):
    gen = _tool("gen")
    assert gen.main(["--check"]) == 0


def test_a_docs_section_root_that_redirects_is_a_valid_url(cm, good):
    """The catalog trims an .../overview link to its section root, which the docs site redirects."""
    good["assets"][0][
        "resource_url"
    ] = "https://databrickslabs.github.io/geobrix/docs/api"
    assert cm.validate(good) == []


def test_an_unknown_docs_path_is_refused(cm, good):
    good["assets"][0][
        "resource_url"
    ] = "https://databrickslabs.github.io/geobrix/docs/no-such-page"
    assert any("not a docs page or a docs redirect" in f for f in cm.validate(good))
