"""Genie Map seeder (examples/apps/genie_map/scripts/seed_genie_space.py) on the shared gbx.genie.space helper.

No network: a fake WorkspaceClient records the calls.
"""

import hashlib
import importlib.util
import json
import shutil
import subprocess
import sys
import types
from types import SimpleNamespace as NS

import pytest
from conftest import REPO_ROOT

APP = REPO_ROOT / "examples" / "apps" / "genie_map"
SEED = APP / "scripts" / "seed_genie_space.py"
DOCS = APP / "docs" / "GENIE-SPACE.md"
SH = REPO_ROOT / "scripts" / "commands" / "gbx-app-seed-genie.sh"


def _old_hid(*parts):
    """The seeder's id derivation before it moved onto gbx.genie.space (reference copy)."""
    return hashlib.md5("\x1e".join(parts).encode("utf-8")).hexdigest()


def _old_build(current_ss, instr_text, examples):
    """The seeder's old build_serialized_space (reference copy)."""
    ss = dict(current_ss)
    text_instructions = [{"id": _old_hid("text", instr_text), "content": [instr_text]}]
    example_objs = [{"id": _old_hid("ex", q, sql), "question": [q], "sql": [sql]} for (q, sql) in examples]
    example_objs.sort(key=lambda e: e["id"])
    ss["instructions"] = {"text_instructions": text_instructions, "example_question_sqls": example_objs}
    return ss


_needs_launcher = pytest.mark.skipif(
    not (REPO_ROOT / ".venv-pyrx" / "bin" / "python").exists() and shutil.which("uv") is None,
    reason="gbx_python_with_sdk needs the repo venv or uv",
)


@pytest.fixture
def seed(monkeypatch):
    # The seeder requires databricks.labs.gbx like any caller; make this checkout's package importable for the test.
    import databricks

    monkeypatch.setattr(
        databricks, "__path__", [*databricks.__path__, str(REPO_ROOT / "python" / "geobrix" / "src" / "databricks")]
    )
    spec = importlib.util.spec_from_file_location("seed_genie_space", SEED)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture
def parsed(seed):
    md = DOCS.read_text(encoding="utf-8")
    return seed.parse_block_a(md), seed.parse_block_b(md)


class FakeClient:
    """Genie spaces API in memory: GET returns the stored space, PATCH replaces its serialized_space."""

    def __init__(self, serialized, title="Plumes"):
        self.space = {"title": title, "serialized_space": json.dumps(serialized)}
        self.calls = []
        self.api_client = NS(do=self._do)

    def _do(self, method, path, body=None, query=None):
        self.calls.append((method, path, body, query))
        if method == "PATCH":
            self.space["serialized_space"] = body["serialized_space"]
            self.space["title"] = body["title"]
            return {}
        return dict(self.space)


EXISTING = {
    "version": 2,
    "data_sources": {"tables": [{"identifier": "c.s.wells", "description": ["kept"]}, {"identifier": "c.s.plumes"}]},
    "instructions": {
        "text_instructions": [{"id": "0" * 32, "content": ["stale"]}],
        "sql_functions": [{"id": "1" * 32, "identifier": "c.s.fn"}],
    },
}


def test_ids_equal_the_old_hid_for_todays_genie_space_md(seed, parsed):
    text, examples = parsed
    assert len(examples) >= 1
    new = seed.build_payload(text, examples)["instructions"]
    assert new["text_instructions"] == [{"id": _old_hid("text", text), "content": [text]}]
    assert new["example_question_sqls"] == _old_build({}, text, examples)["instructions"]["example_question_sqls"]


def test_payload_matches_the_old_builder_apart_from_the_tables(seed, parsed):
    text, examples = parsed
    new = seed.build_payload(text, examples)
    old = _old_build({"version": 2, "data_sources": {"tables": []}}, text, examples)
    assert new == old


def _fake_sdk(monkeypatch, factory):
    """A stand-in `databricks.sdk` module (the seeder imports WorkspaceClient from it): no SDK install, no network."""
    mod = types.ModuleType("databricks.sdk")
    mod.WorkspaceClient = factory
    monkeypatch.setitem(sys.modules, "databricks.sdk", mod)


def test_apply_merges_into_the_existing_space_and_verifies(seed, monkeypatch, tmp_path, capsys):
    client = FakeClient(EXISTING)
    seen = {}
    _fake_sdk(monkeypatch, lambda **kw: seen.update(kw) or client)
    rc = _run(seed, monkeypatch, ["--space-id", "sp1", "--warehouse-id", "wh1", "--profile", "prof"])
    assert rc == 0
    assert seen == {"profile": "prof"}
    patches = [c for c in client.calls if c[0] == "PATCH"]
    assert len(patches) == 1 and patches[0][1] == "/api/2.0/genie/spaces/sp1"
    body = patches[0][2]
    assert body["warehouse_id"] == "wh1" and body["title"] == "Plumes"
    sent = json.loads(body["serialized_space"])
    assert sent["version"] == 2
    assert sent["data_sources"]["tables"] == [  # existing tables kept (with metadata), sorted
        {"identifier": "c.s.plumes"},
        {"identifier": "c.s.wells", "description": ["kept"]},
    ]
    assert sent["instructions"]["sql_functions"] == EXISTING["instructions"]["sql_functions"]
    assert sent["instructions"]["text_instructions"][0]["content"] != ["stale"]
    assert "Seeded OK" in capsys.readouterr().out
    # the GETs: one for the title, one for the merge, one to verify
    assert [c[0] for c in client.calls].count("GET") == 3


def _lossy(client):
    orig = client._do

    def do(method, path, body=None, query=None):
        if method == "PATCH":
            client.calls.append((method, path, body, query))
            return {}  # the update is silently dropped
        return orig(method, path, body, query)

    client.api_client = NS(do=do)
    return client


def test_a_dropped_patch_fails_verification_even_with_stale_blocks_of_the_same_count(seed, monkeypatch, parsed):
    text, examples = parsed
    stale = {
        "version": 2,
        "data_sources": {"tables": [{"identifier": "c.s.wells"}]},
        "instructions": {
            "text_instructions": [{"id": "0" * 32, "content": ["stale"]}],
            "example_question_sqls": [
                {"id": format(i, "032x"), "question": ["q"], "sql": ["s"]} for i in range(1, len(examples) + 1)
            ],
        },
    }
    client = _lossy(FakeClient(stale))
    _fake_sdk(monkeypatch, lambda **kw: client)
    with pytest.raises(SystemExit) as e:
        _run(seed, monkeypatch, ["--space-id", "sp1", "--warehouse-id", "wh1", "--profile", "p"])
    msg = str(e.value)
    assert "Verification failed" in msg and "text instructions missing" in msg and "examples unexpected" in msg


def test_dry_run_with_profile_and_space_id_reads_once_and_prints_the_id_diff(seed, monkeypatch, capsys, parsed):
    client = FakeClient(EXISTING)
    _fake_sdk(monkeypatch, lambda **kw: client)
    assert _run(seed, monkeypatch, ["--dry-run", "--profile", "p", "--space-id", "sp1"]) == 0
    assert [c[0] for c in client.calls] == ["GET"]  # one read-only GET, no PATCH
    out = capsys.readouterr().out
    text, examples = parsed
    assert "+1 added, -1 removed" in out and f"+{len(examples)} added, -0 removed" in out
    assert "+ " + _old_hid("text", text) in out and "- " + "0" * 32 in out
    assert "merge keeps the space's tables and version" in out


def test_missing_gbx_exits_with_a_fix(monkeypatch):
    import builtins

    real = builtins.__import__

    def deny(name, *a, **k):
        if name.startswith("databricks.labs"):
            raise ImportError("No module named 'databricks.labs'")
        return real(name, *a, **k)

    monkeypatch.setattr(builtins, "__import__", deny)
    spec = importlib.util.spec_from_file_location("seed_no_gbx", SEED)
    mod = importlib.util.module_from_spec(spec)
    with pytest.raises(SystemExit, match="Fix:"):
        spec.loader.exec_module(mod)


def test_missing_sdk_exits_with_a_fix(seed, monkeypatch):
    import builtins

    real = builtins.__import__

    def deny(name, *a, **k):
        if name == "databricks.sdk":
            raise ImportError("No module named 'databricks.sdk'")
        return real(name, *a, **k)

    monkeypatch.setattr(builtins, "__import__", deny)
    with pytest.raises(SystemExit, match="Fix:"):
        seed.workspace_client("p")


def test_dry_run_prints_the_payload_and_makes_no_call(seed, monkeypatch, capsys, parsed):
    def boom(**kw):
        raise AssertionError("dry-run must not build a client")

    _fake_sdk(monkeypatch, boom)
    assert _run(seed, monkeypatch, ["--dry-run"]) == 0
    out = capsys.readouterr().out
    text, examples = parsed
    printed = json.loads(out[out.index("{") : out.rindex("}") + 1])
    assert printed == seed.build_payload(text, examples)
    assert "[dry-run] not writing." in out


def test_live_run_requires_its_ids(seed, monkeypatch):
    with pytest.raises(SystemExit):
        _run(seed, monkeypatch, ["--profile", "p"])


@_needs_launcher
def test_command_dry_run_needs_no_profile_and_no_workspace():
    r = subprocess.run(["bash", str(SH), "--dry-run"], capture_output=True, text=True, cwd=REPO_ROOT, timeout=60)
    assert r.returncode == 0, r.stderr
    assert "[dry-run] not writing." in r.stdout and '"example_question_sqls"' in r.stdout


def test_command_without_dry_run_still_requires_a_profile():
    r = subprocess.run(["bash", str(SH)], capture_output=True, text=True, cwd=REPO_ROOT, timeout=60)
    assert r.returncode != 0 and "--profile is required" in r.stdout


def _run(seed, monkeypatch, argv):
    monkeypatch.setattr(sys, "argv", ["seed_genie_space.py", "--docs", str(DOCS), *argv])
    return seed.main()
