"""gbx:app:clear-cache: resolve the app's URL, take a token from the profile, POST the clear route, print what it says.

The CLI and curl are stubs on PATH that log each call, so no workspace is touched.
"""

import json
import os
import subprocess

import pytest
from conftest import REPO_ROOT

COMMANDS = REPO_ROOT / "scripts" / "commands"
SH = COMMANDS / "gbx-app-clear-cache.sh"

REPORT = {
    "ok": True,
    "clearedAt": "2026-12-14T10:00:00Z",
    "total": 42,
    "ms": 3,
    "caches": [
        {"name": "tiles.volume", "what": "tiles", "cleared": 40},
        {"name": "products.table", "what": "table", "cleared": 2},
    ],
}

DATABRICKS = r"""
case "$1 $2" in
  "bundle summary") [ -n "$STUB_NO_SUMMARY" ] && exit 1; echo '{"resources":{"apps":{"strata":{"name":"strata-dev"}}}}' ;;
  "apps get") [ -n "$STUB_APPS_FAIL" ] && { echo "app not found" >&2; exit 1; }; echo "{\"url\": \"${STUB_URL-https://strata-1.aws.databricksapps.com/}\"}" ;;
  "auth token") [ -n "$STUB_NO_TOKEN" ] && { echo "refresh token expired" >&2; exit 1; }; echo '{"access_token":"tok-123","token_type":"Bearer"}' ;;
esac
"""

CURL = r"""
out=""
while [ $# -gt 0 ]; do [ "$1" = "-o" ] && out="$2"; shift; done
cat > "$STUB_STDIN"
printf '%s' "$STUB_BODY" > "$out"
printf '%s' "$STUB_CODE"
"""


def _run(tmp_path, *args, code="200", body=None, **env_extra):
    log = tmp_path / "calls.log"
    log.write_text("")
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(exist_ok=True)
    for name, script in (("databricks", DATABRICKS), ("curl", CURL)):
        stub = bin_dir / name
        stub.write_text(f'#!/bin/bash\necho "{name} $*" >> "{log}"\n{script}\n')
        stub.chmod(0o755)
    env = {
        **os.environ,
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "STUB_STDIN": str(tmp_path / "curl.stdin"),
        "STUB_CODE": code,
        "STUB_BODY": json.dumps(REPORT) if body is None else body,
        **env_extra,
    }
    res = subprocess.run(["bash", str(SH), *args], capture_output=True, text=True, env=env)
    return res, log.read_text().splitlines()


def test_help_lists_the_options():
    res = subprocess.run(["bash", str(SH), "--help"], capture_output=True, text=True)
    assert res.returncode == 0, res.stderr
    for opt in ("--profile", "--app", "--target", "--name", "--log", "strata", "dev or run"):
        assert opt in res.stdout


def test_the_md_registration_lists_the_options():
    text = (COMMANDS / "gbx-app-clear-cache.md").read_text(encoding="utf-8")
    for opt in ("--profile", "--app", "--target", "--name", "--log"):
        assert opt in text


def test_the_script_is_executable():
    assert os.access(SH, os.X_OK)


@pytest.mark.parametrize("args,message", [
    ([], "--profile is required"),
    (["--profile"], "--profile needs a value"),
    (["--profile", "p", "--target"], "--target needs a value"),
    (["--profile", "p", "--target", "dev;rm"], "--target must be a bundle target name"),
    (["--profile", "p", "--app", "nope"], "examples/apps/nope does not exist"),
    (["--profile", "p", "--nope"], "Unknown option"),
])
def test_bad_options_fail_before_any_call(tmp_path, args, message):
    res, calls = _run(tmp_path, *args)
    assert res.returncode == 2
    assert message in res.stderr
    assert calls == []


def test_it_resolves_the_url_takes_a_token_and_posts_the_clear_route(tmp_path):
    res, calls = _run(tmp_path, "--app", "strata", "--profile", "p", "--target", "run")
    assert res.returncode == 0, res.stdout + res.stderr
    assert any(c == "databricks bundle summary --profile p --target run -o json" for c in calls), calls
    assert "databricks apps get strata-dev --profile p -o json" in calls
    assert any(c.startswith("databricks auth token --profile p") for c in calls), calls
    post = [c for c in calls if c.startswith("curl ")]
    assert len(post) == 1
    assert "-X POST" in post[0]
    # the trailing slash of the app's URL is not doubled
    assert post[0].endswith("https://strata-1.aws.databricksapps.com/api/admin/cache/clear")
    assert json.loads(res.stdout[res.stdout.index("{"):res.stdout.rindex("}") + 1]) == REPORT
    assert "Cleared 42 entries in 2 caches on strata-dev." in res.stdout


def test_the_token_goes_to_curl_on_stdin_and_never_in_its_arguments(tmp_path):
    res, calls = _run(tmp_path, "--profile", "p")
    assert res.returncode == 0, res.stdout + res.stderr
    assert not any("tok-123" in c for c in calls)
    assert "tok-123" not in res.stdout + res.stderr
    assert "Authorization: Bearer tok-123" in (tmp_path / "curl.stdin").read_text()


def test_without_a_target_the_bundle_summary_is_asked_for_the_default_one(tmp_path):
    res, calls = _run(tmp_path, "--profile", "p")
    assert res.returncode == 0, res.stdout + res.stderr
    assert "databricks bundle summary --profile p -o json" in calls


def test_a_name_skips_the_summary(tmp_path):
    res, calls = _run(tmp_path, "--profile", "p", "--name", "my-strata")
    assert res.returncode == 0, res.stdout + res.stderr
    assert not any(c.startswith("databricks bundle summary") for c in calls)
    assert "databricks apps get my-strata --profile p -o json" in calls


def test_with_no_summary_the_name_comes_from_the_bundle_file(tmp_path):
    res, calls = _run(tmp_path, "--profile", "p", STUB_NO_SUMMARY="1")
    assert res.returncode == 0, res.stdout + res.stderr
    assert "databricks apps get strata --profile p -o json" in calls


def test_it_never_signs_in(tmp_path):
    res, calls = _run(tmp_path, "--profile", "p", STUB_NO_TOKEN="1")
    assert res.returncode == 1
    assert "refresh token expired" in res.stderr
    assert "does not sign in" in res.stderr
    assert not any(" login" in c for c in calls), calls
    # and without a token nothing is sent
    assert not any(c.startswith("curl ") for c in calls)


def test_an_app_the_cli_cannot_find_fails_before_the_call(tmp_path):
    res, calls = _run(tmp_path, "--profile", "p", STUB_APPS_FAIL="1")
    assert res.returncode == 1
    assert "app not found" in res.stderr
    assert not any(c.startswith("curl ") for c in calls)


def test_an_app_with_no_url_fails(tmp_path):
    res, _ = _run(tmp_path, "--profile", "p", STUB_URL="")
    assert res.returncode == 1
    assert "has no URL" in res.stderr


@pytest.mark.parametrize("code,message", [
    ("302", "login page"),
    ("401", "refused the token"),
    ("403", "refused the token"),
    ("404", "has no /api/admin/cache/clear"),
    ("502", "HTTP 502"),
])
def test_an_answer_that_is_not_a_success_fails_and_says_why(tmp_path, code, message):
    res, _ = _run(tmp_path, "--profile", "p", code=code, body="upstream said no")
    assert res.returncode == 1
    assert message in res.stderr


def test_a_cache_that_failed_makes_the_command_fail_and_names_it(tmp_path):
    bad = {**REPORT, "ok": False, "caches": [{"name": "appkit.query-cache", "what": "x", "cleared": None, "error": "boom"}]}
    res, _ = _run(tmp_path, "--profile", "p", body=json.dumps(bad))
    assert res.returncode == 1
    assert "appkit.query-cache" in res.stderr
    assert "boom" in res.stdout


def test_an_answer_that_is_not_json_fails(tmp_path):
    res, _ = _run(tmp_path, "--profile", "p", body="<html>sign in</html>")
    assert res.returncode == 1
    assert "<html>" in res.stdout
