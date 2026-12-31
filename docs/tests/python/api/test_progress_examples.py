"""Execute the progress helper doc examples (no Spark needed)."""

import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

import progress_examples as ex  # noqa: E402


def test_step_example(capsys):
    assert ex.step_example() == 50565
    out = capsys.readouterr().out.splitlines()
    assert out[0] == "... [3/9] Tessellating B02 to H3 res 7 (expect about 5 min)"
    assert re.fullmatch(r"\.\.\. \[3/9\] done in \d+ s: 50,565 rows", out[-1])


def test_step_status_example(capsys):
    assert ex.step_status_example() == 8
    out = capsys.readouterr().out.splitlines()
    beats = [x for x in out if "still running" in x]
    assert beats and beats[0].endswith(" - 2 of 8 steps written, 2.0 KB")


def test_series_status_two_exports_example():
    newest, first = ex.series_status_two_exports_example()
    assert newest.startswith("0 of 20 steps written")
    assert first.startswith("0 of 10 steps written")


def test_step_failure_example(capsys):
    assert ex.step_failure_example() == "file not found"
    out = capsys.readouterr().out.splitlines()
    assert re.fullmatch(r"\.\.\. \[1/2\] failed after \d+ s", out[-1])


def test_each_example(capsys):
    assert len(ex.each_example()) == 4
    out = capsys.readouterr().out.splitlines()
    assert out[0] == "... HLS scene 1 of 4 (expect 25-85 s each)"
    assert "about" in out[2] and "left" in out[2]
    assert re.fullmatch(r"\.\.\. 4 HLS scenes done in \d+ s", out[-1])
