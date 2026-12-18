"""Tests for the notebook progress helper (pure Python; a fake clock keeps them deterministic)."""

import re
import time

import pytest

from databricks.labs.gbx import progress as P


class Clock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t

    def tick(self, s):
        self.t += s


@pytest.fixture
def clock(monkeypatch):
    c = Clock()
    monkeypatch.setattr(P, "_clock", c)
    return c


def lines(capsys):
    return [x for x in capsys.readouterr().out.splitlines() if x]


@pytest.mark.parametrize(
    "secs,text",
    [
        (0, "0 s"),
        (12, "12 s"),
        (59.4, "59 s"),
        (60, "1 min 0 s"),
        (292, "4 min 52 s"),
        (3599, "59 min 59 s"),
        (3780, "1 h 3 min"),
        (7200, "2 h 0 min"),
    ],
)
def test_format_elapsed(secs, text):
    assert P.format_elapsed(secs) == text


@pytest.mark.parametrize(
    "secs,text",
    [
        (40, "40 s"),
        (420, "7 min"),
        (449, "7 min"),
        (3780, "1 h 3 min"),
        (3799, "1 h 3 min"),
    ],
)
def test_approx_time_left(secs, text):
    assert P._approx(secs) == text


def test_step_start_and_end_lines(clock, capsys):
    with P.step("Tessellating B02", expected="about 5 min", of=(3, 9), beat=None):
        clock.tick(292)
    assert lines(capsys) == [
        "... [3/9] Tessellating B02 (expect about 5 min)",
        "... [3/9] done in 4 min 52 s",
    ]


def test_step_plain_without_of_or_expected(clock, capsys):
    with P.step("Writing", beat=None):
        clock.tick(12)
    assert lines(capsys) == ["... Writing", "... Writing: done in 12 s"]


def test_step_rows_and_note_on_end_line(clock, capsys):
    with P.step("Count", of=(1, 2), beat=None) as s:
        clock.tick(5)
        s.rows(50565)
        s.note("8 parts")
    assert lines(capsys)[-1] == "... [1/2] done in 5 s: 50,565 rows, 8 parts"


def test_step_failure_prints_failed_line_and_reraises(clock, capsys):
    with pytest.raises(RuntimeError, match="boom"):
        with P.step("Bad", of=(3, 9), beat=None):
            clock.tick(63)
            raise RuntimeError("boom")
    out = lines(capsys)
    assert out[-1] == "... [3/9] failed after 1 min 3 s"
    assert not any("done in" in x for x in out)


def test_heartbeat_prints_while_running_and_stops_after_exit(capsys):
    with P.step("Slow", beat=0.02):
        time.sleep(0.2)
    out = lines(capsys)
    beats = [x for x in out if "still running" in x]
    assert len(beats) >= 2
    assert re.fullmatch(r"\.\.\.     still running \(Slow\): \d+ s", beats[0])
    assert out[0] == "... Slow" and out[-1].startswith("... Slow: done in")
    time.sleep(0.1)
    assert capsys.readouterr().out == ""  # nothing after the block ended


def test_heartbeat_stops_on_exception(capsys):
    with pytest.raises(ValueError):
        with P.step("Slow", beat=0.02):
            time.sleep(0.1)
            raise ValueError("x")
    capsys.readouterr()
    time.sleep(0.1)
    assert capsys.readouterr().out == ""


def test_heartbeat_off_with_none(capsys):
    with P.step("Quiet", beat=None):
        time.sleep(0.05)
    assert not any("still running" in x for x in lines(capsys))


def test_each_with_len_eta_from_third_item_and_summary(clock, capsys):
    got = []
    for i in P.each(range(4), "HLS scene", expected_each="25-85 s each"):
        got.append(i)
        clock.tick(60)
    assert got == [0, 1, 2, 3]
    assert lines(capsys) == [
        "... HLS scene 1 of 4 (expect 25-85 s each)",
        "... HLS scene 2 of 4 (expect 25-85 s each)",
        "... HLS scene 3 of 4 (expect 25-85 s each, about 2 min left)",
        "... HLS scene 4 of 4 (expect 25-85 s each, about 1 min left)",
        "... 4 HLS scenes done in 4 min 0 s",
    ]


def test_each_without_len(clock, capsys):
    for _ in P.each(iter("ab"), "part"):
        clock.tick(3)
    assert lines(capsys) == ["... part 1", "... part 2", "... 2 parts done in 6 s"]


def test_each_empty_prints_summary_only(clock, capsys):
    assert list(P.each([], "file")) == []
    assert lines(capsys) == ["... 0 files done in 0 s"]


def test_named_end_line_separates_the_note_with_a_comma(clock, capsys):
    with P.step("File 1 of 2", beat=None) as s:
        clock.tick(3)
        s.note("12.3 MB")
    assert lines(capsys)[-1] == "... File 1 of 2: done in 3 s, 12.3 MB"


def test_heartbeat_shortens_a_long_step_name(capsys):
    with P.step("A" * 60, beat=0.02):
        time.sleep(0.1)
    beat = next(x for x in lines(capsys) if "still running" in x)
    assert beat.startswith("...     still running (" + "A" * 37 + "...): ")
