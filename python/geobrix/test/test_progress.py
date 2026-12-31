"""Tests for the notebook progress helper (pure Python; a fake clock keeps them deterministic)."""

import re
import threading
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


# ---- a heartbeat that says more: expected bound, status text, a series export's counts ----


@pytest.mark.parametrize(
    "text,seconds",
    [
        ("about 5 min", 300),
        ("1 to 15 min", 900),
        ("25-85 s each", 85),
        ("2 to 3 h", 10800),
        ("up to 20 min", 1200),
        ("45 s", 45),
        ("1.5 min", 90),
        ("a while", None),
        (None, None),
    ],
)
def test_expected_upper_bound_in_seconds(text, seconds):
    assert P.expected_upper(text) == seconds


def test_beat_line_plain():
    assert (
        P._beat_line("Slow", 75, None, "") == "...     still running (Slow): 1 min 15 s"
    )


def test_beat_line_adds_status_after_a_dash():
    got = P._beat_line(
        "Export", 360, None, "1,204 of 8,760 steps written, ~14 min left"
    )
    assert got == (
        "...     still running (Export): 6 min 0 s"
        " - 1,204 of 8,760 steps written, ~14 min left"
    )


def test_beat_line_says_when_past_the_expected_bound():
    got = P._beat_line("Export", 1000, ("1 to 15 min", 900), "")
    assert (
        got
        == "...     still running (Export): 16 min 40 s (past the expected 1 to 15 min)"
    )
    got = P._beat_line("Export", 800, ("1 to 15 min", 900), "")
    assert "past" not in got


def test_heartbeat_appends_the_status_callable(capsys):
    with P.step("Export", beat=0.02, status=lambda: "3 of 9 steps written"):
        time.sleep(0.1)
    beat = next(x for x in lines(capsys) if "still running" in x)
    assert beat.endswith(" - 3 of 9 steps written")


def test_heartbeat_survives_a_raising_status(capsys):
    def bad():
        raise RuntimeError("no")

    with P.step("Export", beat=0.02, status=bad):
        time.sleep(0.1)
    beats = [x for x in lines(capsys) if "still running" in x]
    assert beats and all(" - " not in b for b in beats)


def test_heartbeat_never_waits_for_a_slow_status(capsys):
    calls = []

    def slow():
        calls.append(1)
        time.sleep(0.5)
        return "late"

    t0 = time.monotonic()
    with P.step("Export", beat=0.02, status=slow, status_timeout=0.05):
        time.sleep(0.3)
    assert time.monotonic() - t0 < 1.0
    beats = [x for x in lines(capsys) if "still running" in x]
    assert beats and all("late" not in b for b in beats)
    assert len(calls) == 1  # no second call while the first still runs


def test_a_slow_status_shows_its_latest_finished_text_with_the_age(clock):
    release = threading.Event()
    state = {"n": 0}

    def fn():
        state["n"] += 1
        if state["n"] == 1:
            return "100 of 800 steps written"
        release.wait(5)  # the second call is stuck
        return "never shown"

    call = P._StatusCall(fn, 0.05)
    assert call.text() == "100 of 800 steps written"
    clock.tick(30)
    # the second call starts and is stuck: the beat shows the text it has, 30 s old, and does not wait
    assert call.text() == "100 of 800 steps written (as of 30 s ago)"
    release.set()


def test_a_status_error_keeps_the_last_text(clock):
    state = {"n": 0}

    def fn():
        state["n"] += 1
        if state["n"] > 1:
            raise RuntimeError("listing failed")
        return "5 of 9 steps written"

    call = P._StatusCall(fn, 0.5)
    assert call.text() == "5 of 9 steps written"
    time.sleep(0.05)
    assert call.text() == "5 of 9 steps written"


def test_handle_status_text_is_used_when_no_callable(capsys):
    with P.step("Loop", beat=0.02) as s:
        s.status("file 4 of 10")
        time.sleep(0.1)
    beat = next(x for x in lines(capsys) if "still running" in x)
    assert beat.endswith(" - file 4 of 10")


def test_heartbeat_past_expected_uses_expected_s(capsys):
    with P.step("Slow", expected="about 1 min", expected_s=0.01, beat=0.02):
        time.sleep(0.1)
    beat = next(x for x in lines(capsys) if "still running" in x)
    assert beat.endswith("(past the expected about 1 min)")


@pytest.mark.parametrize(
    "n,text",
    [
        (0, "0 B"),
        (900, "900 B"),
        (34_583_880, "34.6 MB"),
        (3_100_000_000, "3.1 GB"),
        (1500, "1.5 KB"),
    ],
)
def test_size_text(n, text):
    assert P._size(n) == text


def test_series_status_counts_new_archives_with_rate_and_eta(tmp_path):
    import os

    root = str(tmp_path)
    P.export_started(root, 100, "pmtiles")
    started = P.read_export(root)["started"]

    def archives(lo, hi):
        for i in range(lo, hi):
            p = tmp_path / f"2015{i:04d}.pmtiles"
            p.write_bytes(b"x" * 1000)
            os.utime(p, (started + 1, started + 1))

    archives(0, 10)
    (tmp_path / "series.json").write_text("{}")  # not a step
    (tmp_path / ".x.pmtiles.partial").write_bytes(b"x")  # not a step
    clock = [started + 10]
    status = P.series_status(root, now=lambda: clock[0])
    assert status() == "10 of 100 steps written, 10.0 KB"
    archives(10, 20)
    clock[0] = (
        started + 40
    )  # ten more steps in the 30 s since the first look: 1/3 step/s, 80 left
    assert (
        status()
        == "20 of 100 steps written, 20.0 KB, ~4 min to the last step, then the root"
    )


def test_series_status_before_the_first_archive(tmp_path):
    root = str(tmp_path)
    P.export_started(root, 8760, "pmtiles")
    assert P.series_status(root)() == "0 of 8,760 steps written yet (gathering tiles)"


def test_series_status_without_a_progress_file_is_empty(tmp_path):
    assert P.series_status(str(tmp_path))() == ""


def test_series_status_ignores_archives_older_than_the_export(tmp_path):
    import os

    root = str(tmp_path)
    old = tmp_path / "20140101.pmtiles"
    old.write_bytes(b"x")
    os.utime(old, (1000, 1000))
    P.export_started(root, 5, "pmtiles")
    assert P.series_status(root)().startswith("0 of 5 steps")


def test_export_finished_removes_the_progress_file(tmp_path):
    root = str(tmp_path)
    P.export_started(root, 3, "pmtiles")
    assert P.read_export(root) is not None
    P.export_finished(root)
    assert P.read_export(root) is None
    P.export_finished(root)  # idempotent


def test_series_status_counts_folder_steps(tmp_path):
    import os

    root = str(tmp_path)
    P.export_started(root, 4, "folder")
    started = P.read_export(root)["started"]
    for i in range(2):
        d = tmp_path / f"2015010{i}"
        d.mkdir()
        os.utime(d, (started + 1, started + 1))
    (tmp_path / ".hidden").mkdir()
    assert P.series_status(root, now=lambda: started + 10)() == "2 of 4 steps written"


# ---- live Spark progress from a Spark Connect session's progress handler ----


class Stage:
    def __init__(self, stage_id, num_tasks, done_tasks, bytes_read, done=False):
        self.stage_id = stage_id
        self.num_tasks = num_tasks
        self.num_completed_tasks = done_tasks
        self.num_bytes_read = bytes_read
        self.done = done


class FakeConnect:
    def __init__(self):
        self.handlers = []
        self.removed = []

    def registerProgressHandler(self, h):
        self.handlers.append(h)

    def removeProgressHandler(self, h):
        self.removed.append(h)


def test_spark_text_for_a_running_stage():
    stages = [
        Stage(40, 10, 10, 1_000_000, done=True),
        Stage(41, 864, 212, 3_200_000_000),
    ]
    assert (
        P._spark_text(stages, 8, 5, 300)
        == "Spark: stage 41, 212 of 864 tasks, 8 running, 3.2 GB read"
    )


def test_spark_text_skips_a_stage_whose_tasks_all_finished():
    """A stage can stay not-done in a report after its last task ended; it must not stand for the stage still working."""
    stages = [Stage(220, 1, 1, 67_200_000), Stage(146, 128, 40, 0)]
    assert P._spark_text(stages, 8, 5, 300).startswith(
        "Spark: stage 146, 40 of 128 tasks"
    )
    assert P._spark_text([Stage(220, 1, 1, 0)], 0, 5, 300).startswith(
        "Spark: stage 220, 1 of 1 tasks"
    )  # nothing else to show


def test_spark_text_says_when_no_task_finished_for_a_long_time():
    stages = [Stage(41, 864, 212, 0)]
    got = P._spark_text(stages, 8, 310, 300)
    assert (
        got
        == "Spark: stage 41, 212 of 864 tasks, 8 running, no task finished in the last 5 min"
    )


def test_step_registers_and_removes_the_progress_handler(capsys):
    fake = FakeConnect()
    with P.step("Export", beat=0.02, spark=fake):
        assert len(fake.handlers) == 1
        fake.handlers[0]([Stage(7, 100, 25, 5_000_000)], 4, "op1", False)
        time.sleep(0.1)
    assert fake.removed == fake.handlers
    beat = next(x for x in lines(capsys) if "still running" in x)
    assert beat.endswith(" - Spark: stage 7, 25 of 100 tasks, 4 running, 5.0 MB read")


def test_spark_part_comes_before_the_status_text(capsys):
    fake = FakeConnect()
    with P.step("Export", beat=0.02, spark=fake, status=lambda: "3 of 9 steps written"):
        fake.handlers[0]([Stage(7, 100, 25, 0)], 4, "op1", False)
        time.sleep(0.1)
    beat = next(x for x in lines(capsys) if "still running" in x and "stage" in x)
    assert beat.endswith(
        " - Spark: stage 7, 25 of 100 tasks, 4 running; 3 of 9 steps written"
    )


def test_a_finished_operation_shows_no_spark_part(capsys):
    fake = FakeConnect()
    with P.step("Export", beat=0.02, spark=fake):
        fake.handlers[0]([Stage(7, 100, 100, 0, done=True)], 0, "op1", True)
        time.sleep(0.1)
    assert all(" - " not in b for b in lines(capsys) if "still running" in b)


def test_classic_session_has_no_spark_part_and_no_error(capsys):
    class Classic:
        pass

    with P.step("Export", beat=0.02, spark=Classic()):
        time.sleep(0.1)
    beats = [x for x in lines(capsys) if "still running" in x]
    assert beats and all(" - " not in b for b in beats)


def test_handler_registration_error_is_ignored(capsys):
    class Bad:
        def registerProgressHandler(self, h):
            raise RuntimeError("no")

    with P.step("Export", beat=0.02, spark=Bad()):
        time.sleep(0.05)
    assert any("done in" in x for x in lines(capsys))


def test_handler_removed_when_the_block_raises():
    fake = FakeConnect()
    with pytest.raises(ValueError):
        with P.step("Export", beat=0.02, spark=fake):
            raise ValueError("x")
    assert fake.removed == fake.handlers


def test_no_handler_when_beat_is_off():
    fake = FakeConnect()
    with P.step("Quiet", beat=None, spark=fake):
        pass
    assert fake.handlers == []


def test_export_phase_is_recorded_with_its_time(tmp_path):
    root = str(tmp_path)
    P.export_started(root, 10, "pmtiles")
    P.export_phase(root, "writing archives")
    P.export_phase(root, "writing the root")
    names = [n for n, _ in P.read_export(root)["phases"]]
    assert names == ["gathering tiles", "writing archives", "writing the root"]


def test_export_phase_without_a_record_is_a_noop(tmp_path):
    P.export_phase(str(tmp_path), "writing archives")
    assert P.read_export(str(tmp_path)) is None


def test_series_status_names_the_phase_when_no_step_is_written_yet(tmp_path):
    root = str(tmp_path)
    P.export_started(root, 100, "pmtiles")
    assert P.series_status(root)().endswith("(gathering tiles)")
    P.export_phase(root, "writing archives")
    assert P.series_status(root)() == "0 of 100 steps written yet (writing archives)"


def test_series_status_says_when_the_root_is_being_written(tmp_path):
    root = str(tmp_path)
    P.export_started(root, 2, "pmtiles")
    for i in range(2):
        (tmp_path / f"s{i}.pmtiles").write_bytes(b"x" * 1000)
    P.export_phase(root, "writing the root")
    assert P.series_status(root)() == "2 of 2 steps written, 2.0 KB, writing the root"


def test_a_report_from_long_ago_shows_its_age(clock):
    fake = FakeConnect()
    live = P._SparkProgress(fake)
    fake.handlers[0]([Stage(145, 1, 0, 66_000_000)], 1, "op", False)
    assert live.text() == "Spark: stage 145, 0 of 1 tasks, 1 running, 66.0 MB read"
    clock.tick(300)
    assert live.text().endswith(
        ", no task finished in the last 5 min (last report 5 min 0 s ago)"
    )


def test_a_malformed_spark_report_does_not_stop_the_heartbeat(capsys):
    fake = FakeConnect()
    with P.step("Export", beat=0.02, spark=fake):
        fake.handlers[0](
            [object()], 1, "op", False
        )  # a report with none of the stage fields
        time.sleep(0.2)
    beats = [x for x in lines(capsys) if "still running" in x]
    assert len(beats) >= 3  # the thread kept beating after the bad report


def test_series_status_counts_a_step_once_its_file_has_settled(tmp_path):
    import os

    root = str(tmp_path)
    P.export_started(root, 10, "pmtiles")
    now = P.read_export(root)["started"] + 100
    done = tmp_path / "a.pmtiles"
    done.write_bytes(b"x" * 100)
    os.utime(done, (now - 20, now - 20))
    writing = tmp_path / "b.pmtiles"  # created a second ago: still being written
    writing.write_bytes(b"x" * 10)
    os.utime(writing, (now - 1, now - 1))
    clock = [now]
    status = P.series_status(root, now=lambda: clock[0])
    assert status() == "1 of 10 steps written, 100 B"
    writing.write_bytes(b"x" * 500)  # it grew, and is done a few seconds later
    os.utime(writing, (now + 2, now + 2))
    clock[0] = (
        now + 10
    )  # one look gave no rate yet: about, 8 left at 2 steps in the 10 s since the status was made
    assert (
        status()
        == "2 of 10 steps written, 600 B, about 40 s to the last step, then the root"
    )


def test_series_status_counts_a_flood_of_new_steps_at_once(tmp_path, monkeypatch):
    """A beat may find thousands of new archives. A call measures a few and counts the others by name in the same call,
    so the count is the listing's and does not lag a beat; the bytes are then an estimate.
    """
    import os

    monkeypatch.setattr(P, "STAT_PER_CALL", 10)
    root = str(tmp_path)
    P.export_started(root, 1000, "pmtiles")
    started = P.read_export(root)["started"]
    for i in range(300):
        p = tmp_path / f"2015{i:05d}.pmtiles"
        p.write_bytes(b"x" * 1000)
        os.utime(p, (started + 1, started + 1))
    clock = [started + 30]
    status = P.series_status(root, now=lambda: clock[0])
    assert status().startswith("300 of 1,000 steps written, about 300.0 KB")


def test_series_status_shows_the_rate_time_left_after_enough_steps_and_seconds(
    tmp_path,
):
    import os

    root = str(tmp_path)
    P.export_started(root, 100, "pmtiles")
    started = P.read_export(root)["started"]
    for i in range(10):
        p = tmp_path / f"2015{i:04d}.pmtiles"
        p.write_bytes(b"x" * 1000)
        os.utime(p, (started + 1, started + 1))
    clock = [started + 8]
    status = P.series_status(root, now=lambda: clock[0])
    assert status() == "10 of 100 steps written, 10.0 KB"
    for i in range(10, 14):  # four more: still under five steps since the first look
        p = tmp_path / f"2015{i:04d}.pmtiles"
        p.write_bytes(b"x" * 1000)
        os.utime(p, (started + 1, started + 1))
    clock[0] = (
        started + 40
    )  # plenty of seconds, too few steps: about, from the status's creation (86 x 32 s / 14)
    assert (
        status()
        == "14 of 100 steps written, 14.0 KB, about 3 min to the last step, then the root"
    )
    p = tmp_path / "20150014.pmtiles"
    p.write_bytes(b"x" * 1000)
    os.utime(p, (started + 1, started + 1))
    clock[0] = started + 41  # five steps and 33 s since the first look
    assert status().startswith("15 of 100 steps written, 15.0 KB, ~")
    clock[0] = started + 9
    fast = P.series_status(root, now=lambda: clock[0])
    fast()
    p = tmp_path / "20150015.pmtiles"
    p.write_bytes(b"x" * 1000)
    os.utime(p, (started + 1, started + 1))
    for i in range(16, 21):
        (tmp_path / f"2015{i:04d}.pmtiles").write_bytes(b"x")
    clock[0] = started + 12  # steps enough, seconds too few
    assert ", ~" not in fast()


def _task_count(root, write, tag, done, size, first=None, start=0):
    """A task's count file: ``done`` steps of ``size // done`` bytes, ``2015{n}`` from ``start`` (the task clock is not
    in it: a status uses its own)."""
    import json
    import os

    steps = {f"t{start + i:06d}": size // done for i in range(done)}
    with open(os.path.join(root, f".gbx-progress.{write}.{tag}.json"), "w") as fh:
        json.dump({"steps": steps}, fh)


def test_series_status_adds_up_the_counts_of_the_tasks(tmp_path):
    """Whole-step tasks count their finished steps: exact steps and bytes, no stat, files in flight not counted."""
    root = str(tmp_path)
    P.export_started(root, 8760, "pmtiles", P.PHASE_ARCHIVES, write="aa000001")
    started = P.read_export(root)["started"]
    for i in range(
        3
    ):  # three archives still being written: their names are in the listing, they are not counted
        (tmp_path / f"2015{i:04d}.pmtiles").write_bytes(b"x")
    _task_count(root, "aa000001", "a", 100, 4_000_000, start=0)
    _task_count(root, "aa000001", "b", 50, 2_000_000, start=1000)
    _task_count(
        root, "other", "a", 999, 9, start=5000
    )  # another write's count: not this export's
    clock = [started + 5]
    status = P.series_status(root, now=lambda: clock[0])
    assert status() == "150 of 8,760 steps written, 6.0 MB"
    _task_count(root, "aa000001", "a", 400, 16_000_000, start=0)
    clock[0] = started + 45  # 40 s on this clock, 300 steps more
    got = status()
    assert got.startswith("450 of 8,760 steps written, 18.0 MB, ~")
    assert "about" not in got


def test_a_step_two_attempts_of_a_task_wrote_counts_once(tmp_path):
    """A retried or speculative task has a count file of its own that names the steps of the first: a union by token."""
    root = str(tmp_path)
    P.export_started(root, 100, "pmtiles", P.PHASE_ARCHIVES, write="aa000001")
    _task_count(root, "aa000001", "first", 40, 40_000, start=0)
    _task_count(
        root, "aa000001", "retry", 50, 50_000, start=0
    )  # the same 40 steps and ten more
    assert P.series_status(root)().startswith("50 of 100 steps written, 50.0 KB")


def test_the_time_left_comes_from_the_clock_of_the_status_alone(tmp_path):
    """Task nodes keep their own clocks: nothing a task writes (a time) is read for the rate."""
    import json

    root = str(tmp_path)
    P.export_started(root, 100, "pmtiles", P.PHASE_ARCHIVES, write="aa000001")
    started = P.read_export(root)["started"]
    steps = {f"t{i:03d}": 1000 for i in range(10)}
    path = tmp_path / ".gbx-progress.aa000001.a.json"
    path.write_text(
        json.dumps({"steps": steps, "first": started - 10_000})
    )  # a clock hours off
    clock = [started + 5]
    status = P.series_status(root, now=lambda: clock[0])
    status()
    path.write_text(
        json.dumps({"steps": {**steps, **{f"u{i:03d}": 1000 for i in range(20)}}})
    )
    clock[0] = started + 35
    assert status().endswith(
        "~2 min to the last step, then the root"
    )  # 20 steps in 30 s on this clock: 70 left at 2/3 per s = 105 s


def test_series_status_keeps_the_last_count_of_a_file_being_rewritten(tmp_path):
    root = str(tmp_path)
    P.export_started(root, 100, "pmtiles", P.PHASE_ARCHIVES, write="aa000001")
    started = P.read_export(root)["started"]
    _task_count(root, "aa000001", "a", 30, 3000, started)
    status = P.series_status(root, now=lambda: started + 50)
    assert status().startswith("30 of 100 steps written")
    (tmp_path / ".gbx-progress.aa000001.a.json").write_text(
        ""
    )  # caught between truncate and write
    assert status().startswith("30 of 100 steps written")


def test_task_progress_writes_a_count_every_few_seconds_and_at_the_end(tmp_path):
    import json

    root = str(tmp_path)
    tp = P.TaskProgress(root, "aa000001", "a", every=3600)
    tp.step_done("a", 10)  # the first write is at once
    tp.step_done("b", 20)  # the next waits for the interval
    path = tmp_path / ".gbx-progress.aa000001.a.json"
    assert json.loads(path.read_text())["steps"] == {"a": 10}
    tp.close()
    assert json.loads(path.read_text())["steps"] == {"a": 10, "b": 20}
    P.export_finished(root, write="aa000001")
    assert not path.exists()


def test_a_report_that_fails_in_the_stage_text_does_not_stop_the_beat(capsys):
    """A stored report whose fields cannot be read fails in ``text()``, past the handler: the beat goes on."""

    class Odd:
        done = False
        stage_id = 3
        num_tasks = None  # reads fine, breaks the arithmetic of the line
        num_completed_tasks = 1
        num_bytes_read = 0

    fake = FakeConnect()
    with P.step("Export", beat=0.02, spark=fake):
        fake.handlers[0]([Odd()], 1, "op", False)  # the handler stores it
        time.sleep(0.2)
    beats = [x for x in lines(capsys) if "still running" in x]
    assert len(beats) >= 3


def test_the_first_beat_shows_an_about_time_left_from_the_status_creation(tmp_path):
    """A short export polled once still shows a time left: steps done since the status was made, on its own clock. It
    reads ``about`` until two looks give a rate, and the two-look rate then takes over.
    """
    root = str(tmp_path)
    P.export_started(root, 744, "pmtiles", P.PHASE_ARCHIVES, write="aa000001")
    started = P.read_export(root)["started"]
    clock = [started]
    status = P.series_status(root, now=lambda: clock[0])  # made as the step starts
    _task_count(root, "aa000001", "a", 631, 29_500_000)
    clock[0] = started + 61  # the one beat of a 90 s export
    assert (
        status()
        == "631 of 744 steps written, 29.5 MB, about 11 s to the last step, then the root"
    )
    _task_count(root, "aa000001", "a", 700, 32_700_000)
    clock[0] = started + 90  # 69 steps in 29 s since the first look: the two-look rate
    assert (
        status()
        == "700 of 744 steps written, 32.7 MB, ~18 s to the last step, then the root"
    )


def test_the_status_says_when_the_export_waits_on_another_writes_publish(tmp_path):
    """Another write is publishing to the same series: the line says the export waits on it, and for how long on the
    status's own clock, and stops saying so when the wait ends. A wait for this write's own late files says that.
    """
    root = str(tmp_path)
    P.export_started(root, 10, "pmtiles", P.PHASE_ROOT, write="aa000001")
    started = P.read_export(root)["started"]
    clock = [started]
    status = P.series_status(root, now=lambda: clock[0])
    _task_count(root, "aa000001", "a", 10, 10_000)
    clock[0] = started + 30
    assert status() == "10 of 10 steps written, 10.0 KB, writing the root"
    P.export_waiting(root, P.WAIT_PUBLISH, "aa000001")
    clock[0] = started + 32
    assert (
        status()
        == "10 of 10 steps written, 10.0 KB, writing the root, waiting 0 s on another write's publish"
    )
    clock[0] = started + 44
    assert (
        status()
        == "10 of 10 steps written, 10.0 KB, writing the root, waiting 12 s on another write's publish"
    )
    P.export_waiting(root, None, "aa000001")
    clock[0] = started + 46
    assert status() == "10 of 10 steps written, 10.0 KB, writing the root"
    P.export_waiting(root, P.WAIT_FILES, "aa000001")
    assert status().endswith("waiting 0 s for this write's steps to show")
    P.export_waiting(
        root, P.WAIT_PUBLISH, "other"
    )  # another write's wait is not this export's
    P.export_waiting(root, None, "aa000001")
    assert status() == "10 of 10 steps written, 10.0 KB, writing the root"


def test_a_stage_marked_while_the_export_waits_is_kept(tmp_path):
    """The wait mark is a file of its own: a stage the writer marks meanwhile is not undone by it."""
    root = str(tmp_path)
    P.export_started(root, 10, "pmtiles", P.PHASE_ARCHIVES, write="aa000001")
    P.export_waiting(root, P.WAIT_PUBLISH, "aa000001")
    P.export_phase(root, P.PHASE_ROOT)
    P.export_waiting(root, None, "aa000001")
    assert P.read_export(root)["phases"][-1][0] == P.PHASE_ROOT


def _age(path, seconds):
    import os

    t = time.time() - seconds
    os.utime(path, (t, t))


def test_a_waiting_file_whose_write_is_gone_is_ignored_and_removed(tmp_path):
    """A write killed while it waited leaves its file. A publish waits ten minutes at most, so a file older than that
    (and a margin) has no write behind it: the status does not say "waiting" for it, and the file goes.
    """
    import os

    root = str(tmp_path)
    P.export_started(root, 10, "pmtiles", P.PHASE_ROOT)  # an export that names no write
    open(os.path.join(root, "20260601T00Z.pmtiles"), "wb").write(b"x" * 10)
    P.export_waiting(root, P.WAIT_PUBLISH, "dead")
    path = os.path.join(root, f"{P.WAITING}dead.json")
    status = P.series_status(root, now=lambda: time.time())
    assert "waiting" in status()
    _age(path, P.WAIT_STALE_AFTER + 5)
    assert "waiting" not in P.series_status(root, now=lambda: time.time())()
    assert not os.path.exists(path)


def test_an_export_starting_removes_the_waiting_files_of_dead_writes_only(tmp_path):
    import os

    root = str(tmp_path)
    P.export_waiting(root, P.WAIT_PUBLISH, "dead")
    P.export_waiting(root, P.WAIT_FILES, "live")
    _age(os.path.join(root, f"{P.WAITING}dead.json"), P.WAIT_STALE_AFTER + 5)
    P.export_started(root, 10, "pmtiles")
    left = sorted(n for n in os.listdir(root) if n.startswith(P.WAITING))
    assert left == [f"{P.WAITING}live.json"]


def test_an_export_that_names_no_write_lists_the_root_now_and_then(
    tmp_path, monkeypatch
):
    """Every beat of such an export would list a root of thousands of steps: the names are read again after a while."""
    import os

    root = str(tmp_path)
    P.export_started(root, 10, "pmtiles", P.PHASE_ROOT)
    open(os.path.join(root, "20260601T00Z.pmtiles"), "wb").write(b"x" * 10)
    clock = [0.0]
    status = P.series_status(root, now=lambda: clock[0])
    listed = []
    real = os.listdir
    monkeypatch.setattr(P.os, "listdir", lambda p: listed.append(p) or real(p))
    for _ in range(21):  # a beat every 2 s for 40 s
        status()
        clock[0] += 2
    # one listing finds the export's record (it is then read by its path), the others look for waiting marks
    assert 1 <= len(listed) <= 4, len(listed)
    P.export_waiting(root, P.WAIT_PUBLISH, "w")
    clock[0] += P.WAIT_LIST_EVERY
    assert "waiting" in status()  # a new wait shows within the interval


def test_a_note_from_the_publish_shows_in_the_status_and_is_read_once(tmp_path, capsys):
    """A note (the window a write lost) is a small file of its own under the root. The status line carries it, and the
    call that wrote the series prints it into the cell once, then removes it."""
    import os

    root = str(tmp_path)
    P.export_started(root, 10, "pmtiles", P.PHASE_ROOT, write="aa000001")
    _task_count(root, "aa000001", "a", 10, 10_000)
    P.export_note(root, "the window retain=2 lost to retain=3", "aa000001")
    status = P.series_status(root, now=lambda: time.time())
    assert status().endswith(". Note: the window retain=2 lost to retain=3")
    P.export_note(root, "another write's note", "aa000002")
    P.say_notes(root, "aa000001")
    assert "the window retain=2 lost to retain=3" in capsys.readouterr().out
    # only the notes of its own write: another concurrent write's note stays for its caller
    assert [n for n in os.listdir(root) if n.startswith(P.NOTE)] == [
        f"{P.NOTE}aa000002.json"
    ]
    P.say_notes(root, "aa000001")
    assert capsys.readouterr().out == ""
    P.say_notes(root, None)  # no id, no note
    assert os.path.exists(os.path.join(root, f"{P.NOTE}aa000002.json"))


def test_a_note_of_an_earlier_export_is_not_shown_by_the_next(tmp_path):
    """The next export's status reads only its own note; the earlier one stays for its own caller (a day-old note is
    swept with the other leftovers of the series)."""
    import os

    root = str(tmp_path)
    P.export_note(root, "old", "aa000000")
    P.export_started(root, 10, "pmtiles", P.PHASE_ROOT, write="aa000001")
    assert "old" not in P.series_status(root, now=lambda: time.time())()
    assert P.series_status(root, now=lambda: time.time())().startswith("0 of 10")
    assert os.path.exists(os.path.join(root, f"{P.NOTE}aa000000.json"))


def test_two_exports_to_one_root_keep_each_others_status_and_notes(tmp_path):
    """Two exports publish to one series at once: each start, phase and end touches only its own record, counts and
    note, and each status line reads its own export."""
    import os

    root = str(tmp_path)
    P.export_started(
        root, 10, "pmtiles", P.PHASE_ARCHIVES, write="aa000001", note="bb000001"
    )
    _task_count(root, "aa000001", "a", 4, 4_000)
    P.export_note(root, "a's note", "bb000001")
    a = P.series_status(root, now=lambda: time.time(), export="bb000001")
    assert a().startswith("4 of 10 steps written")
    P.export_started(
        root, 20, "pmtiles", P.PHASE_ARCHIVES, write="aa000002", note="bb000002"
    )
    _task_count(root, "aa000002", "a", 7, 7_000)
    b = P.series_status(root, now=lambda: time.time(), export="bb000002")
    assert b().startswith("7 of 20 steps written")
    # b's start kept a's counts and its note
    assert a().startswith("4 of 10 steps written") and a().endswith(". Note: a's note")
    P.export_phase(root, P.PHASE_ROOT, export="bb000002")
    assert P.read_export(root, "bb000001")["phases"][-1][0] == P.PHASE_ARCHIVES
    assert P.read_export(root, "bb000002")["phases"][-1][0] == P.PHASE_ROOT
    # the newest export is the one a status that names none follows
    assert P.series_status(root, now=lambda: time.time())().startswith("7 of 20")
    P.export_finished(root, export="bb000001")
    assert P.read_export(root, "bb000001") is None and a() == ""
    assert b().startswith("7 of 20 steps written")
    assert os.path.exists(os.path.join(root, f"{P.NOTE}bb000001.json"))  # for say_notes
    assert [n for n in os.listdir(root) if n.startswith(P.TASK_PROGRESS)] == [
        f"{P.TASK_PROGRESS}aa000002.a.json"
    ]
    P.export_finished(root, export="bb000002")
    assert P.read_export(root) is None
    assert not [n for n in os.listdir(root) if n.startswith(P.TASK_PROGRESS)]


def test_the_status_shows_the_note_named_by_the_exports_note_id_not_its_write_id(
    tmp_path,
):
    """The write's own id names its counts and waiting mark; the caller's note id names the note file, and the export
    record carries both, so the live status line reads the right file (the two ids differ).
    """
    root = str(tmp_path)
    P.export_started(
        root, 10, "pmtiles", P.PHASE_ROOT, write="aa000001", note="bb000001"
    )
    _task_count(root, "aa000001", "a", 10, 10_000)
    P.export_note(root, "the window retain=2 lost to retain=3", "bb000001")
    P.export_note(root, "another export's note", "bb000002")
    status = P.series_status(root, now=lambda: time.time())
    assert status().endswith(". Note: the window retain=2 lost to retain=3")


@pytest.mark.parametrize("field", ["note", "write"])
def test_the_status_never_reads_a_file_outside_the_root_for_a_record_value(
    tmp_path, field
):
    """The export record is a file under the series root; a value in it that is no write id (a path with ``..``) is
    ignored before any path is built, and the status still renders."""
    import json

    root = tmp_path / "root"
    root.mkdir()
    outside = tmp_path / "secret"
    outside.mkdir()
    (outside / "s.json").write_text(json.dumps({"note": "LEAKED"}))
    (root / f"{P.NOTE}x").mkdir()  # lets "x/../../secret/s" resolve out of the root
    P.export_started(str(root), 10, "pmtiles", P.PHASE_ROOT)
    path = root / P.EXPORT_FILE
    rec = json.loads(path.read_text())
    rec[field] = "x/../../secret/s"
    path.write_text(json.dumps(rec))
    status = P.series_status(str(root), now=lambda: time.time())
    text = status()
    assert text and "LEAKED" not in text
    assert P.read_export(str(root))[field] is None
