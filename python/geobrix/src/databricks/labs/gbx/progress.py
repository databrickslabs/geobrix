"""Status lines for long notebook cells.

A cell that runs for ten minutes with no output looks stuck. Wrap the slow part in :func:`step`,
or loop with :func:`each`, and the cell prints what is running, how long it has taken and how long
it may still take. Every line starts with ``...`` and goes to standard output.

>>> with step("Tessellating B02 to H3 res 7", expected="about 5 min", of=(3, 9)) as s:
...     n = 50565          # the slow work goes here
...     s.rows(n)
... [3/9] Tessellating B02 to H3 res 7 (expect about 5 min)
... [3/9] done in 4 min 52 s: 50,565 rows

A daemon thread prints a ``still running`` line every ``beat`` seconds. The thread makes no Spark
calls and only prints, so it works on Serverless and on Spark Connect. The helper never counts rows
itself: pass in a number you already have.
"""

from __future__ import annotations

import sys
import threading
import time
from contextlib import contextmanager
from typing import Iterable, Iterator, Optional, Tuple

__all__ = ["step", "each", "format_elapsed"]

_clock = time.monotonic  # replaced in tests
_print_lock = threading.Lock()


def format_elapsed(seconds: float) -> str:
    """Seconds as ``12 s``, ``4 min 52 s`` or ``1 h 3 min``. Rounds to the nearest second."""
    total = max(0, int(round(seconds)))
    if total < 60:
        return f"{total} s"
    minutes, secs = divmod(total, 60)
    if minutes < 60:
        return f"{minutes} min {secs} s"
    hours, minutes = divmod(minutes, 60)
    return f"{hours} h {minutes} min"


def _approx(seconds: float) -> str:
    """A time left, rounded: ``40 s``, ``7 min`` or ``1 h 3 min``."""
    total = max(0, int(round(seconds)))
    if total < 60:
        return f"{total} s"
    if total < 3600:
        return f"{max(1, round(total / 60))} min"
    return format_elapsed(total - total % 60)


def _say(text: str) -> None:
    with _print_lock:
        print(text, file=sys.stdout, flush=True)


class _Step:
    """What :func:`step` yields: set the row count and a note for the end line."""

    def __init__(self) -> None:
        self._rows: Optional[int] = None
        self._note: Optional[str] = None

    def rows(self, n: int) -> None:
        """Show ``n`` rows on the end line. Pass a count you already computed."""
        self._rows = int(n)

    def note(self, text: str) -> None:
        """Show ``text`` after the row count on the end line."""
        self._note = str(text)

    def _tail(self, named: bool = False) -> str:
        parts = []
        if self._rows is not None:
            parts.append(f"{self._rows:,} rows")
        if self._note:
            parts.append(self._note)
        if not parts:
            return ""
        return (", " if named else ": ") + ", ".join(parts)


@contextmanager
def step(
    name: str,
    expected: Optional[str] = None,
    of: Optional[Tuple[int, int]] = None,
    beat: Optional[float] = 60,
):
    """Print a start line, a heartbeat while the block runs and an end line.

    ``expected`` is free text shown as given, for example ``"about 5 min"``. ``of=(3, 9)`` adds
    ``[3/9]``. ``beat`` is the seconds between ``still running`` lines; ``None`` turns them off.
    The block can call ``.rows(n)`` and ``.note(text)`` on the yielded object. When the block
    raises, the end line says ``failed after ...`` and the error goes on up.
    """
    tag = f"[{of[0]}/{of[1]}] " if of else ""
    ender = tag or f"{name}: "  # an end line names its step when no [k/n] does
    hint = f" (expect {expected})" if expected else ""
    _say(f"... {tag}{name}{hint}")
    t0 = _clock()
    handle = _Step()
    stop = threading.Event()
    thread = None
    short = (
        name if len(name) <= 40 else name[:37] + "..."
    )  # names the step in a heartbeat
    if beat:

        def _beat() -> None:
            while not stop.wait(beat):
                _say(
                    f"...     still running ({short}): {format_elapsed(_clock() - t0)}"
                )

        thread = threading.Thread(target=_beat, name="gbx-progress", daemon=True)
        thread.start()
    try:
        yield handle
    except BaseException:
        _finish(stop, thread)
        _say(f"... {ender}failed after {format_elapsed(_clock() - t0)}")
        raise
    _finish(stop, thread)
    _say(
        f"... {ender}done in {format_elapsed(_clock() - t0)}{handle._tail(named=not tag)}"
    )


def _finish(stop: threading.Event, thread: Optional[threading.Thread]) -> None:
    stop.set()
    if thread is not None:
        thread.join()


def each(items: Iterable, label: str, expected_each: Optional[str] = None) -> Iterator:
    """Loop over ``items`` and print ``... <label> 11 of 18`` before each one.

    ``expected_each`` is free text such as ``"25-85 s each"``. From the third item on, the line also
    shows ``about 7 min left``, from the mean time of the items done so far. After the last item
    a summary prints, for example ``... 18 HLS scenes done in 21 min 4 s``. When ``items`` has no
    length, the lines read ``... <label> 11`` and show no total or time left.
    """
    try:
        total = len(items)  # type: ignore[arg-type]
    except TypeError:
        total = None
    t_start = _clock()
    done = 0
    for item in items:
        pos = f"{done + 1} of {total}" if total is not None else f"{done + 1}"
        hints = []
        if expected_each:
            hints.append(f"expect {expected_each}")
        if total is not None and done >= 2:
            left = (total - done) * (_clock() - t_start) / done
            hints.append(f"about {_approx(left)} left")
        suffix = f" ({', '.join(hints)})" if hints else ""
        _say(f"... {label} {pos}{suffix}")
        yield item
        done += 1
    plural = label if done == 1 else f"{label}s"
    _say(f"... {done} {plural} done in {format_elapsed(_clock() - t_start)}")
