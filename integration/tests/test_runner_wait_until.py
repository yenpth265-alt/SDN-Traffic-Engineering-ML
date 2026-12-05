from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from integration.orchestration.runner import ClosedLoopRunner


def test_wait_until_never_sleeps_negative_when_clock_passes_target():
    target = datetime(2026, 1, 1, tzinfo=timezone.utc)
    # The first read is before the target; every later read is after it.
    readings = iter([target - timedelta(milliseconds=1)])
    sleeps = []

    def sleep(seconds):
        if seconds < 0:
            raise ValueError("sleep length must be non-negative")
        sleeps.append(seconds)

    runner = SimpleNamespace(clock=lambda: next(readings, target + timedelta(milliseconds=1)),
                             check_processes=lambda: None, sleep=sleep)
    ClosedLoopRunner.wait_until(runner, target)
    assert all(seconds >= 0 for seconds in sleeps)
