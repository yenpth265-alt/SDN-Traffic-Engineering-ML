"""Optional process-wide GC trace for native SDN pilots."""

from __future__ import annotations

from collections import deque
import csv
import gc
import logging
from pathlib import Path
import time
from typing import Callable


_active_trace: SDNGCTrace | None = None


class SDNGCTrace:
    """Buffer GC and build intervals without doing I/O in the GC callback."""

    def __init__(self, path: Path) -> None:
        global _active_trace
        self._path = path
        self._epoch_offset_ns = time.time_ns() - time.perf_counter_ns()
        self._records: deque[tuple] = deque()
        self._gc_start_ns: int | None = None
        self._callback = self._on_gc
        with path.open("x", encoding="utf-8", newline="") as stream:
            csv.writer(stream).writerow((
                "event", "start_monotonic_ns", "end_monotonic_ns", "start_unix_ns",
                "duration_ms", "generation", "collected", "uncollectable", "cutoff",
            ))
        gc.callbacks.append(self._callback)
        _active_trace = self

    def _on_gc(self, phase: str, info: dict[str, int]) -> None:
        now_ns = time.perf_counter_ns()
        if phase == "start":
            self._gc_start_ns = now_ns
        elif phase == "stop" and self._gc_start_ns is not None:
            self._records.append((
                "gc", self._gc_start_ns, now_ns,
                info["generation"], info["collected"], info["uncollectable"], None,
            ))
            self._gc_start_ns = None

    def flush_until_closed(self, sleep: Callable[[float], None]) -> None:
        while _active_trace is self:
            sleep(1.0)
            if _active_trace is self:
                self._flush()

    def _flush(self) -> None:
        count = len(self._records)
        if not count:
            return
        try:
            with self._path.open("a", encoding="utf-8", newline="") as stream:
                writer = csv.writer(stream)
                for _ in range(count):
                    event, start_ns, end_ns, generation, collected, uncollectable, cutoff = (
                        self._records.popleft()
                    )
                    writer.writerow((
                        event, start_ns, end_ns, start_ns + self._epoch_offset_ns,
                        (end_ns - start_ns) / 1_000_000,
                        generation, collected, uncollectable, cutoff,
                    ))
        except OSError:
            self._detach()
            self._records.clear()
            logging.getLogger(__name__).warning("Could not write SDN GC trace", exc_info=True)

    def _detach(self) -> None:
        global _active_trace
        if _active_trace is self:
            _active_trace = None
            gc.callbacks.remove(self._callback)

    def close(self) -> None:
        self._detach()
        self._flush()


def record_snapshot_build(cutoff: int | str, start_ns: int, end_ns: int) -> None:
    trace = _active_trace
    if trace is not None:
        trace._records.append(("snapshot_build", start_ns, end_ns, None, None, None, cutoff))
