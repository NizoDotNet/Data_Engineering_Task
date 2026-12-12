"""Event-time tumbling windows with a per-entity watermark.

This module is pure Python. It knows nothing about Kafka or PostgreSQL, so the
windowing and lateness rules can be unit-tested without any infrastructure.

Rules
-----
* **Assignment**: an event with event time ``t`` belongs to the tumbling window
  ``[floor(t / size) * size, floor(t / size) * size + size)`` (aligned to the
  Unix epoch, so windows are identical across runs and restarts).
* **Watermark**: for every entity, ``watermark = max(event time seen for that
  entity) - allowed_lateness``. Only accepted events move it forward.
* **Closing**: a window ``[start, end)`` of an entity is closed as soon as
  ``watermark >= end``.
* **Late events**: an event whose window is already closed is *rejected as late*
  and never changes an aggregate. Every other event, including out-of-order ones,
  updates its window.

The watermark is per entity, not per partition or global. A per-entity
watermark only depends on the order of that entity's own events, which Kafka
guarantees (same key -> same partition -> append order). So the late/on-time
decision is identical no matter how partitions interleave inside the consumer,
how many consumers run, or where a restart happens.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MICROSECOND = timedelta(microseconds=1)


def window_bounds(event_time: datetime, size: timedelta) -> tuple[datetime, datetime]:
    """Return ``(start, end)`` of the tumbling window that contains ``event_time``."""
    if event_time.tzinfo is None:
        raise ValueError("event_time must be timezone-aware")
    size_us = size // _MICROSECOND
    if size_us <= 0:
        raise ValueError("window size must be positive")
    offset_us = (event_time - EPOCH) // _MICROSECOND
    start = EPOCH + timedelta(microseconds=(offset_us // size_us) * size_us)
    return start, start + size


@dataclass(slots=True)
class WindowState:
    sensor_id: str
    window_start: datetime
    window_end: datetime
    count: int = 0
    value_sum: float = 0.0

    def add(self, value: float) -> None:
        self.count += 1
        self.value_sum += value


@dataclass(frozen=True, slots=True)
class Assignment:
    accepted: bool
    window_start: datetime
    window_end: datetime
    watermark: datetime | None  # the watermark the decision was made against


class TumblingWindowAggregator:
    """Keeps open windows in memory and decides what is on time and what is late."""

    def __init__(self, window_size: timedelta, allowed_lateness: timedelta) -> None:
        if window_size <= timedelta(0):
            raise ValueError("window_size must be positive")
        if allowed_lateness < timedelta(0):
            raise ValueError("allowed_lateness must not be negative")
        self.window_size = window_size
        self.allowed_lateness = allowed_lateness
        self._max_event_time: dict[str, datetime] = {}
        self._open: dict[str, dict[datetime, WindowState]] = {}

    # -- queries ---------------------------------------------------------
    def max_event_time(self, sensor_id: str) -> datetime | None:
        return self._max_event_time.get(sensor_id)

    def watermark(self, sensor_id: str) -> datetime | None:
        latest = self._max_event_time.get(sensor_id)
        return None if latest is None else latest - self.allowed_lateness

    def is_closed(self, sensor_id: str, window_end: datetime) -> bool:
        watermark = self.watermark(sensor_id)
        return watermark is not None and window_end <= watermark

    def open_window(self, sensor_id: str, window_start: datetime) -> WindowState | None:
        return self._open.get(sensor_id, {}).get(window_start)

    def open_windows(self, sensor_id: str | None = None) -> list[WindowState]:
        if sensor_id is not None:
            windows: Iterable[WindowState] = self._open.get(sensor_id, {}).values()
        else:
            windows = (w for per_entity in self._open.values() for w in per_entity.values())
        return sorted(windows, key=lambda w: (w.sensor_id, w.window_start))

    @property
    def sensors(self) -> list[str]:
        return sorted(self._max_event_time)

    # -- updates ---------------------------------------------------------
    def add(self, sensor_id: str, event_time: datetime, value: float) -> Assignment:
        """Apply one event. Returns whether it was accepted or rejected as late."""
        start, end = window_bounds(event_time, self.window_size)
        watermark = self.watermark(sensor_id)
        if watermark is not None and end <= watermark:
            # The window was closed: the event arrived after the allowance expired.
            return Assignment(False, start, end, watermark)

        windows = self._open.setdefault(sensor_id, {})
        state = windows.get(start)
        if state is None:
            state = windows[start] = WindowState(sensor_id, start, end)
        state.add(value)

        latest = self._max_event_time.get(sensor_id)
        if latest is None or event_time > latest:
            self._max_event_time[sensor_id] = event_time
        return Assignment(True, start, end, watermark)

    def pop_closed(self, sensor_id: str) -> list[WindowState]:
        """Remove and return every window of ``sensor_id`` the watermark has passed."""
        watermark = self.watermark(sensor_id)
        windows = self._open.get(sensor_id)
        if watermark is None or not windows:
            return []
        closed = [w for w in windows.values() if w.window_end <= watermark]
        for window in closed:
            del windows[window.window_start]
        return sorted(closed, key=lambda w: w.window_start)

    def restore(
        self, sensor_id: str, max_event_time: datetime, windows: Iterable[WindowState]
    ) -> None:
        """Reload persisted state for one sensor (used after a restart)."""
        self._max_event_time[sensor_id] = max_event_time
        self._open[sensor_id] = {w.window_start: w for w in windows}

    def forget(self, sensor_id: str) -> None:
        """Drop in-memory state of a sensor whose partition was revoked."""
        self._max_event_time.pop(sensor_id, None)
        self._open.pop(sensor_id, None)
