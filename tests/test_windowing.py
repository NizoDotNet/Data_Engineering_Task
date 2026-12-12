from datetime import UTC, datetime, timedelta, timezone

import pytest

from conftest import LATENESS, WINDOW, at
from pipeline.windowing import TumblingWindowAggregator, window_bounds


@pytest.fixture
def agg() -> TumblingWindowAggregator:
    return TumblingWindowAggregator(WINDOW, LATENESS)


class TestWindowBounds:
    def test_event_inside_window(self):
        assert window_bounds(at(75.5), WINDOW) == (at(60), at(120))

    def test_start_is_inclusive_end_is_exclusive(self):
        assert window_bounds(at(60), WINDOW) == (at(60), at(120))
        assert window_bounds(at(119.999999), WINDOW) == (at(60), at(120))

    def test_windows_are_epoch_aligned_regardless_of_timezone(self):
        local = datetime(2026, 1, 1, 3, 0, 30, tzinfo=timezone(timedelta(hours=3)))
        assert window_bounds(local, WINDOW) == (at(0), at(60))

    @pytest.mark.parametrize("size", [30, 60, 120])
    def test_student_window_sizes(self, size):
        start, end = window_bounds(at(250), timedelta(seconds=size))
        assert (end - start).total_seconds() == size
        assert start <= at(250) < end

    def test_naive_timestamp_rejected(self):
        with pytest.raises(ValueError):
            window_bounds(datetime(2026, 1, 1), WINDOW)

    def test_invalid_window_size_rejected(self):
        with pytest.raises(ValueError):
            TumblingWindowAggregator(timedelta(0), LATENESS)
        with pytest.raises(ValueError):
            TumblingWindowAggregator(WINDOW, timedelta(seconds=-1))


class TestAggregation:
    def test_count_and_average(self, agg):
        for second, value in [(1, 10.0), (20, 20.0), (59, 30.0)]:
            assert agg.add("s1", at(second), value).accepted
        [window] = agg.open_windows("s1")
        assert (window.count, window.value_sum / window.count) == (3, 20.0)

    def test_entities_are_independent(self, agg):
        agg.add("s1", at(10), 1.0)
        agg.add("s2", at(10), 5.0)
        assert [w.value_sum for w in agg.open_windows()] == [1.0, 5.0]

    def test_out_of_order_event_within_allowance_updates_its_window(self, agg):
        agg.add("s1", at(50), 1.0)
        agg.add("s1", at(80), 1.0)    # watermark = 50 s, window [0, 60) still open
        result = agg.add("s1", at(10), 7.0)
        assert result.accepted
        assert result.window_start == at(0)
        assert agg.open_window("s1", at(0)).count == 2


class TestWatermarkAndLateness:
    def test_watermark_is_max_event_time_minus_lateness(self, agg):
        assert agg.watermark("s1") is None
        agg.add("s1", at(100), 1.0)
        agg.add("s1", at(40), 1.0)    # older event does not move the watermark back
        assert agg.watermark("s1") == at(70)

    def test_window_closes_exactly_when_watermark_reaches_its_end(self, agg):
        agg.add("s1", at(10), 1.0)
        agg.add("s1", at(89.999), 1.0)  # watermark 59.999 < 60
        assert agg.pop_closed("s1") == []
        agg.add("s1", at(90), 1.0)      # watermark 60 == end of [0, 60)
        [closed] = agg.pop_closed("s1")
        assert (closed.window_start, closed.count) == (at(0), 1)
        assert agg.open_window("s1", at(0)) is None

    def test_event_for_closed_window_is_rejected_and_does_not_change_state(self, agg):
        agg.add("s1", at(10), 1.0)
        agg.add("s1", at(95), 1.0)
        agg.pop_closed("s1")
        result = agg.add("s1", at(30), 100.0)
        assert not result.accepted
        assert result.watermark == at(65)
        assert (result.window_start, result.window_end) == (at(0), at(60))
        assert agg.open_window("s1", at(0)) is None
        assert agg.max_event_time("s1") == at(95)

    def test_late_decision_is_per_entity(self, agg):
        agg.add("s1", at(500), 1.0)       # s1 far ahead
        assert agg.add("s2", at(10), 1.0).accepted  # s2 unaffected

    def test_event_never_closes_its_own_window(self, agg):
        for second in range(0, 600, 7):
            result = agg.add("s1", at(second), 1.0)
            assert result.accepted
            assert agg.open_window("s1", result.window_start) is not None
            agg.pop_closed("s1")

    def test_zero_lateness(self):
        agg = TumblingWindowAggregator(WINDOW, timedelta(0))
        agg.add("s1", at(60), 1.0)
        assert not agg.add("s1", at(59), 1.0).accepted
        assert agg.add("s1", at(61), 1.0).accepted


class TestRestore:
    def test_restore_and_forget(self, agg):
        agg.add("s1", at(10), 2.0)
        agg.add("s1", at(70), 4.0)
        saved_max = agg.max_event_time("s1")
        saved_windows = agg.open_windows("s1")

        fresh = TumblingWindowAggregator(WINDOW, LATENESS)
        fresh.restore("s1", saved_max, saved_windows)
        assert fresh.watermark("s1") == agg.watermark("s1")
        assert fresh.open_windows() == agg.open_windows()

        fresh.forget("s1")
        assert fresh.watermark("s1") is None and fresh.open_windows() == []
        assert fresh.sensors == []


def test_utc_constant_is_used():
    assert at(0).tzinfo is UTC
