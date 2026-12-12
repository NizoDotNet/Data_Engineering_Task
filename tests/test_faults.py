from collections import Counter
from datetime import timedelta

import pytest

from pipeline.faults import MALFORMED_KINDS, FaultConfig, corrupt, encode, inject_faults, summarize
from pipeline.models import RawMessage
from pipeline.processor import StreamProcessor
from pipeline.simulator import SimulationConfig, simulate_readings
from pipeline.validation import ValidationError, parse_reading
from pipeline.windowing import TumblingWindowAggregator

SIM = SimulationConfig(seed=42, sensors=20, duration=timedelta(minutes=60))
FAULTS = FaultConfig(seed=42)


@pytest.fixture(scope="module")
def readings():
    return simulate_readings(SIM)


@pytest.fixture(scope="module")
def stream(readings):
    return inject_faults(readings, FAULTS)


def run_pipeline(records, config: FaultConfig = FAULTS):
    """Push the stream through the real processing logic, one partition per sensor."""
    processor = StreamProcessor(TumblingWindowAggregator(config.window_size, config.allowed_lateness))
    offsets: Counter[str] = Counter()
    messages = []
    for record in records:
        partition = int(record.key.rsplit("-", 1)[1])
        messages.append(RawMessage("t", partition, offsets[record.key], record.key, record.value.encode()))
        offsets[record.key] += 1
    return processor.process_batch(messages)


class TestSimulator:
    def test_same_seed_same_events(self):
        assert simulate_readings(SIM) == simulate_readings(SIM)

    def test_different_seed_different_events(self, readings):
        other = simulate_readings(SimulationConfig(seed=43, sensors=20, duration=timedelta(minutes=60)))
        assert [r.payload for r in other] != [r.payload for r in readings]

    def test_every_event_is_valid_and_has_the_required_fields(self, readings):
        for reading in readings[:500]:
            parsed = parse_reading(encode(reading.payload).encode(), str(reading.payload["sensor_id"]))
            assert parsed.event_time == reading.event_time

    def test_unique_event_ids_and_expected_volume(self, readings):
        ids = [r.payload["event_id"] for r in readings]
        assert len(ids) == len(set(ids)) == 20 * 360

    def test_sorted_by_event_time(self, readings):
        times = [r.event_time for r in readings]
        assert times == sorted(times)


class TestFaultInjection:
    def test_same_seed_produces_identical_stream(self, readings, stream):
        assert inject_faults(readings, FAULTS) == stream

    def test_different_seed_produces_different_stream(self, readings, stream):
        assert inject_faults(readings, FaultConfig(seed=7)) != stream

    def test_default_shares_meet_the_requirements(self, stream):
        counts = summarize(stream)
        base = counts["total"]
        assert (counts["late"] + counts["very_late"]) / base >= 0.05
        assert counts["malformed"] / base >= 0.01
        assert counts["very_late"] > 0 and counts["late"] > 0

    def test_arrival_order_is_monotonic_and_seq_is_dense(self, stream):
        assert [r.seq for r in stream] == list(range(len(stream)))
        arrivals = [r.arrival_offset_s for r in stream]
        assert arrivals == sorted(arrivals)

    def test_late_events_really_arrive_out_of_order(self, stream):
        index = {r.seq: r for r in stream}
        late = [r for r in stream if r.fault in ("late", "very_late")]
        # A delayed event must arrive after at least one event that is newer than it.
        assert all(index[r.seq - 1].arrival_offset_s <= r.arrival_offset_s for r in late)
        assert sum(r.arrival_offset_s > 0 for r in late) == len(late)

    def test_every_malformed_record_fails_validation(self, stream):
        for record in (r for r in stream if r.fault.startswith("malformed")):
            with pytest.raises(ValidationError):
                parse_reading(record.value.encode(), record.key)

    def test_contains_a_burst(self, stream):
        faults = [r.fault for r in stream]
        start = faults.index("malformed:burst")
        assert faults[start:start + FAULTS.malformed_burst] == ["malformed:burst"] * FAULTS.malformed_burst

    def test_very_late_events_miss_the_allowance_and_mild_ones_do_not(self, stream):
        result = run_pipeline(stream)
        late_offsets = {(e.reading.sensor_id, e.reading.event_id) for e in result.late_events}
        by_fault = Counter()
        for record in stream:
            if record.fault in ("late", "very_late"):
                reading = parse_reading(record.value.encode(), record.key)
                by_fault[(record.fault, (reading.sensor_id, reading.event_id) in late_offsets)] += 1
        assert by_fault[("late", True)] == 0              # inside the allowance: always accepted
        assert by_fault[("very_late", True)] > 0          # some arrive after the window closed
        assert by_fault[("very_late", True)] >= 0.9 * (by_fault[("very_late", True)]
                                                       + by_fault[("very_late", False)])

    @pytest.mark.parametrize("kind", MALFORMED_KINDS)
    def test_each_corruption_kind_is_invalid(self, readings, kind):
        import random

        rng = random.Random(1)
        for reading in readings[:30]:
            with pytest.raises(ValidationError):
                parse_reading(corrupt(reading.payload, kind, rng).encode(), str(reading.payload["sensor_id"]))

    def test_config_validation(self):
        with pytest.raises(ValueError):
            FaultConfig(late_ratio=1.5)
        with pytest.raises(ValueError):
            FaultConfig(malformed_burst=-1)
        assert inject_faults([], FAULTS) == []
