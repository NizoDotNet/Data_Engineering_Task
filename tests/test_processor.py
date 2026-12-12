import json

from conftest import LATENESS, WINDOW, MessageFactory, at, payload
from pipeline.models import EntityState
from pipeline.processor import RestoredState, StreamProcessor
from pipeline.validation import parse_reading
from pipeline.windowing import TumblingWindowAggregator


def new_processor() -> StreamProcessor:
    return StreamProcessor(TumblingWindowAggregator(WINDOW, LATENESS))


def test_routes_every_message_to_exactly_one_destination(make_message):
    msgs = [
        make_message(payload(seconds=10, value=10.0)),
        make_message("{broken"),
        make_message(payload(seconds=100, value=30.0)),   # closes [0, 60)
        make_message(payload(seconds=20, value=99.0)),    # late: [0, 60) closed
    ]
    result = new_processor().process_batch(msgs)
    assert result.accepted == 2
    assert [d.reason for d in result.dead_letters] == ["invalid_json"]
    assert [e.reading.temperature_c for e in result.late_events] == [99.0]
    assert result.processed == len(msgs)
    assert result.offsets == {0: 4}


def test_window_results_are_absolute_and_flag_closed_windows(make_message):
    msgs = [make_message(payload(seconds=s, value=v)) for s, v in [(1, 10), (2, 20), (95, 5)]]
    result = new_processor().process_batch(msgs)
    by_start = {w.window_start: w for w in result.windows}
    assert by_start[at(0)].is_closed and by_start[at(0)].event_count == 2
    assert by_start[at(0)].value_avg == 15.0
    assert not by_start[at(60)].is_closed and by_start[at(60)].event_count == 1
    assert result.entity_states == [EntityState("sensor-001", 0, at(95))]


def test_dead_letter_keeps_payload_and_reason(make_message):
    result = new_processor().process_batch([make_message(b"bad\x00bytes", key=None)])
    [dead] = result.dead_letters
    assert dead.reason == "invalid_json"
    assert "\x00" not in dead.raw_payload
    assert dead.message_key is None


def test_burst_of_malformed_messages_does_not_disturb_results(make_message):
    msgs = [make_message(payload(seconds=s, value=1.0)) for s in (0, 10)]
    msgs += [make_message("garbage") for _ in range(1000)]
    msgs += [make_message(payload(seconds=s, value=1.0)) for s in (20, 30, 40)]
    result = new_processor().process_batch(msgs)
    assert len(result.dead_letters) == 1000
    assert [w.event_count for w in result.windows] == [5]


def test_redelivered_offsets_are_skipped(make_message):
    msgs = [make_message(payload(seconds=s)) for s in (1, 2, 3)]
    processor = new_processor()
    processor.process_batch(msgs)
    again = processor.process_batch(msgs)
    assert again.skipped == 3 and not again.has_writes and again.windows == []


def test_partitions_are_tracked_independently():
    make = MessageFactory()
    processor = new_processor()
    result = processor.process_batch([
        make(payload("sensor-001", 5), key="sensor-001", partition=0),
        make(payload("sensor-002", 5), key="sensor-002", partition=1),
        make(payload("sensor-002", 6), key="sensor-002", partition=1),
    ])
    assert result.offsets == {0: 1, 1: 2}
    processor.forget_partitions([1])
    assert processor.next_offset(1) is None
    assert processor.aggregator.sensors == ["sensor-001"]


def _state_after(processor_result_batches):
    """Collapse a sequence of BatchResults the way the database upserts do."""
    windows, late, dead, entities, offsets = {}, {}, {}, {}, {}
    for result in processor_result_batches:
        windows.update({(w.sensor_id, w.window_start): w for w in result.windows})
        late.update({(e.partition, e.offset): e for e in result.late_events})
        dead.update({(d.partition, d.offset): d for d in result.dead_letters})
        entities.update({s.sensor_id: s for s in result.entity_states})
        for partition, offset in result.offsets.items():
            offsets[partition] = max(offsets.get(partition, 0), offset)
    return windows, late, dead, entities, offsets


def test_crash_and_restore_gives_identical_results():
    """Simulates: DB commit of batch k, crash before Kafka commit, restart from DB state."""
    make = MessageFactory()
    seconds = [1, 15, 70, 30, 85, 140, 5, 200, 260, 130, 320, 380, 330]
    msgs = []
    for i, s in enumerate(seconds):
        sensor = "sensor-001" if i % 2 == 0 else "sensor-002"
        msgs.append(make(payload(sensor, s, float(i), event_id=f"00000000-0000-4000-8000-{i:012d}"),
                         key=sensor, partition=0 if sensor == "sensor-001" else 1))
    msgs.insert(6, make("junk", key="sensor-001", partition=0))

    # Reference run, no crash.
    reference = new_processor()
    expected = _state_after([reference.process_batch(msgs[i:i + 3]) for i in range(0, len(msgs), 3)])

    # Crash run: batches 0..1 reach the DB, then the process dies.
    first = new_processor()
    written = [first.process_batch(msgs[0:3]), first.process_batch(msgs[3:6])]
    windows, _, _, entities, offsets = _state_after(written)

    # Restart: restore exactly what the database holds, Kafka redelivers from 0.
    restarted = new_processor()
    restarted.restore(RestoredState(
        offsets=offsets,
        entities=list(entities.values()),
        open_windows=[w for w in windows.values() if not w.is_closed],
    ))
    written += [restarted.process_batch(msgs[i:i + 3]) for i in range(0, len(msgs), 3)]

    assert _state_after(written) == expected


def test_late_event_record_contains_decision_context(make_message):
    result = new_processor().process_batch([
        make_message(payload(seconds=10)),
        make_message(payload(seconds=200)),
        make_message(payload(seconds=30, value=5.5)),
    ])
    [late] = result.late_events
    expected = parse_reading(json.dumps(payload(seconds=30, value=5.5)).encode(), "sensor-001")
    assert late.reading == expected
    assert (late.window_start, late.window_end, late.watermark) == (at(0), at(60), at(170))
    assert late.offset == 2
