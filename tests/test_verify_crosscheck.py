"""The Pandas verifier and the streaming logic are written independently.

Here both run over the same generated stream (no Kafka, no database) and must
agree exactly. If someone changes a rule in one place only, this test fails.
"""

from collections import Counter
from dataclasses import asdict
from datetime import timedelta

import pandas as pd
import pytest

import verify
from pipeline.faults import FaultConfig, inject_faults
from pipeline.models import RawMessage
from pipeline.processor import StreamProcessor
from pipeline.simulator import SimulationConfig, simulate_readings
from pipeline.windowing import TumblingWindowAggregator


@pytest.mark.parametrize(("window_s", "lateness_s"), [(30, 10), (60, 30), (120, 60)])
def test_pandas_recomputation_matches_streaming_logic(window_s, lateness_s):
    window, lateness = timedelta(seconds=window_s), timedelta(seconds=lateness_s)
    readings = simulate_readings(SimulationConfig(seed=3, sensors=12, duration=timedelta(minutes=45)))
    records = inject_faults(readings, FaultConfig(seed=3, window_size=window, allowed_lateness=lateness))

    # Streaming logic: one partition per sensor, the order Kafka would deliver.
    processor = StreamProcessor(TumblingWindowAggregator(window, lateness))
    offsets: Counter[str] = Counter()
    messages = []
    for r in records:
        messages.append(RawMessage("t", int(r.key[-3:]), offsets[r.key], r.key, r.value.encode()))
        offsets[r.key] += 1
    windows: dict = {}
    late, dead = [], []
    for i in range(0, len(messages), 250):
        result = processor.process_batch(messages[i:i + 250])
        windows.update({(w.sensor_id, w.window_start): w for w in result.windows})
        late += [e.reading.event_id for e in result.late_events]
        dead += [(d.message_key, d.raw_payload) for d in result.dead_letters]

    # Independent Pandas recomputation from the file contents.
    replay = pd.DataFrame([asdict(r) for r in records])
    expected = verify.expected_results(replay, window_s, lateness_s)

    exp = {(row.sensor_id, row.window_start.to_pydatetime()): row
           for row in expected["windows"].itertuples()}
    assert exp.keys() == windows.keys()
    for key, row in exp.items():
        assert row.event_count == windows[key].event_count
        assert row.value_avg == pytest.approx(windows[key].value_avg, abs=1e-9)
        assert bool(row.is_closed) == windows[key].is_closed
    assert set(expected["late"]["event_id"]) == set(late)
    assert len(late) > 0
    invalid = expected["invalid"]
    assert Counter(zip(invalid["key"], invalid["value"], strict=True)) == Counter(dead)
