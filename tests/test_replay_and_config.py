from datetime import timedelta

import pytest

from pipeline import health
from pipeline.config import ConfigError, PostgresSettings, ProducerSettings, WindowSettings
from pipeline.faults import FaultConfig, inject_faults
from pipeline.replay_file import read_meta, read_replay_file, replay, write_replay_file
from pipeline.simulator import SimulationConfig, simulate_readings


@pytest.fixture
def records():
    readings = simulate_readings(SimulationConfig(sensors=3, duration=timedelta(minutes=10)))
    return inject_faults(readings, FaultConfig(malformed_burst=5))


def test_replay_file_round_trip_is_byte_identical(tmp_path, records):
    first, second = tmp_path / "a.jsonl", tmp_path / "b.jsonl"
    sha_a = write_replay_file(first, records, {"seed": 42})
    sha_b = write_replay_file(second, records, {"seed": 42})
    assert sha_a == sha_b
    assert first.read_bytes() == second.read_bytes()
    assert read_replay_file(first) == records
    assert read_meta(first) == {"seed": 42, "sha256": sha_a}


def test_replay_keeps_file_order_and_paces_by_speed(records):
    now = [0.0]
    sleeps: list[float] = []

    def sleep(seconds: float) -> None:
        sleeps.append(seconds)
        now[0] += seconds

    sent = []
    count = replay(records, sent.append, speed=60.0, clock=lambda: now[0], sleep=sleep)
    assert count == len(records) and sent == records
    # 60x: the whole stream takes (last arrival / 60) seconds of wall time.
    assert now[0] == pytest.approx(records[-1].arrival_offset_s / 60.0)


def test_replay_speed_zero_never_sleeps(records):
    slept = []
    replay(records, lambda r: None, speed=0, clock=lambda: 0.0, sleep=slept.append)
    assert slept == []


def test_window_settings_from_env(monkeypatch):
    monkeypatch.setenv("WINDOW_SIZE_SECONDS", "120")
    monkeypatch.setenv("ALLOWED_LATENESS_SECONDS", "60")
    settings = WindowSettings.from_env()
    assert settings.window_size == timedelta(seconds=120)
    assert settings.allowed_lateness == timedelta(seconds=60)
    monkeypatch.setenv("WINDOW_SIZE_SECONDS", "0")
    with pytest.raises(ConfigError):
        WindowSettings.from_env()


def test_postgres_password_has_no_default(monkeypatch):
    monkeypatch.delenv("POSTGRES_PASSWORD", raising=False)
    with pytest.raises(ConfigError):
        PostgresSettings.from_env()


def test_negative_replay_speed_rejected(monkeypatch):
    monkeypatch.setenv("REPLAY_SPEED", "-1")
    with pytest.raises(ConfigError):
        ProducerSettings.from_env()


def test_heartbeat(tmp_path):
    path = str(tmp_path / "beat")
    assert not health.is_fresh(path, 30)
    health.beat(path)
    assert health.is_fresh(path, 30)
    assert not health.is_fresh(path, 30, now=10**12)
    assert health.main([path, "30"]) == 0
