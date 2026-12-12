"""Runtime configuration read from environment variables.

Every component (producer, consumer, migrations, verification) reads the same
variables, so one ``.env`` file configures the whole system. Nothing secret has
a default value: ``POSTGRES_PASSWORD`` must always be provided.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta


class ConfigError(RuntimeError):
    """Raised when a required setting is missing or malformed."""


def env_str(name: str, default: str | None = None) -> str:
    value = os.environ.get(name, "")
    if value == "":
        if default is None:
            raise ConfigError(f"environment variable {name} is required")
        return default
    return value


def env_int(name: str, default: int) -> int:
    raw = env_str(name, str(default))
    try:
        return int(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be an integer, got {raw!r}") from exc


def env_float(name: str, default: float) -> float:
    raw = env_str(name, str(default))
    try:
        return float(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be a number, got {raw!r}") from exc


def env_bool(name: str, default: bool) -> bool:
    raw = env_str(name, "true" if default else "false").strip().lower()
    if raw in {"1", "true", "yes", "on"}:
        return True
    if raw in {"0", "false", "no", "off"}:
        return False
    raise ConfigError(f"{name} must be a boolean, got {raw!r}")


@dataclass(frozen=True)
class KafkaSettings:
    bootstrap_servers: str
    topic: str
    partitions: int
    replication_factor: int
    consumer_group: str

    @classmethod
    def from_env(cls) -> KafkaSettings:
        return cls(
            bootstrap_servers=env_str("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"),
            topic=env_str("KAFKA_TOPIC", "sensor-readings"),
            partitions=env_int("KAFKA_PARTITIONS", 6),
            replication_factor=env_int("KAFKA_REPLICATION_FACTOR", 1),
            consumer_group=env_str("KAFKA_CONSUMER_GROUP", "window-aggregator"),
        )


@dataclass(frozen=True)
class WindowSettings:
    window_size_seconds: int
    allowed_lateness_seconds: int

    @property
    def window_size(self) -> timedelta:
        return timedelta(seconds=self.window_size_seconds)

    @property
    def allowed_lateness(self) -> timedelta:
        return timedelta(seconds=self.allowed_lateness_seconds)

    @classmethod
    def from_env(cls) -> WindowSettings:
        settings = cls(
            window_size_seconds=env_int("WINDOW_SIZE_SECONDS", 60),
            allowed_lateness_seconds=env_int("ALLOWED_LATENESS_SECONDS", 30),
        )
        if settings.window_size_seconds <= 0:
            raise ConfigError("WINDOW_SIZE_SECONDS must be positive")
        if settings.allowed_lateness_seconds < 0:
            raise ConfigError("ALLOWED_LATENESS_SECONDS must not be negative")
        return settings


@dataclass(frozen=True)
class PostgresSettings:
    host: str
    port: int
    dbname: str
    user: str
    password: str

    def connect_kwargs(self) -> dict[str, object]:
        return {
            "host": self.host,
            "port": self.port,
            "dbname": self.dbname,
            "user": self.user,
            "password": self.password,
            "options": "-c timezone=UTC",
        }

    @classmethod
    def from_env(cls) -> PostgresSettings:
        return cls(
            host=env_str("POSTGRES_HOST", "localhost"),
            port=env_int("POSTGRES_PORT", 5432),
            dbname=env_str("POSTGRES_DB", "pipeline"),
            user=env_str("POSTGRES_USER", "pipeline"),
            password=env_str("POSTGRES_PASSWORD"),  # no default on purpose
        )


@dataclass(frozen=True)
class SimulationSettings:
    seed: int
    sensors: int
    start: datetime
    duration_minutes: int
    interval_seconds: float

    @classmethod
    def from_env(cls) -> SimulationSettings:
        start_raw = env_str("SIM_START", "2026-01-01T00:00:00Z")
        start = datetime.fromisoformat(start_raw)
        if start.tzinfo is None:
            raise ConfigError("SIM_START must include a timezone, e.g. 2026-01-01T00:00:00Z")
        return cls(
            seed=env_int("SEED", 42),
            sensors=env_int("SIM_SENSORS", 50),
            start=start.astimezone(UTC),
            duration_minutes=env_int("SIM_DURATION_MINUTES", 120),
            interval_seconds=env_float("SIM_INTERVAL_SECONDS", 10.0),
        )


@dataclass(frozen=True)
class FaultSettings:
    late_ratio: float
    very_late_share: float
    malformed_ratio: float
    malformed_burst: int

    @classmethod
    def from_env(cls) -> FaultSettings:
        return cls(
            late_ratio=env_float("LATE_RATIO", 0.06),
            very_late_share=env_float("VERY_LATE_SHARE", 0.5),
            malformed_ratio=env_float("MALFORMED_RATIO", 0.015),
            malformed_burst=env_int("MALFORMED_BURST", 40),
        )


@dataclass(frozen=True)
class ProducerSettings:
    replay_file: str
    replay_speed: float
    force_replay: bool
    heartbeat_file: str

    @classmethod
    def from_env(cls) -> ProducerSettings:
        speed = env_float("REPLAY_SPEED", 60.0)
        if speed < 0:
            raise ConfigError("REPLAY_SPEED must be >= 0 (0 means as fast as possible)")
        return cls(
            replay_file=env_str("REPLAY_FILE", "data/replay.jsonl"),
            replay_speed=speed,
            force_replay=env_bool("FORCE_REPLAY", False),
            heartbeat_file=env_str("HEARTBEAT_FILE", "/tmp/producer.heartbeat"),
        )


@dataclass(frozen=True)
class ConsumerSettings:
    batch_size: int
    poll_timeout_seconds: float
    heartbeat_file: str
    stats_interval_seconds: float
    crash_after_batches: int

    @classmethod
    def from_env(cls) -> ConsumerSettings:
        return cls(
            batch_size=env_int("CONSUMER_BATCH_SIZE", 500),
            poll_timeout_seconds=env_float("CONSUMER_POLL_TIMEOUT_SECONDS", 1.0),
            heartbeat_file=env_str("HEARTBEAT_FILE", "/tmp/consumer.heartbeat"),
            stats_interval_seconds=env_float("STATS_INTERVAL_SECONDS", 10.0),
            # Test hook: exit hard after the N-th database commit, *before* the
            # Kafka offset commit. 0 disables it. Used by scripts/crash_test.py.
            crash_after_batches=env_int("CRASH_AFTER_BATCHES", 0),
        )
