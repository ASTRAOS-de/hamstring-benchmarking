"""Kafka input and telemetry contracts for benchmarked engine versions."""

import os
from dataclasses import dataclass
from fnmatch import fnmatchcase

from src.base.setup_config import setup_config

PROFILE_NAMES = ("hamstring-current", "heidgaf-v1")
LEGACY_RECEIPTS = "clickhouse_server_logs"
LEGACY_PARSED = "clickhouse_dns_loglines"
LEGACY_REJECTIONS = "clickhouse_failed_dns_loglines"
LEGACY_TIMESTAMPS = "clickhouse_logline_timestamps"
LEGACY_OUTCOME_TOPICS = frozenset(
    (LEGACY_RECEIPTS, LEGACY_PARSED, LEGACY_REJECTIONS, LEGACY_TIMESTAMPS)
)


@dataclass(frozen=True)
class BenchmarkProfile:
    name: str
    input_topic: str
    consumer_topics: dict[str, list[str]]
    input_group: str = "log_storage"

    @property
    def legacy(self) -> bool:
        return self.name == "heidgaf-v1"

    def consumer_for_topic(self, topic: str) -> str | None:
        if topic == self.input_topic:
            return self.input_group
        matches = [
            group
            for group, patterns in self.consumer_topics.items()
            if any(fnmatchcase(topic, pattern) for pattern in patterns)
        ]
        if len(matches) > 1:
            raise ValueError(
                f"Kafka topic {topic!r} matches multiple pipeline groups: {matches}"
            )
        return matches[0] if matches else None


def load_profile(name: str | None = None) -> BenchmarkProfile:
    config = setup_config()
    name = name or os.getenv("HAMSTRING_BENCHMARK_PROFILE", "hamstring-current")
    if name not in PROFILE_NAMES:
        raise ValueError(
            f"Unknown benchmark profile {name!r}. Choose from {', '.join(PROFILE_NAMES)}"
        )
    profile = config["profiles"][name]
    return BenchmarkProfile(
        name,
        profile["input_topic"],
        profile["consumer_topics"],
        profile.get("input_group", "log_storage"),
    )
