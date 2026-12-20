"""Summarize sampled Kafka offset lag over the benchmark timeline."""

from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd

from src.base.kafka_drain import DrainSnapshot
from src.base.profiles import BenchmarkProfile

BacklogSample = tuple[datetime, str, DrainSnapshot | None]
LAG = "kafka_offset_lag"
STAGE_LABELS = {
    "log_storage": "LogServer",
    "log_collection": "Collector",
    "log_filtering": "Prefilter",
    "data_inspection": "Inspector",
    "data_analysis": "Detector",
    "data_alerting": "Alerter",
    "monitoring_agent": "Monitoring",
}


def export_stage_backlog(
    directory: Path,
    profile: BenchmarkProfile,
    samples: list[BacklogSample],
    start: datetime,
    send_end: datetime,
    parameters: dict,
) -> list[dict]:
    topics = defaultdict(set)
    for _, _, snapshot in samples:
        if snapshot is not None:
            for topic in snapshot.raw_lag:
                stage = profile.consumer_for_topic(topic)
                if stage is not None:
                    topics[stage].add(topic)

    rows = []
    topic_rows = []
    for timestamp, phase, snapshot in samples:
        for stage, stage_topics in topics.items():
            known = []
            for topic in sorted(stage_topics):
                lag = (
                    snapshot.raw_lag.get(topic)
                    if snapshot is not None and topic not in snapshot.unknown_lag_topics
                    else None
                )
                known.append(lag)
                topic_rows.append((timestamp, phase, stage, topic, lag))
            stage_lag = sum(known) if all(lag is not None for lag in known) else None
            rows.append((timestamp, phase, stage, stage_lag))

    topics_frame = pd.DataFrame(
        topic_rows, columns=["timestamp", "phase", "stage", "topic", LAG]
    )
    stages = pd.DataFrame(rows, columns=["timestamp", "phase", "stage", LAG])
    directory.mkdir(parents=True, exist_ok=True)
    topics_frame.to_csv(directory / "kafka_topic_backlog.csv", index=False)
    stages.to_csv(directory / "kafka_stage_backlog.csv", index=False)

    opening, closing = start, send_end
    if "measurement_seconds" in parameters:
        opening = start + timedelta(seconds=parameters["warmup_seconds"])
        closing = min(
            send_end, opening + timedelta(seconds=parameters["measurement_seconds"])
        )

    summary = []
    for stage, stage_samples in stages.groupby("stage", sort=False):
        observed = stage_samples[stage_samples["phase"] != "preflight"]
        sending = stage_samples[stage_samples["timestamp"] <= send_end]
        window = observed[observed["timestamp"].between(opening, closing)]
        opening_sample = _lag(window, 0)
        closing_sample = _lag(window, -1)
        growth = (
            closing_sample - opening_sample
            if len(window) >= 2
            and opening_sample is not None
            and closing_sample is not None
            else None
        )
        peak = observed[LAG].max()
        summary.append(
            {
                "stage": stage,
                "start": _lag(stage_samples, 0),
                "peak": None if pd.isna(peak) else int(peak),
                "send_end": _lag(sending, -1),
                "cutoff": _lag(stage_samples, -1),
                "measurement_start": opening_sample,
                "measurement_end": closing_sample,
                "measurement_growth": growth,
                "measurement_samples": int(window[LAG].count()),
            }
        )
    pd.DataFrame(
        summary,
        columns=[
            "stage",
            "start",
            "peak",
            "send_end",
            "cutoff",
            "measurement_start",
            "measurement_end",
            "measurement_growth",
            "measurement_samples",
        ],
    ).to_csv(directory / "kafka_stage_backlog_summary.csv", index=False)
    return summary


def _lag(samples: pd.DataFrame, index: int) -> int | None:
    if samples.empty:
        return None
    value = samples[LAG].iloc[index]
    return None if pd.isna(value) else int(value)
