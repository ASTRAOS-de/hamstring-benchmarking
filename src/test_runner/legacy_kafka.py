"""Read heiDGAF v1 evidence without joining its consumer groups."""

import json
import time
from collections import Counter, defaultdict
from datetime import datetime, timezone
from hashlib import sha256
from uuid import uuid4

import pandas as pd
from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from src.base.kafka_drain import DrainSnapshot
from src.base.kafka_handler import kafka_bootstrap_servers
from src.base.profiles import (
    LEGACY_OUTCOME_TOPICS,
    LEGACY_PARSED,
    LEGACY_RECEIPTS,
    LEGACY_REJECTIONS,
    LEGACY_TIMESTAMPS,
)

DETECTOR = "data_analysis.detector"
FILTERS = {"log_filtering.prefilter", "data_inspection.inspector"}
OUTCOME_COLUMNS = [
    "input_id",
    "received_at",
    "receipt_count",
    "ambiguous",
    "first_terminal_at",
    "last_terminal_at",
    "rejected",
    "allowlisted",
    "detector_processed",
    "alerted",
    "terminal_event_count",
]


class LegacyEvidenceError(RuntimeError):
    """The retained Kafka records cannot prove delivery and completion."""


def _utc(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _parsed_input_id(row: dict) -> str:
    extra = json.loads(row["additional_fields"])
    wire = " ".join(
        (
            _utc(row["timestamp"]).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            row["status_code"],
            row["client_ip"],
            extra["dns_server_ip"],
            extra["domain_name"],
            row["record_type"],
            extra["response_ip"],
            extra["size"],
        )
    )
    return sha256(wire.encode()).hexdigest()


class LegacyKafkaOutcomes:
    def __init__(self, input_topic: str):
        self.input_topic = input_topic
        self.positions: dict[tuple[str, int], int] = {}
        self.input_ids: set[str] | None = None
        self.inputs = Counter()
        self.historical_receipts = Counter()
        self.receipts = defaultdict(dict)
        self.parsed = defaultdict(set)
        self.rejections = defaultdict(set)
        self.terminal = {}
        self._totals = None
        self.consumer = Consumer(
            {
                "bootstrap.servers": kafka_bootstrap_servers(),
                "group.id": f"hamstring-benchmark-evidence-{uuid4().hex}",
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
                "allow.auto.create.topics": False,
                "auto.offset.reset": "error",
                "enable.partition.eof": True,
                "isolation.level": "read_committed",
                "fetch.wait.max.ms": 100,
            }
        )

    def close(self):
        self.consumer.close()

    def begin_run(self, baseline: DrainSnapshot, inputs: pd.DataFrame):
        self.positions = {
            (topic, part): end
            for topic, part, _, end in baseline.legacy_evidence_ranges
        }
        self.input_ids = set(inputs["input_id"])
        self.inputs.clear()
        self.historical_receipts.clear()

    def read(self, snapshot: DrainSnapshot, seconds: float) -> bool:
        """Advance each cursor towards this sample of Kafka log ends."""
        required = {self.input_topic, LEGACY_RECEIPTS}
        present = {topic for topic, _, _, _ in snapshot.legacy_evidence_ranges}
        if not (required | LEGACY_OUTCOME_TOPICS) <= present:
            if self.input_ids is not None:
                raise LegacyEvidenceError(
                    "Kafka evidence topics disappeared during the run"
                )
            return False
        if self.input_ids is not None:
            required |= LEGACY_OUTCOME_TOPICS
        ranges = {
            (topic, part): (floor, end)
            for topic, part, floor, end in snapshot.legacy_evidence_ranges
            if topic in required
        }
        if self.input_ids is not None and ranges.keys() != self.positions.keys():
            raise LegacyEvidenceError(
                "Kafka evidence partitions changed during the run"
            )
        pending = {}
        for key, (floor, end) in ranges.items():
            cursor = self.positions.setdefault(key, floor)
            if not floor <= cursor <= end:
                raise LegacyEvidenceError(
                    f"Kafka evidence is no longer retained at {key}"
                )
            if cursor < end:
                pending[key] = end
        if not pending:
            return True

        assignments = [TopicPartition(*key, self.positions[key]) for key in pending]
        self.consumer.assign(assignments)
        self.consumer.resume(assignments)
        deadline = time.monotonic() + seconds
        while pending and (remaining := deadline - time.monotonic()) > 0:
            messages = self.consumer.consume(
                num_messages=1000, timeout=min(0.25, remaining)
            )
            for message in messages:
                key = (message.topic(), message.partition())
                if key not in pending:
                    continue
                end = pending[key]
                offset = message.offset()
                error = message.error()
                if error is None:
                    if offset < end:
                        self._record(message.topic(), message.value())
                    self.positions[key] = min(offset + 1, end)
                elif error.code() == KafkaError._PARTITION_EOF:
                    self.positions[key] = min(offset, end)
                elif error.code() == KafkaError._AUTO_OFFSET_RESET:
                    raise LegacyEvidenceError(f"Kafka evidence offset reset for {key}")
                else:
                    raise KafkaException(error)
                if self.positions[key] >= end:
                    self.consumer.pause([TopicPartition(*key)])
                    del pending[key]
        return not pending

    def _record(self, topic: str, payload: bytes):
        try:
            if topic == self.input_topic:
                self.inputs[sha256(payload).hexdigest()] += 1
            else:
                self._record_telemetry(topic, json.loads(payload))
        except (AttributeError, KeyError, TypeError, ValueError) as error:
            raise LegacyEvidenceError(f"Invalid heiDGAF record on {topic}") from error

    def _record_telemetry(self, topic: str, row: dict):
        self._totals = None
        if topic == LEGACY_RECEIPTS:
            key = sha256(row["message_text"].encode()).hexdigest()
            if self.input_ids is None:
                self.historical_receipts[key] += 1
            else:
                message_id, at = row["message_id"], _utc(row["timestamp_in"])
                receipts = self.receipts[key]
                receipts[message_id] = min(receipts.get(message_id, at), at)
        elif topic == LEGACY_PARSED:
            key = _parsed_input_id(row)
            if key in self.input_ids:
                self.parsed[key].add(row["logline_id"])
        elif topic == LEGACY_REJECTIONS:
            key = sha256(row["message_text"].encode()).hexdigest()
            if key in self.input_ids:
                self.rejections[key].add(
                    (_utc(row["timestamp_in"]), _utc(row["timestamp_failed"]))
                )
        elif topic == LEGACY_TIMESTAMPS:
            stage, status = row["stage"], row["status"]
            detector = stage == DETECTOR and status in {"detected", "filtered_out"}
            filtered = stage in FILTERS and status == "filtered_out"
            if not row["is_active"] and (detector or filtered):
                key = row["logline_id"]
                at = _utc(row["timestamp"])
                first, last, count, processed = self.terminal.get(
                    key, (at, at, 0, False)
                )
                self.terminal[key] = (
                    min(first, at),
                    max(last, at),
                    count + 1,
                    processed or detector,
                )

    def preflight_ready(self) -> bool:
        return self.inputs <= self.historical_receipts

    def counts(self) -> tuple[int, int, int]:
        if self._totals is None:
            received = terminal = events = 0
            for key, receipts in self.receipts.items():
                if key in self.input_ids:
                    received += 1
                    _, _, _, count = self._outcome(key, len(receipts))
                    terminal += count > 0
                    events += count
            self._totals = received, terminal, events
        return self._totals

    def run_ready(self, acknowledged: int) -> bool:
        received, terminal, _ = self.counts()
        return (
            received == terminal == acknowledged
            and len(self.receipts) == acknowledged
            and len(self.inputs) == acknowledged
            and self.inputs.total() == acknowledged
            and self.inputs.keys() == self.receipts.keys()
            and self.inputs.keys() <= self.input_ids
        )

    def _outcome(self, key: str, receipt_count: int):
        parsed = self.parsed.get(key, ())
        rejected = self.rejections.get(key, ())
        if (
            receipt_count != 1
            or len(parsed) > 1
            or len(rejected) > 1
            or (parsed and rejected)
        ):
            return True, (None, None), False, 0
        if rejected:
            _, at = next(iter(rejected))
            return False, (at, at), False, 1
        first, last, count, detector = self.terminal.get(
            next(iter(parsed), None), (None, None, 0, False)
        )
        return False, (first, last), detector, count

    def export(self) -> tuple[pd.DataFrame, int]:
        rows = []
        for key, receipts in self.receipts.items():
            ambiguous, (first, last), detector, count = self._outcome(
                key, len(receipts)
            )
            rows.append(
                (
                    key,
                    min(receipts.values()),
                    len(receipts),
                    ambiguous,
                    first,
                    last,
                    bool(self.rejections.get(key)) and not ambiguous,
                    False,
                    detector,
                    None,
                    count,
                )
            )
        return pd.DataFrame(rows, columns=OUTCOME_COLUMNS), sum(
            len(receipts) for receipts in self.receipts.values()
        )
