"""Read Kafka consumer progress without joining or committing consumer groups."""

import time
from dataclasses import dataclass
from uuid import uuid4

from confluent_kafka import (
    Consumer,
    ConsumerGroupTopicPartitions,
    IsolationLevel,
    KafkaError,
    KafkaException,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient, OffsetSpec

from src.base.kafka_handler import kafka_bootstrap_servers
from src.base.profiles import BenchmarkProfile

REQUEST_SECONDS = 10
TAIL_SECONDS = 2
MONITORING_INPUT_TOPIC = "clickhouse_server_logs"
DRAIN_LAG_TOLERANCE = 20 # tolerate small residual that won't clear


@dataclass(frozen=True)
class DrainSnapshot:
    raw_lag: dict[str, int]
    pending_topics: tuple[str, ...]
    offsets: tuple[tuple[str, int, int, int], ...]
    expired_offsets: tuple[tuple[str, int, int], ...] = ()

    @property
    def drained(self) -> bool:
        return not self.pending_topics


class KafkaDrain:
    def __init__(self, profile: BenchmarkProfile, tail_seconds: float = TAIL_SECONDS):
        self.profile = profile
        self.tail_seconds = tail_seconds
        config = {
            "bootstrap.servers": kafka_bootstrap_servers(),
            "socket.timeout.ms": 10000,
        }
        self.admin = AdminClient(config)
        self.reader = Consumer(
            {
                **config,
                "group.id": f"hamstring-benchmark-tail-{uuid4().hex}",
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
                "allow.auto.create.topics": False,
                "auto.offset.reset": "error",
                "isolation.level": "read_committed",
                "enable.partition.eof": True,
                "fetch.max.bytes": 2 * 1024 * 1024,
                "max.partition.fetch.bytes": 32768,
            }
        )

    def close(self):
        self.reader.close()

    def _active_owners(self, expected: dict[str, str]) -> dict[tuple[str, int], str]:
        listings = self.admin.list_consumer_groups(
            request_timeout=REQUEST_SECONDS
        ).result()
        if listings.errors:
            raise KafkaException(listings.errors[0])
        groups = [
            group.group_id
            for group in listings.valid
            if any(
                group.group_id == base or group.group_id.startswith(base + ".")
                for base in self.profile.consumer_topics
            )
        ]
        if not groups:
            return {}
        descriptions = self.admin.describe_consumer_groups(
            groups, request_timeout=REQUEST_SECONDS
        )
        owners = {}
        ambiguous = set()
        for group, future in descriptions.items():
            for member in future.result().members:
                if member.assignment is None:
                    continue
                for partition in member.assignment.topic_partitions:
                    base = expected.get(partition.topic)
                    if base is None or (
                        group != base and not group.startswith(base + ".")
                    ):
                        continue
                    key = (partition.topic, partition.partition)
                    if key in owners and owners[key] != group:
                        ambiguous.add(key)
                    owners[key] = group
        # Any duplicate active consumer group for one stage makes its drain unverifiable.
        for key in ambiguous:
            owners.pop(key)
        return owners

    def _committed_offsets(
        self, owners: dict[tuple[str, int], str]
    ) -> dict[tuple[str, int], int]:
        assignments = {}
        for (topic, partition), group in owners.items():
            assignments.setdefault(group, []).append(TopicPartition(topic, partition))
        futures = {
            group: self.admin.list_consumer_group_offsets(
                [ConsumerGroupTopicPartitions(group, partitions)],
                require_stable=True,
                request_timeout=REQUEST_SECONDS,
            )[group]
            for group, partitions in assignments.items()
        }
        offsets = {}
        for future in futures.values():
            for partition in future.result().topic_partitions:
                if partition.error:
                    raise KafkaException(partition.error)
                offsets[(partition.topic, partition.partition)] = partition.offset
        return offsets

    def snapshot(self) -> DrainSnapshot:
        metadata = self.admin.list_topics(timeout=REQUEST_SECONDS).topics
        expected = {}
        for topic in metadata:
            group = self.profile.consumer_for_topic(topic)
            if group is not None:
                expected[topic] = group
        pending = set()
        if self.profile.input_topic not in expected:
            pending.add(self.profile.input_topic)
        for topic in expected:
            if metadata[topic].error is not None:
                raise KafkaException(metadata[topic].error)
        partitions = [
            TopicPartition(topic, partition)
            for topic in expected
            for partition in metadata[topic].partitions
        ]
        if not partitions:
            return DrainSnapshot({}, tuple(sorted(pending)), ())
        owners = self._active_owners(expected)
        committed = self._committed_offsets(owners)
        latest = self.admin.list_offsets(
            {part: OffsetSpec.latest() for part in partitions},
            request_timeout=REQUEST_SECONDS,
        )
        earliest = self.admin.list_offsets(
            {part: OffsetSpec.earliest() for part in partitions},
            request_timeout=REQUEST_SECONDS,
        )

        targets = {}
        lag = {}
        position = []
        expired = []
        for part, future in latest.items():
            topic, number = part.topic, part.partition
            end = future.result().offset
            key = (topic, number)
            offset = committed.get(key, -1)
            floor = earliest[part].result().offset
            if 0 <= offset < floor:
                expired.append((topic, number, floor - offset))
            start = max(offset, floor)
            position.append((topic, number, start, end))
            effective = max(offset, floor) if offset >= 0 else floor
            lag[topic] = lag.get(topic, 0) + max(0, end - effective)
            residual = end - start
            if key not in owners:
                if residual > DRAIN_LAG_TOLERANCE:
                    pending.add(topic)
            elif start > end:
                pending.add(topic)
            elif end > start:
                targets[key] = (start, end)
        # Only probe targets where residual exceeds tolerance
        targets = {key: val for key, val in targets.items() if (val[1] - val[0]) > DRAIN_LAG_TOLERANCE}
        if targets:
            stable = self.admin.list_offsets(
                {TopicPartition(*key): OffsetSpec.latest() for key in targets},
                isolation_level=IsolationLevel.READ_COMMITTED,
                request_timeout=REQUEST_SECONDS,
            )
            for part, future in stable.items():
                key = (part.topic, part.partition)
                if future.result().offset < targets[key][1]:
                    pending.add(part.topic)
                    del targets[key]
            pending.update(self._unread_topics(targets))
        return DrainSnapshot(
            lag, tuple(sorted(pending)), tuple(sorted(position)), tuple(sorted(expired))
        )

    def _unread_topics(
        self, targets: dict[tuple[str, int], tuple[int, int]]
    ) -> set[str]:
        """Check real records at a committed offset. Raw lag can include Kafka transaction markers."""
        if not targets:
            return set()
        unchecked = set(targets)
        pending = set()
        deadline = time.monotonic() + self.tail_seconds
        self.reader.assign(
            [TopicPartition(*key, start) for key, (start, _) in targets.items()]
        )
        try:
            while unchecked and (remaining := deadline - time.monotonic()) > 0:
                message = self.reader.poll(remaining)
                if message is None:
                    break
                key = (message.topic(), message.partition())
                if key not in unchecked:
                    continue
                if message.error() is None:
                    if message.offset() < targets[key][1]:
                        pending.add(key[0])
                    unchecked.remove(key)
                elif message.error().code() == KafkaError._PARTITION_EOF:
                    if message.offset() >= targets[key][1]:
                        unchecked.remove(key)
                elif message.error().code() == KafkaError._AUTO_OFFSET_RESET:
                    # The retention floor moved between the offset lookup and fetch.
                    pending.add(key[0])
                    unchecked.remove(key)
                else:
                    raise KafkaException(message.error())
                self.reader.pause([TopicPartition(*key)])
        finally:
            self.reader.unassign()
        return pending
