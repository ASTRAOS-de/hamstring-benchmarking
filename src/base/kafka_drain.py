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
from src.base.profiles import LEGACY_OUTCOME_TOPICS, BenchmarkProfile

REQUEST_SECONDS = 10
TAIL_SECONDS = 2


@dataclass(frozen=True)
class DrainSnapshot:
    raw_lag: dict[str, int]
    pending_topics: tuple[str, ...]
    offsets: tuple[tuple[str, int, int, int], ...]
    expired_offsets: tuple[tuple[str, int, int], ...] = ()
    unknown_lag_topics: tuple[str, ...] = ()
    monitoring_topics_without_commits: tuple[str, ...] = ()
    legacy_evidence_ranges: tuple[tuple[str, int, int, int], ...] = ()

    @property
    def drained(self) -> bool:
        return not self.pending_topics


class KafkaDrain:
    def __init__(self, profile: BenchmarkProfile, tail_seconds: float = TAIL_SECONDS):
        self.profile = profile
        self.tail_seconds = tail_seconds
        self._tail_ranges: dict[tuple[str, int], tuple[int, int]] = {}
        self._tail_has_data: dict[tuple[str, int], bool] = {}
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
                "fetch.wait.max.ms": 100,
                "fetch.max.bytes": 2 * 1024 * 1024,
                "max.partition.fetch.bytes": 32768,
            }
        )

    def close(self):
        self.reader.close()

    def _active_owners(
        self, expected: dict[str, str], timeout: float
    ) -> dict[tuple[str, int], str]:
        listings = self.admin.list_consumer_groups(request_timeout=timeout).result()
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
            groups, request_timeout=timeout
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
        self,
        owners: dict[tuple[str, int], str],
        timeout: float,
        *,
        require_stable: bool,
    ) -> dict[tuple[str, int], int]:
        assignments = {}
        for (topic, partition), group in owners.items():
            assignments.setdefault(group, []).append(TopicPartition(topic, partition))
        futures = {
            group: self.admin.list_consumer_group_offsets(
                [ConsumerGroupTopicPartitions(group, partitions)],
                require_stable=require_stable,
                request_timeout=timeout,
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

    def snapshot(
        self, *, verify_tail: bool = True, timeout: float = REQUEST_SECONDS
    ) -> DrainSnapshot:
        """Fetch offsets, optionally resolving Kafka transaction markers for drain checks."""
        metadata = self.admin.list_topics(timeout=timeout).topics
        expected = {}
        for topic in metadata:
            group = self.profile.consumer_for_topic(topic)
            if group is not None:
                expected[topic] = group
        pending = {self.profile.input_topic} - expected.keys()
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
        owners = self._active_owners(expected, timeout)
        # During load, use the last committed offsets even when a newer commit is in flight.
        committed = self._committed_offsets(owners, timeout, require_stable=verify_tail)
        latest = self.admin.list_offsets(
            {part: OffsetSpec.latest() for part in partitions},
            request_timeout=timeout,
        )
        earliest = self.admin.list_offsets(
            {part: OffsetSpec.earliest() for part in partitions},
            request_timeout=timeout,
        )

        targets = {}
        lag = {}
        position = []
        expired = []
        unknown = set()
        monitoring_without_commits = set()
        legacy_evidence = []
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
            if start > end or (
                end > floor and (key not in committed or 0 <= offset < floor)
            ):
                unknown.add(topic)
            legacy_monitoring = (
                self.profile.legacy and expected[topic] == "monitoring_agent"
            )
            legacy_input = self.profile.legacy and topic == self.profile.input_topic
            if self.profile.legacy and (legacy_input or topic in LEGACY_OUTCOME_TOPICS):
                legacy_evidence.append((topic, number, floor, end))
            if legacy_input and offset < 0:
                unknown.add(topic)
            if key not in owners:
                if (
                    end > start
                    or topic == self.profile.input_topic
                    or legacy_monitoring
                ):
                    pending.add(topic)
            elif legacy_monitoring and offset < 0:
                # heiDGAF's monitoring consumer does not commit offsets.
                monitoring_without_commits.add(topic)
                unknown.add(topic)
            elif start > end:
                pending.add(topic)
            # The runner verifies uncommitted legacy intake against Kafka receipts.
            elif end > start and not (legacy_input and offset < 0):
                targets[key] = (start, end)
        if verify_tail and targets:
            stable = self.admin.list_offsets(
                {TopicPartition(*key): OffsetSpec.latest() for key in targets},
                isolation_level=IsolationLevel.READ_COMMITTED,
                request_timeout=timeout,
            )
            for part, future in stable.items():
                key = (part.topic, part.partition)
                if future.result().offset < targets[key][1]:
                    pending.add(part.topic)
                    del targets[key]
        if verify_tail:
            pending.update(self._unread_topics(targets))
        else:
            pending.update(topic for topic, _ in targets)
        return DrainSnapshot(
            lag,
            tuple(sorted(pending)),
            tuple(sorted(position)),
            tuple(sorted(expired)),
            tuple(sorted(unknown)),
            tuple(sorted(monitoring_without_commits)),
            tuple(sorted(legacy_evidence)),
        )

    def _unread_topics(
        self, targets: dict[tuple[str, int], tuple[int, int]]
    ) -> set[str]:
        """Keep read-committed fetches alive across snapshots until each tail is verified."""
        if targets != self._tail_ranges:
            self._tail_has_data = {
                key: has_data
                for key, has_data in self._tail_has_data.items()
                if targets.get(key) == self._tail_ranges[key]
            }
            self.reader.unassign()
            self._tail_ranges = targets.copy()
            unchecked = targets.keys() - self._tail_has_data.keys()
            if unchecked:
                assignments = [
                    TopicPartition(*key, targets[key][0]) for key in unchecked
                ]
                self.reader.assign(assignments)
                # librdkafka can retain pause state when a partition is reassigned.
                self.reader.resume(assignments)

        unchecked = targets.keys() - self._tail_has_data.keys()
        retry = False
        deadline = time.monotonic() + self.tail_seconds
        while unchecked and (remaining := deadline - time.monotonic()) > 0:
            message = self.reader.poll(remaining)
            if message is None:
                break
            key = (message.topic(), message.partition())
            if key not in unchecked:
                continue
            start, end = targets[key]
            error = message.error()
            if error is None:
                if message.offset() < start:
                    continue
                self._tail_has_data[key] = message.offset() < end
            elif error.code() == KafkaError._PARTITION_EOF:
                if message.offset() < end:
                    continue
                self._tail_has_data[key] = False
            elif error.code() == KafkaError._AUTO_OFFSET_RESET:
                # The retention floor may have moved during the fetch. Read fresh offsets next time.
                retry = True
            else:
                raise KafkaException(error)
            self.reader.pause([TopicPartition(*key)])
            unchecked.remove(key)

        pending = {key[0] for key in targets if self._tail_has_data.get(key, True)}
        if retry:
            self.reader.unassign()
            self._tail_ranges.clear()
            self._tail_has_data.clear()
        return pending
