from unittest import TestCase
from unittest.mock import Mock, patch

from confluent_kafka import KafkaError, TopicPartition

from src.base.kafka_drain import KafkaDrain
from src.base.profiles import load_profile


class KafkaDrainTest(TestCase):
    def make_probe(self, profile="hamstring-current"):
        with (
            patch("src.base.kafka_drain.AdminClient"),
            patch("src.base.kafka_drain.Consumer"),
        ):
            return KafkaDrain(load_profile(profile))

    def test_only_drain_snapshots_require_stable_group_offsets(self):
        probe = self.make_probe()
        topic, group = probe.profile.input_topic, probe.profile.input_group
        probe.admin.list_topics.return_value.topics = {
            topic: Mock(error=None, partitions={0: None})
        }
        probe.admin.list_offsets.return_value = {
            TopicPartition(topic, 0): Mock(result=Mock(return_value=Mock(offset=7)))
        }
        probe.admin.list_consumer_group_offsets.return_value = {
            group: Mock(
                result=Mock(
                    return_value=Mock(topic_partitions=[TopicPartition(topic, 0, 7)])
                )
            )
        }
        with patch.object(probe, "_active_owners", return_value={(topic, 0): group}):
            probe.snapshot(verify_tail=False)
            probe.snapshot()
        self.assertEqual(
            [
                call.kwargs["require_stable"]
                for call in probe.admin.list_consumer_group_offsets.call_args_list
            ],
            [False, True],
        )

    def test_only_assigned_legacy_monitoring_can_drain_without_a_commit(self):
        topic = "clickhouse_fill_levels"
        partition = TopicPartition(topic, 0)
        for profile, assigned, offset, pending in (
            ("heidgaf-v1", True, -1, False),
            ("heidgaf-v1", False, -1, True),
            ("heidgaf-v1", True, 2, True),
            ("hamstring-current", True, -1, True),
        ):
            with self.subTest(profile=profile, assigned=assigned, offset=offset):
                probe = self.make_probe(profile)
                input_topic = probe.profile.input_topic
                input_partition = TopicPartition(input_topic, 0)
                probe.admin.list_topics.return_value.topics = {
                    name: Mock(error=None, partitions={0: None})
                    for name in (input_topic, topic)
                }
                at_zero = Mock(result=Mock(return_value=Mock(offset=0)))
                probe.admin.list_offsets.side_effect = [
                    {
                        partition: Mock(result=Mock(return_value=Mock(offset=6))),
                        input_partition: at_zero,
                    },
                    {partition: at_zero, input_partition: at_zero},
                ]
                owners = {(input_topic, 0): probe.profile.input_group}
                committed = {(input_topic, 0): 0}
                if assigned:
                    owners[topic, 0] = "monitoring_agent"
                    committed[topic, 0] = offset
                with (
                    patch.object(probe, "_active_owners", return_value=owners),
                    patch.object(probe, "_committed_offsets", return_value=committed),
                ):
                    snapshot = probe.snapshot(verify_tail=False)
                self.assertEqual(snapshot.pending_topics, (topic,) if pending else ())
                if not pending:
                    self.assertEqual(snapshot.raw_lag[topic], 6)
                    self.assertEqual(snapshot.unknown_lag_topics, (topic,))
                    self.assertEqual(
                        snapshot.monitoring_topics_without_commits, (topic,)
                    )

    def test_legacy_logserver_lag_is_unknown_without_a_committed_offset(self):
        probe = self.make_probe("heidgaf-v1")
        topic, group = probe.profile.input_topic, probe.profile.input_group
        partition = TopicPartition(topic, 0)
        probe.admin.list_topics.return_value.topics = {
            topic: Mock(error=None, partitions={0: None})
        }
        probe.admin.list_offsets.side_effect = [
            {partition: Mock(result=Mock(return_value=Mock(offset=15330)))},
            {partition: Mock(result=Mock(return_value=Mock(offset=0)))},
        ]
        with (
            patch.object(probe, "_active_owners", return_value={(topic, 0): group}),
            patch.object(probe, "_committed_offsets", return_value={(topic, 0): -1}),
        ):
            snapshot = probe.snapshot(verify_tail=False)
        self.assertEqual(snapshot.unknown_lag_topics, (topic,))
        self.assertEqual(snapshot.pending_topics, ())
        self.assertEqual(snapshot.legacy_evidence_ranges, ((topic, 0, 0, 15330),))

    def test_transaction_markers_do_not_count_as_unread_records(self):
        probe = self.make_probe()
        probe.reader.poll.side_effect = [
            Mock(
                topic=lambda: "markers",
                partition=lambda: 0,
                offset=lambda: 9,
                error=lambda: KafkaError(KafkaError._PARTITION_EOF),
            ),
            Mock(
                topic=lambda: "data",
                partition=lambda: 0,
                offset=lambda: 8,
                error=lambda: None,
            ),
        ]
        self.assertEqual(
            probe._unread_topics({("markers", 0): (8, 9), ("data", 0): (8, 9)}),
            {"data"},
        )
        probe.reader.unassign.assert_called_once()
        probe.reader.commit.assert_not_called()

    def test_end_of_read_committed_data_before_log_end_is_still_pending(self):
        probe = self.make_probe()
        probe.reader.poll.side_effect = [
            Mock(
                topic=lambda: "transaction",
                partition=lambda: 0,
                offset=lambda: 8,
                error=lambda: KafkaError(KafkaError._PARTITION_EOF),
            ),
            None,
        ]
        self.assertEqual(
            probe._unread_topics({("transaction", 0): (8, 10)}), {"transaction"}
        )

    def test_slow_marker_fetch_is_kept_alive_and_cached_across_snapshots(self):
        probe = self.make_probe()
        probe.reader.poll.side_effect = [
            None,
            Mock(
                topic=lambda: "markers",
                partition=lambda: 0,
                offset=lambda: 9,
                error=lambda: KafkaError(KafkaError._PARTITION_EOF),
            ),
        ]
        target = {("markers", 0): (8, 9)}
        self.assertEqual(probe._unread_topics(target), {"markers"})
        self.assertEqual(probe._unread_topics(target), set())
        self.assertEqual(probe._unread_topics(target), set())
        probe.reader.assign.assert_called_once()
        self.assertEqual(probe.reader.poll.call_count, 2)

    def test_marker_proof_does_not_cover_a_new_unread_record(self):
        probe = self.make_probe()
        probe.reader.poll.side_effect = [
            Mock(
                topic=lambda: "stage",
                partition=lambda: 0,
                offset=lambda: 9,
                error=lambda: KafkaError(KafkaError._PARTITION_EOF),
            ),
            Mock(
                topic=lambda: "stage",
                partition=lambda: 0,
                offset=lambda: 9,
                error=lambda: None,
            ),
        ]
        self.assertEqual(probe._unread_topics({("stage", 0): (8, 9)}), set())
        self.assertEqual(probe._unread_topics({("stage", 0): (8, 10)}), {"stage"})
        self.assertEqual(probe.reader.resume.call_count, 2)
