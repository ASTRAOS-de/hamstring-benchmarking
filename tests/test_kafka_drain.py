from unittest import TestCase
from unittest.mock import Mock, patch

from confluent_kafka import KafkaError

from src.base.kafka_drain import KafkaDrain
from src.base.profiles import load_profile


class KafkaDrainTest(TestCase):
    def make_probe(self):
        with (
            patch("src.base.kafka_drain.AdminClient"),
            patch("src.base.kafka_drain.Consumer"),
        ):
            return KafkaDrain(load_profile("hamstring-current"))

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
