from unittest import TestCase
from unittest.mock import Mock

from confluent_kafka import KafkaError

from src.base.kafka_drain import KafkaDrain


class KafkaDrainTest(TestCase):
    def test_transaction_markers_do_not_count_as_unread_records(self):
        probe = KafkaDrain.__new__(KafkaDrain)
        probe.tail_seconds = 2
        probe.reader = Mock()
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
        probe = KafkaDrain.__new__(KafkaDrain)
        probe.tail_seconds = 2
        probe.reader = Mock()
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
