import json
from hashlib import sha256
from unittest import TestCase
from unittest.mock import Mock, call, patch

import pandas as pd
from confluent_kafka import KafkaError, KafkaException

from src.base.kafka_drain import DrainSnapshot
from src.base.profiles import (
    LEGACY_OUTCOME_TOPICS,
    LEGACY_PARSED,
    LEGACY_RECEIPTS,
    LEGACY_REJECTIONS,
    LEGACY_TIMESTAMPS,
)
from src.test_runner.legacy_kafka import LegacyEvidenceError, LegacyKafkaOutcomes
from src.test_runner.monitoring import BenchmarkMonitoring

INPUT = "pipeline-logserver_in"
WIRE = b"2026-01-01T10:00:00.001200Z NOERROR 192.0.2.1 192.0.2.2 example.com A 192.0.2.3 60b"
RECEIPT_TIME = "2026-01-01T10:00:00.002000"
PARSED = {
    "logline_id": "parsed",
    "timestamp": "2026-01-01T11:00:00.0012+01:00",
    "status_code": "NOERROR",
    "client_ip": "192.0.2.1",
    "record_type": "A",
    "additional_fields": json.dumps(
        {
            "dns_server_ip": "192.0.2.2",
            "domain_name": "example.com",
            "response_ip": "192.0.2.3",
            "size": "60b",
        }
    ),
}


def record(topic, offset, value):
    return Mock(
        topic=lambda: topic,
        partition=lambda: 0,
        offset=lambda: offset,
        error=lambda: None,
        value=lambda: value if isinstance(value, bytes) else json.dumps(value).encode(),
    )


def snapshot(ranges):
    return DrainSnapshot(
        {},
        (),
        (),
        legacy_evidence_ranges=tuple(
            (topic, 0, *ranges.get(topic, (0, 0)))
            for topic in {INPUT} | LEGACY_OUTCOME_TOPICS
        ),
    )


def receipt(wire=WIRE, message_id="received"):
    return {
        "message_text": wire.decode(),
        "timestamp_in": RECEIPT_TIME,
        "message_id": message_id,
    }


class LegacyKafkaTest(TestCase):
    def setUp(self):
        with patch("src.test_runner.legacy_kafka.Consumer"):
            self.evidence = LegacyKafkaOutcomes(INPUT)

    def test_preflight_covers_retained_inputs_without_a_committed_offset(self):
        self.evidence.consumer.consume.return_value = [record(INPUT, 0, WIRE)]
        self.assertTrue(self.evidence.read(snapshot({INPUT: (0, 1)}), 1))
        self.assertFalse(self.evidence.preflight_ready())
        self.evidence.consumer.consume.return_value = [
            record(LEGACY_RECEIPTS, 0, receipt())
        ]
        baseline = snapshot({INPUT: (0, 1), LEGACY_RECEIPTS: (0, 1)})
        self.assertTrue(self.evidence.read(baseline, 1))
        self.assertTrue(self.evidence.preflight_ready())
        self.evidence.begin_run(baseline, pd.DataFrame({"input_id": []}))
        self.assertEqual(self.evidence.positions[INPUT, 0], 1)
        self.assertEqual(self.evidence.positions[LEGACY_RECEIPTS, 0], 1)
        self.evidence.consumer.commit.assert_not_called()
        self.evidence.consumer.subscribe.assert_not_called()

    def test_reconciles_out_of_order_terminal_events_and_rejections_from_kafka(self):
        rejected = b"input rejected by collector"
        ids = [sha256(wire).hexdigest() for wire in (WIRE, rejected)]
        baseline = snapshot({INPUT: (0, 10), LEGACY_RECEIPTS: (0, 10)})
        self.evidence.begin_run(baseline, pd.DataFrame({"input_id": ids}))
        self.evidence.consumer.consume.return_value = [
            record(INPUT, 10, WIRE),
            record(INPUT, 11, rejected),
            record(
                LEGACY_TIMESTAMPS,
                0,
                {
                    "logline_id": "parsed",
                    "stage": "data_analysis.detector",
                    "status": "detected",
                    "is_active": False,
                    "timestamp": "2026-01-01T10:00:00.008000Z",
                },
            ),
            record(
                LEGACY_TIMESTAMPS,
                1,
                {
                    "logline_id": "parsed",
                    "stage": "data_inspection.inspector",
                    "status": "filtered_out",
                    "is_active": False,
                    "timestamp": "2026-01-01T10:00:00.005000Z",
                },
            ),
            record(LEGACY_RECEIPTS, 10, receipt()),
            record(LEGACY_RECEIPTS, 11, receipt(rejected, "rejected")),
            record(LEGACY_PARSED, 0, PARSED),
            record(
                LEGACY_REJECTIONS,
                0,
                {
                    "message_text": rejected.decode(),
                    "timestamp_in": RECEIPT_TIME,
                    "timestamp_failed": "2026-01-01T10:00:00.009000Z",
                },
            ),
            record(INPUT, 12, b"next offset sample"),
        ]
        ends = snapshot(
            {
                INPUT: (0, 12),
                LEGACY_RECEIPTS: (0, 12),
                LEGACY_TIMESTAMPS: (0, 2),
                LEGACY_PARSED: (0, 1),
                LEGACY_REJECTIONS: (0, 1),
            }
        )
        self.assertTrue(self.evidence.read(ends, 1))
        self.assertTrue(self.evidence.run_ready(2))
        outcomes, received = self.evidence.export()
        self.assertEqual(received, 2)
        parsed, failed = outcomes.set_index("input_id").loc[ids].to_dict("records")
        self.assertEqual(parsed["first_terminal_at"].microsecond, 5000)
        self.assertEqual(parsed["last_terminal_at"].microsecond, 8000)
        self.assertTrue(parsed["detector_processed"])
        self.assertTrue(failed["rejected"])
        self.assertEqual(self.evidence.counts(), (2, 2, 3))

        self.evidence._record(
            LEGACY_PARSED, json.dumps({**PARSED, "logline_id": "duplicate"}).encode()
        )
        self.assertFalse(self.evidence.run_ready(2))
        self.assertEqual(self.evidence.counts(), (2, 1, 1))

    def test_fails_when_retention_overtakes_unread_evidence(self):
        self.evidence.begin_run(snapshot({}), pd.DataFrame({"input_id": []}))
        with self.assertRaisesRegex(LegacyEvidenceError, "no longer retained"):
            self.evidence.read(snapshot({LEGACY_TIMESTAMPS: (1, 2)}), 1)

    @patch("src.test_runner.monitoring.time")
    def test_reads_evidence_during_unstable_commits_but_waits_for_stable_offsets(
        self, clock
    ):
        monitor = BenchmarkMonitoring.__new__(BenchmarkMonitoring)
        monitor.legacy_kafka = Mock(positions={})
        monitor.legacy_kafka.read.return_value = True
        monitor.legacy_kafka.preflight_ready.return_value = True
        monitor.kafka = Mock()
        monitor.kafka.snapshot.side_effect = [
            KafkaException(KafkaError(KafkaError.UNSTABLE_OFFSET_COMMIT)),
            snapshot({}),
            snapshot({}),
            snapshot({}),
        ]
        monitor.outcomes_sql = None
        monitor.poll_seconds = monitor.quiet_seconds = 1
        monitor.idle_seconds = 3
        monitor.timeout_seconds = 6
        clock.monotonic.side_effect = [0, 0, 0, 1, 1, 2, 2]
        self.assertTrue(monitor.wait_for_idle().settled)
        self.assertEqual(monitor.legacy_kafka.read.call_count, 3)
        self.assertEqual(
            monitor.kafka.snapshot.call_args_list,
            [call(), call(verify_tail=False), call(), call()],
        )
