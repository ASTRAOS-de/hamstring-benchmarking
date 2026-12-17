import json
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, patch

import pandas as pd
import polars as pl

from src.test_runner.monitoring import BenchmarkMonitoring
from src.test_runner.test_types.base import BenchmarkDatasetGenerator
from src.test_runner.test_types.extended import scheduled_messages


class CurrentHamstringTest(TestCase):
    @patch("src.test_runner.test_types.base.cast_dgta")
    def test_dns_json_keeps_random_workload_repeatable_and_ids_distinct(
        self, cast_dgta
    ):
        cast_dgta.return_value = pl.DataFrame(
            {"query": ["api.example.com", "web.example.org", "invalid.-domain.com"]}
        )
        first = BenchmarkDatasetGenerator()
        second = BenchmarkDatasetGenerator()
        self.assertNotIn("invalid.-domain.com", first.domains)
        record = json.loads(first.generate_random_logline(["NXDOMAIN"], ["AAAA"]))
        repeated = json.loads(second.generate_random_logline(["NXDOMAIN"], ["AAAA"]))
        self.assertTrue(record["uid"].startswith(first.input_prefix))
        self.assertNotEqual(record.pop("uid"), repeated.pop("uid"))
        record.pop("ts")
        repeated.pop("ts")
        self.assertEqual(record, repeated)
        self.assertEqual(record["status_code_id"], 3)
        self.assertEqual(record["response_ip"], [])
        self.assertIsInstance(record["size"], int)

    @patch("src.test_runner.test_types.extended.time")
    def test_pacing_subtracts_producer_time(self, clock):
        current = 0.0

        def advance(seconds):
            nonlocal current
            current += seconds

        clock.monotonic.side_effect = lambda: current
        clock.sleep.side_effect = advance
        sent = []
        for _ in scheduled_messages(10, 0.3):
            sent.append(current)
            advance(0.06)

        self.assertEqual(sent, [0.0, 0.1, 0.2])
        self.assertAlmostEqual(current, 0.3)

    def test_totals_and_buckets_count_inputs_even_when_timestamps_match(self):
        times = pd.to_datetime(
            pd.Series(
                [
                    "2026-01-01T12:00:00",
                    "2026-01-01T12:00:00",
                    None,
                    "2026-01-01T12:00:01",
                ]
            )
        )
        with TemporaryDirectory() as output:
            path = Path(output)
            BenchmarkMonitoring._export_throughput(
                path, "processed", times, "timestamp"
            )
            totals = pd.read_csv(path / "entering_processed/processed_total.csv")
            counts = pd.read_csv(path / "entering_processed/processed_per_second.csv")
        self.assertEqual(totals["cumulative_count"].tolist(), [1, 2, 3])
        self.assertEqual(counts["count"].tolist(), [2, 1])

    @patch("src.test_runner.monitoring.time")
    def test_terminal_telemetry_must_settle_after_late_branch_event(self, clock):
        monitor = BenchmarkMonitoring.__new__(BenchmarkMonitoring)
        monitor.poll_seconds = 1
        monitor.quiet_seconds = 2
        monitor.timeout_seconds = 10
        monitor.client = Mock()
        monitor.client.query.side_effect = [
            Mock(result_rows=[counts])
            for counts in (
                (2, 2, 2, None),
                (2, 2, 3, None),
                (2, 2, 3, None),
                (2, 2, 3, None),
            )
        ]
        clock.monotonic.side_effect = [0, 0, 0, 1, 2, 3]
        start = datetime(2026, 1, 1, tzinfo=timezone.utc)
        self.assertTrue(monitor.wait_for_outcomes(start, "example-", 2).settled)
        self.assertEqual(monitor.client.query.call_count, 4)
