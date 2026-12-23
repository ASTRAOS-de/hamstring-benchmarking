import json
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, patch

import pandas as pd
import polars as pl

from src.base.kafka_drain import DrainSnapshot
from src.base.profiles import load_profile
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
        monitor.legacy_kafka = None
        monitor.backlog_samples = []
        monitor.poll_seconds = 1
        monitor.quiet_seconds = 2
        monitor.timeout_seconds = 10
        monitor.idle_seconds = 4
        monitor.outcomes_sql = "SELECT 1"
        monitor.kafka = Mock()
        monitor.kafka.snapshot.return_value = DrainSnapshot({}, (), ())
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
        clock.monotonic.side_effect = [0, 0, 1, 2, 3]
        start = datetime(2026, 1, 1, tzinfo=timezone.utc)
        self.assertTrue(monitor.wait_for_outcomes(start, "example-", 2).settled)
        self.assertEqual(monitor.client.query.call_count, 4)

    @patch("src.test_runner.monitoring.time")
    def test_all_terminal_outcomes_cannot_hide_pending_kafka_work(self, clock):
        monitor = BenchmarkMonitoring.__new__(BenchmarkMonitoring)
        monitor.legacy_kafka = None
        monitor.backlog_samples = []
        monitor.poll_seconds = 1
        monitor.quiet_seconds = 2
        monitor.timeout_seconds = 10
        monitor.idle_seconds = 4
        monitor.outcomes_sql = "SELECT 1"
        monitor.kafka = Mock()
        monitor.kafka.snapshot.return_value = DrainSnapshot(
            {"stage": 1}, ("stage",), ()
        )
        monitor.client = Mock()
        monitor.client.query.return_value.result_rows = [(2, 2, 2, None)]
        clock.monotonic.side_effect = [0, 0, 1, 2, 3, 4]
        start = datetime(2026, 1, 1, tzinfo=timezone.utc)
        observation = monitor.wait_for_outcomes(start, "example-", 2)
        self.assertFalse(observation.settled)
        self.assertEqual(observation.reason, "no_drain_progress")

    @patch("src.test_runner.test_types.base.cast_dgta")
    def test_legacy_and_current_render_the_same_dns_workload(self, cast_dgta):
        cast_dgta.return_value = pl.DataFrame(
            {"query": ["api.example.com", "web.example.org"]}
        )
        with patch(
            "src.test_runner.test_types.base.load_profile",
            return_value=load_profile("heidgaf-v1"),
        ):
            legacy = BenchmarkDatasetGenerator()
        with patch(
            "src.test_runner.test_types.base.load_profile",
            return_value=load_profile("hamstring-current"),
        ):
            modern = BenchmarkDatasetGenerator()
        instant = datetime(2026, 1, 1, tzinfo=timezone.utc)
        with patch(
            "src.test_runner.test_types.base.TimeUtils.now", return_value=instant
        ):
            encoded = legacy.generate_dataset(8)
            jsons = [json.loads(row) for row in modern.generate_dataset(8)]
        self.assertEqual(len(set(legacy.input_ledger()["input_id"])), 8)
        for row, record in zip(encoded, jsons):
            ts, status, client, server, domain, record_type, response, size = (
                row.split()
            )
            self.assertTrue(ts.startswith(record["ts"]))
            self.assertEqual(
                (status, client, server, domain, record_type, int(size[:-1])),
                (
                    record["status_code"],
                    record["src_ip"],
                    record["dns_server_ip"],
                    record["domain_name"],
                    record["record_type"],
                    record["size"],
                ),
            )
            if record["response_ip"]:
                self.assertEqual(response, record["response_ip"][0])

    @patch("src.test_runner.monitoring.time")
    def test_active_kafka_progress_resets_no_progress_deadline(self, clock):
        monitor = BenchmarkMonitoring.__new__(BenchmarkMonitoring)
        monitor.legacy_kafka = None
        monitor.poll_seconds = 1
        monitor.quiet_seconds = 2
        monitor.timeout_seconds = 12
        monitor.idle_seconds = 3
        monitor.outcomes_sql = "SELECT 1"
        monitor.kafka = Mock()
        monitor.kafka.snapshot.side_effect = [
            DrainSnapshot({"topic": 3 - pos}, ("topic",), (("topic", 0, pos, 3),))
            for pos in range(3)
        ] + [DrainSnapshot({"topic": 0}, (), (("topic", 0, 3, 3),))] * 3
        clock.monotonic.side_effect = [0, 0, 2, 4, 6, 7, 8]
        observed = monitor.wait_for_idle()
        self.assertTrue(observed.settled)
        self.assertEqual(observed.reason, "drained")

    @patch("src.test_runner.monitoring.time")
    def test_legacy_monitoring_offset_growth_restarts_the_quiet_window(self, clock):
        monitor = BenchmarkMonitoring.__new__(BenchmarkMonitoring)
        monitor.legacy_kafka = None
        monitor.poll_seconds = 1
        monitor.quiet_seconds = 2
        monitor.timeout_seconds = 12
        monitor.idle_seconds = 3
        monitor.outcomes_sql = "SELECT 1"
        monitor.kafka = Mock()
        topic = "clickhouse_fill_levels"
        monitor.kafka.snapshot.side_effect = [
            DrainSnapshot(
                {topic: end},
                (),
                ((topic, 0, 0, end),),
                unknown_lag_topics=(topic,),
                monitoring_topics_without_commits=(topic,),
            )
            for end in (6, 7, 7, 7)
        ]
        clock.monotonic.side_effect = [0, 0, 1, 2, 3]
        self.assertTrue(monitor.wait_for_idle().settled)
        self.assertEqual(monitor.kafka.snapshot.call_count, 4)

    @patch("src.test_runner.monitoring.time")
    def test_stalled_kafka_blocks_the_next_run(self, clock):
        monitor = BenchmarkMonitoring.__new__(BenchmarkMonitoring)
        monitor.legacy_kafka = None
        monitor.poll_seconds = 1
        monitor.quiet_seconds = 2
        monitor.timeout_seconds = 60
        monitor.idle_seconds = 4
        monitor.outcomes_sql = "SELECT 1"
        monitor.kafka = Mock()
        monitor.kafka.snapshot.return_value = DrainSnapshot(
            {"topic": 3}, ("topic",), (("topic", 0, 0, 3),)
        )
        clock.monotonic.side_effect = [0, 0, 2, 4]
        observed = monitor.wait_for_idle()
        self.assertFalse(observed.settled)
        self.assertEqual(observed.reason, "no_drain_progress")
        self.assertEqual(observed.kafka.pending_topics, ("topic",))

    def test_retention_overtaking_a_consumer_during_the_run_marks_it_incomplete(self):
        monitor = BenchmarkMonitoring.__new__(BenchmarkMonitoring)
        monitor.legacy_kafka = None
        monitor.backlog_samples = []
        monitor.outcomes_sql = "SELECT 1"
        monitor.kafka = Mock()
        monitor.kafka.snapshot.return_value = DrainSnapshot(
            {"topic": 4}, (), (), (("topic", 0, 4),)
        )
        baseline = DrainSnapshot({"topic": 1}, (), (), (("topic", 0, 1),))
        observation = monitor.wait_for_outcomes(
            datetime(2026, 1, 1, tzinfo=timezone.utc), "run-", 5, baseline
        )
        self.assertFalse(observation.settled)
        self.assertEqual(observation.reason, "kafka_offsets_expired_during_run")

    def test_fixed_rate_backlog_and_latency_exclude_warmup_for_the_latency_sample(self):
        start = datetime(2026, 1, 1)
        time = pd.Timestamp(start)
        outcomes = pd.DataFrame(
            {
                "sent_at": [
                    time,
                    time + pd.Timedelta(seconds=2),
                    time + pd.Timedelta(seconds=3),
                ],
                "first_terminal_at": [
                    time + pd.Timedelta(seconds=3),
                    time + pd.Timedelta(seconds=3),
                    pd.NaT,
                ],
                "send_to_first_terminal_us": [3_000_000, 1_000_000, None],
            }
        )
        result = BenchmarkMonitoring._steady_measurement(
            outcomes, start, {"warmup_seconds": 2, "measurement_seconds": 2}
        )
        self.assertEqual(result["opening_backlog"], 1)
        self.assertEqual(result["closing_backlog"], 1)
        self.assertEqual(result["completed_loglines_per_second"], 1)
        self.assertEqual(result["p95_send_to_first_terminal_seconds"], 1)

    def test_burst_recovery_is_censored_when_the_next_burst_starts_first(self):
        start = pd.Timestamp("2026-01-01")
        outcomes = pd.DataFrame(
            {
                "sent_at": [
                    start,
                    start + pd.Timedelta(seconds=1),
                    start + pd.Timedelta(seconds=3),
                ],
                "first_terminal_at": [start + pd.Timedelta(seconds=5)] * 3,
            }
        )
        recovery = BenchmarkMonitoring._burst_recovery(
            outcomes,
            start,
            start + pd.Timedelta(seconds=6),
            {"burst_intervals": [1, 3], "interval_lengths_in_seconds": [1, 1, 1, 1, 1]},
        )
        self.assertTrue(pd.isna(recovery.at[0, "seconds_to_baseline"]))
        self.assertEqual(
            recovery.at[0, "observed_through"], start + pd.Timedelta(seconds=3)
        )
        self.assertEqual(recovery.at[1, "seconds_to_baseline"], 1)
