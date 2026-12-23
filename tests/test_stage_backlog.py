from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from unittest import TestCase
from unittest.mock import Mock

import pandas as pd

from src.base.kafka_drain import DrainSnapshot
from src.base.profiles import load_profile
from src.test_runner.backlog import LAG, export_stage_backlog
from src.test_runner.monitoring import BenchmarkMonitoring, Observation


class StageBacklogTest(TestCase):
    def test_load_sampler_uses_offset_queries_without_tail_probes(self):
        monitor = BenchmarkMonitoring.__new__(BenchmarkMonitoring)
        monitor.backlog_samples = []
        monitor.poll_seconds = 30
        sampled = Event()
        snapshot = DrainSnapshot({"pipeline-prefilter_to_inspector-dga": 5}, (), ())

        def capture(**kwargs):
            sampled.set()
            return snapshot

        monitor.kafka = Mock()
        monitor.kafka.snapshot.side_effect = capture
        idle = Observation(datetime.now(timezone.utc), True, "drained", snapshot)
        with monitor.sample_load_backlog(idle):
            self.assertTrue(sampled.wait(2))
        monitor.kafka.snapshot.assert_called_once_with(verify_tail=False, timeout=1)
        self.assertEqual(
            [phase for _, phase, _ in monitor.backlog_samples], ["preflight", "load"]
        )

    def test_summary_separates_growth_during_load_from_the_drain(self):
        start = datetime(2026, 1, 1, tzinfo=timezone.utc)
        dga = "pipeline-prefilter_to_inspector-dga"
        dns = "pipeline-prefilter_to_inspector-dns"
        samples = [
            (
                start - timedelta(seconds=1),
                "preflight",
                DrainSnapshot({dga: 0, dns: 0}, (), ()),
            ),
            (
                start + timedelta(seconds=2),
                "load",
                DrainSnapshot({dga: 4, dns: 1}, (), ()),
            ),
            (start + timedelta(seconds=4), "load", None),
            (
                start + timedelta(seconds=6),
                "load",
                DrainSnapshot({dga: 10, dns: 2}, (), ()),
            ),
            (
                start + timedelta(seconds=8),
                "drain",
                DrainSnapshot({dga: 15, dns: 2}, (), (), (), (dga,)),
            ),
            (
                start + timedelta(seconds=10),
                "drain",
                DrainSnapshot({dga: 1, dns: 0}, (), ()),
            ),
        ]
        with TemporaryDirectory() as output:
            directory = Path(output)
            (stage,) = export_stage_backlog(
                directory,
                replace(
                    load_profile("hamstring-current"),
                    consumer_topics={"data_inspection": [dga, dns]},
                ),
                samples,
                start,
                start + timedelta(seconds=7),
                {"warmup_seconds": 2, "measurement_seconds": 5},
            )
            stage_samples = pd.read_csv(directory / "kafka_stage_backlog.csv")
        self.assertEqual(stage["stage"], "data_inspection")
        self.assertEqual(stage["start"], 0)
        self.assertEqual(stage["peak"], 12)
        self.assertEqual(stage["send_end"], 12)
        self.assertEqual(stage["cutoff"], 1)
        self.assertEqual(stage["measurement_growth"], 7)
        self.assertEqual(stage["measurement_samples"], 2)
        self.assertTrue(pd.isna(stage_samples.loc[2, LAG]))
        self.assertTrue(pd.isna(stage_samples.loc[4, LAG]))
