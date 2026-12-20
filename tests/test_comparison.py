import csv
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

import yaml

from src.controller.benchmark_controller import BenchmarkController


POLICY = {
    "rates": [5, 10],
    "repetitions": 2,
    "warmup_seconds": 10,
    "measurement_seconds": 30,
    "min_offered_fraction": 0.99,
    "max_backlog_growth": 0,
    "p95_slo_seconds": None,
    "burst": {
        "normal_rate": {"data_rate": 5, "interval_length": 10},
        "burst_rate": {"data_rate": 50, "interval_length": 2},
        "number_of_repetitions": 1,
    },
}


class ComparisonSuiteTest(TestCase):
    def test_comparison_requires_every_repetition_to_pass(self):
        controller = BenchmarkController("heidgaf-v1")
        calls = []

        def run(test_name, arguments, collect_summary):
            calls.append(test_name)
            if test_name == "burst":
                return 0, {"complete": True}
            rate = float(arguments[1])
            return 0, {
                "complete": True,
                "steady_measurement": {
                    "offered_loglines_per_second": rate,
                    "backlog_growth": int(len(calls) == 4),
                },
            }

        with (
            TemporaryDirectory() as output,
            patch("src.controller.benchmark_controller.BASE_DIR", Path(output)),
            patch("src.controller.benchmark_controller.CONFIG", {"comparison": POLICY}),
            patch.object(controller, "_launch", side_effect=run),
        ):
            self.assertEqual(controller.run_comparison(), 0)
            (summary_path,) = Path(output).glob("benchmark_results/*/summary.csv")
            with summary_path.open() as file:
                rows = list(csv.DictReader(file))
            summary = yaml.safe_load(
                summary_path.with_name("comparison.yml").read_text()
            )
        self.assertEqual(calls, ["fixed_rate"] * 4 + ["burst"])
        self.assertTrue(all(row["profile"] == "heidgaf-v1" for row in rows))
        self.assertEqual(summary["highest_passing_tested_rate"], 5)
        self.assertTrue(summary["suite_complete"])

    def test_incomplete_run_keeps_suite_status_failed_after_later_scenarios(self):
        controller = BenchmarkController("hamstring-current")
        outcomes = [(1, {"complete": False})] + [(0, {"complete": True})] * 4
        with (
            TemporaryDirectory() as output,
            patch("src.controller.benchmark_controller.BASE_DIR", Path(output)),
            patch("src.controller.benchmark_controller.CONFIG", {"comparison": POLICY}),
            patch.object(controller, "_launch", side_effect=outcomes),
        ):
            self.assertEqual(controller.run_comparison(), 1)
            (summary_path,) = Path(output).glob("benchmark_results/*/comparison.yml")
            summary = yaml.safe_load(summary_path.read_text())
            with summary_path.with_name("summary.csv").open() as file:
                rows = list(csv.DictReader(file))
        self.assertEqual(
            [row["exit_status"] for row in rows], ["1", "0", "0", "0", "0"]
        )
        self.assertEqual(summary["scenarios_recorded"], len(outcomes))
        self.assertFalse(summary["suite_complete"])
