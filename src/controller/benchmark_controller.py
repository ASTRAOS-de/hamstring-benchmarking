import argparse
import csv
import json
import os
import re
import shlex
import subprocess
import sys
from uuid import uuid4

import yaml

from src import BASE_DIR
from src.base.profiles import PROFILE_NAMES, load_profile
from src.base.utils import TimeUtils

from src.base.logging_config import get_logger
from src.base.setup_config import setup_config

LOGGER = get_logger("controller.benchmark_controller")
CONFIG = setup_config()


class BenchmarkController:
    """Contains methods for running tests on remote hosts."""

    def __init__(self, profile_name: str | None = None):
        """Initializes the BenchmarkController."""
        self.test_parameters = None
        self.profile = load_profile(profile_name)

    def run_single_test(
        self,
        test_name: str,
        docker_container_name: str = "benchmark_test_runner",
    ):
        """Executes a single benchmark test on the test runner container.

        Sends the command to the test runner container to start the respective test
        with the configured parameters.

        Args:
            test_name (str): Name of the test to run.
            docker_container_name (str, optional): Name of the Docker container.
                                                   Default: "benchmark_test_runner".

        Raises:
            ValueError: If the test name is unknown or invalid.
            subprocess.CalledProcessError: If the test command fails.
        """
        self.test_parameters = CONFIG["tests"][test_name]

        match test_name:  # acts as whitelist
            case "ramp_up":
                arguments = self.__handle_ramp_up_input()

            case "burst":
                arguments = self.__handle_burst_input()

            case "maximum_throughput":
                arguments = self.__handle_maximum_throughput()

            case "long_term":
                arguments = self.__handle_long_term()

            case _:
                raise ValueError("Unknown test type")

        docker_container_name = str(docker_container_name)
        self.__validate_name(docker_container_name)

        try:
            self._launch(test_name, arguments).check_returncode()
        finally:
            self.test_parameters = None

    def _launch(self, test_name: str, arguments: list[str], collect_summary=False):
        remote_config = CONFIG.get("remote_execution", {})
        is_remote_execution = remote_config.get("enabled", False)

        runner_args = [
            "-m",
            "src.test_runner.benchmark_test_runner",
            "--profile",
            self.profile.name,
            *(["--summary-json"] if collect_summary else []),
            test_name,
            *arguments,
        ]
        if is_remote_execution:
            LOGGER.info(
                "Running test %r on remote host %s", test_name, remote_config["host"]
            )
            remote_cmd = shlex.join(
                [remote_config.get("python", "python3"), *runner_args]
            )
            cmd = [
                "ssh",
                "-i",
                remote_config["key_path"],
                remote_config["host"],
                f"cd {shlex.quote(remote_config['repo_path'])} && {remote_cmd}",
            ]
        else:
            cmd = [sys.executable, *runner_args]

        LOGGER.debug(f"Executing command: {' '.join(cmd)}")
        if not collect_summary:
            return subprocess.run(cmd)
        result = {}
        with subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True) as process:
            for line in process.stdout:
                if line.startswith("BENCHMARK_RESULT="):
                    result = json.loads(line.removeprefix("BENCHMARK_RESULT="))
                else:
                    print(line, end="", flush=True)
            status = process.wait()
        return status, result

    def run_configured_tests_sequentially(self):
        """Runs all configured tests sequentially."""
        for test_run in CONFIG["test_runs"]:
            self.run_single_test(test_run)

    def run_comparison(self) -> int:
        """Run independent plateaus and a burst, preserving comparable summaries."""
        policy = CONFIG["comparison"]
        repetitions = int(policy["repetitions"])
        rates = sorted(set(float(rate) for rate in policy["rates"]))
        if repetitions < 1 or not rates or any(rate <= 0 for rate in rates):
            raise ValueError(
                "Comparison requires positive rates and at least one repetition"
            )
        directory = (
            BASE_DIR
            / "benchmark_results"
            / (
                f"{TimeUtils.now():%Y%m%d_%H%M%S}_comparison_{self.profile.name}_{uuid4().hex[:8]}"
            )
        )
        directory.mkdir(parents=True)
        rows = []

        def run(test_name, arguments, rate=None, repeat=None):
            status, result = self._launch(test_name, arguments, collect_summary=True)
            measurement = result.get("steady_measurement", {})
            stage_lag = result.get("kafka_stage_backlog", [])
            measured_lag = [
                row for row in stage_lag if row["measurement_growth"] is not None
            ]
            p95 = measurement.get("p95_send_to_first_terminal_seconds")
            slo = policy["p95_slo_seconds"]
            passed = (
                None
                if rate is None
                else bool(
                    status == 0
                    and result.get("complete")
                    and measurement.get("offered_loglines_per_second", 0)
                    >= rate * policy["min_offered_fraction"]
                    and measurement.get("backlog_growth", float("inf"))
                    <= policy["max_backlog_growth"]
                    and (slo is None or (p95 is not None and p95 <= slo))
                )
            )
            rows.append(
                {
                    "profile": self.profile.name,
                    "target_label": result.get("target_label"),
                    "workload_seed": result.get("workload_seed"),
                    "dataset_sha256": result.get("dataset_sha256"),
                    "scenario": test_name,
                    "target_loglines_per_second": rate,
                    "repetition": repeat,
                    "complete": result.get("complete", False),
                    "offered_loglines_per_second": measurement.get(
                        "offered_loglines_per_second",
                        result.get("offered_loglines_per_second"),
                    ),
                    "completed_loglines_per_second": measurement.get(
                        "completed_loglines_per_second"
                    ),
                    "opening_backlog": measurement.get("opening_backlog"),
                    "closing_backlog": measurement.get("closing_backlog"),
                    "backlog_growth": measurement.get("backlog_growth"),
                    "stages_with_growing_kafka_lag": (
                        ", ".join(
                            row["stage"]
                            for row in measured_lag
                            if row["measurement_growth"] > 0
                        )
                        if measured_lag
                        else None
                    ),
                    "p95_send_to_first_terminal_seconds": p95,
                    "latency_samples": measurement.get("latency_samples"),
                    "terminal_coverage": result.get("terminal_coverage"),
                    "seconds_to_last_observed_terminal_after_input": result.get(
                        "drain_seconds"
                    ),
                    "passed_fixed_rate_criteria": passed,
                    "seconds_to_verified_drain_after_input": result.get(
                        "verified_drain_seconds"
                    ),
                    "bursts_recovered": result.get("bursts_recovered"),
                    "max_burst_recovery_seconds": result.get(
                        "burst_recovery_max_seconds"
                    ),
                    "report_directory": result.get("report_directory"),
                    "exit_status": status,
                }
            )
            with (directory / "summary.csv").open("w", newline="") as file:
                writer = csv.DictWriter(file, fieldnames=rows[0].keys())
                writer.writeheader()
                writer.writerows(rows)
            passed_rates = [
                candidate
                for candidate in rates
                if sum(
                    row["target_loglines_per_second"] == candidate
                    and row["passed_fixed_rate_criteria"] is True
                    for row in rows
                )
                == repetitions
            ]
            with (directory / "comparison.yml").open("w") as file:
                yaml.safe_dump(
                    {
                        "profile": self.profile.name,
                        "criteria_and_workloads": policy,
                        "highest_passing_tested_rate": max(passed_rates, default=None),
                        "scenarios_recorded": len(rows),
                        "suite_complete": len(rows) == len(rates) * repetitions + 1
                        and not any(row["exit_status"] for row in rows),
                    },
                    file,
                )
            return status

        try:
            failures = []
            for rate in rates:
                for repeat in range(1, repetitions + 1):
                    status = run(
                        "fixed_rate",
                        [
                            "--data_rate",
                            str(rate),
                            "--warmup-seconds",
                            str(policy["warmup_seconds"]),
                            "--measurement-seconds",
                            str(policy["measurement_seconds"]),
                        ],
                        rate,
                        repeat,
                    )
                    if status:
                        failures.append(status)
            self.test_parameters = policy["burst"]
            burst_status = run("burst", self.__handle_burst_input())
            if failures:
                return max(failures)
            return burst_status
        finally:
            self.test_parameters = None
            LOGGER.info("Comparison summary: %s", directory)

    def __handle_ramp_up_input(self) -> list[str]:
        """Parses and validates ramp-up test parameters.

        Returns:
            list[str]: list of command-line arguments for the ramp-up test.

        Raises:
            ValueError: If parameters have invalid types.
        """
        try:
            # check type for data rates
            for i in [interval[0] for interval in self.test_parameters["intervals"]]:
                float(i)

            # check type for durations
            for i in [interval[1] for interval in self.test_parameters["intervals"]]:
                float(i)
        except ValueError as err:
            raise ValueError(f"Wrong argument type: {err}")

        data_rates = ",".join(
            str(i)
            for i in [interval[0] for interval in self.test_parameters["intervals"]]
        )
        durations = ",".join(
            str(i)
            for i in [interval[1] for interval in self.test_parameters["intervals"]]
        )
        return [
            "--data_rates",
            data_rates,
            "--durations",
            durations,
        ]  # arguments

    def __handle_burst_input(self) -> list[str]:
        """Parses and validates burst test parameters.

        Returns:
            list[str]: list of command-line arguments for the burst test.

        Raises:
            ValueError: If parameters have invalid types.
        """
        try:
            # check types
            normal_data_rate = float(self.test_parameters["normal_rate"]["data_rate"])
            normal_rate_interval_length = float(
                self.test_parameters["normal_rate"]["interval_length"]
            )
            burst_data_rate = float(self.test_parameters["burst_rate"]["data_rate"])
            burst_rate_interval_length = float(
                self.test_parameters["burst_rate"]["interval_length"]
            )
            number_of_repetitions = int(self.test_parameters["number_of_repetitions"])
        except ValueError as err:
            raise ValueError(f"Wrong argument type: {err}")

        return [
            "--normal_data_rate",
            str(normal_data_rate),
            "--normal_interval_length",
            str(normal_rate_interval_length),
            "--burst_data_rate",
            str(burst_data_rate),
            "--burst_interval_length",
            str(burst_rate_interval_length),
            "--number_of_repetitions",
            str(number_of_repetitions),
        ]  # arguments

    def __handle_maximum_throughput(self) -> list[str]:
        """Parses and validates maximum throughput test parameters.

        Returns:
            list[str]: list of command-line arguments for the maximum throughput test.

        Raises:
            ValueError: If parameters have invalid types.
        """
        try:
            # check type
            length = float(self.test_parameters["length"])
        except ValueError as err:
            raise ValueError(f"Wrong argument type: {err}")

        return [
            "--length",
            str(length),
            "--data_rate",
            str(self.test_parameters["data_rate"]),
        ]

    def __handle_long_term(self) -> list[str]:
        """Parses and validates long-term test parameters.

        Returns:
            list[str]: list of command-line arguments for the long-term test.

        Raises:
            ValueError: If parameters have invalid types.
        """
        try:
            # check types
            data_rate = float(self.test_parameters["data_rate"])
            length = float(self.test_parameters["length"])
        except ValueError as err:
            raise ValueError(f"Wrong argument type: {err}")

        return [
            "--data_rate",
            str(data_rate),
            "--length",
            str(length),
        ]  # arguments

    @staticmethod
    def __validate_name(name: str):
        """Validates that a name contains only alphanumeric characters and underscores.

        Args:
            name (str): Name to validate.

        Raises:
            ValueError: If the name contains invalid characters.
        """
        if not bool(re.match(r"[a-zA-Z0-9_]", name)):
            raise ValueError(
                "Test Name can only include alphabetic letters, numbers, and underscores"
            )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Run HAMSTRING benchmark scenarios sequentially"
    )
    parser.add_argument(
        "--profile",
        choices=PROFILE_NAMES,
        default=os.getenv("HAMSTRING_BENCHMARK_PROFILE", "hamstring-current"),
    )
    parser.add_argument(
        "--suite", choices=("configured", "comparison"), default="configured"
    )
    args = parser.parse_args()
    controller = BenchmarkController(args.profile)
    if args.suite == "comparison":
        raise SystemExit(controller.run_comparison())
    try:
        controller.run_configured_tests_sequentially()
    except subprocess.CalledProcessError as error:
        raise SystemExit(error.returncode) from None
