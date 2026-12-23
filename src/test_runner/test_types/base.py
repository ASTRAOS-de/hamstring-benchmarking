import hashlib
import json
import os
import random
import re
from abc import abstractmethod
from contextlib import closing
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional, Any
from uuid import uuid4

import pandas as pd
import progressbar

from src import BASE_DIR
from src.base.dataset import cast_dgta
from src.base.kafka_handler import SimpleKafkaProduceHandler
from src.base.logging_config import get_logger
from src.base.profiles import load_profile
from src.base.setup_config import setup_config
from src.base.utils import ReadWriteUtils, TimeUtils
from src.test_runner.monitoring import BenchmarkMonitoring
from src.test_runner.plotting.metadata_configuration import (
    MetadataConfiguration,
)
from src.test_runner.plotting.pdf_overview_generator import (
    PDFOverviewGenerator,
)
from src.test_runner.plotting.plot_generator import (
    LatencyComparisonPlotGenerator,
    EnteringProcessedTotalPlotGenerator,
    FillLevelsComparisonPlotGenerator,
    LatenciesBoxplotGenerator,
    EnteringProcessedPerTimePlotGenerator,
    PipelineBacklogPlotGenerator,
)

LOGGER = get_logger("test_runner.test_types")
DNS_DOMAIN = re.compile(
    r"(?=.{1,253}$)((?!-)[A-Za-z0-9-]{1,63}(?<!-)\.)+[A-Za-z]{2,63}"
)


class BenchmarkRunIncomplete(RuntimeError):
    """The run failed an input accounting or pipeline drain check."""

    def __init__(self, message: str, metadata: dict):
        super().__init__(message)
        self.metadata = metadata


class BaseTest:
    """Base class for any benchmark test."""

    def __init__(
        self,
        name: str,
        total_message_count: int,
        is_interval_based: bool = False,
        parameters: Optional[dict[str, Any]] = None,
    ):
        """Initializes the base test with common parameters.

        Args:
            name (str): Name of the test.
            total_message_count (int): Total number of messages to be sent during full test run.
            is_interval_based (bool): True if intervals are used, False for tests without intervals.
                                      Default: False.
            parameters (Optional[dict[str, Any]]): Dictionary of test-specific parameters.
                                                   Default: None.

        Raises:
            ValueError: If total_message_count is less than 1.
        """
        if total_message_count < 1:
            raise ValueError("Given argument 'total_message_count' must be at least 1.")

        self.custom_fields = None
        self.progress_bar = None
        self.plot_generator = None
        self.test_run_directory: Optional[Path] = None

        self.metadata: dict[str, Any] = {
            "test_name": name,
            "start_timestamp": None,
            "end_timestamp": None,
            "parameters": parameters,
        }

        self.total_message_count = total_message_count
        self.is_interval_based = is_interval_based

        self.dataset_generator = BenchmarkDatasetGenerator()
        self.kafka_producer = SimpleKafkaProduceHandler()

    def execute(self):
        """Executes the test with the configured parameters."""
        LOGGER.info(f"{self.metadata['test_name']}: Start test")

        self.progress_bar, self.custom_fields = self._setup_progress_bar()

        self.progress_bar.start()
        self.metadata["start_timestamp"] = TimeUtils.now()
        self._execute_core()
        self.metadata["end_timestamp"] = TimeUtils.now()
        self.progress_bar.finish()

        self.progress_bar = None
        self.custom_fields = None

        LOGGER.info(f"{self.metadata['test_name']}: Finish test")

    def execute_and_generate_report(self):
        """Produce benchmark traffic, then export its observed pipeline telemetry."""
        name = self.metadata["test_name"].lower().replace(" ", "_")
        self.__validate_filename(name)
        workload = self.dataset_generator
        test_identifier = (
            f"{TimeUtils.now():%Y%m%d_%H%M%S}_{name}_{workload.run_id[:8]}"
        )
        self.test_run_directory = BASE_DIR / "benchmark_results" / test_identifier
        self.test_run_directory.mkdir(parents=True)
        self.metadata.update(
            run_id=workload.run_id,
            report_directory=str(self.test_run_directory),
            profile=workload.profile.name,
            target_label=os.getenv("BENCHMARK_TARGET_LABEL") or workload.profile.name,
            outcome_source="kafka" if workload.profile.legacy else "clickhouse",
            kafka_topic=workload.profile.input_topic,
            dataset_path=str(workload.dataset_path),
            workload_seed=workload.seed,
            dataset_sha256=workload.dataset_sha256,
            planned_messages=self.total_message_count,
        )

        producer = self.kafka_producer
        with closing(BenchmarkMonitoring(workload.profile)) as monitoring:
            monitoring.check_schema()
            producer.check_topic(workload.profile.input_topic)
            idle = monitoring.wait_for_idle()
            self._save_observation(idle, prefix="preflight_")
            if not idle.settled:
                self._write_metadata_to_file()
                raise BenchmarkRunIncomplete(
                    f"The target never drained before input ({idle.reason}). See {self.test_run_directory / 'metadata.yml'}.",
                    self.metadata,
                )
            with monitoring.sample_load_backlog(idle):
                try:
                    self.execute()
                finally:
                    producer.finish()
                acknowledged_at = TimeUtils.now()
            start = self.metadata["start_timestamp"]
            input_seconds = (self.metadata["end_timestamp"] - start).total_seconds()
            self.metadata.update(
                kafka_attempted=producer.attempted,
                kafka_acknowledged=producer.acknowledged,
                kafka_failed=producer.failed,
                kafka_unconfirmed=producer.attempted
                - producer.acknowledged
                - producer.failed,
                target_messages_not_offered=max(
                    0, self.total_message_count - producer.attempted
                ),
                input_seconds=input_seconds,
                offered_loglines_per_second=(
                    producer.attempted / input_seconds if input_seconds > 0 else None
                ),
                input_acknowledged_at=acknowledged_at,
            )
            inputs = workload.input_ledger()
            observation = monitoring.wait_for_outcomes(
                start,
                workload.input_prefix,
                producer.acknowledged,
                idle.kafka,
                inputs=inputs,
            )
            self._save_observation(observation)
            self._write_metadata_to_file()
            self.metadata.update(
                monitoring.export(
                    self.test_run_directory / "data",
                    start,
                    observation.until,
                    workload.input_prefix,
                    inputs,
                    self.metadata["parameters"],
                )
            )
            self.metadata.update(
                monitoring.export_backlog(
                    self.test_run_directory / "data",
                    start,
                    self.metadata["end_timestamp"],
                    observation.until,
                    self.metadata["parameters"],
                )
            )

        complete = (
            observation.settled
            and self.metadata["received"]
            == self.metadata["terminal"]
            == producer.acknowledged
            and producer.acknowledged == producer.attempted
            and self.metadata["other_logserver_rows_in_window"] == 0
            and self.metadata["ambiguous_matches"] == 0
            and self.metadata["clock_order_errors"] == 0
        )
        self.metadata["complete"] = complete
        last_terminal = self.metadata["time_to_last_terminal_seconds"]
        self.metadata["drain_seconds"] = (
            max(0, last_terminal - (acknowledged_at - start).total_seconds())
            if last_terminal is not None
            else None
        )
        self.metadata["verified_drain_seconds"] = (
            max(0, (observation.verified_at - acknowledged_at).total_seconds())
            if observation.verified_at
            else None
        )
        self._write_metadata_to_file()
        self._generate_plots(test_identifier)
        self._generate_report(test_identifier)
        LOGGER.info("Results written to %s", self.test_run_directory)
        if not complete:
            source = (
                "Kafka" if self.metadata["outcome_source"] == "kafka" else "ClickHouse"
            )
            raise BenchmarkRunIncomplete(
                f"Run incomplete ({observation.reason}): {producer.acknowledged}/{producer.attempted} acknowledged, "
                f"{self.metadata['received']} receipts and {self.metadata['terminal']} terminal outcomes in {source}, "
                f"{self.metadata['ambiguous_matches']} ambiguous, "
                f"{self.metadata['other_logserver_rows_in_window']} unrelated, {self.metadata['clock_order_errors']} clock-order errors. "
                f"See {self.test_run_directory / 'metadata.yml'}.",
                self.metadata,
            )
        return self.metadata

    def _save_observation(self, observation, prefix=""):
        self.metadata.update(
            {
                f"{prefix}observed_through": observation.until,
                f"{prefix}telemetry_settled": observation.settled,
                f"{prefix}drain_end_reason": observation.reason,
                f"{prefix}verified_drained_at": observation.verified_at,
                f"{prefix}kafka_raw_lag": (
                    observation.kafka.raw_lag if observation.kafka else None
                ),
                f"{prefix}kafka_pending_topics": (
                    list(observation.kafka.pending_topics)
                    if observation.kafka
                    else None
                ),
                f"{prefix}kafka_unknown_lag_topics": (
                    list(observation.kafka.unknown_lag_topics)
                    if observation.kafka
                    else None
                ),
                f"{prefix}kafka_expired_offsets": (
                    [list(entry) for entry in observation.kafka.expired_offsets]
                    if observation.kafka
                    else None
                ),
                f"{prefix}kafka_monitoring_topics_without_commits": (
                    list(observation.kafka.monitoring_topics_without_commits)
                    if observation.kafka
                    else None
                ),
                "complete": False,
            }
        )
        if observation.kafka is not None and observation.kafka.legacy_evidence_ranges:
            self.metadata[f"{prefix}legacy_kafka_offset_ranges"] = [
                list(entry) for entry in observation.kafka.legacy_evidence_ranges
            ]

    @abstractmethod
    def _execute_core(self):
        """Actual test execution inside the execution environment.
        To be implemented by inheriting classes."""
        raise NotImplementedError

    def _generate_plots(self, test_identifier: str):
        """Generates all available plots from the obtained data."""
        intervals_in_sec = self.metadata["parameters"].get(
            "interval_lengths_in_seconds"
        )
        data_rates_per_interval = self.metadata["parameters"].get(
            "messages_per_second_in_intervals"
        )

        LatencyComparisonPlotGenerator(
            test_identifier=test_identifier,
            intervals_in_sec=intervals_in_sec,
            data_rates_per_interval=data_rates_per_interval,
        ).plot()

        LatenciesBoxplotGenerator(
            test_identifier=test_identifier,
        ).plot()

        FillLevelsComparisonPlotGenerator(
            test_identifier=test_identifier,
            intervals_in_sec=intervals_in_sec,
        ).plot()

        EnteringProcessedTotalPlotGenerator(
            test_identifier=test_identifier,
            intervals_in_sec=intervals_in_sec,
        ).plot()

        EnteringProcessedPerTimePlotGenerator(
            test_identifier=test_identifier,
        ).plot()

        if "kafka_stage_backlog" in self.metadata:
            PipelineBacklogPlotGenerator(test_identifier).plot()

    def _generate_report(self, test_identifier: str, output_filename: str = "report"):
        """
        Generates the report from the generated result graphs.

        Args:
            test_identifier (str): Identifying name of the benchmark_results directory for this test. Usually
                                             of the form "20250101_120000_ramp_up".
            output_filename (str): Filename for the output report file without .pdf suffix. Default: "report"
        """
        generator = PDFOverviewGenerator(
            metadata_configuration=self.__get_metadata_configuration()
        )

        # add elements to report pdf
        generator.setup_first_page_layout(
            test_identifier=test_identifier,
            benchmark_test_date=datetime.date(self.metadata["end_timestamp"]),
        )
        if "kafka_stage_backlog" in self.metadata:
            generator.add_backlog_page(self.test_run_directory, self.metadata)

        # generate and save report
        generator.save_file(
            relative_output_directory_path=self.test_run_directory,
            output_filename=output_filename,
        )

    def _setup_progress_bar(self) -> tuple[progressbar.ProgressBar, dict]:
        """Sets up the progressbar and returns it including its customizable fields.

        Returns:
            tuple[progressbar.ProgressBar, dict]: A tuple containing the configured progress bar
                                                  and a dictionary of custom fields.
        """
        custom_fields = {
            "message_count": progressbar.FormatCustomText(  # show the number of messages already sent
                f"%(current_message_count){len(str(self.total_message_count))}s",
                dict(current_message_count=0),
            ),
        }
        if self.is_interval_based:  # show the current interval number
            custom_fields["interval"] = progressbar.FormatCustomText(
                "Int.: %(interval_number)s, ", dict(interval_number=1)
            )
        else:
            custom_fields["interval"] = progressbar.FormatCustomText("")  # empty

        progress_bar = progressbar.ProgressBar(
            max_value=100,
            widgets=[
                progressbar.Percentage(),
                " ",
                progressbar.Bar(),
                " ",
                progressbar.Timer(),
                ", ",
                custom_fields.get("interval"),  # number of current interval
                "Offered: ",
                custom_fields["message_count"],  # number of sent messages
                f"/{self.total_message_count}",  # total number of messages to be sent
            ],
        )

        return progress_bar, custom_fields

    def _get_time_elapsed(self) -> timedelta:
        """Calculates the time elapsed since the start of the test.

        Returns:
            timedelta: Time elapsed since the start of the test.
        """
        return datetime.now() - self.progress_bar.start_time

    def _write_metadata_to_file(self) -> None:
        ReadWriteUtils.write_metadata(
            metadata_filepath=self.test_run_directory / "metadata.yml",
            data=self.metadata,
        )

    @abstractmethod
    def __get_metadata_configuration(self) -> MetadataConfiguration:
        raise NotImplementedError

    @staticmethod
    def __validate_filename(name: str):
        if not re.fullmatch(r"[a-zA-Z0-9_-]+", name):
            raise ValueError(f"Invalid benchmark name: {name!r}")


class BenchmarkDatasetGenerator:
    """Generate one seeded DNS workload and serialize it for the selected engine."""

    def __init__(self):
        self.profile = load_profile()
        workload = setup_config()["workload"]
        self.dataset_path = (BASE_DIR / workload["dataset_path"]).resolve()
        self.seed = int(workload["seed"])
        self.random = random.Random(self.seed)
        self.run_id = uuid4().hex
        self.input_prefix = f"benchmark-{self.run_id}-"
        self.last_wire_timestamp = None
        self.inputs = []
        domains = cast_dgta(self.dataset_path, 10000)["query"].sort().to_list()
        sample = self.random.sample(domains, min(2000, len(domains)))
        self.domains = [domain for domain in sample if DNS_DOMAIN.fullmatch(domain)][
            :1000
        ]
        if not self.domains:
            raise ValueError(f"No usable DNS domains found in {self.dataset_path}")

    @property
    def dataset_sha256(self) -> str:
        with self.dataset_path.open("rb") as file:
            return hashlib.file_digest(file, "sha256").hexdigest()

    def generate_random_logline(
        self,
        statuses: list[str] | None = None,
        record_types: list[str] | None = None,
    ) -> str:
        randomizer = self.random
        status = randomizer.choice(statuses or ("NOERROR", "NXDOMAIN"))
        record_type = randomizer.choice(record_types or ("AAAA",) * 6 + ("A",) * 10)
        response_ip = "2001:db8::1" if record_type == "AAAA" else "192.0.2.1"
        src_ip = f"192.168.{randomizer.randint(0, 50)}.{randomizer.randint(1, 254)}"
        src_port = randomizer.randint(1024, 65535)
        domain = self.get_random_domain()
        size = randomizer.randint(50, 255)
        wire_time = TimeUtils.now()
        sequence = len(self.inputs) + 1
        if self.profile.legacy:
            # Keep identical DNS events distinguishable without changing domains or IPs.
            if (
                self.last_wire_timestamp is not None
                and wire_time <= self.last_wire_timestamp
            ):
                wire_time = self.last_wire_timestamp + timedelta(microseconds=1)
            self.last_wire_timestamp = wire_time
            response = (
                response_ip
                if status == "NOERROR"
                else ("::" if record_type == "AAAA" else "0.0.0.0")
            )
            message = " ".join(
                (
                    wire_time.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                    status,
                    src_ip,
                    "10.10.0.53",
                    domain,
                    record_type,
                    response,
                    f"{size}b",
                )
            )
            input_id = hashlib.sha256(message.encode()).hexdigest()
        else:
            input_id = f"{self.input_prefix}{sequence}"
            message = json.dumps(
                {
                    "uid": input_id,
                    "ts": wire_time.strftime("%Y-%m-%dT%H:%M:%S"),
                    "src_ip": src_ip,
                    "src_port": src_port,
                    "dns_server_ip": "10.10.0.53",
                    "dns_server_port": 53,
                    "domain_name": domain,
                    "record_type": record_type,
                    "response_ip": [response_ip] if status == "NOERROR" else [],
                    "status_code": status,
                    "status_code_id": 0 if status == "NOERROR" else 3,
                    "rejected": False,
                    "size": size,
                },
                separators=(",", ":"),
            )
        self.inputs.append((input_id, sequence, TimeUtils.now()))
        return message

    def input_ledger(self) -> pd.DataFrame:
        return pd.DataFrame(self.inputs, columns=["input_id", "sequence", "sent_at"])

    def get_random_domain(self) -> str:
        return self.random.choice(self.domains)

    def generate_dataset(self, number_of_elements: int) -> list[str]:
        return [self.generate_random_logline() for _ in range(number_of_elements)]
