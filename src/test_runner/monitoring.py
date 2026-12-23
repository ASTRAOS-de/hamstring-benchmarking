"""Reconcile benchmark inputs with outcomes and verify pipeline drain."""

import os
import time
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Event, Thread

import pandas as pd
from clickhouse_connect import get_client
from clickhouse_connect.driver.exceptions import ClickHouseError
from confluent_kafka import KafkaError, KafkaException

from src import BASE_DIR
from src.base.kafka_drain import TAIL_SECONDS, DrainSnapshot, KafkaDrain
from src.base.profiles import BenchmarkProfile
from src.base.logging_config import get_logger
from src.base.setup_config import setup_config
from src.base.utils import TimeUtils
from src.test_runner.backlog import BacklogSample, export_stage_backlog
from src.test_runner.legacy_kafka import LegacyEvidenceError, LegacyKafkaOutcomes

LOGGER = get_logger("test_runner.monitoring")
SQL_DIR = BASE_DIR / "resources" / "sql"
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
LATENCY_STAGES = {
    "logserver": ("server_log", "log_storage.logserver"),
    "collector": ("logline", "log_collection.collector"),
    "batch_handler": ("logline", "log_collection.batch_handler"),
    "collector_batch_wait": ("buffer", "wait.collector_batch"),
    "prefilter": ("batch", "log_filtering.prefilter"),
    "inspector": ("batch", "data_inspection.inspector"),
    "detector": ("suspicious_batch", "data_analysis.detector"),
    "batch_handler_to_prefilter": ("transport", "transport.batch_handler_to_prefilter"),
    "prefilter_to_inspector": ("transport", "transport.prefilter_to_inspector"),
    "inspector_to_detector": ("transport", "transport.inspector_to_detector"),
}
FILL_LEVELS = {
    "collector": ("log_collection.collector", "total_loglines"),
    "batch_handler_batch": (
        "log_collection.batch_handler",
        "total_loglines_in_batches",
    ),
    "batch_handler_buffer": (
        "log_collection.batch_handler",
        "total_loglines_in_buffer",
    ),
    "prefilter": ("log_filtering.prefilter", "total_loglines"),
    "inspector": ("data_inspection.inspector", "total_loglines"),
    "detector": ("data_analysis.detector", "total_loglines"),
}


@dataclass(frozen=True)
class Observation:
    until: datetime
    settled: bool
    reason: str
    kafka: DrainSnapshot | None
    verified_at: datetime | None = None


def _timestamp_parameters(start: datetime, until: datetime) -> dict:
    microsecond = timedelta(microseconds=1)
    return {
        "since_us": (start - EPOCH) // microsecond,
        "until_us": (until - EPOCH) // microsecond,
    }


def _elapsed_seconds(end, start):
    if pd.isna(end):
        return None
    return (end - pd.Timestamp(start)).total_seconds()


class BenchmarkMonitoring:
    def __init__(self, profile: BenchmarkProfile):
        self.profile = profile
        self.backlog_samples: list[BacklogSample] = []
        self.outcomes_sql = (
            None
            if profile.legacy
            else (SQL_DIR / "run_outcomes.sql").read_text().strip()
        )
        self.stage_sql = (
            SQL_DIR
            / (
                "heidgaf_stage_latencies.sql"
                if profile.legacy
                else "stage_latencies.sql"
            )
        ).read_text()
        self.fill_sql = (SQL_DIR / "fill_levels.sql").read_text()
        self.buffer_sql = (SQL_DIR / "batch_wait.sql").read_text()
        self.open_batches_sql = (
            (SQL_DIR / "open_batches.sql")
            .read_text()
            .replace("INSTANCE_EXPRESSION", "''" if profile.legacy else "instance_name")
        )
        monitoring = setup_config()["environment"]["monitoring"]
        server = monitoring["clickhouse_server"]
        self.poll_seconds = float(monitoring["poll_seconds"])
        self.quiet_seconds = float(monitoring["quiet_seconds"])
        self.idle_seconds = float(monitoring["no_progress_seconds"])
        self.timeout_seconds = float(monitoring["drain_timeout_seconds"])
        tail_seconds = float(monitoring.get("kafka_tail_probe_seconds", TAIL_SECONDS))
        if (
            not 0
            < self.poll_seconds
            <= self.quiet_seconds
            < self.idle_seconds
            <= self.timeout_seconds
        ):
            raise ValueError(
                "Monitoring times must satisfy 0 < poll <= quiet < no progress <= drain timeout"
            )
        if not 0 < tail_seconds <= self.poll_seconds:
            raise ValueError(
                "Kafka tail probe must be positive and no longer than the poll interval"
            )
        self.client = get_client(
            host=os.getenv("CLICKHOUSE_HOST", server["hostname"]),
            port=int(os.getenv("CLICKHOUSE_HTTP_PORT", server["http_port"])),
            database=server["database"],
            username=os.getenv("CLICKHOUSE_USER", "default"),
            password=os.getenv(
                "CLICKHOUSE_PASSWORD", "" if profile.legacy else "hamstring"
            ),
            connect_timeout=10,
            send_receive_timeout=30,
        )
        try:
            self.kafka = KafkaDrain(profile, tail_seconds)
        except Exception:
            self.client.close()
            raise
        try:
            self.legacy_kafka = (
                LegacyKafkaOutcomes(profile.input_topic) if profile.legacy else None
            )
        except Exception:
            self.kafka.close()
            self.client.close()
            raise

    def close(self):
        try:
            if self.legacy_kafka is not None:
                self.legacy_kafka.close()
        finally:
            try:
                self.kafka.close()
            finally:
                self.client.close()

    def check_schema(self):
        """Check required columns and views before offering any traffic."""
        now = TimeUtils.now()
        params = dict(_timestamp_parameters(now, now), input_prefix="schema-check-")
        for sql in (self.outcomes_sql, self.stage_sql, self.fill_sql, self.buffer_sql):
            if sql is not None:
                self.client.query(f"SELECT * FROM ({sql}) LIMIT 0", parameters=params)

    def wait_for_idle(self) -> Observation:
        """Verify isolation even for the first scenario or a standalone run."""
        return self._wait(None)

    @contextmanager
    def sample_load_backlog(self, baseline: Observation):
        """Observe offsets while the sender runs, then hand the Kafka client back to drain."""
        self.backlog_samples.append((baseline.until, "preflight", baseline.kafka))
        done = Event()

        def sample():
            while not done.is_set():
                now = TimeUtils.now()
                snapshot = None
                try:
                    snapshot = self.kafka.snapshot(verify_tail=False, timeout=1)
                except KafkaException as error:
                    LOGGER.warning("Kafka backlog sample unavailable: %s", error)
                self.backlog_samples.append((now, "load", snapshot))
                done.wait(self.poll_seconds)

        sampler = Thread(target=sample, name="benchmark-kafka-backlog")
        sampler.start()
        try:
            yield
        finally:
            done.set()
            sampler.join()

    def wait_for_outcomes(
        self,
        start: datetime,
        input_prefix: str,
        acknowledged: int,
        baseline: DrainSnapshot | None = None,
        inputs: pd.DataFrame | None = None,
    ) -> Observation:
        if self.legacy_kafka is not None:
            if baseline is None or inputs is None:
                raise ValueError(
                    "heiDGAF verification requires preflight offsets and an input ledger"
                )
            self.legacy_kafka.begin_run(baseline, inputs)
        if not acknowledged:
            until = TimeUtils.now()
            self.backlog_samples.append((until, "drain", None))
            return Observation(until, False, "no_acknowledged_inputs", None)
        return self._wait((start, input_prefix, acknowledged), baseline)

    def _wait(
        self,
        cohort: tuple[datetime, str, int] | None,
        baseline: DrainSnapshot | None = None,
    ) -> Observation:
        legacy = self.legacy_kafka
        count_sql = f"""SELECT count(), countIf(first_terminal_at IS NOT NULL),
            sum(terminal_event_count), max(last_terminal_at) FROM ({self.outcomes_sql})"""
        started = last_progress = time.monotonic()
        previous_expired = (
            {
                (topic, partition): count
                for topic, partition, count in baseline.expired_offsets
            }
            if baseline is not None
            else {}
        )
        previous = None
        ready_since = None
        while True:
            poll_started = time.monotonic() if legacy is not None else None
            until = TimeUtils.now()
            snapshot = None
            stable_offsets = True
            missing_legacy_receipts = False
            try:
                snapshot = self.kafka.snapshot()
            except KafkaException as error:
                LOGGER.warning("Kafka drain check unavailable: %s", error)
                if (
                    legacy is not None
                    and error.args[0].code() == KafkaError.UNSTABLE_OFFSET_COMMIT
                ):
                    # Keep reading evidence while transactions settle. Require a stable check to finish.
                    stable_offsets = False
                    try:
                        snapshot = self.kafka.snapshot(verify_tail=False)
                    except KafkaException as sample_error:
                        LOGGER.warning(
                            "Kafka evidence offsets unavailable: %s", sample_error
                        )
            if cohort is not None:
                self.backlog_samples.append((until, "drain", snapshot))
            if (
                cohort is not None
                and snapshot is not None
                and stable_offsets
                and any(
                    count > previous_expired.get((topic, partition), 0)
                    for topic, partition, count in snapshot.expired_offsets
                )
            ):
                return Observation(
                    until, False, "kafka_offsets_expired_during_run", snapshot
                )
            counts = None
            ready = stable_offsets and snapshot is not None and snapshot.drained
            if legacy is not None and snapshot is not None:
                try:
                    caught_up = legacy.read(snapshot, self.poll_seconds)
                except LegacyEvidenceError as error:
                    LOGGER.warning("Cannot verify heiDGAF Kafka evidence: %s", error)
                    return Observation(
                        until, False, "legacy_kafka_evidence_lost", snapshot
                    )
                except KafkaException as error:
                    LOGGER.warning("heiDGAF Kafka evidence read unavailable: %s", error)
                    caught_up = False
                ready = ready and caught_up
                if cohort is None:
                    missing_legacy_receipts = caught_up and not legacy.preflight_ready()
                    ready = ready and not missing_legacy_receipts
                else:
                    acknowledged = cohort[2]
                    if caught_up:
                        counts = legacy.counts()
                    ready = ready and legacy.run_ready(acknowledged)
            elif legacy is None and cohort is not None:
                start, input_prefix, acknowledged = cohort
                params = dict(
                    _timestamp_parameters(start, until), input_prefix=input_prefix
                )
                counts = self.client.query(count_sql, parameters=params).result_rows[0]
                ready = (
                    ready and counts[0] >= acknowledged and counts[1] >= acknowledged
                )
            now = time.monotonic()
            cursor_progress = (
                sum(legacy.positions.values()) if legacy is not None else None
            )
            progress = (snapshot, counts, cursor_progress)
            if progress != previous:
                if previous is not None and (
                    counts != previous[1]
                    or (
                        snapshot is not None
                        and (
                            legacy is not None
                            or snapshot.monitoring_topics_without_commits
                        )
                        and snapshot != previous[0]
                    )
                ):
                    ready_since = None
                previous = progress
                last_progress = now
                if counts is not None:
                    LOGGER.info(
                        "Observed %s received and %s terminal of %s acknowledged inputs",
                        *counts[:2],
                        acknowledged,
                    )
                if snapshot is not None and snapshot.pending_topics:
                    LOGGER.info(
                        "Waiting for Kafka data on %s",
                        ", ".join(snapshot.pending_topics),
                    )
            if ready:
                if ready_since is None:
                    ready_since = now
                    ready_at = TimeUtils.now()
                if now - ready_since >= self.quiet_seconds:
                    return Observation(until, True, "drained", snapshot, ready_at)
            else:
                ready_since = None
            if now - started >= self.timeout_seconds:
                return Observation(until, False, "drain_deadline", snapshot)
            if now - last_progress >= self.idle_seconds:
                reason = (
                    "legacy_input_receipts_missing"
                    if missing_legacy_receipts and snapshot.drained
                    else "no_drain_progress"
                )
                return Observation(until, False, reason, snapshot)
            next_poll = min(self.poll_seconds, self.timeout_seconds - (now - started))
            if legacy is not None:
                next_poll = max(0, next_poll - (now - poll_started))
            time.sleep(next_poll)

    def export_backlog(self, directory, start, send_end, until, parameters):
        stages = export_stage_backlog(
            directory, self.profile, self.backlog_samples, start, send_end, parameters
        )
        try:
            open_batches = self.client.query_df(
                self.open_batches_sql, parameters=_timestamp_parameters(start, until)
            )
        except ClickHouseError as error:
            LOGGER.warning("Open batch telemetry unavailable: %s", error)
            return {"kafka_stage_backlog": stages, "open_batches_available": False}
        open_batches["status"] = "in flight, progress unknown"
        self._write_csv(directory, "open_batches.csv", open_batches)
        return {"kafka_stage_backlog": stages, "open_batches_available": True}

    def export(
        self,
        directory: Path,
        start: datetime,
        until: datetime,
        input_prefix: str,
        inputs: pd.DataFrame,
        scenario_parameters: dict | None = None,
    ) -> dict:
        params = _timestamp_parameters(start, until)
        if self.legacy_kafka is not None:
            cohort, total_received = self.legacy_kafka.export()
        else:
            cohort = self.client.query_df(
                self.outcomes_sql, parameters=dict(params, input_prefix=input_prefix)
            )
            total_received = self.client.query(
                """SELECT uniqExact(message_id) FROM server_logs
                WHERE timestamp_in >= fromUnixTimestamp64Micro({since_us:Int64})
                  AND timestamp_in <= fromUnixTimestamp64Micro({until_us:Int64})""",
                parameters=params,
            ).result_rows[0][0]
        stages = pd.concat(
            [
                self.client.query_df(self.stage_sql, parameters=params),
                self.client.query_df(self.buffer_sql, parameters=params),
            ],
            ignore_index=True,
        )
        fill = self.client.query_df(self.fill_sql, parameters=params)
        # The input ledger is the source of truth. Include every offered input, including those never seen in ClickHouse.
        outcomes = inputs.merge(
            cohort, on="input_id", how="left", validate="one_to_one"
        )
        received = int(outcomes["received_at"].notna().sum())
        unrelated = total_received - int(outcomes["receipt_count"].fillna(0).sum())

        for column in (
            "sent_at",
            "received_at",
            "first_terminal_at",
            "last_terminal_at",
        ):
            outcomes[column] = pd.to_datetime(
                outcomes[column], utc=True
            ).dt.tz_localize(None)
        for frame, column in ((stages, "time"), (fill, "timestamp")):
            frame[column] = pd.to_datetime(frame[column], utc=True).dt.tz_localize(None)
        for label in ("first", "last"):
            outcomes[f"{label}_terminal_us"] = (
                outcomes[f"{label}_terminal_at"] - outcomes["received_at"]
            ).dt.total_seconds() * 1_000_000
        outcomes["send_to_first_terminal_us"] = (
            outcomes["first_terminal_at"] - outcomes["sent_at"]
        ).dt.total_seconds() * 1_000_000
        self._write_csv(directory, "outcomes.csv", outcomes)
        self._write_csv(directory, "stage_latencies.csv", stages)
        self._export_throughput(
            directory, "entering", outcomes["received_at"], "timestamp_in"
        )
        self._export_throughput(
            directory, "processed", outcomes["first_terminal_at"], "timestamp"
        )

        stats = []
        for name, (family, stage) in LATENCY_STAGES.items():
            samples = stages.loc[
                (stages["family"] == family) & (stages["stage"] == stage),
                ["time", "value"],
            ]
            self._write_csv(directory, f"latencies/{name}.csv", samples)
            stats.append(self._latency_stats(name, samples["value"]))
        endpoint_times = {
            "first_terminal": "first_terminal_at",
            "last_terminal": "last_terminal_at",
            "send_to_first_terminal": "first_terminal_at",
        }
        for label, time_column in endpoint_times.items():
            samples = outcomes[[time_column, f"{label}_us"]].dropna()
            samples.columns = ["time", "value"]
            samples = samples[samples["value"] >= 0].sort_values("time")
            self._write_csv(directory, f"latencies/{label}.csv", samples)
            stats.append(self._latency_stats(label, samples["value"]))
        self._write_csv(directory, "latency_summary.csv", pd.DataFrame(stats))
        for name, (stage, entry_type) in FILL_LEVELS.items():
            samples = fill.loc[
                (fill["stage"] == stage) & (fill["entry_type"] == entry_type),
                ["timestamp", "entry_count"],
            ]
            self._write_csv(directory, f"log_volumes/{name}.csv", samples)

        terminal = int(outcomes["first_terminal_at"].count())
        clock_errors = int(
            (
                (outcomes["received_at"] < outcomes["sent_at"])
                | (outcomes["first_terminal_at"] < outcomes["received_at"])
            ).sum()
        )
        origin = start.replace(tzinfo=None)
        elapsed = _elapsed_seconds(outcomes["last_terminal_at"].max(), origin)
        summary = {
            "received": received,
            "terminal": terminal,
            "without_terminal": len(inputs) - terminal,
            "ambiguous_matches": int(outcomes["ambiguous"].sum()),
            "clock_order_errors": clock_errors,
            "terminal_coverage": terminal / len(inputs) if len(inputs) else None,
            "other_logserver_rows_in_window": unrelated,
            "time_to_last_terminal_seconds": elapsed,
            "terminal_loglines_per_second": (
                terminal / elapsed if elapsed and elapsed > 0 else None
            ),
            **{
                name: int(outcomes[name].sum())
                for name in ("rejected", "allowlisted", "detector_processed")
            },
            "alerted": None if self.profile.legacy else int(outcomes["alerted"].sum()),
        }
        if scenario_parameters and "measurement_seconds" in scenario_parameters:
            summary["steady_measurement"] = self._steady_measurement(
                outcomes, origin, scenario_parameters
            )
        if scenario_parameters and scenario_parameters.get("burst_intervals"):
            recovery = self._burst_recovery(
                outcomes,
                origin,
                until.replace(tzinfo=None),
                scenario_parameters,
            )
            self._write_csv(directory, "burst_recovery.csv", recovery)
            recovered = recovery["seconds_to_baseline"].dropna()
            summary["bursts_recovered"] = len(recovered)
            summary["burst_recovery_max_seconds"] = (
                float(recovered.max()) if len(recovered) else None
            )
        return summary

    @staticmethod
    def _steady_measurement(
        outcomes: pd.DataFrame, start: datetime, parameters: dict
    ) -> dict:
        duration = parameters["measurement_seconds"]
        opening = start + timedelta(seconds=parameters["warmup_seconds"])
        closing = opening + timedelta(seconds=duration)
        sent = outcomes["sent_at"]
        terminal = outcomes["first_terminal_at"]
        in_window = (sent >= opening) & (sent < closing)
        offered = int(in_window.sum())
        completed = int(((terminal >= opening) & (terminal < closing)).sum())
        opening_backlog = int(
            ((sent < opening) & (terminal.isna() | (terminal >= opening))).sum()
        )
        closing_backlog = int(
            ((sent < closing) & (terminal.isna() | (terminal >= closing))).sum()
        )
        durations = outcomes.loc[in_window, "send_to_first_terminal_us"].dropna()
        durations = durations[durations >= 0]
        return {
            "offered_loglines_per_second": offered / duration,
            "completed_loglines_per_second": completed / duration,
            "opening_backlog": opening_backlog,
            "closing_backlog": closing_backlog,
            "backlog_growth": closing_backlog - opening_backlog,
            "latency_samples": len(durations),
            "p95_send_to_first_terminal_seconds": (
                float(durations.quantile(0.95)) / 1_000_000 if len(durations) else None
            ),
        }

    @staticmethod
    def _burst_recovery(
        outcomes: pd.DataFrame, start: datetime, until: datetime, parameters: dict
    ) -> pd.DataFrame:
        offered = outcomes["sent_at"].value_counts()
        first_terminal = outcomes["first_terminal_at"]
        finished = first_terminal[first_terminal >= outcomes["sent_at"]].value_counts()
        backlog = offered.subtract(finished, fill_value=0).sort_index().cumsum()
        lengths = parameters["interval_lengths_in_seconds"]
        indices = parameters["burst_intervals"]
        openings = [
            start + timedelta(seconds=sum(lengths[:index])) for index in indices
        ]
        results = []
        for number, (index, opening) in enumerate(zip(indices, openings), start=1):
            ending = opening + timedelta(seconds=lengths[index])
            cutoff = min(until, openings[number]) if number < len(openings) else until
            before = backlog[backlog.index < opening]
            baseline = int(before.iloc[-1]) if not before.empty else 0
            at_end = backlog[backlog.index <= ending]
            ending_backlog = int(at_end.iloc[-1]) if not at_end.empty else 0
            recovery = backlog[
                (backlog.index > ending)
                & (backlog.index <= cutoff)
                & (backlog <= baseline)
            ]
            seconds = None
            if cutoff >= ending:
                if ending_backlog <= baseline:
                    seconds = 0.0
                elif not recovery.empty:
                    seconds = (recovery.index[0] - ending).total_seconds()
            results.append(
                {
                    "burst": number,
                    "burst_end": ending,
                    "observed_through": cutoff,
                    "pre_burst_backlog": baseline,
                    "backlog_at_burst_end": ending_backlog,
                    "seconds_to_baseline": seconds,
                }
            )
        return pd.DataFrame(results)

    @staticmethod
    def _latency_stats(name: str, samples: pd.Series) -> dict:
        return {
            "measurement": name,
            "samples": len(samples),
            **{
                f"p{percentile}_us": (
                    samples.quantile(percentile / 100) if len(samples) else None
                )
                for percentile in (50, 95, 99)
            },
        }

    @staticmethod
    def _export_throughput(directory: Path, name: str, times: pd.Series, column: str):
        times = times.dropna().sort_values().rename(column)
        totals = times.reset_index(drop=True).to_frame()
        totals["cumulative_count"] = totals.index + 1
        BenchmarkMonitoring._write_csv(
            directory, f"entering_processed/{name}_total.csv", totals
        )
        for unit, freq in (("second", "s"), ("minute", "min"), ("hour", "h")):
            counts = (
                times.dt.floor(freq)
                .value_counts(sort=False)
                .sort_index()
                .rename_axis("time_bucket")
                .reset_index(name="count")
            )
            BenchmarkMonitoring._write_csv(
                directory, f"entering_processed/{name}_per_{unit}.csv", counts
            )

    @staticmethod
    def _write_csv(directory: Path, file_name: str, frame: pd.DataFrame):
        path = directory / file_name
        path.parent.mkdir(parents=True, exist_ok=True)
        frame.to_csv(path, index=False)
