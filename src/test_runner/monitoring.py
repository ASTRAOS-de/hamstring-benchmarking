"""Read and export benchmark telemetry from the current HAMSTRING schema."""

import os
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
from clickhouse_connect import get_client

from src import BASE_DIR
from src.base.logging_config import get_logger
from src.base.setup_config import setup_config
from src.base.utils import TimeUtils

LOGGER = get_logger("test_runner.monitoring")
SQL_DIR = BASE_DIR / "resources" / "sql"
OUTCOMES_SQL = (SQL_DIR / "run_outcomes.sql").read_text().strip()
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
LATENCY_STAGES = {
    "logserver": ("server_log", "log_storage.logserver"),
    "collector": ("logline", "log_collection.collector"),
    "batch_handler": ("logline", "log_collection.batch_handler"),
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
    def __init__(self):
        monitoring = setup_config()["environment"]["monitoring"]
        server = monitoring["clickhouse_server"]
        self.poll_seconds = float(monitoring["poll_seconds"])
        self.quiet_seconds = float(monitoring["quiet_seconds"])
        self.timeout_seconds = float(monitoring["drain_timeout_seconds"])
        if not 0 < self.poll_seconds <= self.quiet_seconds < self.timeout_seconds:
            raise ValueError(
                "Monitoring times must satisfy 0 < poll <= quiet < drain timeout"
            )
        self.client = get_client(
            host=os.getenv("CLICKHOUSE_HOST", server["hostname"]),
            port=int(os.getenv("CLICKHOUSE_HTTP_PORT", server["http_port"])),
            database=server["database"],
            username=os.getenv("CLICKHOUSE_USER", "default"),
            password=os.getenv("CLICKHOUSE_PASSWORD", "hamstring"),
            connect_timeout=10,
            send_receive_timeout=30,
        )

    def close(self):
        self.client.close()

    def check_schema(self):
        """Check required columns and views before offering any traffic."""
        params = dict(
            _timestamp_parameters(TimeUtils.now(), TimeUtils.now()),
            input_prefix="schema-check-",
        )
        self.client.query(f"SELECT count() FROM ({OUTCOMES_SQL})", parameters=params)
        for name in ("stage_latencies", "fill_levels"):
            sql = (SQL_DIR / f"{name}.sql").read_text()
            self.client.query(f"SELECT * FROM ({sql}) LIMIT 0", parameters=params)

    def wait_for_outcomes(
        self, start: datetime, input_prefix: str, acknowledged: int
    ) -> Observation:
        """Wait for all acknowledged inputs to have a terminal event and for those events to settle."""
        deadline = time.monotonic() + self.timeout_seconds
        stable_since = time.monotonic()
        previous = None
        sql = f"""SELECT count(), countIf(last_terminal_at IS NOT NULL),
            sum(terminal_event_count), max(last_terminal_at) FROM ({OUTCOMES_SQL})"""
        while True:
            until = TimeUtils.now()
            params = dict(
                _timestamp_parameters(start, until), input_prefix=input_prefix
            )
            progress = self.client.query(sql, parameters=params).result_rows[0]
            now = time.monotonic()
            if progress != previous:
                stable_since = now
                previous = progress
                LOGGER.info(
                    "Observed %s received and %s terminal of %s acknowledged inputs",
                    *progress[:2],
                    acknowledged,
                )
            received, terminal = progress[:2]
            if not acknowledged:
                return Observation(until, settled=False)
            if (
                received == terminal == acknowledged
                and now - stable_since >= self.quiet_seconds
            ):
                return Observation(until, settled=True)
            if now >= deadline:
                return Observation(until, settled=False)
            time.sleep(min(self.poll_seconds, deadline - now))

    def export(
        self, directory: Path, start: datetime, until: datetime, input_prefix: str
    ) -> dict:
        params = _timestamp_parameters(start, until)
        outcomes = self.client.query_df(
            OUTCOMES_SQL + " ORDER BY received_at",
            parameters=dict(params, input_prefix=input_prefix),
        )
        stages = self.client.query_df(
            (SQL_DIR / "stage_latencies.sql").read_text(), parameters=params
        )
        fill = self.client.query_df(
            (SQL_DIR / "fill_levels.sql").read_text(), parameters=params
        )
        unrelated = self.client.query(
            """SELECT count() FROM server_logs
            WHERE timestamp_in >= fromUnixTimestamp64Micro({since_us:Int64})
              AND timestamp_in <= fromUnixTimestamp64Micro({until_us:Int64})
              AND NOT startsWith(JSONExtractString(message_text, 'uid'), {input_prefix:String})""",
            parameters=dict(params, input_prefix=input_prefix),
        ).result_rows[0][0]

        for column in ("received_at", "first_terminal_at", "last_terminal_at"):
            outcomes[column] = pd.to_datetime(
                outcomes[column], utc=True
            ).dt.tz_localize(None)
        for frame, column in ((stages, "time"), (fill, "timestamp")):
            frame[column] = pd.to_datetime(frame[column], utc=True).dt.tz_localize(None)
        outcomes["first_terminal_us"] = (
            outcomes["first_terminal_at"] - outcomes["received_at"]
        ).dt.total_seconds() * 1_000_000
        outcomes["last_terminal_us"] = (
            outcomes["last_terminal_at"] - outcomes["received_at"]
        ).dt.total_seconds() * 1_000_000
        self._write_csv(directory, "outcomes.csv", outcomes)
        self._write_csv(directory, "stage_latencies.csv", stages)
        self._export_throughput(
            directory, "entering", outcomes["received_at"], "timestamp_in"
        )
        self._export_throughput(
            directory, "processed", outcomes["last_terminal_at"], "timestamp"
        )

        stats = []
        for name, (family, stage) in LATENCY_STAGES.items():
            samples = stages.loc[
                (stages["family"] == family) & (stages["stage"] == stage),
                ["time", "value"],
            ]
            self._write_csv(directory, f"latencies/{name}.csv", samples)
            stats.append(self._latency_stats(name, samples["value"]))
        for label in ("first", "last"):
            samples = outcomes[
                [f"{label}_terminal_at", f"{label}_terminal_us"]
            ].dropna()
            samples.columns = ["time", "value"]
            samples = samples[samples["value"] >= 0].sort_values("time")
            self._write_csv(directory, f"latencies/{label}_terminal.csv", samples)
            stats.append(self._latency_stats(f"{label}_terminal", samples["value"]))
        self._write_csv(directory, "latency_summary.csv", pd.DataFrame(stats))
        for name, (stage, entry_type) in FILL_LEVELS.items():
            samples = fill.loc[
                (fill["stage"] == stage) & (fill["entry_type"] == entry_type),
                ["timestamp", "entry_count"],
            ]
            self._write_csv(directory, f"log_volumes/{name}.csv", samples)

        received = len(outcomes)
        terminal = int(outcomes["last_terminal_at"].count())
        elapsed = _elapsed_seconds(
            outcomes["last_terminal_at"].max(), start.replace(tzinfo=None)
        )
        return {
            "received": received,
            "terminal": terminal,
            "without_terminal": received - terminal,
            "other_logserver_rows_in_window": unrelated,
            "time_to_last_terminal_seconds": elapsed,
            "terminal_loglines_per_second": (
                terminal / elapsed if elapsed and elapsed > 0 else None
            ),
            **{
                name: int(outcomes[name].sum())
                for name in ("rejected", "allowlisted", "detector_processed", "alerted")
            },
        }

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
