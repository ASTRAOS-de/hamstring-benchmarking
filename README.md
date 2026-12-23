<a id="readme-top"></a>

<!-- PROJECT LOGO -->
<br />
<div align="center">
  <a href="https://github.com/Hamstring-NDR/hamstring">
    <img src="./assets/benchmarking-logo.png" alt="Logo">
  </a>

<h3 align="center">HAMSTRING Benchmarking Suite</h3>

  <p align="center">
    Performance validation, stress testing, and stability analysis for the Hamstring NDR.
    <br />
    <br />
    <a href="https://github.com/Hamstring-NDR/hamstring-benchmarking/issues/new?labels=bug&template=bug-report---.md">Report Bug</a>
    ·
    <a href="https://github.com/Hamstring-NDR/hamstring-benchmarking/issues/new?labels=enhancement&template=feature-request---.md">Request Feature</a>
  </p>
</div>

## Benchmark either version

Use one checkout and pick a profile. Both profiles inject the same seeded DNS workload at LogServer's Kafka input.

| Profile | Engine and database | Default Kafka input |
| --- | --- | --- |
| `hamstring-current` | Current HAMSTRING with `server_log_to_logline`, `server_log_terminal_events`, and `pipeline_latency_current_values` | `hamstring_input-dns` |
| `heidgaf-v1` | heiDGAF `v1.0.0` and `v1.0.1` with `dns_loglines`, `failed_dns_loglines`, and the original stage timestamps | `pipeline-logserver_in` |

The `hamstring-current` profile tracks the default DGA route. If you enable another route in HAMSTRING, add its Kafka topics under `profiles.hamstring-current.consumer_topics` in the benchmark configuration.

## Set up the services manually

Run the commands below from the `hamstring-benchmarking` checkout on a dedicated Linux host, with `hamstring` and, for legacy tests, `heiDGAF` checked out as siblings. The runner needs `../hamstring/data/dgta/dgta-benchmark.parquet` for either profile. Run one engine at a time. Both Compose stacks use fixed broker and database container names and publish Kafka on ports 8097–8099 and ClickHouse on 8123. Keep Zeek, packet replay, and other producers off the benchmark stack. Use synchronized clocks and UTC for heiDGAF.

### HAMSTRING

Use the development profile to build the pipeline from the selected HAMSTRING checkout. A new Compose project name gives the run fresh Kafka and ClickHouse volumes. Keep the same shell for the setup, benchmark, and teardown commands.

```bash
docker compose -f docker/docker-compose.yml --profile dev up -d kafka1 kafka2 kafka3 clickhouse-server \
monitoring_agent-dev logserver-dev logcollector-dev prefilter-dev inspector-dev detector-dev alerter-dev prometheus grafana kafka-exporter
```

The service list includes the monitoring agent. The runner checks the telemetry schema, consumer assignments, and drain before sending its own DNS traffic.

### heiDGAF v1

Take down the dedicated HAMSTRING benchmark stack before switching engines. Choose `v1.0.0` or `v1.0.1`. Use a separate worktree for the tag. Legacy Compose requires `MOUNT_PATH`, so supply an empty file to keep file input empty.

```bash
export HOST_IP=127.0.0.1
legacy_tag=v1.0.0
legacy_checkout="$PWD/../heiDGAF-bench-$legacy_tag"
git -C ../heiDGAF worktree add --detach "$legacy_checkout" "$legacy_tag"
MOUNT_PATH="$(mktemp)"
chmod 644 "$MOUNT_PATH"
export MOUNT_PATH
benchmark_project="heidgaf-bench-$(date -u +%Y%m%d%H%M%S)"
benchmark_profile=heidgaf-v1

benchmark_stack() {
  docker compose -p "$benchmark_project" -f "$legacy_checkout/docker/docker-compose.yml" "$@"
}

benchmark_stack up -d --build --wait zookeeper kafka1 kafka2 kafka3 clickhouse-server \
  grafana monitoring_agent logserver logcollector prefilter inspector detector
benchmark_stack ps
```

For another run at the same tag, reuse the worktree and choose a new project name after taking down the previous benchmark stack.

### Run the benchmark

Run the comparison suite against the engine you started. Record the engine revision and configuration with the results. Use the same workload configuration, dataset, seed, and machine limits for both engines.

```bash
docker compose run --build --rm benchmark_test_runner \
  python -m src.controller.benchmark_controller --profile "$benchmark_profile" --suite comparison
```

The comparison suite repeats fixed rates of 5, 10, and 20 loglines/s three times, with 30 seconds of warmup and 120 seconds of measurement at each rate. It finishes with three two-second bursts targeting 50 loglines/s with 60-second baseline intervals at 10 loglines/s. Tune these in `comparison` in [config.yaml](config.yaml). The suite keeps the application workers running between scenarios and checks that Kafka has drained before sending the next load.

The original configured suite still runs ramp-up, maximum offered load, burst, and long-term tests with `docker compose run --rm benchmark_test_runner`. Select the default engine for that command with `HAMSTRING_BENCHMARK_PROFILE`.

For independent measurements with known initial state, run one plateau per fresh stack. Start a new Compose project with the steps above before each trial. Fresh workers start with empty collector context and fresh inspector model state. This example applies a fixed 30-second warmup before measurement. Set `--warmup-seconds 0` to measure from startup state.

```bash
docker compose run --build --rm benchmark_test_runner \
  python -m src.test_runner.benchmark_test_runner --profile "$benchmark_profile" \
  fixed_rate --data_rate 10 --warmup-seconds 30 --measurement-seconds 120
```

After the run, take down the dedicated stack from the same shell. The command keeps its data volumes and the benchmark reports.

```bash
benchmark_stack down
```

The image mounts the DGTA dataset from the sibling `hamstring` checkout. Run directly with Python 3.11 or newer using `python -m pip install -e .` and the same module commands. `HAMSTRING_BENCHMARK_CONFIG` selects an alternate configuration for direct Python runs. Override the topic and group mappings under `profiles` when deploying with renamed Kafka topics or groups. `KAFKA_BOOTSTRAP_SERVERS`, `CLICKHOUSE_HOST`, and `CLICKHOUSE_HTTP_PORT` override connection endpoints. Set `CLICKHOUSE_USER` and `CLICKHOUSE_PASSWORD` for custom credentials. The host defaults connect to Kafka on ports 8097–8099 and ClickHouse HTTP on 8123. `BENCHMARK_TARGET_LABEL` can record the release, commit, or deployment name. For SSH execution, configure the prepared remote checkout and Python under `remote_execution`.

## Read the results

Each run writes `report.pdf`, `metadata.yml`, `graphs/`, and `data/` under `benchmark_results/<run>/`. The comparison suite also writes `summary.csv` and `comparison.yml` under `benchmark_results/<comparison>/`, with one row per scenario and a linkable path to its report. The highest passing tested rate requires every repetition at that rate to drain, meet `min_offered_fraction`, stay within `max_backlog_growth`, and meet the optional `p95_slo_seconds`. This is a result for the tested rates and criteria. Increase the tested rates in guarded steps to find the point where backlog starts growing.

`data/outcomes.csv` contains one row per offered input, with sender, LogServer, and terminal timestamps when observed. The HAMSTRING profile correlates Zeek UIDs through the stored message linkage. The heiDGAF profile gives each input a unique timestamp, matches the full normalized DNS record, and records duplicate or conflicting matches as ambiguous. The comparable endpoint is **send to first terminal outcome**, covering rejection, filtering, or detector completion. A later branch or buffered copy may still do work. `data/latency_summary.csv` reports sample counts and p50/p95/p99 for that endpoint, collector batch wait, and the available stage and handoff spans. Read percentiles alongside outcome coverage. Stage and fill telemetry cover the isolated stack during the observation window.

The runner checks Kafka before sending and between scenarios. It verifies active consumer assignments, watches pipeline and monitoring offsets, and checks every positive offset gap for open transactions or unread committed records. Kafka can be drained even when raw lag includes transaction markers. The runner records offset gaps that already existed at preflight. If it sees retention overtake a consumer during the run, it marks the run incomplete. It tracks terminal outcomes as Kafka drains and requires both full outcome coverage and a quiet interval before finishing. Set `quiet_seconds` above the collector batch and monitoring flush windows for the stack. `no_progress_seconds` detects stalls. Progress can extend the stall window up to `drain_timeout_seconds`. An incomplete run keeps its report where telemetry was available. The custom suite stops at the first failure. The comparison suite attempts each scenario with its own drain preflight and returns a failing status if any scenario failed. Run metadata records the reason, remaining Kafka topics, missing or ambiguous outcomes, and unrelated input.

For `heidgaf-v1`, the runner reads Kafka directly for LogServer receipts and terminal outcomes. It uses read-only assignments without consumer group commits. Before each scenario it checks that the retained inputs have matching Kafka receipts and that the pipeline is quiet. It then uses the Kafka offsets from preflight to read only new inputs, receipts, parsed or rejected records, and terminal stage events during drain. Each acknowledged input must match an unambiguous terminal outcome. Keep Kafka retention long enough for the runner to read these records. A run with missing evidence remains incomplete.

The original heiDGAF LogServer and monitoring consumers do not commit offsets. Their lag is reported as unavailable. The downstream drain checks still use committed offsets. Legacy reports use Kafka for first and last terminal latency and throughput. Stage timing, fill levels, and open batches still come from ClickHouse and can have gaps if the legacy monitoring agent loses rows. The current HAMSTRING profile uses ClickHouse for outcome verification.

The fixed-rate report computes backlog growth from inputs offered and first terminal outcomes within the measurement window. `data/burst_recovery.csv` records the time from the end of each spike until that backlog returns to its pre-burst level. An empty recovery time means the backlog stayed above baseline until the next burst or the observation cutoff. Metadata reports time to the last observed terminal event and time to verified drain separately. The verified time includes downstream and monitoring visibility at the polling resolution.

The **Pipeline backlog** page aligns first-terminal throughput with sampled Kafka offset lag per consumer stage. Samples cover sending and drain at the configured polling cadence. `data/kafka_topic_backlog.csv` and `data/kafka_stage_backlog.csv` contain the timeline. Blank lag values indicate an unavailable sample. `data/kafka_stage_backlog_summary.csv` records the preflight sample, sampled peak, last sample at or before send end, cutoff, and growth between the first and last samples in the measurement window. Other scenarios use the sending window for growth. Comparison `summary.csv` lists the stages with sampled growth alongside the first-terminal throughput results. Offset lag can include transaction markers.

`data/open_batches.csv` lists inspector and detector batches with a recorded start and no matching finish at the cutoff. The report labels these **in flight, progress unknown**. This uses a single ClickHouse read when generating the report. Other stages are still covered by the Kafka lag chart where their topics are available.

The fixture and first-terminal rule are shared across versions. Compare default configurations to evaluate the full stacks. For detector-only comparisons, match the enabled paths and settings separately. Packet-capture-to-outcome timing requires a separate packet replay measurement.

<!-- LICENSE -->
## License

Distributed under the EUPL License. See `LICENSE` for more information.

<p align="right">(<a href="#readme-top">back to top</a>)</p>
