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

Start a dedicated stack for one engine at a time with its monitoring agent enabled. Pause all other input sources, including live Zeek. The stack defaults publish the same host ports, so use separate ports and endpoints if keeping both deployments up. Synchronize clocks and use UTC for the heiDGAF stack.

From this repository on Linux, run the comparison suite against the active stack. Repeat the command with the other profile after switching stacks.

```sh
docker compose run --build --rm benchmark_test_runner \
  python -m src.controller.benchmark_controller --profile heidgaf-v1 --suite comparison
```

```sh
docker compose run --rm benchmark_test_runner \
  python -m src.controller.benchmark_controller --profile hamstring-current --suite comparison
```

The comparison suite repeats fixed rates of 5, 10, and 20 loglines/s three times, with 30 seconds of warmup and 120 seconds of measurement at each rate. It finishes with three two-second bursts targeting 50 loglines/s with 60-second baseline intervals at 10 loglines/s. Tune these in `comparison` in [config.yaml](config.yaml). Use the same values, dataset, seed, and machine limits on both deployments. The suite compares warm stacks with drained queues. For independent cold-state measurements, reset the application workers between separately invoked scenarios.

The original configured suite still runs ramp-up, maximum offered load, burst, and long-term tests with `docker compose run --rm benchmark_test_runner`. Select the default engine for that command with `HAMSTRING_BENCHMARK_PROFILE`.

Run an individual plateau from the same image:

```sh
docker compose run --rm benchmark_test_runner \
  python -m src.test_runner.benchmark_test_runner --profile heidgaf-v1 \
  fixed_rate --data_rate 10 --warmup-seconds 30 --measurement-seconds 120
```

The image mounts the DGTA dataset from the sibling `hamstring` checkout. Run directly with Python 3.11 or newer using `python -m pip install -e .` and the same module commands. `HAMSTRING_BENCHMARK_CONFIG` selects an alternate configuration for direct Python runs. Override the topic and group mappings under `profiles` when deploying with renamed Kafka topics or groups. `KAFKA_BOOTSTRAP_SERVERS`, `CLICKHOUSE_HOST`, and `CLICKHOUSE_HTTP_PORT` override connection endpoints. Set `CLICKHOUSE_USER` and `CLICKHOUSE_PASSWORD` for custom credentials. The host defaults connect to Kafka on ports 8097–8099 and ClickHouse HTTP on 8123. `BENCHMARK_TARGET_LABEL` can record the release, commit, or deployment name. For SSH execution, configure the prepared remote checkout and Python under `remote_execution`.

## Read the results

Each run writes `report.pdf`, `metadata.yml`, `graphs/`, and `data/` under `benchmark_results/<run>/`. The comparison suite also writes `summary.csv` and `comparison.yml` under `benchmark_results/<comparison>/`, with one row per scenario and a linkable path to its report. The highest passing tested rate requires every repetition at that rate to drain, meet `min_offered_fraction`, stay within `max_backlog_growth`, and meet the optional `p95_slo_seconds`. This is a result for the tested rates and criteria. Increase the tested rates in guarded steps to find the point where backlog starts growing.

`data/outcomes.csv` contains one row per offered input, with sender, LogServer, and terminal timestamps when observed. The HAMSTRING profile correlates Zeek UIDs through the stored message linkage. The heiDGAF profile gives each input a unique timestamp, matches the full normalized DNS record, and records duplicate or conflicting matches as ambiguous. The comparable endpoint is **send to first terminal outcome**, covering rejection, filtering, or detector completion. A later branch or buffered copy may still do work. `data/latency_summary.csv` reports sample counts and p50/p95/p99 for that endpoint, collector batch wait, and the available stage and handoff spans. Read percentiles alongside outcome coverage. Stage and fill telemetry cover the isolated stack during the observation window.

The runner checks Kafka before sending and between scenarios. It verifies active consumer assignments, watches pipeline and monitoring offsets, and checks for unread committed data when raw lag includes transaction markers. It records offset gaps that already existed at preflight. If it sees retention overtake a consumer during the run, it marks the run incomplete. It checks for terminal outcomes after Kafka catches up and requires a quiet interval before finishing. Set `quiet_seconds` above the collector batch and monitoring flush windows for the stack. `no_progress_seconds` detects stalls. `drain_timeout_seconds` is the overall safety limit; progress can extend the stall window up to that limit. An incomplete run keeps its report where telemetry was available and stops the sequence. Its metadata records the reason, remaining Kafka topics, missing or ambiguous outcomes, and unrelated input.

The fixed-rate report computes backlog growth from inputs offered and first terminal outcomes within the measurement window. `data/burst_recovery.csv` records the time from the end of each spike until that backlog returns to its pre-burst level. An empty recovery time means the backlog stayed above baseline until the next burst or the observation cutoff. Metadata reports time to the last observed terminal event and time to verified drain separately. The verified time includes downstream and monitoring visibility at the polling resolution.

The fixture and first-terminal rule are shared across versions. Compare default configurations to evaluate the full stacks. For detector-only comparisons, match the enabled paths and settings separately. Packet-capture-to-outcome timing requires a separate packet replay measurement.

<!-- LICENSE -->
## License

Distributed under the EUPL License. See `LICENSE` for more information.

<p align="right">(<a href="#readme-top">back to top</a>)</p>
