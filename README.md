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

## What the suite measures

The four scenarios inject deterministic, Zeek-format DNS loglines into HAMSTRING's LogServer input. They measure pipeline throughput and latency from LogServer to an observed terminal event. Configure the workload in [config.yaml](config.yaml).

| Scenario | Default workload |
| --- | --- |
| Ramp-up | 1, 10, 50, 100, 150, then 200 loglines/s for 30 seconds each |
| Burst | 20 loglines/s baseline with three two-second spikes targeting 10,000 loglines/s |
| Maximum throughput | Target 10,000 loglines/s for 60 seconds |
| Long term | 15 loglines/s for 10 minutes |

## Run against HAMSTRING

1. Start a dedicated HAMSTRING stack with DNS enabled for LogServer and the Monitoring Agent running. Use the current ClickHouse schema with `server_log_to_logline`, `server_log_terminal_events`, and `pipeline_latency_current_values`. Let previous work drain and pause Zeek and any other input sources. Restart stateful workers between independent comparison runs when their previous state could affect a result.
2. From this checkout, install the runner with Python 3.11 or newer.

   ```sh
   python3 -m venv .venv
   . .venv/bin/activate
   python -m pip install -e .
   ```

3. Set `environment.kafka_topics.pipeline.logserver_in` to the DNS input topic from the HAMSTRING configuration. The default is `hamstring_input-dns`. The host defaults connect to Kafka on ports 8097–8099 and ClickHouse HTTP on 8123. Override endpoints with `KAFKA_BOOTSTRAP_SERVERS`, `CLICKHOUSE_HOST`, and `CLICKHOUSE_HTTP_PORT`, and set `CLICKHOUSE_USER` and `CLICKHOUSE_PASSWORD` to match the stack if needed. The default workload reads the DGTA parquet from a sibling `hamstring` checkout. `workload.dataset_path` accepts an absolute path or a path relative to the benchmarking checkout.
4. Run all configured tests, or select an individual scenario.

   ```sh
   python -m src.controller.benchmark_controller
   python -m src.test_runner.benchmark_test_runner ramp_up --data_rates 10,50 --durations 30,30
   python -m src.test_runner.benchmark_test_runner maximum_throughput --length 60 --data_rate 10000
   ```

For remote execution, set `remote_execution` in the controller configuration to point at a prepared remote checkout and its Python environment. For a local Linux Docker run, `docker compose run --build --rm benchmark_test_runner` uses host networking and saves results into the checkout. The default mounts the DGTA dataset from the sibling HAMSTRING checkout. A separate local configuration can be selected with `HAMSTRING_BENCHMARK_CONFIG` when running directly with Python.

## Results

Find `report.pdf`, `metadata.yml`, `graphs/`, and `data/` in `benchmark_results/<run>/`. The runner uses read-only ClickHouse queries. Each generated input carries a unique Zeek UID, which the runner uses to reconcile Kafka delivery acknowledgements with LogServer receipts and terminal events. `metadata.yml` records planned and attempted load, acknowledgements, failures, received inputs, observed outcomes, and the time to the last observed terminal event. A run with missing outcomes, failed delivery, or unrelated input is marked incomplete. The controller stops the sequence on an incomplete run so its backlog cannot spill into a later scenario.

`data/outcomes.csv` contains one row per observed input, including first and last terminal timestamps. Outcome flags can overlap when multiple branches process the same input. `data/latency_summary.csv` gives p50, p95, and p99 with sample counts for LogServer-to-terminal timings, measured stages, and the available Kafka handoff timings. `data/stage_latencies.csv` and the fill-level plots use all telemetry in the run window and require an isolated stack.

A terminal observation means at least one branch rejected, filtered, or finished the input. The runner waits for an outcome for each acknowledged input and for the outcome telemetry to settle. Set `quiet_seconds` above the longest collector batch and monitoring flush window for the stack. For comparisons that require all branches to finish, check the pipeline and monitoring Kafka consumer groups for outstanding work. Use synchronized clocks across the runner and HAMSTRING workers. To measure latency starting at packet capture, use Zeek PCAP replay with a capture-side clock instead of the four Kafka load scenarios.

<!-- LICENSE -->
## License

Distributed under the EUPL License. See `LICENSE` for more information.

<p align="right">(<a href="#readme-top">back to top</a>)</p>
