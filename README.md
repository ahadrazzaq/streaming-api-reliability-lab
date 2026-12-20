# Streaming API Reliability Lab

How does client concurrency affect stream latency and completion when an API can serve only two streams at a time?

This Python project compares sequential and concurrent clients against a mock HTTP API on loopback. It records newline-delimited JSON events and distinguishes a completed stream from an HTTP 200 response whose body ends early. The workload is synthetic and runs without credentials or external services.

## Windows benchmark results

The local mock used two stream slots and a 400 ms socket timeout. Both runs compared one, four, and eight client workers. The fault run sent 40 requests at each level.

| Workers | Baseline completion | Baseline first-event p95 | Fault-run completion | Fault-run first-event p95 | Fault-run timeouts | Fault-run incomplete | Fault-run completions/sec |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 100% | 43.36 ms | 32/40 (80%) | 42.72 ms | 4 | 4 | 8.71 |
| 4 | 100% | 74.48 ms | 32/40 (80%) | 325.70 ms | 4 | 4 | 15.89 |
| 8 | 100% | 167.83 ms | 21/40 (52.5%) | 369.98 ms | 17 | 2 | 11.92 |

![Windows benchmark chart showing p95 first-event latency rising with concurrency and fault-run completion falling to 52.5 percent at eight workers](examples/benchmark.png)

Without injected faults, every stream completed, while first-event p95 rose from 43.36 ms at one worker to 167.83 ms at eight. With faults enabled, increasing from four to eight workers raised timeouts from 4 to 17 and reduced completed throughput by about 25%.

At one worker, first-event p95 was similar in both runs even though eight fault-run requests failed to complete. The latency percentiles describe completed streams, so read them alongside completion rate. These measurements come from one Windows run per scenario on a local mock. Timing and concurrent outcomes can vary on another run.

## Reproduce locally

Use Python 3.10 or newer. Run these commands from the repository root in Windows CMD.

```bat
py lab.py --requests 40 --concurrency 1 4 8 --capacity 2 --timeout 0.4 --out results/baseline
py lab.py --requests 40 --concurrency 1 4 8 --capacity 2 --timeout 0.4 --faults --out results/faults
```

Use a fresh output directory for each run. The benchmark uses the Python standard library. To regenerate the chart, install Matplotlib and run:

```bat
py -m pip install matplotlib
py plot_results.py results/baseline/summary.json results/faults/summary.json results/benchmark.png
```

## Experiment design

- Each concurrency level starts a fresh mock server on an ephemeral loopback port. A thread pool sends the same numbered requests at each level. A bounded semaphore limits how many streams can produce events at once.
- A normal stream waits 25 ms before its first data event, then waits 20 ms before sending a second data event and a completion marker. With faults enabled, request IDs ending in 0 wait 650 ms before their first event. IDs ending in 5 close the connection without sending the completion marker.
- First-event latency starts immediately before the request and ends when the client reads the first data event. Total time ends when the client observes completion, EOF, or an error. Timing starts inside the client worker, after thread-pool scheduling. The socket timeout applies to blocking socket operations and can allow longer total request times.
- The summary reports p50 as the median and p95 using the nearest-rank method. Throughput counts completed streams per second of client batch wall time. Completion requires both a data event and the final marker.

## Outputs

- `requests.csv` has one row per attempt with the request ID, concurrency, outcome, HTTP status when available, first-event latency when observed, and total elapsed time.
- `summary.json` records the configuration, outcome counts, completion rate, throughput, and latency percentiles by level.
- The checked-in Windows samples contain the [baseline console metrics](examples/baseline/summary.json) and the [full fault-run summary](examples/faults/summary.json). Running the benchmark locally generates the per-request CSV files.
