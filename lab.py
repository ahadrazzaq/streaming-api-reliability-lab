"""Run an HTTP streaming benchmark against an in-process loopback mock."""
import argparse
import csv
import http.client
import json
import math
import statistics
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


class MockStream(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"

    def log_message(self, *_args):
        pass

    def send_event(self, kind):
        self.wfile.write(json.dumps({"event": kind}).encode("ascii") + b"\n")
        self.wfile.flush()

    def do_GET(self):
        prefix, _, request_number = self.path.rpartition("/")
        if prefix != "/stream" or not request_number.isdecimal():
            self.send_error(404)
            return
        request_id = int(request_number)
        try:
            self.send_response(200)
            self.send_header("Content-Type", "application/x-ndjson")
            self.end_headers()
            with self.server.capacity:
                fault = self.server.faults
                time.sleep(0.650 if fault and request_id % 10 == 0 else 0.025)
                self.send_event("data")
                time.sleep(0.020)
                self.send_event("data")
                if not (fault and request_id % 10 == 5):
                    self.send_event("done")
        except (BrokenPipeError, ConnectionResetError):
            pass


@dataclass
class Measurement:
    request_id: int
    concurrency: int
    outcome: str
    http_status: int | None
    first_event_ms: float | None
    total_ms: float


def measure(request_id, *, port, concurrency, timeout):
    http_status = None
    first_event_ms = None
    outcome = "incomplete"
    started = time.perf_counter()
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        connection.request("GET", f"/stream/{request_id}")
        with connection.getresponse() as response:
            http_status = response.status
            if http_status != 200:
                outcome = "http_error"
            else:
                for line in response:
                    kind = json.loads(line)["event"]
                    if kind == "data" and first_event_ms is None:
                        first_event_ms = (time.perf_counter() - started) * 1000
                    if kind == "done":
                        outcome = "complete" if first_event_ms is not None else "invalid_event"
                        break
    except TimeoutError:
        outcome = "timeout"
    except (ValueError, KeyError, TypeError):
        outcome = "invalid_event"
    except (OSError, http.client.HTTPException):
        outcome = "transport_error"
    finally:
        total_ms = (time.perf_counter() - started) * 1000
        connection.close()
    return Measurement(request_id, concurrency, outcome, http_status,
                       first_event_ms, total_ms)


def latency_summary(values):
    if not values:
        return {"p50_ms": None, "p95_ms": None}
    ordered = sorted(values)
    p95 = ordered[math.ceil(0.95 * len(ordered)) - 1]
    return {"p50_ms": round(statistics.median(values), 2), "p95_ms": round(p95, 2)}


def run_level(level, *, requests, capacity, timeout, faults):
    # Start each level with an empty mock and the same request IDs.
    with ThreadingHTTPServer(("127.0.0.1", 0), MockStream) as server:
        server.capacity = threading.BoundedSemaphore(capacity)
        server.faults = faults
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            worker = partial(measure, port=server.server_port, concurrency=level,
                             timeout=timeout)
            started = time.perf_counter()
            with ThreadPoolExecutor(max_workers=level) as pool:
                rows = list(pool.map(worker, range(1, requests + 1)))
            elapsed = time.perf_counter() - started
        finally:
            server.shutdown()
            thread.join()

    complete = [row for row in rows if row.outcome == "complete"]
    outcomes = ("complete", "timeout", "incomplete", "http_error",
                "invalid_event", "transport_error")
    summary = {
        "concurrency": level,
        "requests": len(rows),
        "outcomes": {
            outcome: sum(row.outcome == outcome for row in rows)
            for outcome in outcomes
        },
        "completion_rate_pct": round(100 * len(complete) / len(rows), 2),
        "completed_per_second": round(len(complete) / elapsed, 2),
        "completed_first_event": latency_summary([row.first_event_ms for row in complete]),
        "completed_total": latency_summary([row.total_ms for row in complete]),
    }
    return rows, summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--requests", type=int, default=40, help="Requests per level")
    parser.add_argument("--concurrency", type=int, nargs="+", default=[1, 4, 8])
    parser.add_argument("--capacity", type=int, default=2, help="Mock stream slots")
    parser.add_argument("--timeout", type=float, default=0.4, help="Socket timeout in seconds")
    parser.add_argument("--faults", action="store_true", help="Inject slow and incomplete streams")
    parser.add_argument("--out", type=Path, default=Path("results/latest"))
    args = parser.parse_args()
    if args.capacity < 1 or args.requests < 1:
        parser.error("capacity and requests must be positive")
    if any(level < 1 or level > args.requests for level in args.concurrency):
        parser.error("concurrency levels must be between 1 and requests")
    if len(set(args.concurrency)) != len(args.concurrency):
        parser.error("concurrency levels must be unique")
    if not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error("timeout must be finite and positive")

    args.out.mkdir(parents=True, exist_ok=False)
    rows, summaries = [], []
    for level in args.concurrency:
        level_rows, summary = run_level(level, requests=args.requests,
                                       capacity=args.capacity, timeout=args.timeout,
                                       faults=args.faults)
        rows.extend(level_rows)
        summaries.append(summary)
        print(f"Concurrency {level:>2} | completion {summary['completion_rate_pct']:>6.2f}%"
              f" | p95 first event (ms) {summary['completed_first_event']['p95_ms']}")

    with (args.out / "requests.csv").open("w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fieldnames=list(Measurement.__annotations__),
                                lineterminator="\n")
        writer.writeheader()
        writer.writerows(asdict(row) for row in rows)
    report = {"capacity": args.capacity, "socket_timeout_s": args.timeout,
              "faults_enabled": args.faults, "levels": summaries}
    (args.out / "summary.json").write_text(json.dumps(report, indent=2) + "\n",
                                           encoding="utf-8")


if __name__ == "__main__":
    main()
