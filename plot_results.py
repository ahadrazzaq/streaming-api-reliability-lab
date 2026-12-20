"""Plot the baseline and fault summaries. Requires matplotlib."""
import argparse
import json
from pathlib import Path

import matplotlib.pyplot as plt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("faults", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()

    fig, (latency, completion) = plt.subplots(1, 2, figsize=(10, 4.2),
                                             layout="constrained")
    all_levels = set()
    for path, label, color in (
        (args.baseline, "Baseline", "#1769AA"),
        (args.faults, "Injected faults", "#B34D17"),
    ):
        rows = sorted(json.loads(path.read_text(encoding="utf-8"))["levels"],
                      key=lambda row: row["concurrency"])
        levels = [row["concurrency"] for row in rows]
        all_levels.update(levels)
        latency.plot(levels, [row["completed_first_event"]["p95_ms"] for row in rows],
                     "o-", label=label, color=color)
        completion.plot(levels, [row["completion_rate_pct"] for row in rows],
                        "o-", label=label, color=color)

    latency.set(title="p95 time to first event", ylabel="Completed streams (ms)", ylim=(0, None))
    completion.set(title="Stream completion", ylabel="All attempts (%)", ylim=(0, 105))
    for axis in (latency, completion):
        axis.set(xlabel="Concurrent client workers", xticks=sorted(all_levels))
        axis.grid(axis="y", alpha=0.25)
        axis.legend(loc="best", frameon=False)
    fig.suptitle("Streaming reliability on a local mock")
    fig.savefig(args.output, dpi=160)


if __name__ == "__main__":
    main()
