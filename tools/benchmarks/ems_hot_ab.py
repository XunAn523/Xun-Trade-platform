"""Compare two Release builds of xuntrade_ems_hot_bench. Output times are nanoseconds."""

import argparse
import csv
import json
import statistics
import subprocess
from collections import defaultdict
from pathlib import Path


def summarize(values: list[float]) -> dict[str, float]:
    ordered = sorted(values)
    n = len(ordered)
    return {
        "mean": round(statistics.fmean(ordered), 2),
        "p50": ordered[(500 * n - 1) // 1000],
        "p99": ordered[(990 * n - 1) // 1000],
        "p999": ordered[(999 * n - 1) // 1000],
        "max": ordered[-1],
        "over_10us": sum(v > 10_000 for v in ordered),
        "over_100us": sum(v > 100_000 for v in ordered),
    }


def compare(before: Path, after: Path, out: Path, rounds: int, mode: str) -> dict:
    pooled = {name: defaultdict(list) for name in ("before", "after")}
    runs = {"before": [], "after": []}
    builds = [("before", before), ("after", after)]
    for i in range(rounds):
        for name, exe in builds[:: 1 if i % 2 == 0 else -1]:
            path = out / f"{mode}-{i + 1}-{name}.csv"
            with path.open("wb") as stream:
                subprocess.run([exe.resolve(), mode], stdout=stream, check=True, timeout=35)
            with path.open(encoding="ascii", newline="") as stream:
                rows = list(csv.DictReader(stream))
            if len(rows) != 10_000:
                raise ValueError(f"{path}: expected 10000 complete samples")
            metrics = {}
            for key in rows[0]:
                values = [float(row[key]) for row in rows]
                if key == "idle_mean":
                    values = values[:1]  # One timed batch of a million empty scans per run.
                pooled[name][key].extend(values)
                metrics[key] = summarize(values)
            runs[name].append(metrics)
    return {
        name: {
            "runs": runs[name],
            "pooled": {key: summarize(v) for key, v in data.items()},
        }
        for name, data in pooled.items()
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--rounds", type=int, default=4)
    parser.add_argument("--modes", nargs="+", default=["micro", "2000", "100000"])
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("rounds must be positive")
    if any(mode != "micro" and not mode.isdecimal() for mode in args.modes):
        parser.error("use micro or integer rates")
    args.out.mkdir(parents=True, exist_ok=False)
    result = {}
    for mode in args.modes:
        arg = "--micro" if mode == "micro" else mode
        pair = compare(args.before, args.after, args.out, args.rounds, arg)
        result[mode] = pair
        print(mode, "mean p50 p99 p999 max >10us >100us (ns)", flush=True)
        # Older executables lack timestamps for the additional diagnostic phases.
        for key in dict.fromkeys(k for d in pair.values() for k in d["pooled"]):
            for name, data in pair.items():
                if key in data["pooled"]:
                    print(name, key, *data["pooled"][key].values(), flush=True)
        (args.out / "summary.json").write_text(json.dumps(result, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
