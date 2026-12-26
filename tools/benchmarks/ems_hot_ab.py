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


def compare(
    before: Path,
    after: Path,
    out: Path,
    rounds: int,
    mode: str,
    diagnose_after: bool = False,
    catch_up_after: bool = False,
) -> dict:
    pooled = {name: defaultdict(list) for name in ("before", "after")}
    runs = {"before": [], "after": []}
    builds = [("before", before), ("after", after)]
    for i in range(rounds):
        for name, exe in builds[:: 1 if i % 2 == 0 else -1]:
            path = out / f"{mode}-{i + 1}-{name}.csv"
            with path.open("wb") as stream:
                flags = ["--diagnose"] if name == "after" and diagnose_after else []
                if name == "after" and catch_up_after:
                    flags.append("--catch-up")
                subprocess.run([exe.resolve(), *flags, mode], stdout=stream, check=True, timeout=35)
            with path.open(encoding="ascii", newline="") as stream:
                rows = list(csv.DictReader(stream))
            if len(rows) != 10_000:
                raise ValueError(f"{path}: expected 10000 complete samples")
            metrics = {}
            for key in rows[0]:
                if key.endswith("_ns") or key in {
                    "sequence",
                    "producer",
                    "ahead",
                    "depth",
                    "previous_callback",
                    "handlers",
                    "previous_cpu",
                    "cpu",
                    "thread_cycles",
                    "run_process_faults",
                }:
                    continue  # IDs, counts and absolute clock values are not latency distributions.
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


def analyze_handoff(paths: list[Path]) -> dict:
    """Use per-order phases and lane depths, never sums of independent percentiles."""
    samples = []
    for path in paths:
        with path.open(encoding="ascii", newline="") as stream:
            rows = [{k: int(v) for k, v in row.items()} for row in csv.DictReader(stream)]
        if len(rows) != 10_000:
            raise ValueError(f"{path}: incomplete run")
        for index, r in enumerate(rows):
            if (
                r["sequence"] != index + 257
                or r["producer"] != index % 4 + 1
                or sum(
                    r[k]
                    for k in (
                        "prepare",
                        "release_window",
                        "handoff_min",
                        "observed_to_owner",
                        "owner_to_sdk",
                    )
                )
                != r["command"]
                or not r["attempt_ns"] <= r["pre_release_ns"] <= r["post_release_ns"]
                or not r["pre_release_ns"] <= r["observed_ns"]
                or not 0 < r["previous_callback_ns"] <= r["observed_ns"]
                or not r["depth"]
            ):
                raise ValueError(f"{path}: bad handoff row {index + 1}")
            samples.append((path.name, r))
    if not samples:
        raise ValueError("no diagnostic samples")
    p999 = summarize([r["command"] for _, r in samples])["p999"]

    def group(rows):
        total = sum(r["command"] for r in rows)
        return {
            "orders": len(rows),
            "ahead_at_push": sum(r["ahead"] > 0 for r in rows),
            "depth_over_one": sum(r["depth"] > 1 for r in rows),
            "max_ahead": max(r["ahead"] for r in rows),
            "max_depth": max(r["depth"] for r in rows),
            "previous_callback_since_attempt": sum(
                r["previous_callback_ns"] >= r["attempt_ns"] for r in rows
            ),
            "observed_before_return_clock": sum(
                r["observed_ns"] < r["post_release_ns"] for r in rows
            ),
            "handoff_majority": sum(2 * r["handoff_min"] > r["command"] for r in rows),
            "handoff_min_share_pct": round(100 * sum(r["handoff_min"] for r in rows) / total, 3)
            if total
            else None,
            "by_lane": [sum(r["producer"] == lane for r in rows) for lane in range(1, 5)],
        }

    worst_file, worst = max(samples, key=lambda item: item[1]["command"])
    return {
        "all": group([r for _, r in samples]),
        "p999_ns": p999,
        "tail": group([r for _, r in samples if r["command"] >= p999]),
        "max_file": worst_file,
        "max_sample": {k: v for k, v in worst.items() if not k.endswith("_ns")},
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--rounds", type=int, default=4)
    parser.add_argument("--modes", nargs="+", default=["micro", "2000", "100000"])
    parser.add_argument(
        "--diagnose-after", action="store_true", help="probe release and head on the second build"
    )
    parser.add_argument(
        "--catch-up-after",
        action="store_true",
        help="enable one additional order per backlogged lane on the second build",
    )
    args = parser.parse_args()
    if args.diagnose_after and "micro" in args.modes:
        parser.error("diagnostics require numeric rates")
    if args.rounds < 1:
        parser.error("rounds must be positive")
    if any(mode != "micro" and not mode.isdecimal() for mode in args.modes):
        parser.error("use micro or integer rates")
    args.out.mkdir(parents=True, exist_ok=False)
    setup = {
        "rounds": args.rounds,
        "modes": args.modes,
        "diagnose_after": args.diagnose_after,
        "catch_up_after": args.catch_up_after,
        "before": args.before.name,
        "after": args.after.name,
    }
    (args.out / "setup.json").write_text(json.dumps(setup, indent=2), encoding="utf-8")
    result = {}
    for mode in args.modes:
        arg = "--micro" if mode == "micro" else mode
        pair = compare(
            args.before,
            args.after,
            args.out,
            args.rounds,
            arg,
            args.diagnose_after,
            args.catch_up_after,
        )
        if args.diagnose_after:
            pair["after"]["handoff"] = analyze_handoff(sorted(args.out.glob(f"{mode}-*-after.csv")))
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
