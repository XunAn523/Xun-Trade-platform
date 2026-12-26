"""Compare native EMS handoff at matched offered time and matched order count.

Each block pairs one 10k-order run at 100k/s with five 10k-order runs at 500k/s.
The first of the five also gives the equal-count comparison. Analysis runs after traffic.
"""

import argparse
import csv
import json
import statistics
import subprocess
from pathlib import Path

from tools.benchmarks.ems_hot_ab import summarize

SLOW, FAST = 100_000, 500_000
COUNT = 10_000
FIELDS = (
    "to_owner",
    "owner_to_sdk",
    "command",
    "callback",
    "driver_late",
    "sdk",
    "scheduled_to_owner",
    "scheduled_to_sdk",
)


def schedule(blocks):
    for block in range(blocks):
        # Alternate which rate starts the block, and reverse the two builds at each pair.
        rates = [SLOW] + [FAST] * 5
        if block % 2:
            rates.reverse()
        for slot, rate in enumerate(rates):
            repeat = 0 if rate == SLOW else slot - int(block % 2 == 0)
            builds = ["before", "after"]
            if (block + block // 2 + slot) % 2:
                builds.reverse()
            for build in builds:
                yield block, rate, repeat, build


def filename(block, rate, repeat, build):
    return f"{block:02d}-{rate}-{repeat}-{build}.csv"


def collect(args):
    args.out.mkdir(parents=True, exist_ok=False)
    for block, rate, repeat, build in schedule(args.blocks):
        program = args.after if build == "after" else args.before
        flags = ["--catch-up"]
        if build == "after" and args.above_normal:
            flags.append("--above-normal")
        with (args.out / filename(block, rate, repeat, build)).open("wb") as stream:
            subprocess.run(
                [program.resolve(), *flags, str(rate)], stdout=stream, timeout=30, check=True
            )
    setup = {
        "blocks": args.blocks,
        "before": args.before.name,
        "after": args.after.name,
        "above_normal": args.above_normal,
        "catch_up": True,
    }
    (args.out / "setup.json").write_text(json.dumps(setup, indent=2), encoding="utf-8")


def read_run(path, rate):
    with path.open(encoding="ascii", newline="") as stream:
        rows = [{k: int(v) for k, v in row.items()} for row in csv.DictReader(stream)]
    if len(rows) != COUNT:
        raise ValueError(f"incomplete traffic in {path}")
    step = 1_000_000_000 // rate
    for i, r in enumerate(rows):
        # Reconstruct each order before aggregating. Adding unrelated percentiles is invalid.
        r["scheduled_to_owner"] = r["driver_late"] + r["to_owner"]
        r["scheduled_to_sdk"] = r["driver_late"] + r["command"]
        if (
            min(r[k] for k in FIELDS) < 0
            or r["to_owner"] + r["owner_to_sdk"] != r["command"]
            or r["to_intent"] + r["intent_to_sdk"] != r["command"]
            or r["callback_to_fact"] + r["fact_to_strategy"] != r["callback"]
        ):
            raise ValueError(f"inconsistent phases in {path}, sample {i + 1}")
        r["sequence"] = 257 + i
        r["attempt"] = i * step + r["driver_late"]
        r["taken"] = r["attempt"] + r["to_owner"]
    return rows


def analyze(paths, rate):
    values = {k: [] for k in FIELDS}
    per_run = []
    for path in paths:
        rows = read_run(path, rate)
        for k in FIELDS:
            values[k].extend(r[k] for r in rows)
        per_run.append(summarize([r["to_owner"] for r in rows])["p999"])
    metrics = {k: summarize(v) for k, v in values.items()}
    threshold = metrics["command"]["p999"]
    slow = [i for i, v in enumerate(values["command"]) if v >= threshold]
    worst = values["command"].index(metrics["command"]["max"])
    peak_path = paths[worst // COUNT]
    by_take = sorted(read_run(peak_path, rate), key=lambda row: row["taken"])
    target = 257 + worst % COUNT
    idx = next(i for i, r in enumerate(by_take) if r["sequence"] == target)
    peak = by_take[idx]
    # Observed gaps between order pickups may also contain other work, such as callbacks.
    window = by_take[max(0, idx - 8) : idx + 1]
    tail_by_run = [0] * len(paths)
    for i in slow:
        tail_by_run[i // COUNT] += 1
    result = {
        "samples": len(values["command"]),
        "command_tail_by_run": tail_by_run,
        "command_p999_per_run_median": statistics.median(
            summarize(values["command"][i : i + COUNT])["p999"]
            for i in range(0, len(values["command"]), COUNT)
        ),
        "max_pickup_window": [
            [r["sequence"], r["attempt"] - peak["attempt"], r["taken"] - peak["attempt"]]
            for r in window
        ],
        "offered_seconds": len(values["command"]) / rate,
        "metrics": metrics,
        "pre_p999_run_median": statistics.median(per_run),
        "pre_p999_by_run": per_run,
        "tail_count": len(slow),
        "pre_dominant": sum(values["to_owner"][i] > values["owner_to_sdk"][i] for i in slow),
        "pre_share_pct": round(
            100
            * sum(values["to_owner"][i] for i in slow)
            / max(1, sum(values["command"][i] for i in slow)),
            3,
        ),
        "max_command": {
            "file": paths[worst // COUNT].name,
            "sequence": 257 + worst % COUNT,
            **{k: v[worst] for k, v in values.items()},
        },
    }
    return result


def compare(root: Path, blocks: int):
    result = {"unit": "ns", "blocks": blocks, "cohorts": {}}
    for name, rate, repeats in (
        ("100k", SLOW, 1),
        ("500k_equal_count", FAST, 1),
        ("500k_equal_time", FAST, 5),
    ):
        group = {}
        for build in ("before", "after"):
            files = [
                root / filename(i, rate, r, build) for i in range(blocks) for r in range(repeats)
            ]
            data = analyze(files, rate)
            group[build] = data
            print(name, build, "ns: mean p50 p99 p999 max over10us over100us", flush=True)
            for k in (
                "to_owner",
                "command",
                "owner_to_sdk",
                "callback",
                "driver_late",
                "scheduled_to_sdk",
            ):
                print(k, *data["metrics"][k].values(), flush=True)
            print(
                "tail % before owner",
                data["pre_share_pct"],
                "median",
                data["pre_p999_run_median"],
                flush=True,
            )
        group["wins"] = sum(
            b > a
            for b, a in zip(
                group["before"]["pre_p999_by_run"], group["after"]["pre_p999_by_run"], strict=True
            )
        )
        print("paired wins", group["wins"], flush=True)
        result["cohorts"][name] = group
    (root / "summary.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--blocks", type=int, default=12)
    parser.add_argument("--above-normal", action="store_true")
    args = parser.parse_args()
    if args.blocks < 1:
        parser.error("blocks must be positive")
    collect(args)
    compare(args.out, args.blocks)


if __name__ == "__main__":
    main()
