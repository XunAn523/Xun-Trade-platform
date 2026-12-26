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
ONE_MS = 1_000_000
HUNDRED_US = 100_000
FIELDS = (
    "to_owner",
    "owner_to_sdk",
    "to_intent",
    "intent_to_sdk",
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
    selection = None
    if args.priority_15:
        from tools.benchmarks.ems_cpu import plan
        selection = plan()
    if args.baseline_calibrated and not selection.get("efficient_masks"):
        raise RuntimeError("calibrated baseline requires measured E-core pools")
    args.out.mkdir(parents=True, exist_ok=False)
    if selection:
        (args.out / "cpu-plan.json").write_text(json.dumps(selection, indent=2), encoding="utf-8")
    for block, rate, repeat, build in schedule(args.blocks):
        if args.fast_only and rate != FAST:
            continue
        program = args.after if build == "after" else args.before
        flags = ["--catch-up"]
        if (build == "after" and args.above_normal) or (
            build == "before" and args.baseline_above_normal
        ):
            flags.append("--above-normal")
        if build == "before" and args.baseline_priority_15:
            flags.extend(["--efficiency-pools", "--priority-15"])
            if args.baseline_calibrated:
                flags.append("--cpu-pools=" + ",".join(map(str, selection["efficient_masks"])))
        if build == "before" and args.baseline_driver_highest:
            flags.append("--driver-highest")
        if build == "before" and args.baseline_lock_pages:
            flags.append("--lock-pages")
        if build == "after" and args.lock_pages:
            flags.append("--lock-pages")
        if build == "before" and args.baseline_highest:
            flags.append("--highest")
        if build == "before" and args.baseline_performance_pool:
            flags.append("--performance-pool")
        if build == "after" and args.priority_15:
            flags.append("--priority-15")
            if selection and selection["masks"][0]:
                flags.append("--cpu-pools=" + ",".join(map(str, selection["masks"])))
        if build == "after" and args.efficiency_pools:
            flags.append("--efficiency-pools")
        if build == "after" and args.performance_pool:
            flags.append("--performance-pool")
        if build == "after" and args.highest:
            flags.append("--highest")
        if build == "after" and args.driver_pool:
            flags.append("--driver-pool")
        if build == "after" and args.driver_highest:
            flags.append("--driver-highest")
        if build == "after" and args.driver_above_normal:
            flags.append("--driver-above-normal")
        with (args.out / filename(block, rate, repeat, build)).open("wb") as stream:
            subprocess.run(
                [program.resolve(), *flags, str(rate)], stdout=stream, timeout=30, check=True
            )
    setup = {
        "blocks": args.blocks,
        "fast_only": args.fast_only,
        "baseline_priority_15": args.baseline_priority_15,
        "baseline_calibrated": args.baseline_calibrated,
        "baseline_driver_highest": args.baseline_driver_highest,
        "baseline_lock_pages": args.baseline_lock_pages,
        "before": args.before.name,
        "after": args.after.name,
        "above_normal": args.above_normal,
        "highest": args.highest,
        "performance_pool": args.performance_pool,
        "efficiency_pools": args.efficiency_pools,
        "priority_15": args.priority_15,
        "cpu_plan": selection,
        "lock_pages": args.lock_pages,
        "baseline_highest": args.baseline_highest,
        "baseline_performance_pool": args.baseline_performance_pool,
        "baseline_above_normal": args.baseline_above_normal,
        "driver_above_normal": args.driver_above_normal,
        "driver_pool": args.driver_pool,
        "driver_highest": args.driver_highest,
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
        if "scheduled_to_strategy" in r:
            if (
                r["scheduled_to_sdk"]
                + r["sdk"]
                + r["sdk_to_reply"]
                + r["reply_to_callback"]
                + r["callback"]
                != r["scheduled_to_strategy"]
                or min(
                    r["sdk_to_reply"],
                    r["reply_to_callback"],
                    r["callback_to_fact"],
                    r["fact_to_strategy"],
                )
                < 0
            ):
                raise ValueError(f"inconsistent strategy phases in {path}, sample {i + 1}")
        r["sequence"] = 257 + i
        r["attempt"] = i * step + r["driver_late"]
        r["taken"] = r["attempt"] + r["to_owner"]
    return rows


def late_streaks(lateness, rate, threshold=100_000):
    """Consecutive late orders in planned order, never spanning independent trials."""
    step = 1_000_000_000 // rate
    count = longest = current = pauses = max_gap = 0
    for i, late in enumerate(lateness):
        if i % COUNT == 0:
            current = 0
        else:
            gap = step + late - lateness[i - 1]
            if gap < 0:
                raise ValueError("nonmonotonic driver attempts")
            pauses += gap > threshold
            max_gap = max(max_gap, gap)
        if late > threshold:
            count += current == 0
            current += 1
            longest = max(longest, current)
        else:
            current = 0
    return {
        "threshold_ns": threshold,
        "streaks": count,
        "longest_orders": longest,
        "attempt_gaps_over_threshold": pauses,
        "max_attempt_gap_ns": max_gap,
    }


def owner_gap(rows):
    """Largest observed interval in one trial. No inference about OS descheduling."""
    events = []
    for r in rows:
        seq = r["sequence"]
        attempt = r["attempt"]
        enter = attempt + r["command"]
        # Recover the callback fact from the end of this very same order.
        fact = attempt - r["driver_late"] + r["scheduled_to_strategy"] - r["fact_to_strategy"]
        events.extend((
            (r["taken"], "pickup", seq),
            (attempt + r["to_intent"], "intent", seq),
            (enter, "sdk_enter", seq),
            (enter + r["sdk"], "sdk_exit", seq),
            (fact, "callback_fact", seq),
        ))
    events.sort()
    left, right = max(zip(events, events[1:]), key=lambda pair: pair[1][0] - pair[0][0])
    issued = [r["attempt"] for r in rows if left[0] < r["attempt"] < right[0]]
    return {
        "left": left,
        "right": right,
        "gap_ns": right[0] - left[0],
        "attempts_inside": len(issued),
        "max_attempt_gap_inside_ns": max((b - a for a, b in zip(issued, issued[1:])), default=None),
    }


def latency_gate(values, paths, limit_ns=ONE_MS):
    """All stages are required. The planned-to-visible span includes every wait."""
    if "scheduled_to_strategy" not in values:
        return {"status": "unavailable", "reason": "missing planned-to-visible timeline"}
    counts = {k: sum(t >= limit_ns for t in v) for k, v in values.items()}
    span = values["scheduled_to_strategy"]
    worst = span.index(max(span))
    return {
        "status": "failed" if any(counts.values()) else "passed",
        "exclusive_limit_ns": limit_ns,
        "at_or_above_limit": counts,
        "orders_at_or_above_limit": counts["scheduled_to_strategy"],
        "slowest": {
            "file": paths[worst // COUNT].name,
            "sequence": 257 + worst % COUNT,
            **{name: v[worst] for name, v in values.items()},
        },
    }


def require_sub_ms(result):
    for cohort, group in result["cohorts"].items():
        gate = group["after"]["latency_gate"]
        if gate["status"] != "passed":
            raise SystemExit(f"{cohort}: candidate must stay below 1 ms, see summary.json ({gate['status']})")


def require_under_100us(result):
    for name, group in result["cohorts"].items():
        gate = group["after"]["gate_100us"]
        if gate["status"] != "passed":
            raise SystemExit(f"{name}: expected <100 us, violations: "
                             f"{gate.get('orders_at_or_above_limit', 'missing timeline')}, see summary.json")


def analyze(paths, rate):
    values = {k: [] for k in (*FIELDS, "callback_to_fact", "fact_to_strategy")}
    extra = ("sdk_to_reply", "reply_to_callback", "scheduled_to_strategy")
    per_field = {k: [] for k in ("to_owner", "driver_late", "callback", "scheduled_to_sdk")}
    faults = []
    for index, path in enumerate(paths):
        rows = read_run(path, rate)
        if "run_process_faults" in rows[0]:
            # This is one process-wide delta for the entire trial, repeated on each CSV row.
            count = rows[0]["run_process_faults"]
            if count < 0 or any(r["run_process_faults"] != count for r in rows):
                raise ValueError("inconsistent run page fault count")
            faults.append(count)
        if index == 0 and "scheduled_to_strategy" in rows[0]:
            values.update({k: [] for k in extra})
            per_field["scheduled_to_strategy"] = []
        if ("scheduled_to_strategy" in rows[0]) != ("scheduled_to_strategy" in values):
            raise ValueError("mixed measurement schemas")
        for k in values:
            values[k].extend(r[k] for r in rows)
        for k in per_field:
            per_field[k].append(summarize([r[k] for r in rows])["p999"])
    per_run = per_field.pop("to_owner")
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
        "driver_streaks": late_streaks(values["driver_late"], rate),
        "process_faults": {"measured_runs": len(faults), "total": sum(faults) if faults else None,
                           "max_per_run": max(faults, default=None)},
        "latency_gate": latency_gate(values, paths),
        "gate_100us": latency_gate(values, paths, HUNDRED_US),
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
        "p999_by_run": per_field,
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
    if "scheduled_to_strategy" in values:
        result["max_command"]["run_owner_gap"] = owner_gap(read_run(peak_path, rate))
    for k in ("callback", "driver_late"):
        ids = [i for i, t in enumerate(values[k]) if t >= metrics[k]["p999"]]
        worst = values[k].index(metrics[k]["max"])
        result[k + "_tail"] = {
            "count": len(ids),
            "peak": {
                "file": paths[worst // COUNT].name,
                "sequence": 257 + worst % COUNT,
                **{name: v[worst] for name, v in values.items()},
            },
        }
        if k == "callback":
            if "scheduled_to_strategy" in values:
                result["callback_tail"]["peak"]["run_owner_gap"] = owner_gap(
                    read_run(paths[worst // COUNT], rate)
                )
            result[k + "_tail"]["pre_fact_share_pct"] = round(
                100
                * sum(values["callback_to_fact"][i] for i in ids)
                / max(1, sum(values[k][i] for i in ids)),
                3,
            )
    return result


def compare(root: Path, blocks: int, fast_only=False):
    result = {"unit": "ns", "blocks": blocks, "cohorts": {}}
    for name, rate, repeats in (
        ("100k", SLOW, 1),
        ("500k_equal_count", FAST, 1),
        ("500k_equal_time", FAST, 5),
    ):
        if fast_only and (rate != FAST or repeats == 1):
            continue
        group = {}
        for build in ("before", "after"):
            files = [
                root / filename(i, rate, r, build) for i in range(blocks) for r in range(repeats)
            ]
            data = analyze(files, rate)
            group[build] = data
            gate = data["gate_100us"]
            print(name, build, ">=100us", gate.get("at_or_above_limit", "missing timeline"), flush=True)
            print(name, build, "ns: mean p50 p99 p999 max over10us over100us", flush=True)
            for k in (
                "to_owner",
                "command",
                "owner_to_sdk",
                "callback",
                "driver_late",
                "scheduled_to_sdk",
                "callback_to_fact",
                "fact_to_strategy",
                "scheduled_to_strategy",
            ):
                if k not in data["metrics"]:
                    continue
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
        group["paired_wins"] = {
            field: sum(
                a < b for b, a in zip(before, group["after"]["p999_by_run"][field], strict=True)
            )
            for field, before in group["before"]["p999_by_run"].items()
            if field in group["after"]["p999_by_run"]
        }
        print("paired wins", group["wins"], group["paired_wins"], flush=True)
        result["cohorts"][name] = group
    (root / "summary.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--blocks", type=int, default=12)
    policy = parser.add_mutually_exclusive_group()
    policy.add_argument("--above-normal", action="store_true")
    policy.add_argument("--highest", action="store_true", help="Windows owner only, non-realtime")
    parser.add_argument("--priority-15", action="store_true", help="Both hot threads, normal process only")
    parser.add_argument("--efficiency-pools", action="store_true")
    parser.add_argument("--performance-pool", action="store_true")
    baseline = parser.add_mutually_exclusive_group()
    baseline.add_argument("--baseline-above-normal", action="store_true")
    baseline.add_argument("--baseline-highest", action="store_true")
    parser.add_argument("--baseline-priority-15", action="store_true", help="Compare isolated 500k profiles")
    parser.add_argument("--baseline-performance-pool", action="store_true")
    parser.add_argument("--baseline-calibrated", action="store_true",
                        help="Use the same live and ETW samples to freeze the baseline E-core pools")
    parser.add_argument("--lock-pages", action="store_true", help="Strictly pin the candidate hot working set")
    parser.add_argument("--driver-pool", action="store_true")
    driver = parser.add_mutually_exclusive_group()
    driver.add_argument("--driver-above-normal", action="store_true")
    driver.add_argument("--driver-highest", action="store_true")
    parser.add_argument("--baseline-driver-highest", action="store_true")
    parser.add_argument("--baseline-lock-pages", action="store_true")
    parser.add_argument("--fast-only", action="store_true", help="Run five matched 500k/s trials per block")
    parser.add_argument("--require-under-100us", action="store_true", help="Strict per-order limit including schedule")
    parser.add_argument("--require-sub-ms", action="store_true",
                        help="Fail after saving the report if any candidate span reaches 1 ms")
    args = parser.parse_args()
    if args.baseline_priority_15 and (not args.fast_only or args.baseline_above_normal or args.baseline_highest
                                      or args.baseline_performance_pool or args.baseline_driver_highest):
        parser.error("baseline priority 15 requires --fast-only and no other baseline priority or pool")
    if args.priority_15 and not args.fast_only:
        parser.error("priority 15 requires --fast-only for short 500k/s runs")
    if args.priority_15 and (not args.efficiency_pools or args.above_normal or args.highest
                             or args.driver_highest or args.driver_above_normal):
        parser.error("priority 15 needs efficiency pools and no other candidate priority flags")
    if args.efficiency_pools and (args.performance_pool or args.driver_pool):
        parser.error("conflicting CPU pools")
    if args.baseline_calibrated and not (args.priority_15 and args.baseline_priority_15):
        parser.error("a calibrated comparison requires both priority 15 probes")
    if args.blocks < 1:
        parser.error("blocks must be positive")
    collect(args)
    result = compare(args.out, args.blocks, args.fast_only)
    if args.require_under_100us:
        require_under_100us(result)
    if args.require_sub_ms:
        require_sub_ms(result)


if __name__ == "__main__":
    main()
