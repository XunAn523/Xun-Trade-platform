"""Join Windows kernel ETW data to --diagnose CSVs without changing the measured build."""
import argparse
import csv
import json
import math
import subprocess
from bisect import bisect_right
from collections import Counter, defaultdict
from pathlib import Path

from tools.benchmarks.ems_preowner import read_run


def overlap(intervals, left, right):
    """Time covered by at least one event, even for nested interrupts."""
    cursor = left
    total = 0
    for a, b in sorted(intervals):
        total += max(0, min(right, b) - max(cursor, a))
        cursor = max(b, cursor)
    return total


def bracket(switches, begin, end, cpu):
    # A ring ETL may have overwritten earlier buffers on only some CPUs.
    # Never infer uninterrupted execution from a missing switch-in or switch-out.
    before = [s for s in switches if s[0] <= begin]
    after = [s for s in switches if s[0] >= end]
    if not before or not after or before[-1][1:] != (cpu, 1) or after[0][1:] != (cpu, -1):
        return False
    return not any(begin < t < end for t, _, _ in switches)


def read_events(reader, etl, files):
    tids = set()
    for f in files:
        with f.open(encoding="ascii") as stream:
            row = next(csv.DictReader(stream))
            tids.update((row["owner_tid"], row["driver_tid"]))
    result = subprocess.run([reader.resolve(), etl, *sorted(tids)], capture_output=True, text=True,
                            encoding="ascii", timeout=120, check=False)
    if result.returncode:
        raise RuntimeError(f"kernel decoder rejected trace: {result.stderr}")
    stats = {k: int(v) for k, v in (pair.split("=") for pair in result.stderr.split())}
    if stats["clock"] != 1 or any(stats[k] for k in ("invalid", "events_lost", "buffers_lost")):
        raise ValueError("unusable ETW clock or incomplete events")
    events = defaultdict(list)
    switches = defaultdict(list)
    for r in csv.DictReader(result.stdout.splitlines()):
        start, end, cpu, op, tid, direction = (int(r[k]) for k in ("start", "end", "cpu", "op", "tid", "direction"))
        if op == 36:
            switches[tid].append((start, cpu, direction))
        else:
            events[cpu].append((start, end, op, r.get("module") or "unknown"))
    return stats, events, switches


LIMITS = (30_000, 50_000, 100_000)
SPANS = ("scheduled_to_strategy", "to_owner", "driver_late", "callback", "poll_gap")
PHASES = ("driver_late", "to_owner", "owner_to_sdk", "sdk", "sdk_to_reply",
          "reply_to_callback", "callback_to_fact", "fact_to_strategy")


def threshold_counts(orders):
    """Inclusive limits. Each order counts only once per metric and threshold."""
    counts = {metric: {f"ge_{limit // 1000}us": 0 for limit in LIMITS} for metric in SPANS}
    for order in orders:
        for metric in SPANS:
            for limit in LIMITS:
                counts[metric][f"ge_{limit // 1000}us"] += order[metric] >= limit
    return counts


def kernel_interval(switches, events, left, right, hz):
    """Clip DPC/ISR to the CPU occupied by the thread during each run segment.

    A switch-out is off-CPU time, not necessarily preemption. Reject incomplete
    switch sequences, including mismatched switch-out CPUs on a running segment.
    """
    before = [i for i, s in enumerate(switches) if s[0] <= left]
    after = [i for i, s in enumerate(switches) if s[0] >= right]
    if not before or not after or left >= right:
        return {"coverage": "missing_bracket"}
    chain = switches[before[-1]:after[0] + 1]
    dpc, isr, cpus = [], [], []
    modules = defaultdict(list)
    off = migrations = 0
    for (a, cpu, direction), (b, other, next_direction) in zip(chain, chain[1:]):
        if (a >= b or direction not in (-1, 1) or next_direction != -direction
                or (direction == 1 and cpu != other)):
            return {"coverage": "inconsistent_switches"}
        start, stop = max(a, left), min(b, right)
        if direction == -1:
            off += stop - start
            migrations += int(cpu != other and left <= a and b <= right)
            continue
        cpus.append(cpu)
        for event in events.get(cpu, ()):
            x, y, op = event[:3]
            if x < stop and y > start:
                clipped = (max(start, x), min(stop, y))
                (isr if op == 67 else dpc).append(clipped)
                module = event[3] if len(event) > 3 else "unknown"
                modules["isr" if op == 67 else "dpc", module].append(clipped)

    def ns(t):
        return round(t * 1_000_000_000 / hz)

    combined = overlap(dpc + isr, left, right)
    return {"coverage": "verified", "running_cpus": sorted(set(cpus)),
            "switch_outs": sum(left <= t < right and s == -1 for t, _, s in chain),
            "migrations": migrations, "off_cpu_ns": ns(off),
            "dpc_ns": ns(overlap(dpc, left, right)), "isr_ns": ns(overlap(isr, left, right)),
            "module_overlap_ns": {f"{kind}/{name}": ns(overlap(items, left, right))
                                  for (kind, name), items in sorted(modules.items())},
            "combined_ns": ns(combined), "unexplained_ns": ns(right - left - off - combined)}


def inspect_order(row, interval):
    """Reported overlaps are concurrent evidence. One stall may affect many orders."""
    start = row["attempt_ns"] - row["driver_late"]
    poll = row["observed_ns"] - row["previous_poll_ns"]
    phases = {k: row[k] for k in PHASES}
    longest = max(phases, key=phases.get)
    result = {"sequence": row["sequence"], "producer": row["producer"], "scheduled_ns": start,
              **{k: row[k] for k in SPANS if k != "poll_gap"}, "poll_gap": poll,
              "largest_phase": longest, "phases_ns": phases,
              "pickup": {key: row[key] for key in (
                  "attempt_ns", "pre_release_ns", "post_release_ns", "observed_ns",
                  "prepare", "release_window", "handoff_min", "observed_to_owner",
                  "ahead", "depth", "handlers", "previous_poll_ns", "previous_cpu", "cpu",
                  "cycle_start_ns", "cycle_end_ns", "thread_cycles")}}
    labels = set()
    if row["ahead"]:
        labels.add("earlier_orders_at_publish")
    if row["depth"] > 1:
        labels.add("backlog_at_poll")
    if row["handlers"]:
        labels.add("handlers_between_polls")
    if row["previous_cpu"] != row["cpu"] and row["previous_cpu"] != 0xffffffff:
        labels.add("poll_cpu_changed")
    if row["driver_late"] >= LIMITS[0]:
        labels.add("driver_late")

    # The driver begins publication before the release is visible. Its second
    # clock may run after pickup. Only the lower-bound handoff interval is known.
    ready = min(row["post_release_ns"], row["observed_ns"])
    owner = row["attempt_ns"] + row["to_owner"]
    visible = start + row["scheduled_to_strategy"]
    windows = {
        "driver_late": ("driver", start, row["attempt_ns"]),
        "publication": ("driver", row["attempt_ns"], ready),
        "to_owner": ("owner", row["attempt_ns"], owner),
        "handoff": ("owner", ready, row["observed_ns"]),
        "poll_gap": ("owner", row["previous_poll_ns"], row["observed_ns"]),
        "owner_through_sdk": ("owner", owner, owner + row["owner_to_sdk"] + row["sdk"]),
        "sdk_to_reply": ("driver", owner + row["owner_to_sdk"] + row["sdk"],
                         visible - row["callback"] - row["reply_to_callback"]),
        "reply_to_callback": ("driver", visible - row["callback"] - row["reply_to_callback"],
                              visible - row["callback"]),
        "callback_to_fact": ("owner", visible - row["callback"], visible - row["fact_to_strategy"]),
        "fact_to_strategy": ("driver", visible - row["fact_to_strategy"], visible),
    }
    evidence = {}
    for name, (role, a, b) in windows.items():
        if b <= a:
            continue
        trace = interval(role, a, b)
        evidence[name] = {"role": role, "duration_ns": b - a, **trace}
        if trace["coverage"] != "verified":
            labels.add("incomplete_kernel_coverage")
            continue
        for key in ("off_cpu_ns", "dpc_ns", "isr_ns", "migrations"):
            if trace[key]:
                labels.add(f"{name}.{key.removesuffix('_ns')}")
        if trace["unexplained_ns"] >= LIMITS[0]:
            labels.add(f"{name}.unexplained")
    result["evidence"] = evidence
    result["labels"] = sorted(labels)
    return result


def validate_diagnostics(rows, with_etw):
    first = rows[0]
    anchor_fields = ("owner_tid", "driver_tid", "qpc_ticks", "qpc_hz", "anchor_ns", "anchor_width_ns")
    if with_etw and (first["qpc_hz"] <= 0 or first["anchor_width_ns"] < 0
                     or first["owner_tid"] == first["driver_tid"] or min(first[k] for k in anchor_fields[:-1]) <= 0):
        raise ValueError("invalid ETW identity or clock anchor")
    for row in rows:
        if with_etw and any(row[k] != first[k] for k in anchor_fields):
            raise ValueError("inconsistent ETW metadata across rows")
        attempt, seen = row["attempt_ns"], row["observed_ns"]
        a, b = row["pre_release_ns"], row["post_release_ns"]
        bound = min(b, seen)
        if (attempt - row["attempt"] != first["attempt_ns"] - first["driver_late"]
                or not attempt <= a <= bound <= seen <= attempt + row["to_owner"]
                or not 0 < row["previous_poll_ns"] <= seen
                or (row["prepare"], row["release_window"], row["handoff_min"], row["observed_to_owner"])
                != (a - attempt, bound - a, seen - bound, attempt + row["to_owner"] - seen)):
            raise ValueError(f"invalid pickup timeline for sequence {row['sequence']}")


def observations_match(switches, observations, tolerance):
    """A circular trace can lose one CPU's earlier buffer without an ETW loss event.

    A switch-out before the whole trial followed by a late switch-in cannot
    prove time off CPU if the thread demonstrably produced samples in between.
    """
    stamps = [s[0] for s in switches]
    if len(stamps) < 2:
        return False
    for tick, cpu in observations:
        pos = bisect_right(stamps, tick) - 1
        if pos < 0 or pos + 1 >= len(stamps):
            return False
        if tick - stamps[pos] <= tolerance or stamps[pos + 1] - tick <= tolerance:
            continue
        _, running, direction = switches[pos]
        if direction != 1 or (cpu is not None and running != cpu):
            return False
    return True


def correlate(path, stats, events, switches):
    rows = read_run(path, 500000)
    r = rows[0]
    validate_diagnostics(rows, bool(stats))
    hz = r.get("qpc_hz")
    if stats and (hz != stats["frequency"] or hz <= 0):
        raise ValueError("QPC frequency mismatch")

    def ticks(ns):
        return r["qpc_ticks"] + round((ns - r["anchor_ns"]) * hz / 1e9)

    def ns(duration):
        return round(duration * 1e9 / hz)

    left = r["attempt_ns"] - r["driver_late"]
    right = max(x["attempt_ns"] - x["driver_late"] + x["scheduled_to_strategy"] for x in rows)
    thread = sorted(switches.get(r.get("owner_tid"), []))
    driver = sorted(switches.get(r.get("driver_tid"), []))
    matched = {}
    per_cpu = {}
    if stats:
        start, stop = ticks(left), ticks(right)
        earliest = min(start, ticks(min(x["previous_poll_ns"] for x in rows)))
        fuzz = max(1, math.ceil(r["anchor_width_ns"] * hz / 1e9))
        matched["owner"] = observations_match(
            thread, ((ticks(x["observed_ns"]), x["cpu"]) for x in rows), fuzz)
        matched["driver"] = observations_match(
            driver, ((ticks(x["attempt_ns"]), None) for x in rows), fuzz)
        per_cpu = {cpu: [e for e in records if e[0] < stop and e[1] > earliest] for cpu, records in events.items()}

    def interval(role, a, b):
        if not stats:
            return {"coverage": "samples_only"}
        lo, hi = ticks(a), ticks(b)
        if lo < stats["first"] or hi > stats["last"]:
            return {"coverage": "outside"}
        if hi <= lo or b - a <= r["anchor_width_ns"]:
            return {"coverage": "clock_resolution"}
        if not matched[role]:
            return {"coverage": "unverified_schedule"}
        return kernel_interval(thread if role == "owner" else driver, per_cpu, lo, hi, hz)

    anomalies = [inspect_order(x, interval) for x in rows
                 if max(x["scheduled_to_strategy"], x["observed_ns"] - x["previous_poll_ns"]) >= LIMITS[0]]
    result = {"file": path.name, "clock_bracket_ns": r.get("anchor_width_ns"),
              "max_to_owner_ns": max(x["to_owner"] for x in rows),
              "max_hot_ns": max(x["scheduled_to_strategy"] for x in rows),
              "orders": len(rows), "thresholds": threshold_counts(anomalies),
              "anomalies": anomalies}
    if not stats:
        return {**result, "coverage": "samples_only"}
    if start < stats["first"] or stop > stats["last"]:
        return {**result, "coverage": "outside"}
    result["schedule_verified"] = matched
    for role, chain in (("owner", thread), ("driver", driver)):
        if matched[role]:
            result[f"{role}_switch_outs"] = sum(start <= t <= stop and switch == -1 for t, _, switch in chain)
    peak = max(rows, key=lambda x: x["observed_ns"] - x["previous_poll_ns"])
    a, b = ticks(peak["previous_poll_ns"]), ticks(peak["observed_ns"])
    cpu = peak["cpu"]
    result.update(cpu=cpu, poll_gap_ns=ns(b - a), sequence=peak["sequence"])
    if (not matched["owner"] or cpu != peak["previous_cpu"] or not bracket(thread, a, b, cpu)
            or not bracket(thread, start, stop, cpu)):
        return {**result, "coverage": "migration_or_missing_bracket"}
    same = [e[:3] for e in events.get(cpu, ()) if e[0] < b and e[1] > a]
    return {**result, "coverage": "bracketed",
            "dpc_ns": ns(overlap([(x, y) for x, y, op in same if op != 67], a, b)),
            "isr_ns": ns(overlap([(x, y) for x, y, op in same if op == 67], a, b)),
            "combined_ns": ns(overlap([(x, y) for x, y, _ in same], a, b))}


def module_summary(events, anomalies, hz):
    """Unique ETW events and per-order overlaps use different denominators.

    Evidence has nested windows. Retain each module's longest verified
    overlap per order, never sum windows or allocate unverified spans.
    """
    totals = defaultdict(Counter)
    for records in events.values():
        for a, b, op, name in records:
            row = totals[("isr/" if op == 67 else "dpc/") + name]
            elapsed = round((b - a) * 1e9 / hz)
            row["events"] += 1
            row["longest_ns"] = max(row["longest_ns"], elapsed)
            row["events_ge50us"] += elapsed >= 50_000
            row["events_ge100us"] += elapsed >= 100_000
    for order in anomalies:
        if order["scheduled_to_strategy"] < 100_000:
            continue
        maximum = Counter()
        for phase, evidence in order["evidence"].items():
            # Gaps may start before this order's scheduled time.
            if phase == "poll_gap" or evidence["coverage"] != "verified":
                continue
            for key, duration in evidence.get("module_overlap_ns", {}).items():
                maximum[key] = max(maximum[key], duration)
        for key, duration in maximum.items():
            totals[key]["late_orders_with_overlap"] += duration > 0
            totals[key]["late_orders_with_50us_overlap"] += duration >= 50_000
    return dict(sorted(totals.items()))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reader", type=Path, nargs="?")
    parser.add_argument("etl", type=Path, nargs="?")
    parser.add_argument("--samples-only", action="store_true",
                        help="Read --diagnose CSVs without ETW. Kernel evidence will be unavailable.")
    parser.add_argument("directory", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    files = sorted(args.directory.glob("etw-*.csv"))
    if not files:
        parser.error("no etw-*.csv diagnostic files")
    if args.samples_only:
        if args.reader or args.etl:
            parser.error("--samples-only accepts only the diagnostic directory")
        stats, events, switches = {}, {}, {}
    else:
        if not args.reader or not args.etl:
            parser.error("reader and etl are required unless --samples-only is selected")
        stats, events, switches = read_events(args.reader, args.etl, files)
    trials = [correlate(f, stats, events, switches) for f in files]
    cores = {}
    for cpu, records in events.items():
        times = sorted(round((b - a) * 1e9 / stats["frequency"]) for a, b, *_ in records)
        cores[cpu] = {"count": len(times), "max_ns": times[-1],
                      "ge_50us": sum(t >= 50000 for t in times), "ge_100us": sum(t >= 100000 for t in times)}
    anomalies = [x for t in trials for x in t["anomalies"]]
    report = {"stats": stats, "runs": trials, "core_events": cores,
              "modules": module_summary(events, anomalies, stats.get("frequency")),
              "mode": "samples_only" if args.samples_only else "etw",
              "orders": sum(t["orders"] for t in trials), "thresholds": threshold_counts(anomalies),
              "anomaly_count": len(anomalies),
              "labels": dict(Counter(label for x in anomalies for label in x["labels"])),
              "largest_phase": dict(Counter(x["largest_phase"] for x in anomalies)),
              "notes": ["Times in ns. Inclusive thresholds. One order may have multiple labels.",
                        "Kernel overlaps are observations, not causes. Do not add nested windows.",
                        "Cycle readings span shared diagnostic intervals; they are not per-order CPU times."]}
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf8")
    valid = sum(t["coverage"] == "bracketed" for t in trials)
    print(f"{valid}/{len(trials)} runs with continuous EMS scheduling verified")
    if not valid and not args.samples_only:
        raise SystemExit("No continuous EMS interval bracketed by ETW")


if __name__ == "__main__":
    main()
