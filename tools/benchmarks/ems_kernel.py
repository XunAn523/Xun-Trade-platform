"""Join Windows kernel ETW data to --diagnose CSVs without changing the measured build."""
import argparse
import csv
import json
import subprocess
from collections import defaultdict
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
            events[cpu].append((start, end, op))
    return stats, events, switches


def correlate(path, stats, events, switches):
    rows = read_run(path, 500000)
    r = rows[0]
    hz = r["qpc_hz"]
    if hz != stats["frequency"] or hz <= 0:
        raise ValueError("QPC frequency mismatch")

    def ticks(ns):
        return r["qpc_ticks"] + round((ns - r["anchor_ns"]) * hz / 1e9)

    def ns(duration):
        return round(duration * 1e9 / hz)

    start = ticks(r["attempt_ns"] - r["driver_late"])
    stop = max(ticks(x["attempt_ns"] - x["driver_late"] + x["scheduled_to_strategy"]) for x in rows)
    result = {"file": path.name, "clock_bracket_ns": r["anchor_width_ns"],
              "max_to_owner_ns": max(x["to_owner"] for x in rows),
              "max_hot_ns": max(x["scheduled_to_strategy"] for x in rows)}
    if start < stats["first"] or stop > stats["last"]:
        return {**result, "coverage": "outside"}
    thread = sorted(switches[r["owner_tid"]])
    driver = sorted(switches[r["driver_tid"]])
    result["owner_switch_outs"] = sum(start <= t <= stop and switch == -1 for t, _, switch in thread)
    result["driver_switch_outs"] = sum(start <= t <= stop and switch == -1 for t, _, switch in driver)
    peak = max(rows, key=lambda x: x["observed_ns"] - x["previous_poll_ns"])
    a, b = ticks(peak["previous_poll_ns"]), ticks(peak["observed_ns"])
    cpu = peak["cpu"]
    result.update(cpu=cpu, poll_gap_ns=ns(b - a), sequence=peak["sequence"])
    if (cpu != peak["previous_cpu"] or not bracket(thread, a, b, cpu)
            or not bracket(thread, start, stop, cpu)):
        return {**result, "coverage": "migration_or_missing_bracket"}
    same = [(x, y, op) for x, y, op in events[cpu] if x < b and y > a]
    return {**result, "coverage": "bracketed",
            "dpc_ns": ns(overlap([(x, y) for x, y, op in same if op != 67], a, b)),
            "isr_ns": ns(overlap([(x, y) for x, y, op in same if op == 67], a, b)),
            "combined_ns": ns(overlap([(x, y) for x, y, _ in same], a, b))}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reader", type=Path)
    parser.add_argument("etl", type=Path)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    files = sorted(args.directory.glob("etw-*.csv"))
    if not files:
        parser.error("no etw-*.csv diagnostic files")
    stats, events, switches = read_events(args.reader, args.etl, files)
    trials = [correlate(f, stats, events, switches) for f in files]
    cores = {}
    for cpu, records in events.items():
        times = sorted(round((b - a) * 1e9 / stats["frequency"]) for a, b, _ in records)
        cores[cpu] = {"count": len(times), "max_ns": times[-1],
                      "ge_50us": sum(t >= 50000 for t in times), "ge_100us": sum(t >= 100000 for t in times)}
    report = {"stats": stats, "runs": trials, "core_events": cores}
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf8")
    valid = sum(t["coverage"] == "bracketed" for t in trials)
    print(f"{valid}/{len(trials)} runs with continuous EMS scheduling verified")
    if not valid:
        raise SystemExit("No continuous EMS interval bracketed by ETW")


if __name__ == "__main__":
    main()
