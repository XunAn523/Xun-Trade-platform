"""Startup-only CPU selection for the Windows offline 500k/s probe."""
import argparse
import csv
import ctypes
import json
import math
import os
import subprocess
import sys
import time
from collections import defaultdict
from pathlib import Path

DEFAULT_PROFILE = Path(__file__).resolve().parents[2] / "build" / "ems-cpu-profile.json"


def snapshot():
    if sys.platform != "win32" or ctypes.sizeof(ctypes.c_void_p) != 8:
        raise OSError("Windows x64 processor counters required")
    query = ctypes.WinDLL("ntdll").NtQuerySystemInformation
    count = ctypes.WinDLL("kernel32").GetActiveProcessorCount(0xffff)
    if not 0 < count <= 64:
        raise OSError("expected one active processor group")

    def read(kind, scalar):
        data = (scalar * (6 * count))()
        size = ctypes.c_ulong()
        rc = query(kind, ctypes.byref(data), ctypes.sizeof(data), ctypes.byref(size))
        if rc or size.value != ctypes.sizeof(data):
            raise OSError(f"unexpected processor counter layout or query failure: {kind}/{rc}")
        return data

    # SYSTEM_PROCESSOR_PERFORMANCE_INFORMATION (48 bytes) and
    # SYSTEM_INTERRUPT_INFORMATION (24 bytes). Query outside the timed interval.
    a = read(8, ctypes.c_ulonglong)
    b = read(23, ctypes.c_ulong)
    return [(a[i], a[i + 1] + a[i + 2], a[i + 5] & 0xffffffff, b[i + 1])
            for i in range(0, 6 * count, 6)]


def counter_delta(before, after, elapsed):
    if elapsed <= 0 or not before or len(before) != len(after):
        raise ValueError("invalid CPU observation window")
    result = {}
    for cpu, (a, b) in enumerate(zip(before, after, strict=True)):
        total = b[1] - a[1]
        if total <= 0 or b[0] < a[0]:
            raise ValueError("nonmonotonic CPU samples")
        result[cpu] = {"busy_pct": round(max(0, 100 - 100 * (b[0] - a[0]) / total), 2),
                       "irq_per_s": round(((b[2] - a[2]) & 0xffffffff) / elapsed),
                       "dpc_per_s": round(((b[3] - a[3]) & 0xffffffff) / elapsed)}
    return result


def sample_cpus(seconds=.35):
    start = time.perf_counter()
    before = snapshot()
    time.sleep(seconds)
    return counter_delta(before, snapshot(), time.perf_counter() - start)


def topology():
    from xuntrade_omsems import _dual_v2

    low, high, allowed, caches = _dual_v2.probe_topology()
    return {"halves": [low, high], "allowed": allowed, "l2": sorted(caches)}


def burst_metrics(intervals, hz, seconds):
    """Join kernel work separated by at most 1 us, count only the covered ticks."""
    covered = []
    end = None
    for a, b in sorted(intervals):
        if end is None or (a - end) * 1_000_000 > hz:
            covered.append(0)
            end = a
        covered[-1] += max(0, b - max(end, a))
        end = max(end, b)
    result = {"burst_max_us": round(max(covered, default=0) * 1e6 / hz, 3)}
    for threshold in (50, 100):
        n = sum(t * 1_000_000 >= threshold * hz for t in covered)
        result[f"burst_ge{threshold}_per_s"] = round(n / seconds, 4)
    return result


def summarize_events(reader, etl):
    # No target thread IDs are required for the per-CPU histogram.
    completed = subprocess.run([reader.resolve(), etl, "4294967295"], text=True, encoding="ascii",
                               capture_output=True, check=True, timeout=120)
    stats = {k: int(v) for k, v in (s.split("=") for s in completed.stderr.split())}
    if stats["clock"] != 1 or any(stats[k] for k in ("events_lost", "buffers_lost", "invalid")):
        raise ValueError("incomplete or unsupported ETL")
    duration = (stats["last"] - stats["first"]) / stats["frequency"]
    if duration < 1:
        raise ValueError("need at least one second of kernel events")
    events = defaultdict(list)
    intervals = defaultdict(list)
    for r in csv.DictReader(completed.stdout.splitlines()):
        op = int(r["op"])
        if op == 36:
            continue
        intervals[int(r["cpu"])].append((int(r["start"]), int(r["end"])))
        elapsed = (int(r["end"]) - int(r["start"])) * 1e6 / stats["frequency"]
        events[int(r["cpu"]), "isr" if op == 67 else "dpc"].append(elapsed)
    result = {}
    for cpu in range(64):
        count = stats.get(f"switches_{cpu}", 0)
        if not count:
            continue
        row = {"switches_per_s": round(count / duration)}
        for kind in ("isr", "dpc"):
            v = sorted(events[cpu, kind])
            row[kind + "_count"] = len(v)
            row[kind + "_p99_us"] = round(v[math.ceil(.99 * len(v)) - 1], 3) if v else 0
            row[kind + "_max_us"] = round(v[-1], 3) if v else 0
            row[kind + "_us_per_s"] = round(sum(v) / duration, 2)
        row.update(burst_metrics(intervals[cpu], stats["frequency"], duration))
        result[str(cpu)] = row
    return {"layout": topology(), "captured": etl.stat().st_mtime, "seconds": duration, "cores": result}


def choose(layout, sample, history=None):
    """Prefer low interrupt tails and quiet peers. No rebalancing during traffic."""
    low, high = layout["halves"]
    allowed = layout["allowed"]
    base = {"masks": [0, 0], "layout": layout, "source": "original-halves"}
    efficient = low | high
    if not low or not high or low & high or efficient & ~allowed:
        return base
    cpus = [c for c in range(64) if efficient & (1 << c)]
    if not all(c in sample for c in cpus):
        return base
    previous = history.get("cores", {}) if history and history.get("layout") == layout else {}
    if not all(str(cpu) in previous for cpu in cpus):
        previous = {}
    metrics = {}
    for cpu in cpus:
        row = {**sample[cpu], **previous.get(str(cpu), {})}
        if not all(math.isfinite(v) and v >= 0 for v in row.values()):
            raise ValueError("invalid CPU measurements")
        metrics[cpu] = row
    weights = {"busy_pct": 2, "irq_per_s": 1, "dpc_per_s": 2}
    if previous:
        weights.update(switches_per_s=1, dpc_p99_us=3, dpc_max_us=3, dpc_us_per_s=2,
                       isr_p99_us=1, isr_max_us=2, isr_us_per_s=1)
        burst = {"burst_ge50_per_s": 3, "burst_ge100_per_s": 5, "burst_max_us": 3}
        if all(burst.keys() <= row.keys() for row in metrics.values()):
            weights.update(burst)
    # Rank within the eligible cores so rates and durations are comparable.
    for cpu, row in metrics.items():
        row["score"] = sum(weight * sum(other[k] < row[k] for other in metrics.values())
                           for k, weight in weights.items())
    groups = []
    for mask in layout["l2"]:
        if not mask or mask & ~efficient or any(other & mask for other in layout["l2"] if other != mask):
            continue
        members = sorted((cpu for cpu in cpus if mask & (1 << cpu)),
                         key=lambda cpu: (metrics[cpu]["score"], cpu))
        if len(members) < 2:
            continue
        # Keep at least two choices. Avoid the busiest peer on 4-core clusters.
        best = members[:min(4, max(2, len(members) - 1))]
        cost = sum(metrics[c]["score"] for c in best) / len(best)
        groups.append((cost, mask, sum(1 << c for c in best)))
    groups.sort()
    if len(groups) < 2 or groups[0][1] & groups[1][1] or not allowed & ~(groups[0][1] | groups[1][1]):
        return base
    return {**base, "source": "live+etw" if previous else "live",
            "masks": [g[2] for g in groups[:2]], "hot_l2": [g[1] for g in groups[:2]],
            "metrics": metrics, "weights": weights}


def schedule_pools(selection):
    """Keep a migration target on each L2 and give the driver the quieter pair."""
    if not selection["masks"][0]:
        return selection
    base = {**selection, "efficient_masks": selection["masks"], "policy": "balanced"}
    if "burst_ge100_per_s" not in selection["weights"]:
        return base

    metrics = selection["metrics"]
    options = []
    for mask, cache in zip(selection["masks"], selection["hot_l2"], strict=True):
        def risk(cpu):
            row = metrics[cpu]
            return row["burst_ge100_per_s"], row["burst_ge50_per_s"], row["score"], cpu

        # Only narrow an already eligible pool. Never introduce a noisy peer
        # excluded by the initial live counters, or rely on a single CPU.
        pair = sorted((c for c in metrics if mask & (1 << c)), key=risk)[:2]
        if len(pair) < 2:
            return base
        options.append((risk(pair[1]), risk(pair[0]), sum(1 << c for c in pair), cache))
    # Minimize the driver's worst eligible core first. It also services replies.
    options.sort(reverse=True)
    return {**base, "policy": "paired-pools", "masks": [p[2] for p in options],
            "hot_l2": [p[3] for p in options]}


def plan(profile=DEFAULT_PROFILE):
    from xuntrade_omsems import _dual_v2

    layout = topology()
    history = None
    note = ""
    try:
        candidate = json.loads(profile.read_text(encoding="utf-8"))
        if 0 <= time.time() - candidate["captured"] <= 86400 and candidate["layout"] == layout:
            history = candidate
        else:
            note = "ETW profile expired or topology changed"
    except (OSError, ValueError, TypeError, KeyError):
        note = "no valid ETW profile"
    try:
        live = sample_cpus()
    except (OSError, ValueError) as exc:
        live, note = {}, str(exc)
    try:
        selected = choose(layout, live, history)
    except (ValueError, TypeError, KeyError, AttributeError):
        selected = choose(layout, live)
        note = "invalid ETW metrics"
    selected = schedule_pools(selected)
    selected["note"] = note
    if selected["source"] == "live+etw":
        selected["profile_time"] = history["captured"]
    actual = _dual_v2.probe_pool_masks(*selected["masks"])
    if not all(actual[:3]) or (selected["masks"][0] and list(actual[:2]) != selected["masks"]):
        raise ValueError("native validator rejected CPU plan")
    selected["effective"] = list(actual[:3])
    return selected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--etl", type=Path)
    parser.add_argument("--reader", type=Path, default=Path("build/cmake/xuntrade_ems_etw.exe"))
    parser.add_argument("--profile", type=Path, default=DEFAULT_PROFILE)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.etl:
        data = summarize_events(args.reader, args.etl)
        args.profile.parent.mkdir(parents=True, exist_ok=True)
        tmp = args.profile.with_suffix(f".{os.getpid()}.tmp")
        tmp.write_text(json.dumps(data, indent=2), encoding="utf-8")
        tmp.replace(args.profile)
    selected = plan(args.profile)
    if args.output:
        args.output.write_text(json.dumps(selected, indent=2), encoding="utf-8")
    print(selected["source"], [hex(mask) for mask in selected["effective"]], selected["note"])


if __name__ == "__main__":
    main()
