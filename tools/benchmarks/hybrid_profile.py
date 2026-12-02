"""Profile owner and fixed writer separately before choosing a C++20 migration.

cProfile measures per-thread wall time. CPU is sampled only around entire
thread workloads; coarse Windows thread CPU clocks cannot attribute small calls.
"""

from __future__ import annotations

import argparse
import cProfile
import json
import pstats
import tracemalloc
from pathlib import Path
from time import get_clock_info, perf_counter_ns, thread_time_ns

from tools.benchmarks.async_file_dispatch import run
from tools.quality.run_acceptance import ROOT, revision
from xuanling_tradecore.persistence.async_journal_v1 import AsyncJournalV1


def _name(path: str) -> str:
    try:
        return Path(path).resolve().relative_to(ROOT).as_posix()
    except ValueError:
        return path


def _stats(profile: cProfile.Profile) -> list[dict]:
    rows = []
    for (file, line, name), (primitive, calls, own, total, _) in pstats.Stats(profile).stats.items():
        rows.append({"file": _name(file), "line": line, "function": name,
                     "primitive_calls": primitive, "calls": calls,
                     "self_wall_seconds": own, "cumulative_wall_seconds": total})
    return sorted(rows, key=lambda row: row["self_wall_seconds"], reverse=True)


def cpu_clock_probe() -> dict:
    previous = thread_time_ns()
    steps = []
    deadline = perf_counter_ns() + 40_000_000
    while perf_counter_ns() < deadline:
        current = thread_time_ns()
        if current > previous:
            steps.append(current - previous)
            previous = current
    info = get_clock_info("thread_time")
    return {"reported_resolution_seconds": info.resolution,
            "minimum_observed_step_ns": min(steps) if steps else None,
            "implementation": info.implementation,
            "scope": "40ms active probe; aggregate CPU only, not per-function CPU attribution"}


def profile_file_owner(*, orders: int, journal_root: Path | None = None) -> dict:
    if type(orders) is not int or not 1 <= orders <= 512:
        raise ValueError("profile orders must be 1..512")
    if tracemalloc.is_tracing():
        raise RuntimeError("profiling requires exclusive tracemalloc ownership")
    writer_profiles = []
    writer_cpu = []

    class ProfiledJournal(AsyncJournalV1):
        def _run(self):
            profile = cProfile.Profile()
            writer_profiles.append(profile)
            start = thread_time_ns()
            try:
                return profile.runcall(super()._run)
            finally:
                writer_cpu.append(thread_time_ns() - start)

    profile = cProfile.Profile()
    tracemalloc.start()
    try:
        before = tracemalloc.take_snapshot()
        start = thread_time_ns()
        result = profile.runcall(run, orders=orders, journal_root=journal_root,
                                journal_factory=ProfiledJournal)
        main_cpu = thread_time_ns() - start
        current, peak = tracemalloc.get_traced_memory()
        after = tracemalloc.take_snapshot()
        retained = [{"file": _name(row.traceback[0].filename), "line": row.traceback[0].lineno,
                     "retained_size_delta": row.size_diff, "retained_count_delta": row.count_diff}
                    for row in after.compare_to(before, "lineno")[:25]]
    finally:
        tracemalloc.stop()
    assert len(writer_profiles) == len(writer_cpu) == 1
    return {"source": revision(), "orders": orders, "measurement": result,
            "profile_scope": "main includes fixture/setup/recovery/metadata; writer is actual fixed worker",
            "timing_warning": "profiling and tracemalloc perturb scheduling; cumulative times overlap",
            "owner_thread_cpu_ns": main_cpu, "writer_thread_cpu_ns": writer_cpu[0],
            "main_profile": _stats(profile), "writer_profile": _stats(writer_profiles[0]),
            "traced_current_bytes": current, "traced_peak_bytes": peak,
            "retained_python_allocations": retained,
            "allocation_scope": "retained snapshot deltas and Python peak; excludes native arena; not allocation rate"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--orders", type=int, nargs="+", default=[32, 128, 512])
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--journal-root", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--allow-dirty", action="store_true")
    args = parser.parse_args()
    if not 1 <= args.repeats <= 5 or len(args.orders) > 3 or any(not 1 <= n <= 512 for n in args.orders):
        raise ValueError("bounded profiling matrix required")
    if revision()["working_tree_dirty"] and not args.allow_dirty:
        raise ValueError("formal profiling requires clean source")
    rows = []
    for orders in args.orders:
        for repeat in range(args.repeats):
            baseline = run(orders=orders, journal_root=args.journal_root)
            profiled = profile_file_owner(orders=orders, journal_root=args.journal_root)
            rows.append({"repeat": repeat, "baseline": baseline, "profiled": profiled})
            print(json.dumps({"orders": orders, "repeat": repeat,
                              "baseline_ns": baseline["elapsed_ns"],
                              "profiled_ns": profiled["measurement"]["elapsed_ns"]}), flush=True)
    result = {"source": revision(), "clock_probe": cpu_clock_probe(), "runs": rows,
              "scope": "offline FileJournal fake SDK; no candidate C++ implementation or shadow enabled"}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
