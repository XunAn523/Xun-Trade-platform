"""Fixed-arrival trading bursts with optional isolated real query/archive work.

Qualification thresholds below are local experiment gates, never production SLA.
The background uses independent synthetic historical OMS facts, not a projection
of the identity-only trading FileJournal.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import platform
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from tempfile import TemporaryDirectory
from time import get_clock_info, monotonic, perf_counter_ns, sleep

import msgspec
import psutil
from emt_gateway.journal import FileJournal
from tools.benchmarks.account_shards import sample
from tools.benchmarks.journal_channel import distribution
from tools.benchmarks.mixed_background import MixedBackground
from tools.benchmarks.pipeline_timing import analyze
from tools.benchmarks.shard_fixture import FakeShardDependencies, command_for, specs_for
from tools.quality.run_acceptance import revision
from xuanling_tradecore.compatibility.async_file_shards_v1 import AsyncFileShardFactoryV1
from xuanling_tradecore.ems.journal_dispatch_v1 import DispatchCommandV1
from xuanling_tradecore.runtime.account_shards_v1 import AccountShardsV1


@dataclass(frozen=True)
class MixedLoadConfig:
    duration_seconds: int = 60
    shards: int = 2
    rate_per_account: int = 2
    burst_size: int = 4
    roundtrip_limit_ms: int = 5000
    maximum_rss_bytes: int = 512 * 1024**2
    maximum_threads: int = 64

    def __post_init__(self):
        if (any(type(v) is not int for v in asdict(self).values())
                or not 1 <= self.duration_seconds <= 120 or self.shards not in (1, 2, 4)
                or not 1 <= self.rate_per_account <= 8 or not 1 <= self.burst_size <= 16
                or self.duration_seconds * self.rate_per_account + 4 > 512
                or not 100 <= self.roundtrip_limit_ms <= 10000
                or not 64 * 1024**2 <= self.maximum_rss_bytes <= 2 * 1024**3
                or not 8 * self.shards + 20 <= self.maximum_threads <= 128):
            raise ValueError("mixed load configuration exceeds fixed qualification budgets")


def _owned_pids(runtime, background):
    pids = [os.getpid()] + [row["pid"] for row in runtime.health().values()]
    if background is not None:
        pids.append(background.pid)
    for child in psutil.Process().children():
        if child.pid not in pids and "multiprocessing.resource_tracker" in " ".join(child.cmdline()):
            pids.append(child.pid)
    return pids


def run_mixed(config: MixedLoadConfig, *, mixed: bool, journal_root=None, trace_capacity: int = 0) -> dict:
    if type(config) is not MixedLoadConfig or type(mixed) is not bool:
        raise TypeError("explicit mixed load config and mode required")
    source = revision()
    with TemporaryDirectory(prefix="mixed-qualification-", dir=journal_root) as directory:
        root = Path(directory)
        specs = specs_for(root / "trading", config.shards, 16)
        runtime = AccountShardsV1(specs, AsyncFileShardFactoryV1(FakeShardDependencies(), trace_capacity), enabled=True)
        background = MixedBackground(root / "background") if mixed else None
        parent_before = sample([os.getpid()])[0]
        pending, rows, resources = {}, [], []
        background_report = None
        close_error = None
        try:
            runtime.start()
            if background is not None:
                background.start()
            warm = [runtime.offer(s.account_id, command_for(s, i)) for s in specs for i in range(4)]
            deadline = monotonic() + 30
            while warm and monotonic() < deadline:
                runtime.poll()
                for ticket in tuple(warm):
                    result = runtime.take(ticket)
                    if result is not None:
                        assert result.status == "RESULT" and msgspec.json.decode(result.payload)["state"] == "ACCEPTED"
                        warm.remove(ticket)
                sleep(0.0005)
            if warm:
                raise TimeoutError("warmup did not drain")
            pids = _owned_pids(runtime, background)
            assert len(pids) <= config.shards + 2 + int(mixed)
            planned = config.duration_seconds * config.rate_per_account
            start = perf_counter_ns()
            stop = start + config.duration_seconds * 1_000_000_000
            settle = stop + 30_000_000_000
            next_index = 0
            next_sample = start
            while perf_counter_ns() < stop or pending or next_index < planned:
                now = perf_counter_ns()
                if now >= settle:
                    break
                # Catch up to the original arrival schedule, recording lateness.
                # Rejected attempts are never resubmitted under a new identity.
                while next_index < planned:
                    due = start + int((next_index // config.burst_size) * config.burst_size
                                      / config.rate_per_account * 1e9)
                    if due > now:
                        break
                    for spec in specs:
                        command = msgspec.json.decode(command_for(spec, next_index + 4), type=DispatchCommandV1)
                        command = replace(command, deadline_ns=due + config.roundtrip_limit_ms * 1_000_000)
                        offered = perf_counter_ns()
                        ticket = runtime.offer(spec.account_id, msgspec.json.encode(command))
                        row = {"account": spec.account_id, "index": next_index, "scheduled_ns": due,
                               "offered_ns": offered, "lateness_ns": max(0, offered - due),
                               "status": "PENDING", "latency_ns": None, "native_id": None}
                        rows.append(row)
                        if ticket is None:
                            row["status"] = "REJECTED"
                        else:
                            pending[ticket] = row
                    next_index += 1
                runtime.poll()
                for ticket in tuple(pending):
                    reply = runtime.take(ticket)
                    if reply is not None:
                        row = pending.pop(ticket)
                        row["delivered_ns"] = perf_counter_ns()
                        row["latency_ns"] = row["delivered_ns"] - row["scheduled_ns"]
                        if reply.status == "RESULT":
                            body = msgspec.json.decode(reply.payload)
                            row["status"], row["native_id"] = body["state"], body["native_id"]
                        else:
                            row["status"] = reply.status
                if now >= next_sample:
                    health = runtime.health()
                    metrics = sample(pids)
                    resources.append({"at_ns": now - start, "processes": metrics, "shards": health,
                                      "oldest_pending_ns": max((max(0, now - row["offered_ns"]) for row in pending.values()), default=0)})
                    next_sample = now + 1_000_000_000
                sleep(0.0005)
            elapsed = perf_counter_ns() - start
            if background is not None:
                background_report = background.stop()
            try:
                runtime.close()
            except (RuntimeError, TimeoutError) as exc:
                close_error = type(exc).__name__
            recovered, traces = {}, {}
            if close_error is None:
                for spec in specs:
                    path = spec.root / spec.domain_id / spec.generation
                    if trace_capacity:
                        traces[spec.account_id] = json.loads((path / "pipeline-timing.json").read_bytes())
                    with FileJournal(path / "commands.emtj") as commands, FileJournal(path / "events.emtj") as events:
                        recovered[spec.account_id] = {"command_records": commands.record_count,
                                                      "event_records": events.record_count}
            parent_after = sample([os.getpid()])[0]
            completed = [r for r in rows if r["status"] == "ACCEPTED"]
            rejected = sum(r["status"] == "REJECTED" for r in rows)
            unresolved = sum(r["status"] in ("UNKNOWN", "RECONCILE", "PENDING") for r in rows)
            failed = len(rows) - len(completed) - rejected - unresolved
            before_deadline = sum(r["latency_ns"] <= config.roundtrip_limit_ms * 1_000_000 for r in completed)
            max_rss = max(sum(p["rss_bytes"] for p in s["processes"]) for s in resources)
            max_threads = max(sum(p["threads"] for p in s["processes"]) for s in resources)
            last = runtime.health()
            checks = {
                "all_arrivals_accounted": len(rows) == planned * config.shards,
                "all_completed": len(completed) == len(rows) and rejected == failed == unresolved == 0,
                "local_deadline_gate": before_deadline == len(rows),
                "rss_budget": max_rss <= config.maximum_rss_bytes,
                "thread_budget": max_threads <= config.maximum_threads,
                "original_credit_limit": all(v["inflight"] <= 16 for s in resources for v in s["shards"].values()),
                "clean_shutdown": close_error is None and all(v["inflight"] == 0 and v["stopped"] for v in last.values()),
                "parent_handles_released": parent_after["handles_or_fds"] <= parent_before["handles_or_fds"] + 16,
                "exact_durable_counts": all(
                    recovered.get(s.account_id) == {"command_records": (planned + 4) * 2,
                                                   "event_records": planned + 4} for s in specs),
                "unique_native_results": all(len({r["native_id"] for r in completed if r["account"] == s.account_id})
                                             == planned for s in specs),
                "background_performed_real_work": background_report is None or (
                    background_report["queries"] > 0 and background_report["snapshots"] > 0
                    and background_report["archive"]["persisted"] > 32
                    and background_report["snapshot_pin_unchanged"]),
            }
            timing = analyze(traces, rows) if trace_capacity else None
            if trace_capacity:
                checks["timing_complete"] = timing["complete"]
            return {"source": source, "trace_capacity": trace_capacity, "timing": timing, "raw_traces": traces, "config": asdict(config), "mixed": mixed,
                    "status": "passed" if all(checks.values()) else "failed", "checks": checks,
                    "platform": platform.platform(), "python": platform.python_version(),
                    "clock": {"name": "perf_counter_ns",
                              "implementation": get_clock_info("perf_counter").implementation,
                              "resolution_seconds": get_clock_info("perf_counter").resolution},
                    "elapsed_ns": elapsed, "warmup_per_account": 4,
                    "offered": len(rows), "completed": len(completed), "rejected": rejected,
                    "failed": failed, "unresolved": unresolved, "within_local_deadline": before_deadline,
                    "latency_from_schedule": distribution([r["latency_ns"] for r in completed]),
                    "arrival_lateness": distribution([r["lateness_ns"] for r in rows]),
                    "maximum_rss_bytes": max_rss, "maximum_threads": max_threads,
                    "resources": resources, "raw_orders": rows, "background": background_report,
                    "parent_before": parent_before, "parent_after": parent_after,
                    "shutdown": last, "close_error": close_error, "recovered": recovered,
                    "scope": "short local qualification; independent historical query source; no production SLA"}
        finally:
            if background is not None:
                background.abort()
            for account, state in runtime.health().items():
                if not state["stopped"]:
                    runtime.abort(account)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--shards", type=int, default=2)
    parser.add_argument("--rate", type=int, default=2)
    parser.add_argument("--burst", type=int, default=4)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--journal-root", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--allow-dirty", action="store_true")
    parser.add_argument("--trace-capacity", type=int, default=0)
    args = parser.parse_args()
    if not 1 <= args.repeats <= 3 or not math.isfinite(args.seconds):
        raise ValueError("bounded mixed-load matrix required")
    config = MixedLoadConfig(args.seconds, args.shards, args.rate, args.burst)
    if revision()["working_tree_dirty"] and not args.allow_dirty:
        raise ValueError("formal mixed load requires a clean commit")
    result = {"source": revision(), "runs": []}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    for repeat in range(args.repeats):
        # Alternate ordering, retain every trial, and persist failures too.
        for mixed in ((False, True) if repeat % 2 == 0 else (True, False)):
            try:
                row = run_mixed(config, mixed=mixed, journal_root=args.journal_root, trace_capacity=args.trace_capacity)
            except Exception as exc:
                row = {"status": "error", "error_type": type(exc).__name__, "error": str(exc),
                       "mixed": mixed, "config": asdict(config)}
            row["repeat"] = repeat
            result["runs"].append(row)
            args.output.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            print(json.dumps({"repeat": repeat, "mixed": mixed, "status": row["status"]}), flush=True)
    return 0 if all(r["status"] == "passed" for r in result["runs"]) else 1


if __name__ == "__main__":
    raise SystemExit(main())
