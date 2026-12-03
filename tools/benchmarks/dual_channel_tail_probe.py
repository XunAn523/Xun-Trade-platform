"""Diagnostic cold-worker spans; never substitute these rounds for the original baseline."""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
import time
from collections import defaultdict
from pathlib import Path

from tools.benchmarks.dual_channel_v2 import quantiles, revision, run_trial
from xuanling_tradecore.dual_channel_v2 import consumer as consumer_module
from xuanling_tradecore.dual_channel_v2.runtime import OfflineRuntime, _worker
from xuanling_tradecore.dual_channel_v2.snapshot import SnapshotWorker
from xuanling_tradecore.dual_channel_v2.transport import Transport
from xuntrade_omsems import _dual_v2

WAL_STAGES = {7: "wal_final_encode", 8: "wal_open_write", 9: "wal_data_flush",
              10: "wal_marker_build_write", 11: "wal_marker_flush"}


class Recorder:
    def __init__(self, capacity=100000):
        self.rows = []
        self.capacity = capacity
        self.dropped = 0
        self.current = None
        self.snapshot_depth = 0

    def prefix(self):
        return self.current.reducer.applied_seq if self.current is not None else 0

    def wrap(self, stage, function, *, method=False, snapshot=False):
        def measured(*args, **kwargs):
            if method:
                self.current = args[0]
            if snapshot:
                self.snapshot_depth += 1
            begin = _dual_v2.clock_ns()
            cpu = time.thread_time_ns()
            before = self.prefix()
            try:
                return function(*args, **kwargs)
            finally:
                end = _dual_v2.clock_ns()
                cpu = time.thread_time_ns() - cpu
                if len(self.rows) < self.capacity:
                    self.rows.append([stage, begin, end, cpu, before, self.prefix()])
                else:
                    self.dropped += 1
                if snapshot:
                    self.snapshot_depth -= 1
        return measured


def _probe_worker(role, name, config, root):
    if role == "wal":
        transport = Transport(name, config)
        worker = _dual_v2.wal(transport.handle, root, config.wal_batch_bytes,
                              config.wal_segment_frames, config.wal_max_segments,
                              config.wal_batch_ns, os.getpid(), True)
        _dual_v2.wal_run(worker)
    elif role in ("oms", "snapshot"):
        rec = Recorder()
        cls = consumer_module.AsyncConsumer if role == "oms" else SnapshotWorker
        cls.pump = rec.wrap(f"{role}_pump", cls.pump, method=True)
        if role == "oms":
            cls.wait = rec.wrap("oms_wait", cls.wait, method=True)
        if role == "snapshot":
            cls.snapshot = rec.wrap("snapshot_total", cls.snapshot, method=True, snapshot=True)
        # Only this isolated diagnostic child changes these functions. No parent/EMS hooks.
        for module, attr, stage in [(json, "dump", "snapshot_json"), (os, "fsync", "snapshot_fsync"),
                                    (os, "replace", "snapshot_replace")]:
            original = getattr(module, attr)
            measured = rec.wrap(stage, original)

            def conditional(*args, _old=original, _new=measured, **kwargs):
                return (_new if rec.snapshot_depth else _old)(*args, **kwargs)

            setattr(module, attr, conditional)
        time.sleep = rec.wrap(f"{role}_sleep", time.sleep)
        _worker(role, name, config, root)
        # All worker processing is finished before exporting this RAM-only recording.
        data = {"columns": ["stage", "begin_ns", "end_ns", "thread_cpu_ns", "prefix_before", "prefix_after"],
                "dropped": rec.dropped, "rows": rec.rows}
        Path(root, f"{role}-probe.json.gz").write_bytes(gzip.compress(json.dumps(data).encode(), mtime=0))
    else:
        _worker(role, name, config, root)


class ProbeRuntime(OfflineRuntime):
    def _spawn(self, role):
        p = self.context.Process(target=_probe_worker, name=f"v2-probe-{role}",
                                 args=(role, self.name, self.config, str(self.root)))
        p.start()
        self.processes[role] = p


def summarize(raw, oms):
    start, end = raw["driver"]["begin_ns"], raw["driver"]["end_ns"]
    groups = defaultdict(list)
    errors = []
    cpu = {(seq, stage - 5): value for lane in raw["traces"]
           for _, seq, value, _, stage, _ in lane["rows"] if 12 <= stage <= 16}
    phases = defaultdict(dict)
    facts, captures, acknowledgements = {}, {}, {}
    for lane in raw["traces"]:
        for finish, seq, begin, count, stage, _ in lane["rows"]:
            if stage == 3:
                facts[seq] = finish
            elif stage == 4:
                captures[seq] = finish
            elif stage == 5:
                acknowledgements[seq] = (finish, begin)
            if stage in WAL_STAGES:
                phases[seq][stage] = (begin, finish)
                if finish < begin:
                    errors.append("negative WAL span")
            if stage in WAL_STAGES and start <= begin <= finish <= end:
                row = {"begin_ns": begin, "end_ns": finish, "last_seq": seq, "frames": count}
                value = cpu.get((seq, stage))
                if value is not None and value != 2**64 - 1:
                    row["thread_cpu_ns"] = value
                    row["non_cpu_ns_estimate"] = max(0, finish - begin - value)
                groups[WAL_STAGES[stage]].append(row)
    for stage, begin, finish, cpu, before, after in oms["rows"]:
        if finish < begin:
            errors.append("negative OMS/snapshot span")
        if start <= begin <= finish <= end:
            groups[stage].append({"begin_ns": begin, "end_ns": finish, "thread_cpu_ns": cpu,
                                  "prefix_before": before, "prefix_after": after})
    result = {}
    for stage, rows in groups.items():
        if any(r["end_ns"] < r["begin_ns"] for r in rows):
            errors.append("negative span")
        rows.sort(key=lambda r: r["end_ns"] - r["begin_ns"], reverse=True)
        result[stage] = {"latency": quantiles([r["end_ns"] - r["begin_ns"] for r in rows]),
                         "wall_total_seconds": sum(r["end_ns"] - r["begin_ns"] for r in rows) / 1e9,
                         "thread_cpu_seconds": (sum(r["thread_cpu_ns"] for r in rows) / 1e9
                                                if all("thread_cpu_ns" in r for r in rows) else None),
                         "largest_spans": rows[:5]}
    if oms["dropped"]:
        errors.append("OMS probe overflow")
    if not set(WAL_STAGES.values()) <= result.keys() or "oms_pump" not in result:
        errors.append("missing cold stages")
    batches = []
    for last, (ack, first) in acknowledgements.items():
        if first not in facts or first not in captures or 7 not in phases[last]:
            continue
        published, captured = facts[first], captures[first]
        work = phases[last][7][0]
        if not start <= published <= ack <= end:
            continue
        row = {"first_seq": first, "last_seq": last, "first_fact_to_ack_ns": ack - published,
               "first_fact_to_capture_ns": captured - published,
               "published_to_final_encode_ns": work - published,
               "capture_to_final_encode_ns_estimate": max(0, work - captured),
               "capture_observed_after_encode_start": work < captured,
               "final_encode_to_ack_ns": ack - work,
               "phase_wall_ns": {WAL_STAGES[k]: b - a for k, (a, b) in phases[last].items()}}
        if work < published:
            errors.append("invalid publication/encode ordering")
        batches.append(row)
    batches.sort(key=lambda r: r["first_fact_to_ack_ns"], reverse=True)
    # Inner snapshot stages are nested within snapshot_total; do not sum nested spans as elapsed time.
    return {"stages": result, "errors": errors, "slowest_batches": batches[:10],
            "window": "only complete spans within measured traffic plus drain; boundary-crossing spans excluded"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--orders", type=int, default=10000)
    parser.add_argument("--rate", type=int, default=2000)
    parser.add_argument("--allow-dirty", action="store_true")
    args = parser.parse_args()
    source = revision()
    if source["dirty"] and not args.allow_dirty:
        parser.error("commit diagnostic tools before reproducible probes")
    args.output.mkdir(parents=True, exist_ok=False)
    report = {"source": source, "runs": [], "scope": "diagnostic spans add overhead; not an A/B performance claim"}
    for n in range(args.rounds):
        folder = args.output / f"probe-{n + 1}"
        print(f"starting {folder.name}", flush=True)
        trial, _ = run_trial(folder, orders=args.orders, rate=args.rate, runtime_factory=ProbeRuntime)
        raw = json.loads(gzip.decompress((folder / "raw.json.gz").read_bytes()))
        probe_path = folder / "wal/oms-probe.json.gz"
        if probe_path.exists():
            probe = json.loads(gzip.decompress(probe_path.read_bytes()))
            snapshot_path = folder / "wal/snapshot-probe.json.gz"
            if snapshot_path.exists():
                snapshot_probe = json.loads(gzip.decompress(snapshot_path.read_bytes()))
                probe["rows"].extend(snapshot_probe["rows"])
                probe["dropped"] += snapshot_probe["dropped"]
            detail = summarize(raw, probe)
            detail["oms_probe_sha256"] = hashlib.sha256(probe_path.read_bytes()).hexdigest()
            if snapshot_path.exists():
                detail["snapshot_probe_sha256"] = hashlib.sha256(snapshot_path.read_bytes()).hexdigest()
        else:
            detail = {"stages": {}, "errors": ["missing OMS probe export"]}
        report["runs"].append({"trial": trial, "detail": detail, "directory": folder.name})
        (args.output / "report.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(json.dumps({"valid": trial["measurement_valid"], "errors": trial["errors"] + detail["errors"],
                          "max_ms": {k: v["latency"]["max_us"] / 1000 for k, v in detail["stages"].items()}}), flush=True)
    return 0 if all(r["trial"]["measurement_valid"] and not r["detail"]["errors"] for r in report["runs"]) else 1


if __name__ == "__main__":
    raise SystemExit(main())
