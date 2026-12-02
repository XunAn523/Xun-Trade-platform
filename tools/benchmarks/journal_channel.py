"""Bounded open-loop queue comparisons; no SDK or production capacity claim."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import platform
import queue
import subprocess
import threading
from pathlib import Path
from tempfile import TemporaryDirectory
from time import get_clock_info, perf_counter_ns, process_time_ns, sleep

from emt_gateway.journal import FileJournal
from tools.benchmarks.offline_pipeline import peak_rss_bytes, storage_info
from tools.quality.run_acceptance import ROOT, revision
from xuanling_tradecore.compatibility.file_journal_sink import FileJournalSink
from xuanling_tradecore.persistence.async_journal_v1 import (
    JournalEntryV1,
    decode_entries,
    encode_entries,
)
from xuntrade_omsems import _native
from xuntrade_omsems.compute import backend_info
from xuntrade_omsems.journal_channel import (
    JournalChannel,
    JournalChannelConfig,
    JournalCompletion,
    JournalRequest,
)


def distribution(values):
    ordered = sorted(values)
    return {
        "count": len(values),
        **{
            f"p{p}_ns": ordered[math.ceil(len(values) * p / 100) - 1] if values else 0
            for p in (50, 95, 99, 99.9)
        },
        "max_ns": ordered[-1] if values else 0,
    }


class _LockChannel:
    """Benchmark-only Python queue.Queue pair, never a runtime fallback.

    Credits belong to the single owner through completion consumption. Both
    queues and payload size are bounded; there is no second admission queue.
    This measures a Python implementation versus a C++ binding, not just locks.
    """

    def __init__(self, capacity):
        self.requests = queue.Queue(capacity)
        self.replies = queue.Queue(capacity)
        self.capacity = capacity
        self.inflight = 0
        self.ticket = 0
        self.current = None

    def try_submit(self, journal, records, payload):
        if self.inflight == self.capacity:
            return None
        self.ticket += 1
        self.requests.put_nowait(
            JournalRequest(self.ticket, 1, journal, records, memoryview(payload).tobytes())
        )
        self.inflight += 1
        return self.ticket

    def receive(self):
        try:
            return self.requests.get_nowait()
        except queue.Empty:
            return None

    def complete(self, ticket, *, outcome, first_lsn, last_lsn):
        self.replies.put_nowait(JournalCompletion(ticket, 1, 1, first_lsn, last_lsn, outcome))
        return True

    def peek(self):
        if self.current is None:
            try:
                self.current = self.replies.get_nowait()
            except queue.Empty:
                pass
        return self.current

    def acknowledge(self, ticket):
        assert self.current.ticket == ticket
        self.current = None
        self.inflight -= 1


def run_trial(*, mode, profile, count=256, capacity=16, rate=500, journal_root=None):
    if mode not in ("lock", "spsc") or profile not in ("python_boundary", "file_journal"):
        raise ValueError("unknown benchmark profile")
    if (
        type(count) is not int
        or not 1 <= count <= 100000
        or type(capacity) is not int
        or not 1 <= capacity <= 4096
        or type(rate) not in (int, float)
        or not math.isfinite(rate)
        or not 0 <= rate <= 1000000
        or (rate and count / rate > 120)
    ):
        raise ValueError("invalid workload bounds")
    channel = (
        JournalChannel(JournalChannelConfig(capacity, 512, capacity, capacity * 512))
        if mode == "spsc"
        else _LockChannel(capacity)
    )
    wake, ready, stop = threading.Event(), threading.Event(), threading.Event()
    errors, sink_times = [], []
    with TemporaryDirectory(prefix="queue-benchmark-", dir=journal_root) as directory:
        path = Path(directory) / "journal.emtj"
        sink = FileJournalSink(path) if profile == "file_journal" else None

        def writer():
            try:
                if mode == "spsc":
                    channel.bind_writer()
                if sink:
                    sink.bind_writer()
                ready.set()
                lsn = 0
                while True:
                    # Same level-triggered Event policy for both comparisons.
                    # Clear BEFORE checking the queue to prevent lost wakes.
                    wake.clear()
                    request = channel.receive()
                    if request is None:
                        if stop.is_set():
                            break
                        wake.wait(0.01)
                        continue
                    entries = decode_entries(request.payload, request.records)
                    before_sink = perf_counter_ns()
                    if sink:
                        receipt = sink.write(entries)
                        first, last = receipt.first_lsn, receipt.last_lsn
                    else:
                        first, last = lsn + 1, lsn + len(entries)
                    sink_times.append(perf_counter_ns() - before_sink)
                    lsn = last
                    assert channel.complete(
                        request.ticket, outcome=0, first_lsn=first, last_lsn=last
                    )
            except BaseException as exc:
                errors.append(type(exc).__name__)
            finally:
                if sink:
                    sink.stop_writer()
                if mode == "spsc" and not errors:
                    channel.stop_writer()
                ready.set()

        thread = threading.Thread(target=writer, daemon=True)
        thread.start()
        if not ready.wait(5) or errors:
            raise RuntimeError(f"benchmark writer startup failed: {errors}")
        pending, latency, lateness = {}, [], []
        rejected, peak, last_ticket = 0, 0, 0

        def drain():
            nonlocal last_ticket
            while (reply := channel.peek()) is not None:
                assert reply.outcome == 0 and reply.ticket > last_ticket
                last_ticket = reply.ticket
                latency.append(perf_counter_ns() - pending.pop(reply.ticket))
                channel.acknowledge(reply.ticket)

        started, cpu_start = perf_counter_ns(), process_time_ns()
        deadline = started + 150_000_000_000
        try:
            for index in range(count):
                scheduled = started + (int(index * 1e9 / rate) if rate else 0)
                while perf_counter_ns() < scheduled:
                    drain()
                    sleep(min(0.0001, max(0, (scheduled - perf_counter_ns()) / 1e9)))
                if errors:
                    raise RuntimeError(f"benchmark writer failed: {errors}")
                drain()
                lateness.append(perf_counter_ns() - scheduled)
                entry = JournalEntryV1("CALL_STARTED", f"c-{index}", f"t-{index}", "a" * 64)
                payload = encode_entries((entry,), 512)
                assert payload is not None
                ticket = channel.try_submit(1, 1, payload)
                if ticket is None:
                    rejected += 1
                else:
                    pending[ticket] = scheduled
                    peak = max(peak, len(pending))
                    wake.set()
            offered_until = perf_counter_ns()
            while pending:
                if errors or perf_counter_ns() > deadline:
                    raise RuntimeError(f"benchmark did not drain: {errors}")
                drain()
                sleep(0.0001)
            finished, cpu_end = perf_counter_ns(), process_time_ns()
        finally:
            if mode == "spsc":
                channel.request_close()
            stop.set()
            wake.set()
            thread.join(10)
            if thread.is_alive():
                raise RuntimeError("benchmark writer remains active; retain sink")
            if sink:
                sink.close()
        if errors:
            raise RuntimeError(f"benchmark writer failed: {errors}")
        if mode == "spsc":
            assert channel.finalize_close()
            assert channel.stats()["inflight"] == 0
        else:
            assert channel.inflight == 0
        recovered = None
        if sink:
            with FileJournal(path) as file:
                rows = file.records()
                recovered = len(rows)
                assert recovered == len(latency)
                assert len({row.command_id for row in rows}) == recovered
        assert len(latency) + rejected == count
        return {
            "mode": mode,
            "profile": profile,
            "capacity": capacity,
            "offered": count,
            "completed": len(latency),
            "rejected": rejected,
            "failed": 0,
            "unresolved": 0,
            "rejection_fraction": rejected / count,
            "target_rate": rate,
            "peak_inflight": peak,
            "slot_bytes": 512,
            "record_limit": capacity,
            "byte_limit": capacity * 512,
            "elapsed_ns": finished - started,
            "drain_ns": finished - offered_until,
            "process_cpu_ns": cpu_end - cpu_start,
            "latency": distribution(latency),
            "generator_lateness": distribution(lateness),
            "sink_service": distribution(sink_times),
            "recovered_records": recovered,
            "storage": storage_info(Path(directory)),
            "process_lifetime_peak_rss_bytes": peak_rss_bytes(),
            "rss_scope": "whole process high-water mark, includes bounded benchmark history",
            "allocations": "not measured; no Python cumulative allocation counter",
            "wake_policy": "shared Event, owner polls <=100us; native latch unused by waiter",
            "durability": "FileJournal append_batch fsync per request" if sink else "none",
            "scope": "codec+Python worker+channel; lock is Python, SPSC is native binding; no SDK",
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--native-bench", type=Path, required=True)
    parser.add_argument("--journal-root", type=Path)
    parser.add_argument("--count", type=int, default=256)
    parser.add_argument("--capacity", type=int, default=16)
    parser.add_argument("--rates", type=float, nargs="+", default=[100, 0])
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--allow-dirty", action="store_true")
    args = parser.parse_args()
    source = revision()
    if source["working_tree_dirty"] and not args.allow_dirty:
        raise ValueError("formal benchmark requires a clean commit")
    if not 1 <= args.repeats <= 10 or not 1 <= len(args.rates) <= 8:
        raise ValueError("benchmark matrix is too large")
    result = {
        "source": source,
        "backend": backend_info(),
        "platform": platform.platform(),
        "python": platform.python_version(),
        "logical_cpus": os.cpu_count(),
        "processor": platform.processor(),
        "clock": vars(get_clock_info("perf_counter")),
        "lock_sha256": hashlib.sha256((ROOT / "uv.lock").read_bytes()).hexdigest(),
        "native_sha256": hashlib.sha256(Path(_native.__file__).read_bytes()).hexdigest(),
        "benchmark_sha256": hashlib.sha256(args.native_bench.read_bytes()).hexdigest(),
        "production_sla": "not specified; no production performance gate passed",
        "trials": [],
    }
    config = {
        "count": args.count,
        "capacity": args.capacity,
        "rates": args.rates,
        "repeats": args.repeats,
    }
    result["config"] = config
    result["config_sha256"] = hashlib.sha256(
        json.dumps(config, sort_keys=True).encode()
    ).hexdigest()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    for repeat in range(args.repeats):
        for rate in args.rates:
            for profile in ("pure_cpp_queue_pair", "python_boundary", "file_journal"):
                # Alternate ordering; retain every trial, not the fastest result.
                for mode in ("lock", "spsc") if repeat % 2 == 0 else ("spsc", "lock"):
                    if profile == "pure_cpp_queue_pair":
                        output = subprocess.check_output(
                            [
                                str(args.native_bench.resolve()),
                                mode,
                                str(args.count),
                                str(args.capacity),
                                str(rate),
                            ],
                            timeout=150,
                            text=True,
                        )
                        trial = json.loads(output)
                    else:
                        trial = run_trial(
                            mode=mode,
                            profile=profile,
                            count=args.count,
                            capacity=args.capacity,
                            rate=rate,
                            journal_root=args.journal_root,
                        )
                    result["trials"].append({"repeat": repeat + 1, **trial})
                    args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
                    print(
                        json.dumps(
                            {
                                "repeat": repeat + 1,
                                "profile": profile,
                                "mode": mode,
                                "rate": rate,
                                "completed": trial["completed"],
                                "rejected": trial["rejected"],
                            }
                        ),
                        flush=True,
                    )


if __name__ == "__main__":
    main()
