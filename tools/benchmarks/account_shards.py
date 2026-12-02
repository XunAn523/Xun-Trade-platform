"""Finite 1/2/4-shard fake-SDK qualification; no production capacity claim."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, perf_counter_ns, sleep

import msgspec
import psutil
from emt_gateway.journal import FileJournal
from tools.benchmarks.journal_channel import distribution
from tools.benchmarks.shard_fixture import FakeShardDependencies, command_for, specs_for
from tools.quality.run_acceptance import revision
from xuanling_tradecore.compatibility.async_file_shards_v1 import AsyncFileShardFactoryV1
from xuanling_tradecore.runtime.account_shards_v1 import AccountShardsV1


def sample(pids):
    rows = []
    for pid in pids:
        process = psutil.Process(pid)
        cpu = process.cpu_times()
        rows.append({"pid": pid, "rss_bytes": process.memory_info().rss,
                     "threads": process.num_threads(), "cpu_seconds": cpu.user + cpu.system,
                     "handles_or_fds": process.num_handles() if hasattr(process, "num_handles")
                     else process.num_fds()})
    return rows


def run(count, *, orders=16, journal_root=None):
    if type(count) is not int or count not in (1, 2, 4) or type(orders) is not int or not 1 <= orders <= 128:
        raise ValueError("finite shard qualification bounds exceeded")
    with TemporaryDirectory(prefix="shards-", dir=journal_root) as directory:
        root = Path(directory)
        specs = specs_for(root, count, orders)
        runtime = AccountShardsV1(specs, AsyncFileShardFactoryV1(FakeShardDependencies()), enabled=True)
        try:
            runtime.start()
            pids = [psutil.Process().pid] + [r["pid"] for r in runtime.health().values()]
            before = sample(pids)
            started = perf_counter_ns()
            pending = {}
            for spec in specs:
                for index in range(orders):
                    offered = perf_counter_ns()
                    ticket = runtime.offer(spec.account_id, command_for(spec, index))
                    assert ticket is not None
                    pending[ticket] = offered
            latencies = {s.account_id: [] for s in specs}
            deadline = monotonic() + 30
            while pending:
                if monotonic() >= deadline:
                    raise TimeoutError("shard qualification deadline")
                runtime.poll()
                for ticket in tuple(pending):
                    result = runtime.take(ticket)
                    if result is not None:
                        assert result.status == "RESULT"
                        assert msgspec.json.decode(result.payload)["state"] == "ACCEPTED"
                        latencies[ticket.account_id].append(perf_counter_ns() - pending.pop(ticket))
                sleep(0.0005)
            elapsed = perf_counter_ns() - started
            after = sample(pids)
            assert sum(row["threads"] for row in after) <= runtime.resources["total_threads"]
            assert sum(row["threads"] for row in before) <= runtime.resources["total_threads"]
            health = runtime.health()
            runtime.close()
            recovered = {}
            for spec in specs:
                directory = root / spec.domain_id / spec.generation
                with FileJournal(directory / "commands.emtj") as commands, FileJournal(directory / "events.emtj") as events:
                    recovered[spec.account_id] = {"commands": commands.record_count, "events": events.record_count}
                    assert commands.record_count == orders * 2 and events.record_count == orders
            return {"source": revision(), "composition": "spawn_async_file_fake_sdk_v1",
                    "load": "same finite burst per account; no steady-state capacity claim",
                    "shards": count, "orders_per_account": orders, "offered": orders * count,
                    "completed": orders * count, "rejected": 0, "failed": 0, "unresolved": 0,
                    "elapsed_ns": elapsed, "raw_latencies_ns": latencies,
                    "latency": {name: distribution(rows) for name, rows in latencies.items()},
                    "resources_reserved": runtime.resources, "before": before, "after": after,
                    "health_before_close": health, "shutdown": runtime.health(), "recovered": recovered}
        finally:
            for account, row in runtime.health().items():
                if not row["stopped"]:
                    runtime.abort(account)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--shards", type=int, nargs="+", default=[1, 2, 4])
    parser.add_argument("--orders", type=int, default=16)
    parser.add_argument("--journal-root", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--allow-dirty", action="store_true")
    args = parser.parse_args()
    if revision()["working_tree_dirty"] and not args.allow_dirty:
        raise ValueError("formal qualification requires clean source")
    rows = [run(count, orders=args.orders, journal_root=args.journal_root) for count in args.shards]
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(rows, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
