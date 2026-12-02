"""Bounded fake-SDK owner exercise, with real file fsync and C11 MPSC callbacks."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import get_ident
from time import perf_counter_ns, process_time_ns, sleep

from emt_gateway.journal import FileJournal
from tools.benchmarks.journal_channel import distribution
from tools.benchmarks.offline_pipeline import peak_rss_bytes, storage_info
from tools.quality.run_acceptance import revision
from xuanling_tradecore.compatibility.async_file_gateway_v1 import (
    FileGatewayCallbacksV1,
    compose_async_file_gateway_v1,
)
from xuanling_tradecore.compatibility.file_journal_sink import FileJournalSink
from xuanling_tradecore.ems.journal_dispatch_v1 import (
    CallbackFactV1,
    DispatchCommandV1,
    DispatchStateV1,
    ExecutionAuthorityV1,
    JournalDispatchConfigV1,
)
from xuanling_tradecore.persistence.async_journal_v1 import AsyncJournalV1
from xuntrade_omsems.compute import backend_info
from xuntrade_omsems.journal_channel import JournalChannelConfig


def run(*, orders=32, sdk_delay_us=0, owner_delay_us=0, journal_root=None):
    if any(type(v) is not int for v in (orders, sdk_delay_us, owner_delay_us)) or not (
        1 <= orders <= 4096 and 0 <= sdk_delay_us <= 10000 and 0 <= owner_delay_us <= 10000
    ):
        raise ValueError("benchmark bounds exceeded")
    with TemporaryDirectory(prefix="async-owner-", dir=journal_root) as directory:
        root = Path(directory)
        callback = FileGatewayCallbacksV1(min(orders, 4096))
        calls, latencies, sdk_times, sink_times, owner_threads, writer_threads = (
            [],
            [],
            [],
            [],
            set(),
            set(),
        )

        class Sink(FileJournalSink):
            def write(self, entries):
                writer_threads.add(get_ident())
                started = perf_counter_ns()
                try:
                    return super().write(entries)
                finally:
                    sink_times.append(perf_counter_ns() - started)

        class FakeNative:
            def insert_order(self, *, command_id, client_order_id):
                owner_threads.add(get_ident())
                calls.append(command_id)
                native_id = len(calls)
                before = perf_counter_ns()
                if sdk_delay_us:
                    sleep(sdk_delay_us / 1e6)
                assert callback.enqueue(
                    CallbackFactV1(
                        "bench-account",
                        "EMT",
                        "fake-session",
                        1,
                        command_id,
                        native_id,
                        "sdk",
                        native_id,
                        "b" * 64,
                        terminal=True,
                    )
                )
                sdk_times.append(perf_counter_ns() - before)
                return native_id

            def cancel_order(self, **kwargs):
                raise AssertionError("not in this benchmark composition")

            def get_last_error_code(self):
                return 0

        with Sink(root / "commands.emtj") as commands, Sink(root / "events.emtj") as events:
            journal = AsyncJournalV1(
                {1: commands, 2: events}, JournalChannelConfig(16, 512, 16, 8192)
            )
            assert journal.wait_ready(5)
            owner = compose_async_file_gateway_v1(
                config=JournalDispatchConfigV1(
                    "bench-account",
                    "EMT",
                    "fake-session",
                    new_order_capacity=orders,
                    callback_capacity=orders,
                ),
                journal=journal,
                native=FakeNative(),
                callbacks=callback,
                authority=lambda _: ExecutionAuthorityV1(
                    "bench-account", 1, True, True, True, True
                ),
                enabled=True,
            )
            identities = [f"order-{index}" for index in range(orders)]
            started, cpu_start = perf_counter_ns(), process_time_ns()
            deadline = started + 120_000_000_000
            finished_ids = set()
            try:
                for identity in identities:
                    assert owner.admit(
                        DispatchCommandV1(
                            identity,
                            "trace-" + identity,
                            "bench-account",
                            1,
                            identity,
                            "a" * 64,
                            deadline,
                        )
                    )
                while len(finished_ids) != orders or journal.health()["inflight"]:
                    if perf_counter_ns() > deadline:
                        raise RuntimeError("owner benchmark timeout")
                    if owner_delay_us:
                        sleep(owner_delay_us / 1e6)
                    owner.tick()
                    for identity in identities:
                        state = owner.snapshot(identity)
                        if (
                            state.state is DispatchStateV1.ACCEPTED
                            and state.durable_terminal_callback
                            and identity not in finished_ids
                        ):
                            finished_ids.add(identity)
                            latencies.append(perf_counter_ns() - started)
                    if owner.health()["closed_reason"]:
                        raise RuntimeError("owner benchmark fenced")
                    sleep(0.0001)
                elapsed, cpu = perf_counter_ns() - started, process_time_ns() - cpu_start
                health = owner.health()
            finally:
                owner.close_admission()
                journal.close(timeout_seconds=10, handler=owner._on_completion)
        with FileJournal(root / "commands.emtj") as file:
            command_records = len(file.records())
        with FileJournal(root / "events.emtj") as file:
            event_records = len(file.records())
        assert command_records == orders * 2 and event_records == orders
        assert len(calls) == len(set(calls)) == orders
        assert len(owner_threads) == len(writer_threads) == 1 and not owner_threads & writer_threads
        return {
            "source": revision(),
            "backend": backend_info(),
            "storage": storage_info(root),
            "composition": "explicit_async_file_fake_sdk_v1",
            "load": "finite burst; no steady-state capacity claim",
            "orders": orders,
            "sdk_delay_us": sdk_delay_us,
            "owner_delay_us": owner_delay_us,
            "offered": orders,
            "completed": orders,
            "rejected": 0,
            "failed": 0,
            "unresolved": 0,
            "elapsed_ns": elapsed,
            "cpu_ns": cpu,
            "completion_from_burst": distribution(latencies),
            "sdk_service": distribution(sdk_times),
            "sink_service": distribution(sink_times),
            "process_lifetime_peak_rss_bytes": peak_rss_bytes(),
            "owner": health,
            "command_records": command_records,
            "event_records": event_records,
            "owner_threads": len(owner_threads),
            "writer_threads": len(writer_threads),
            "threads_disjoint": True,
            "raw_completion_ns": latencies,
            "raw_sink_ns": sink_times,
            "raw_sdk_ns": sdk_times,
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--orders", type=int, default=32)
    parser.add_argument("--sdk-delay-us", type=int, default=0)
    parser.add_argument("--owner-delay-us", type=int, default=0)
    parser.add_argument("--journal-root", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--allow-dirty", action="store_true")
    args = parser.parse_args()
    if revision()["working_tree_dirty"] and not args.allow_dirty:
        raise ValueError("formal benchmark requires a clean commit")
    result = run(
        orders=args.orders,
        sdk_delay_us=args.sdk_delay_us,
        owner_delay_us=args.owner_delay_us,
        journal_root=args.journal_root,
    )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"output": str(args.output), "completed": result["completed"]}))


if __name__ == "__main__":
    main()
