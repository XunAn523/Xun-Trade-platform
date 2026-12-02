from __future__ import annotations

import multiprocessing as mp
from dataclasses import replace
from time import monotonic, perf_counter_ns, sleep

import msgspec
import pytest
from emt_gateway.journal import FileJournal
from tools.benchmarks.shard_fixture import FakeShardDependencies, command_for, specs_for
from xuanling_tradecore.compatibility.async_file_shards_v1 import AsyncFileShardFactoryV1
from xuanling_tradecore.ems.journal_dispatch_v1 import DispatchCommandV1
from xuanling_tradecore.runtime.account_shards_v1 import (
    AccountShardsV1,
    ShardHostBudgetV1,
    _packet,
)


def drain(runtime, tickets, timeout=10):
    pending, replies = list(tickets), []
    deadline = monotonic() + timeout
    while pending and monotonic() < deadline:
        runtime.poll()
        for ticket in tuple(pending):
            result = runtime.take(ticket)
            if result is not None:
                replies.append(result)
                pending.remove(ticket)
        sleep(0.001)
    assert not pending, runtime.health()
    return replies


def contain(runtime):
    # Test cleanup only targets children created by this exact controller.
    for name in runtime.health():
        runtime.abort(name)


@pytest.mark.parametrize("count", [1, 2, 4])
def test_fixed_shards_have_unique_owners_journals_and_bounded_host_resources(tmp_path, count):
    specs = specs_for(tmp_path, count)
    runtime = AccountShardsV1(specs, AsyncFileShardFactoryV1(FakeShardDependencies()), enabled=True)
    try:
        runtime.start()
        health = runtime.health()
        assert len({row["pid"] for row in health.values()}) == count
        assert runtime.resources["owner_writer_threads"] == count * 2
        assert runtime.resources["arena_bytes"] == count * 4 * 1024
        tickets = [runtime.offer(s.account_id, command_for(s, i)) for s in specs for i in range(4)]
        replies = drain(runtime, tickets)
        assert len(replies) == count * 4
        assert all(r.status == "RESULT" and msgspec.json.decode(r.payload)["state"] == "ACCEPTED"
                   for r in replies)
        runtime.close()
        assert all(row["stopped"] and row["inflight"] == 0 for row in runtime.health().values())
        for spec in specs:
            root = tmp_path / spec.domain_id / spec.generation
            with FileJournal(root / "commands.emtj") as journal:
                assert journal.record_count == 8
                assert len({r.command_id for r in journal.records()}) == 4
            with FileJournal(root / "events.emtj") as journal:
                assert journal.record_count == 4
    finally:
        contain(runtime)


def test_disabled_duplicates_and_host_limits_reject_before_spawning(tmp_path):
    specs = specs_for(tmp_path, 2)
    factory = AsyncFileShardFactoryV1(FakeShardDependencies())
    with pytest.raises(RuntimeError, match="disabled"):
        AccountShardsV1(specs, factory)
    for duplicate in (replace(specs[1], domain_id=specs[0].domain_id),
                      replace(specs[1], account_id=specs[0].account_id),
                      replace(specs[1], generation=specs[0].generation)):
        with pytest.raises(ValueError, match="duplicate"):
            AccountShardsV1((specs[0], duplicate), factory, enabled=True)
    for budget in (ShardHostBudgetV1(maximum_shards=1),
                   ShardHostBudgetV1(maximum_arena_bytes=1),
                   ShardHostBudgetV1(maximum_transport_bytes=1),
                   ShardHostBudgetV1(maximum_total_threads=15),
                   ShardHostBudgetV1(maximum_business_records=1),
                   ShardHostBudgetV1(maximum_owner_writer_threads=2)):
        with pytest.raises(ValueError, match="host budget"):
            AccountShardsV1(specs, factory, budget=budget, enabled=True)
    assert not list(tmp_path.iterdir())


def test_undelivered_replies_keep_original_credit_including_kernel_buffers(tmp_path):
    specs = specs_for(tmp_path, 1, 2)
    runtime = AccountShardsV1(specs, AsyncFileShardFactoryV1(FakeShardDependencies()), enabled=True)
    try:
        runtime.start()
        tickets = [runtime.offer("a0", command_for(specs[0], i)) for i in range(2)]
        # Allow replies to reach the socket; neither receiving nor polling
        # grants credits until take() actually delivers them to the caller.
        sleep(0.1)
        assert runtime.offer("a0", command_for(specs[0], 2)) is None
        deadline = monotonic() + 10
        while runtime.health()["a0"]["undelivered"] != 2 and monotonic() < deadline:
            runtime.poll()
            sleep(0.001)
        assert runtime.health()["a0"]["undelivered"] == 2
        assert runtime.offer("a0", command_for(specs[0], 2)) is None
        with pytest.raises(RuntimeError, match="deliver all replies"):
            runtime.close()
        assert runtime.take(tickets[0]).status == "RESULT"
        replacement = runtime.offer("a0", command_for(specs[0], 2))
        assert replacement is not None
        assert runtime.offer("a0", command_for(specs[0], 3)) is None
        drain(runtime, [tickets[1], replacement])
        runtime.close()
    finally:
        contain(runtime)


def test_hot_blocked_account_cannot_consume_independent_account_budget(tmp_path):
    gate = mp.get_context("spawn").Event()
    specs = specs_for(tmp_path, 2, 2)
    runtime = AccountShardsV1(specs, AsyncFileShardFactoryV1(FakeShardDependencies(gate)), enabled=True)
    try:
        runtime.start()
        hot = [runtime.offer("a0", command_for(specs[0], i)) for i in range(2)]
        assert runtime.offer("a0", command_for(specs[0], 2)) is None
        independent = runtime.offer("a1", command_for(specs[1], 0))
        replies = drain(runtime, [independent], timeout=5)
        assert replies[0].status == "RESULT"
        assert runtime.health()["a0"]["inflight"] == 2
        assert runtime.health()["a0"]["undelivered"] == 0
        gate.set()
        assert all(r.status == "RESULT" for r in drain(runtime, hot))
        runtime.close()
    finally:
        gate.set()
        contain(runtime)


def test_owner_exit_is_local_unknown_without_restart_or_rerouting(tmp_path):
    specs = specs_for(tmp_path, 2)
    runtime = AccountShardsV1(specs, AsyncFileShardFactoryV1(
        FakeShardDependencies(exit_account="a0")), enabled=True)
    try:
        runtime.start()
        pids = {name: row["pid"] for name, row in runtime.health().items()}
        tickets = [runtime.offer(s.account_id, command_for(s, 0)) for s in specs]
        replies = drain(runtime, tickets)
        assert sorted(r.status for r in replies) == ["RESULT", "UNKNOWN"]
        assert runtime.offer("a0", command_for(specs[0], 1)) is None
        assert drain(runtime, [runtime.offer("a1", command_for(specs[1], 1))])[0].status == "RESULT"
        assert {name: row["pid"] for name, row in runtime.health().items()} == pids
        with pytest.raises(RuntimeError, match="recovery"):
            runtime.close()
    finally:
        contain(runtime)


@pytest.mark.parametrize("field,value", [("epoch", 2), ("generation", "f" * 32),
                                         ("account_id", "alien")])
def test_stale_packet_fences_only_its_shard(tmp_path, field, value):
    specs = specs_for(tmp_path, 2)
    runtime = AccountShardsV1(specs, AsyncFileShardFactoryV1(FakeShardDependencies()), enabled=True)
    try:
        runtime.start()
        # Send malformed trusted-channel input. It must never reach the SDK.
        runtime._shards["a0"].wire.put(_packet(replace(specs[0], **{field: value}), "REQUEST", 1, b"x"))
        deadline = monotonic() + 10
        while not runtime.health()["a0"]["failed"] and monotonic() < deadline:
            runtime.poll()
            sleep(0.001)
        assert runtime.health()["a0"]["failed"]
        assert not runtime.health()["a1"]["failed"]
        assert drain(runtime, [runtime.offer("a1", command_for(specs[1], 0))])[0].status == "RESULT"
        with pytest.raises(RuntimeError, match="recovery"):
            runtime.close()
        with FileJournal(tmp_path / specs[0].domain_id / specs[0].generation / "commands.emtj") as file:
            assert file.record_count == 0
    finally:
        contain(runtime)


def test_domain_lease_rejects_second_process_and_generation_bypass(tmp_path):
    specs = specs_for(tmp_path, 1)
    factory = AsyncFileShardFactoryV1(FakeShardDependencies())
    first = AccountShardsV1(specs, factory, enabled=True)
    second = AccountShardsV1((replace(specs[0], generation="f" * 32),), factory, enabled=True)
    try:
        first.start()
        with pytest.raises(RuntimeError, match="startup"):
            second.start()
        first.close()
        # Even after OS lease release, changing generation cannot discard old
        # durable ownership metadata and start from an empty command history.
        third = AccountShardsV1((replace(specs[0], generation="e" * 32),), factory, enabled=True)
        with pytest.raises(RuntimeError, match="startup"):
            third.start()
        contain(third)
    finally:
        contain(first)
        contain(second)


def test_restart_with_nonempty_history_fails_closed(tmp_path):
    specs = specs_for(tmp_path, 1)
    factory = AsyncFileShardFactoryV1(FakeShardDependencies())
    first = AccountShardsV1(specs, factory, enabled=True)
    try:
        first.start()
        assert drain(first, [first.offer("a0", command_for(specs[0], 0))])[0].status == "RESULT"
        first.close()
    finally:
        contain(first)
    second = AccountShardsV1(specs, factory, enabled=True)
    with pytest.raises(RuntimeError, match="startup"):
        second.start()
    contain(second)


def test_channel_loss_preserves_unknown_credits_and_isolates_sibling(tmp_path):
    specs = specs_for(tmp_path, 2)
    runtime = AccountShardsV1(specs, AsyncFileShardFactoryV1(FakeShardDependencies()), enabled=True)
    try:
        runtime.start()
        ticket = runtime.offer("a0", command_for(specs[0], 0))
        runtime._shards["a0"].wire.channel.close()
        runtime.poll()
        assert runtime.health()["a0"]["inflight"] == 1
        assert runtime.health()["a0"]["failed"]
        assert runtime.take(ticket).status == "UNKNOWN"
        assert runtime.offer("a0", command_for(specs[0], 1)) is None
        assert drain(runtime, [runtime.offer("a1", command_for(specs[1], 0))])[0].status == "RESULT"
        with pytest.raises(RuntimeError, match="recovery"):
            runtime.close()
    finally:
        contain(runtime)


def test_fragmented_and_oversized_frames_have_bounded_receive_storage(tmp_path):
    import socket
    import struct

    from xuanling_tradecore.runtime.account_shards_v1 import MAX_PACKET, _Wire

    parent, peer = socket.socketpair()
    wire = _Wire(parent, 2)
    try:
        packet = _packet(specs_for(tmp_path, 1)[0], "RESULT", 1, b"x" * 4096)
        data = msgspec.msgpack.encode(packet)
        encoded = struct.pack("!I", len(data)) + data
        for byte in encoded[:-1]:
            peer.sendall(bytes([byte]))
            assert wire.receive() == ()
            assert len(wire.input) <= MAX_PACKET + 4
        peer.sendall(encoded[-1:])
        assert wire.receive() == (packet,)
        peer.sendall(struct.pack("!I", MAX_PACKET + 1))
        with pytest.raises(ValueError, match="frame"):
            wire.receive()
        assert len(wire.input) == 4
    finally:
        parent.close()
        peer.close()


def test_close_timeout_retains_domain_and_can_retry_without_restarting(tmp_path):
    gate = mp.get_context("spawn").Event()
    specs = specs_for(tmp_path, 1)
    factory = AsyncFileShardFactoryV1(FakeShardDependencies(stop_gate=gate))
    runtime = AccountShardsV1(specs, factory, enabled=True)
    try:
        runtime.start()
        pid = runtime.health()["a0"]["pid"]
        with pytest.raises(TimeoutError, match="ownership retained"):
            runtime.close(timeout=0.01)
        assert runtime.offer("a0", command_for(specs[0], 0)) is None
        competitor = AccountShardsV1(specs, AsyncFileShardFactoryV1(FakeShardDependencies()), enabled=True)
        with pytest.raises(RuntimeError, match="startup"):
            competitor.start()
        contain(competitor)
        gate.set()
        runtime.close()
        assert runtime.health()["a0"]["pid"] == pid
        assert runtime.health()["a0"]["stopped"]
    finally:
        gate.set()
        contain(runtime)


def test_expired_shared_perf_counter_deadline_never_enters_child_sdk(tmp_path):
    specs = specs_for(tmp_path, 1)
    runtime = AccountShardsV1(specs, AsyncFileShardFactoryV1(FakeShardDependencies()), enabled=True)
    try:
        runtime.start()
        command = msgspec.json.decode(command_for(specs[0], 0), type=DispatchCommandV1)
        command = replace(command, deadline_ns=perf_counter_ns() - 1)
        reply = drain(runtime, [runtime.offer("a0", msgspec.json.encode(command))])[0]
        assert reply.status == "RESULT"
        assert msgspec.json.decode(reply.payload)["state"] == "NOT_EXECUTED"
        runtime.close()
        root = specs[0].root / specs[0].domain_id / specs[0].generation
        with FileJournal(root / "commands.emtj") as journal:
            assert all(row.kind != "NATIVE_ACCEPTED" for row in journal.records())
        with FileJournal(root / "events.emtj") as journal:
            assert journal.record_count == 0
    finally:
        contain(runtime)
