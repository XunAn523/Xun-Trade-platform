import gc
import time
from dataclasses import replace
from uuid import uuid4

import pytest
from xuanling_tradecore.dual_channel_v2.config import Config
from xuanling_tradecore.dual_channel_v2.consumer import AsyncConsumer
from xuanling_tradecore.dual_channel_v2.protocol import Event, Kind
from xuanling_tradecore.dual_channel_v2.transport import Transport
from xuanling_tradecore.oms.async_reducer_v2 import AsyncReducerV2
from xuntrade_omsems import _dual_v2


def pipeline(path):
    cfg = Config(enabled=True, durability="async_ram_v2", ring_capacity=16,
                 retained_capacity=128, emergency_slots=2, max_orders=32, lock_pages=False)
    t = Transport(uuid4().hex, cfg, create=True)
    owner = _dual_v2.offline_owner(t.handle, 1, 11)
    capture = _dual_v2.capture(t.handle, 2)
    wal = _dual_v2.wal(t.handle, str(path), 4096, 8, 16, 1_000_000, 3)
    return t, owner, capture, wal


def capture_all(capture):
    while _dual_v2.capture_step(capture):
        pass


def flush_all(wal):
    while _dual_v2.wal_step(wal, True):
        pass


def trade(t, owner):
    deadline = time.monotonic_ns() + 60_000_000_000
    t.push(12, Event(Kind.GRANT, 1, 1, 1, grant_seq=1, grant_id=1, quota=10000, lease_ns=deadline))
    t.push(0, Event(Kind.NEW, 1, 1, 1, producer=1, command_seq=1, side=1, symbol=b"SSE.600000",
                    price=100, quantity=10, deadline_ns=deadline))
    _dual_v2.owner_step(owner)
    return t.take(8)


def test_live_nondurable_accounting_and_wal_rebuild(tmp_path):
    t, owner, capture, wal = pipeline(tmp_path)
    result = trade(t, owner)
    partial = replace(result, kind=Kind.CALLBACK, sdk_seq=1, cumulative=4, executed_value=392,
                      fees=2, trade_id=b"T1", status=2)
    t.push(13, partial)
    _dual_v2.owner_step(owner)
    t.push(13, replace(partial, sdk_seq=2, status=4))
    _dual_v2.owner_step(owner)
    capture_all(capture)
    consumer = AsyncConsumer(t, tmp_path, token=4)
    assert consumer.pump() == 5
    live = consumer.reducer.view(t.info()["durable_seq"])
    assert live["undurable_applied_events"] == 5
    assert (live["risk_held"], live["risk_spent"], live["cash_delta"], live["fees"]) == (0, 400, -394, 2)
    assert live["position_deltas"] == {b"SSE.600000".hex(): 4}
    assert t.info()["held"] == live["risk_held"] and t.info()["spent"] == live["risk_spent"]
    flush_all(wal)
    durable = consumer.reducer.view(t.info()["durable_seq"])
    assert durable["undurable_applied_events"] == 0
    consumer.close()
    restarted = AsyncConsumer(t, tmp_path, token=44)
    assert restarted.pump() == 5
    assert restarted.reducer.view(t.info()["durable_seq"]) == durable
    assert t.info()["sdk_calls"] == 1
    restarted.close()


def test_lost_live_copy_waits_for_wal_and_converges(tmp_path):
    t, owner, capture, wal = pipeline(tmp_path)
    trade(t, owner)
    capture_all(capture)
    consumer = AsyncConsumer(t, tmp_path, token=4)
    assert consumer.pump(1) == 1
    assert t.take(15).event_seq == 2  # Simulate lost reconstructible notification.
    assert consumer.pump() == 0
    assert consumer.gap_copies == 1 and consumer.reducer.applied_seq == 1
    flush_all(wal)
    assert consumer.pump() == 2
    assert consumer.reducer.orders[(1, 1)].state == "SDK_ACCEPTED"
    assert t.info()["sdk_calls"] == 1
    consumer.close()


def test_oms_pause_live_overflow_and_bounded_catchup(tmp_path):
    t, owner, capture, wal = pipeline(tmp_path)
    for seq in range(1, 51):
        t.push(12, Event(Kind.GRANT, 1, 1, 1, grant_seq=seq, grant_id=seq, quota=10000,
                         lease_ns=time.monotonic_ns() + 60_000_000_000))
        _dual_v2.owner_step(owner)
        capture_all(capture)
        flush_all(wal)
    assert t.info()["oms_gap"] == 50 and t.info()["durable_seq"] == 50
    consumer = AsyncConsumer(t, tmp_path, token=4)
    for _ in range(20):
        consumer.pump(7)
    assert consumer.reducer.applied_seq == 50 and consumer.reducer.grant_seq == 50
    assert t.take(16) is None and t.info()["sdk_calls"] == 0
    consumer.close()


def test_corrupt_wal_fences_new_execution(tmp_path):
    t, owner, capture, wal = pipeline(tmp_path)
    trade(t, owner)
    capture_all(capture)
    flush_all(wal)
    with (tmp_path / "segment-0.v2wal").open("r+b") as stream:
        stream.write(b"bad")
    consumer = AsyncConsumer(t, tmp_path, token=4)
    with pytest.raises(ValueError):
        consumer.pump()
    assert t.info()["fault"] and consumer.reducer.applied_seq == 0
    consumer.close()


def test_prefix_duplicates_and_conflicts_are_not_double_applied():
    config = Config()
    reducer = AsyncReducerV2(config)
    event = Event(Kind.CONTROL, 1, 1, 1, event_seq=1, grant_seq=1, grant_id=1, quota=100)
    assert reducer.apply(event)
    assert not reducer.apply(event)
    with pytest.raises(ValueError, match="duplicate"):
        reducer.apply(replace(event, quota=101))
    with pytest.raises(ValueError, match="continuous"):
        reducer.apply(replace(event, event_seq=3))
    assert reducer.applied_seq == 1 and reducer.quota == 100


def test_consumer_exclusivity_and_old_generation_rejected(tmp_path):
    t, owner, capture, wal = pipeline(tmp_path)
    trade(t, owner)
    capture_all(capture)
    flush_all(wal)
    consumer = AsyncConsumer(t, tmp_path, token=4)
    with pytest.raises(RuntimeError, match="owned"):
        AsyncConsumer(t, tmp_path, token=5)
    consumer.close()
    del consumer
    gc.collect()
    reducer = AsyncReducerV2(replace(t.config, generation=2))
    with pytest.raises(ValueError, match="identity"):
        reducer.apply(Event(Kind.CONTROL, 1, 1, 1, event_seq=1))


def test_sell_fill_uses_actual_notional_and_fees():
    reducer = AsyncReducerV2(Config())
    reducer.apply(Event(Kind.CONTROL, 1, 1, 1, event_seq=1, grant_seq=1, grant_id=1, quota=100))
    intent = Event(Kind.INTENT, 1, 1, 1, event_seq=2, producer=1, command_seq=1,
                   side=2, symbol=b"SSE.600000", price=10, quantity=2, hold=20)
    reducer.apply(intent)
    result = replace(intent, kind=Kind.SDK_ACCEPTED, event_seq=3, native_id=b"S1")
    reducer.apply(result)
    reducer.apply(replace(result, kind=Kind.CALLBACK, event_seq=4, status=3, cumulative=2,
                          executed_value=22, fees=1, hold=0, sdk_seq=1))
    view = reducer.view(4)
    assert (view["cash_delta"], view["risk_spent"], view["risk_held"]) == (21, 20, 0)
    assert view["position_deltas"] == {b"SSE.600000".hex(): -2}


def test_foreign_callback_is_quarantined_without_poisoning_wal(tmp_path):
    t, owner, capture, wal = pipeline(tmp_path)
    trade(t, owner)
    foreign = Event(Kind.CALLBACK, 99, 98, 97, producer=4, command_seq=77,
                    sdk_source=1, sdk_seq=1, native_id=b"FOREIGN", status=1)
    assert t.push(13, foreign)
    _dual_v2.owner_step(owner)
    capture_all(capture)
    flush_all(wal)
    assert t.info()["durable_seq"] == 4 and t.info()["fault"] == 2
    consumer = AsyncConsumer(t, tmp_path, token=4)
    assert consumer.pump() == 4
    quarantined = list(consumer.reader.read(4, 4))[0]
    assert b"src=99:98:97:" in quarantined.reason
    view = consumer.reducer.view(t.info()["durable_seq"])
    assert view["reconciliation_required"] and view["risk_held"] == 1000
    consumer.close()


def test_intent_without_grant_is_not_a_valid_accounting_prefix():
    reducer = AsyncReducerV2(Config())
    event = Event(Kind.INTENT, 1, 1, 1, event_seq=1, producer=1, command_seq=1,
                  side=1, symbol=b"X", price=10, quantity=1, hold=10)
    with pytest.raises(ValueError, match="preauthorized"):
        reducer.apply(event)
    assert reducer.applied_seq == 0 and not reducer.orders


def test_snapshot_io_failure_is_visible_without_fencing_execution(tmp_path, monkeypatch):
    from xuanling_tradecore.dual_channel_v2 import snapshot

    t, owner, capture, wal = pipeline(tmp_path)
    trade(t, owner)
    capture_all(capture)
    flush_all(wal)
    consumer = AsyncConsumer(t, tmp_path, token=4)
    assert consumer.pump() == 3

    def failure(*args):
        raise OSError("injected snapshot disk failure")

    monkeypatch.setattr(snapshot, "write_snapshot", failure)
    writer = snapshot.SnapshotWorker(t, tmp_path, token=99)
    with pytest.raises(OSError, match="snapshot disk"):
        writer.run()
    state = t.info()
    assert state["snapshot_fault"] == 1 and state["snapshot_written_seq"] == 0
    assert state["fault"] == 0 and state["sdk_calls"] == 1 and state["oms_applied_seq"] == 3
    assert not state["ready"] & 32
    consumer.close()


def test_consumer_wait_observes_live_and_durable_work_and_close(tmp_path):
    t, owner, capture, wal = pipeline(tmp_path)
    consumer = AsyncConsumer(t, tmp_path, token=4)
    assert t.info()["oms_wait_mode"] in (1, 2, 3)
    assert not consumer.wait()
    trade(t, owner)
    capture_all(capture)
    assert consumer.wait()
    assert consumer.pump(1024) == 3
    flush_all(wal)
    assert not consumer.wait()
    consumer.close()
    with pytest.raises(ValueError, match="closed"):
        consumer.wait()
