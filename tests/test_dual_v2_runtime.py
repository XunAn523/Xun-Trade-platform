import os
import time
from dataclasses import replace

from xuanling_tradecore.dual_channel_v2.config import Config
from xuanling_tradecore.dual_channel_v2.protocol import Event, Kind
from xuanling_tradecore.dual_channel_v2.runtime import OfflineRuntime


def wait_for(action, timeout=15):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        result = action()
        if result:
            return result
        time.sleep(0.005)
    raise AssertionError("bounded runtime wait expired")


def test_five_process_isolation_pause_restart_and_ledger(tmp_path):
    cfg = Config(enabled=True, durability="async_ram_v2", ring_capacity=32,
                 retained_capacity=256, emergency_slots=4, max_orders=64, lock_pages=False,
                 wal_segment_frames=32, wal_max_segments=8)
    runtime = OfflineRuntime(tmp_path, cfg).start()
    try:
        runtime.pause_wal()
        runtime.pause_oms()
        deadline = time.monotonic_ns() + 60_000_000_000
        assert runtime.grant(Event(Kind.GRANT, 1, 1, 1, grant_seq=1, grant_id=1,
                                   quota=100000, lease_ns=deadline))
        wait_for(lambda: runtime.status()["published_seq"] >= 1)
        results = []
        for seq in range(1, 13):
            assert runtime.submit(Event(Kind.NEW, 1, 1, 1, producer=1, command_seq=seq,
                                        side=1, symbol=b"SSE.600000", price=100, quantity=1,
                                        deadline_ns=deadline))
            result = wait_for(runtime.take)
            assert result.kind == Kind.SDK_ACCEPTED
            results.append(result)
        wait_for(lambda: runtime.status()["captured_seq"] == 25)
        state = runtime.status()
        assert state["sdk_calls"] == 12 and state["durable_seq"] == state["oms_applied_seq"] == 0
        pids = {v["pid"] for v in state["workers"].values()}
        assert len(pids) == 5 and os.getpid() not in pids
        runtime.pause_wal(False)
        wait_for(lambda: runtime.status()["durable_seq"] == 25)
        assert runtime.status()["oms_applied_seq"] == 0
        runtime.pause_oms(False)
        wait_for(lambda: runtime.status()["oms_applied_seq"] == 25)
        wait_for(lambda: runtime.read_model()["oms_applied_seq"] == 25)
        before = runtime.read_model()
        assert len(before["orders"]) == 12 and before["risk_held"] == 1200
        # Only the cold OMS is killed. Joined PID ownership is explicitly released before restart.
        runtime.processes["oms"].terminate()
        runtime.processes["oms"].join(5)
        runtime.restart_oms()
        wait_for(lambda: runtime.status()["oms_applied_seq"] == 25)
        wait_for(lambda: runtime.read_model()["oms_applied_seq"] == 25)
        assert runtime.read_model()["orders"] == before["orders"]
        assert runtime.status()["sdk_calls"] == 12
        assert runtime.inject_offline_callback(replace(results[0], kind=Kind.CALLBACK,
                                                       sdk_seq=1, cumulative=1, status=3,
                                                       executed_value=99, fees=1, trade_id=b"F1"))
        wait_for(lambda: runtime.status()["published_seq"] == 26)
        wait_for(lambda: runtime.status()["oms_applied_seq"] == 26)
        wait_for(lambda: runtime.read_model()["oms_applied_seq"] == 26)
        view = runtime.read_model()
        assert (view["risk_held"], view["risk_spent"], view["cash_delta"]) == (1100, 100, -100)
        assert view["orders"][0]["state"] == "FILLED"
    finally:
        closed = runtime.close()
    assert closed["durable_seq"] == closed["oms_applied_seq"] == closed["published_seq"] == 26
    assert all(p["exitcode"] == 0 for p in closed["workers"].values())
