import os
import time

from xuanling_tradecore.dual_channel_v2.config import Config
from xuanling_tradecore.dual_channel_v2.protocol import Event, Kind
from xuanling_tradecore.dual_channel_v2.runtime import OfflineRuntime


def wait_for(action, timeout=15):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if value := action():
            return value
        time.sleep(.005)
    raise AssertionError("snapshot isolation wait timed out")


def _blocked_snapshot(name, cfg, root, entered, release):
    from xuanling_tradecore.dual_channel_v2 import snapshot
    from xuanling_tradecore.dual_channel_v2.transport import Transport

    original = snapshot.write_snapshot

    def blocked(*args):
        entered.set()
        if not release.wait(20):
            raise TimeoutError("injected snapshot write timeout")
        return original(*args)

    snapshot.write_snapshot = blocked
    snapshot.SnapshotWorker(Transport(name, cfg), root, token=os.getpid()).run()


class BlockedSnapshotRuntime(OfflineRuntime):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.entered = self.context.Event()
        self.release = self.context.Event()

    def _spawn(self, role):
        if role != "snapshot":
            return super()._spawn(role)
        p = self.context.Process(target=_blocked_snapshot,
                                 args=(self.name, self.config, self.root, self.entered, self.release))
        p.start()
        self.processes[role] = p


def test_blocked_snapshot_write_and_killed_writer_do_not_block_oms(tmp_path):
    cfg = Config(enabled=True, durability="async_ram_v2", ring_capacity=64,
                 retained_capacity=256, max_orders=128, emergency_slots=8, lock_pages=False,
                 wal_max_segments=1)
    runtime = BlockedSnapshotRuntime(tmp_path, cfg).start()
    deadline = time.monotonic_ns() + 60_000_000_000
    try:
        assert runtime.entered.wait(10)
        assert runtime.grant(Event(Kind.GRANT, 1, 1, 1, grant_seq=1, grant_id=1, quota=10000, lease_ns=deadline))
        for seq in range(1, 33):
            assert runtime.submit(Event(Kind.NEW, 1, 1, 1, producer=1, command_seq=seq,
                                        side=1, symbol=b"X", price=100, quantity=1, deadline_ns=deadline))
            assert wait_for(runtime.take).kind == Kind.SDK_ACCEPTED
        wait_for(lambda: runtime.status()["oms_applied_seq"] == 65 and runtime.status()["durable_seq"] == 65)
        assert runtime.status()["snapshot_written_seq"] == 0
        assert not (tmp_path / "oms/query.json").exists()
        runtime.release.set()
        wait_for(lambda: runtime.status()["snapshot_written_seq"] == 65)
        original = runtime.read_model()
        assert original["query_consistency"] == "durable_prefix" and len(original["orders"]) == 32
        runtime.processes["snapshot"].terminate()
        runtime.processes["snapshot"].join(5)
        assert runtime.grant(Event(Kind.GRANT, 1, 1, 1, grant_seq=2, grant_id=2, quota=20000, lease_ns=deadline))
        wait_for(lambda: runtime.status()["oms_applied_seq"] == 66)
        assert runtime.status()["fault"] == 0 and runtime.status()["sdk_calls"] == 32
        assert runtime.read_model()["query_status"]["lag_events"] == 1
        runtime.restart_snapshot()
        wait_for(lambda: runtime.status()["snapshot_written_seq"] == 66)
        assert runtime.read_model()["orders"] == original["orders"]
        assert runtime.status()["sdk_calls"] == 32
    finally:
        runtime.release.set()
        state = runtime.close()
    assert state["snapshot_written_seq"] == state["durable_seq"] == 66
