import gc
import struct
import time
import zlib
from uuid import uuid4

import pytest
from xuanling_tradecore.dual_channel_v2.config import Config
from xuanling_tradecore.dual_channel_v2.protocol import Event, Kind
from xuanling_tradecore.dual_channel_v2.transport import Transport
from xuntrade_omsems import _dual_v2


def setup_pipeline(tmp_path, *, segment=8, segments=8, batch=4096):
    cfg = Config(enabled=True, durability="async_ram_v2", ring_capacity=16,
                 retained_capacity=64, emergency_slots=2, max_orders=16, lock_pages=False)
    t = Transport(uuid4().hex, cfg, create=True)
    owner = _dual_v2.offline_owner(t.handle, 1, 11)
    capture = _dual_v2.capture(t.handle, 2)
    wal = _dual_v2.wal(t.handle, str(tmp_path), batch, segment, segments, 1_000_000_000, 3)
    return t, owner, capture, wal


def produce(t, owner, count=1):
    grant = Event(Kind.GRANT, 1, 1, 1, grant_id=1, grant_seq=1, quota=100000,
                  lease_ns=time.monotonic_ns() + 60_000_000_000)
    t.push(12, grant)
    _dual_v2.owner_step(owner)
    for seq in range(1, count + 1):
        t.push(0, Event(Kind.NEW, 1, 1, 1, producer=1, command_seq=seq, side=1,
                        price=10, quantity=1, symbol=b"X", deadline_ns=grant.lease_ns))
        _dual_v2.owner_step(owner)
        assert t.take(8).kind == Kind.SDK_ACCEPTED


def drain_capture(capture):
    while _dual_v2.capture_step(capture):
        pass


def read_marker(path):
    raw = (path / "commit.v2").read_bytes()
    valid = []
    for n in range(2):
        b = raw[n * 512:(n + 1) * 512]
        if b[:8] == b"XTDCWAL2" and zlib.crc32(b[:508]) == struct.unpack_from("<I", b, 508)[0]:
            valid.append(b)
    return max(valid, key=lambda b: struct.unpack_from("<Q", b, 16)[0])


def test_copy_commit_before_reclaim_and_delayed_flush(tmp_path):
    t, owner, capture, wal = setup_pipeline(tmp_path)
    produce(t, owner)
    assert not _dual_v2.capture_step(capture, 1)
    assert t.info()["captured_seq"] == 0
    assert not _dual_v2.wal_step(wal, True)  # Unacknowledged retained copy cannot be freed.
    del capture
    gc.collect()
    capture = _dual_v2.capture(t.handle, 22)
    assert not _dual_v2.capture_step(capture, 2)
    assert t.info()["captured_seq"] == 1
    drain_capture(capture)
    assert t.info()["captured_seq"] == 3
    assert not _dual_v2.wal_step(wal)
    assert t.info()["durable_seq"] == 0
    assert _dual_v2.wal_step(wal, True)
    assert t.info()["durable_seq"] == 3
    assert struct.unpack_from("<Q", read_marker(tmp_path), 56)[0] == 3
    data = (tmp_path / "segment-0.v2wal").read_bytes()
    assert [Event.decode(data[i * 512:(i + 1) * 512]).event_seq for i in range(3)] == [1, 2, 3]


@pytest.mark.parametrize("fault", [1, 2, 3, 4])
def test_write_flush_failure_never_advances_ram_durability(tmp_path, fault):
    t, owner, capture, wal = setup_pipeline(tmp_path)
    produce(t, owner)
    drain_capture(capture)
    with pytest.raises(RuntimeError, match="injected"):
        _dual_v2.wal_step(wal, True, fault)
    assert t.info()["durable_seq"] == 0
    assert t.info()["captured_seq"] == 3 and t.info()["fault"] & 4
    assert not _dual_v2.wal_step(wal, True)
    # All authoritative unacknowledged facts still exist in RAM.
    assert [t.take(16).event_seq for _ in range(3)] == [1, 2, 3]


def test_segment_rotation_reopen_and_corrupt_prefix(tmp_path):
    t, owner, capture, wal = setup_pipeline(tmp_path, segment=2)
    produce(t, owner, 3)
    drain_capture(capture)
    while _dual_v2.wal_step(wal, True):
        pass
    assert t.info()["durable_seq"] == 7
    del wal
    gc.collect()
    wal = _dual_v2.wal(t.handle, str(tmp_path), 4096, 2, 8, 1_000_000_000, 33)
    assert not _dual_v2.wal_step(wal, True)
    del wal
    gc.collect()
    with (tmp_path / "segment-1.v2wal").open("r+b") as f:
        f.write(b"bad")
    with pytest.raises(RuntimeError, match="corrupted"):
        _dual_v2.wal(t.handle, str(tmp_path), 4096, 2, 8, 1_000_000_000, 33)


def test_fixed_disk_budget_exhaustion_fences_admission(tmp_path):
    t, owner, capture, wal = setup_pipeline(tmp_path, segment=2, segments=1)
    produce(t, owner)
    drain_capture(capture)
    assert _dual_v2.wal_step(wal, True)
    assert t.info()["durable_seq"] == 2
    assert not _dual_v2.wal_step(wal, True)
    assert t.info()["fault"] & 8
    assert t.take(16).event_seq == 3


def test_lagging_oms_copy_does_not_pin_retained_ram(tmp_path):
    t, owner, capture, wal = setup_pipeline(tmp_path)
    grant = Event(Kind.GRANT, 1, 1, 1, quota=10000,
                  lease_ns=time.monotonic_ns() + 60_000_000_000)
    for seq in range(1, 40):
        from dataclasses import replace

        assert t.push(12, replace(grant, grant_id=seq, grant_seq=seq))
        _dual_v2.owner_step(owner)
        drain_capture(capture)
        while _dual_v2.wal_step(wal, True):
            pass
    assert t.info()["oms_gap"] == 39
    assert t.info()["durable_seq"] == 39 and t.info()["oms_applied_seq"] == 0
    assert t.take(16) is None
