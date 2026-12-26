import time
from dataclasses import replace
from uuid import uuid4

import pytest
from xuanling_tradecore.dual_channel_v2.config import Config
from xuanling_tradecore.dual_channel_v2.protocol import Event, Kind
from xuanling_tradecore.dual_channel_v2.transport import Transport
from xuntrade_omsems import _dual_v2


@pytest.mark.parametrize(("enabled", "expected"), [(False, 1), (True, 2)])
def test_ems_catch_up_is_bounded_and_explicit(enabled, expected):
    cfg = Config(enabled=True, durability="async_ram_v2", ring_capacity=64,
                 retained_capacity=256, emergency_slots=4, max_orders=64,
                 lock_pages=False, ems_catch_up=enabled)
    t = Transport(uuid4().hex, cfg, create=True)
    with pytest.raises(TypeError):
        _dual_v2.offline_owner(t.handle, 999, 11, 1)
    with pytest.raises(ValueError):
        replace(cfg, ems_catch_up=1)
    with pytest.raises(ValueError):
        replace(cfg, ems_above_normal=1)
    with pytest.raises(TypeError):
        _dual_v2.offline_owner(t.handle, 999, 11, enabled, 1)
    for name in ("ems_highest", "ems_performance_pool", "ems_efficiency_pools"):
        with pytest.raises(ValueError):
            replace(cfg, **{name: 1})
    with pytest.raises(ValueError):
        replace(cfg, ems_above_normal=True, ems_highest=True)
    with pytest.raises(ValueError):
        _dual_v2.offline_owner(t.handle, 999, 11, enabled, True, True)
    with pytest.raises(TypeError):
        _dual_v2.offline_owner(t.handle, 999, 11, enabled, False, False, 1)
    with pytest.raises(ValueError):
        replace(cfg, ems_performance_pool=True, ems_efficiency_pools=True)
    with pytest.raises(ValueError, match="choose one EMS CPU pool"):
        _dual_v2.offline_owner(t.handle, 999, 11, enabled, False, False, True, True)
    with pytest.raises(ValueError, match="priority 15"):
        _dual_v2.offline_owner(t.handle, 999, 11, enabled, False, False, False, False, True)
    handle = _dual_v2.offline_owner(t.handle, 999, 11, cfg.ems_catch_up)
    assert t.push(12, Event(Kind.GRANT, 1, 1, 1, grant_seq=1, grant_id=1,
                            quota=10000, lease_ns=time.monotonic_ns() + 60_000_000_000))
    for seq in range(1, 4):
        assert t.push(0, new(seq))
    assert _dual_v2.owner_step(handle)
    assert [t.take(8).command_seq for _ in range(expected)] == list(range(1, expected + 1))
    assert t.take(8) is None
    while _dual_v2.owner_step(handle):
        pass
    assert [t.take(8).command_seq for _ in range(3 - expected)] == list(range(expected + 1, 4))
    assert t.take(8) is None


@pytest.fixture
def owner():
    cfg = Config(enabled=True, durability="async_ram_v2", ring_capacity=64,
                 retained_capacity=256, emergency_slots=4, max_orders=64, lock_pages=False)
    t = Transport(uuid4().hex, cfg, create=True)
    native = _dual_v2.offline_owner(t.handle, 123, 11)
    grant = Event(Kind.GRANT, 1, 1, 1, grant_seq=1, grant_id=1,
                  quota=10000, lease_ns=time.monotonic_ns() + 60_000_000_000)
    assert t.push(12, grant)
    _dual_v2.owner_step(native)
    return t, native, grant


def new(seq=1, **changes):
    return replace(Event(Kind.NEW, 1, 1, 1, producer=1, command_seq=seq, side=1,
                         symbol=b"600000", price=100, quantity=10,
                         deadline_ns=time.monotonic_ns() + 60_000_000_000), **changes)


def submit(t, native, event, ring=0):
    assert t.push(ring, event)
    _dual_v2.owner_step(native)
    return t.take(8)


def callback(t, native, result, seq, cumulative, status):
    e = replace(result, kind=Kind.CALLBACK, sdk_seq=seq, sdk_source=0,
                cumulative=cumulative, status=status, executed_value=cumulative * result.price)
    assert t.push(13, e)
    _dual_v2.owner_step(native)
    return e


def test_no_capture_oms_or_disk_barrier(owner):
    t, native, _ = owner
    result = submit(t, native, new())
    assert result.kind == Kind.SDK_ACCEPTED
    assert result.native_id
    s = t.info()
    assert s["sdk_calls"] == 1 and s["published_seq"] == 3
    assert s["captured_seq"] == s["durable_seq"] == s["oms_applied_seq"] == 0


def test_duplicate_and_identity_conflict(owner):
    t, native, _ = owner
    cmd = new()
    result = submit(t, native, cmd)
    assert submit(t, native, cmd) == result
    assert submit(t, native, replace(cmd, quantity=11)).reason == b"ID_CONFLICT"
    assert t.info()["sdk_calls"] == 1 and t.info()["fault"]


def test_deadline_unknown_history_and_quota(owner):
    t, native, _ = owner
    expired = new(deadline_ns=1)
    assert submit(t, native, expired).reason == b"DEADLINE_EXPIRED"
    assert submit(t, native, replace(expired, deadline_ns=2**63)).reason == b"HISTORY_UNKNOWN"
    assert submit(t, native, new(2, quantity=101)).reason == b"QUOTA_EXHAUSTED"
    assert t.info()["sdk_calls"] == 0


def test_partial_terminal_and_duplicate_dont_regrant_spent_money(owner):
    t, native, _ = owner
    result = submit(t, native, new())
    callback(t, native, result, 1, 4, 2)
    assert (t.info()["held"], t.info()["spent"]) == (600, 400)
    last = callback(t, native, result, 2, 4, 4)
    assert (t.info()["held"], t.info()["spent"]) == (0, 400)
    assert t.push(13, last)
    _dual_v2.owner_step(native)
    assert (t.info()["held"], t.info()["spent"]) == (0, 400)
    while t.take(8):
        pass
    assert submit(t, native, new(2, quantity=97)).reason == b"QUOTA_EXHAUSTED"


def test_cancel_native_identity_does_not_release_hold(owner):
    t, native, _ = owner
    result = submit(t, native, new())
    cancel = replace(new(2), kind=Kind.CANCEL, reference_producer=1, reference_seq=1)
    reply = submit(t, native, cancel, 4)
    assert reply.kind == Kind.SDK_ACCEPTED and reply.native_id == result.native_id
    assert t.info()["held"] == 1000


def test_grant_duplicate_and_shrink_cannot_overwrite_holds(owner):
    t, native, grant = owner
    submit(t, native, new())
    before = t.info()["published_seq"]
    assert t.push(12, grant)
    _dual_v2.owner_step(native)
    assert t.info()["published_seq"] == before
    assert t.push(12, replace(grant, grant_seq=2, grant_id=2, quota=500))
    _dual_v2.owner_step(native)
    assert t.info()["held"] == 1000
    assert submit(t, native, new(2)).reason == b"QUOTA_EXHAUSTED"


@pytest.mark.parametrize("kwargs", [{"sdk_seq": 2}, {"native_id": b"unknown"},
                                    {"cumulative": 11}, {"status": 3, "cumulative": 9},
                                    {"status": 1, "cumulative": 1, "executed_value": 100},
                                    {"status": 2, "cumulative": 10, "executed_value": 1000}])
def test_callback_integrity_fences_new_risk(owner, kwargs):
    t, native, _ = owner
    result = submit(t, native, new())
    event = replace(result, kind=Kind.CALLBACK, sdk_seq=1, status=1)
    assert t.push(13, replace(event, **kwargs))
    _dual_v2.owner_step(native)
    assert t.info()["fault"]
    while t.take(8):
        pass
    assert submit(t, native, new(2)).reason == b"FENCED"


def test_owner_exclusive_and_restart_forbidden(owner):
    t, _, _ = owner
    with pytest.raises(RuntimeError):
        _dual_v2.offline_owner(t.handle, 456, 11)


@pytest.mark.parametrize("outcome,held,fault", [(12, 0, 0), (13, 1000, 1)])
def test_rejected_or_unknown_sdk_outcome_retains_correct_exposure(outcome, held, fault):
    cfg = Config(enabled=True, durability="async_ram_v2", ring_capacity=16,
                 retained_capacity=64, emergency_slots=2, max_orders=16, lock_pages=False)
    t = Transport(uuid4().hex, cfg, create=True)
    native = _dual_v2.offline_owner(t.handle, 1, outcome)
    assert t.push(12, Event(Kind.GRANT, 1, 1, 1, grant_seq=1, grant_id=1, quota=10000,
                            lease_ns=time.monotonic_ns() + 60_000_000_000))
    result = submit(t, native, new())
    assert result.kind == outcome
    assert (t.info()["held"], t.info()["fault"]) == (held, fault)
    assert t.info()["sdk_calls"] == 1


def test_slow_reply_lane_does_not_block_other_producer_or_callback(owner):
    t, native, _ = owner
    for _ in range(64):
        assert t.push(8, Event(Kind.SDK_ACCEPTED, 1, 1, 1))
    assert t.push(0, new())
    assert t.push(1, new(producer=2))
    _dual_v2.owner_step(native)
    result = t.take(9)
    assert result.kind == Kind.SDK_ACCEPTED and t.info()["sdk_calls"] == 1
    assert t.push(13, replace(result, kind=Kind.CALLBACK, sdk_seq=1, status=1))
    _dual_v2.owner_step(native)
    assert t.take(9).kind == Kind.CALLBACK
    assert t.info()["published_seq"] == 4
