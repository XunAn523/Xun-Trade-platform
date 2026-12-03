import multiprocessing as mp
import os
import time
from dataclasses import replace
from uuid import uuid4

import pytest
from xuanling_tradecore.dual_channel_v2.config import Config
from xuanling_tradecore.dual_channel_v2.protocol import Event, Kind
from xuanling_tradecore.dual_channel_v2.transport import Transport
from xuntrade_omsems import _dual_v2


def config(**kwargs):
    return Config(enabled=True, durability="async_ram_v2", ring_capacity=16,
                  retained_capacity=32, emergency_slots=2, lock_pages=False, **kwargs)


def child_publish(name, cfg, abrupt):
    t = Transport(name, cfg)
    assert t.push(0, Event(Kind.NEW, 1, 1, 1, command_seq=42))
    if abrupt:
        os._exit(23)


@pytest.mark.parametrize("abrupt", [False, True])
def test_spawn_and_guardian_retains_committed_memory(abrupt):
    cfg = config()
    t = Transport(uuid4().hex, cfg, create=True)
    p = mp.get_context("spawn").Process(target=child_publish, args=(t.name, cfg, abrupt))
    p.start()
    p.join(15)
    if p.is_alive():
        p.kill()
        p.join()
        pytest.fail("producer hung")
    assert p.exitcode == (23 if abrupt else 0)
    assert t.take(0).command_seq == 42
    assert t.take(0) is None


def test_mapping_addresses_capacity_and_claim():
    t = Transport(uuid4().hex, config(), create=True)
    other = Transport(t.name, config())
    assert t.info()["address"] != other.info()["address"]
    assert not t.info()["locked"]
    for i in range(16):
        assert t.push(0, Event(Kind.NEW, 1, 1, 1, command_seq=i))
    assert not t.push(0, Event(Kind.NEW, 1, 1, 1))
    assert [other.take(0).command_seq for _ in range(16)] == list(range(16))
    _dual_v2.claim(t.handle, 0, 11)
    with pytest.raises(RuntimeError, match="owned"):
        _dual_v2.claim(other.handle, 0, 12)
    _dual_v2.unclaim(t.handle, 0, 11)
    with pytest.raises(RuntimeError):
        Transport(t.name, replace(config(), generation=2))
    with pytest.raises(RuntimeError):
        Transport(t.name, config(), create=True)


def test_python_native_wire_agreement():
    e = Event(Kind.INTENT, 1, 2, 3, price=-(2**63), quota=2**63 - 1,
              symbol=b"600000", reason=b"check", timestamp_ns=time.monotonic_ns(),
              executed_value=999, fees=3, trade_id=b"fill", vendor_code=-42)
    assert _dual_v2.roundtrip(e.encode()) == e.encode()


def test_strict_page_lock_is_explicit():
    cfg = replace(config(), lock_pages=True)
    try:
        t = Transport(uuid4().hex, cfg, create=True)
    except RuntimeError as e:
        # A resource-constrained runner may reject strict readiness, never fall back.
        assert "strict RAM locking failed" in str(e)
    else:
        assert t.info()["locked"] is True
