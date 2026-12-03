import struct
from dataclasses import replace

import pytest
from xuanling_tradecore.dual_channel_v2.config import Config, retained_bytes
from xuanling_tradecore.dual_channel_v2.protocol import Event, Kind


def sample():
    return Event(Kind.INTENT, 7, 2, 3, producer=4, command_seq=9, symbol=b"600000",
                 price=12345, quantity=100, hold=1234500, deadline_ns=999, native_id=b"N42")


def test_fixed_portable_roundtrip():
    e = sample()
    b = e.encode()
    assert len(b) == 512 and b[:8] == b"XTDCV2\0\0"
    assert struct.unpack_from("<q", b, 136)[0] == 12345
    assert Event.decode(b) == e
    assert Event.decode(replace(e, price=-(2**63), quota=2**63 - 1).encode()).price == -(2**63)


@pytest.mark.parametrize("at", [0, 8, 12, 16, 136, 176, 383, 400, 508])
def test_corruption_and_cross_version_rejected(at):
    b = bytearray(sample().encode())
    b[at] ^= 1
    with pytest.raises(ValueError):
        Event.decode(bytes(b))


@pytest.mark.parametrize("data", [b"", b"v1" * 256, b"x" * 511, b"x" * 513])
def test_bad_frame_size(data):
    with pytest.raises(ValueError):
        Event.decode(data)


@pytest.mark.parametrize("kwargs", [{"symbol": b"x" * 33}, {"native_id": b"x\0y"},
                                    {"account": 0}, {"quantity": True}, {"kind": 99}])
def test_invalid_event(kwargs):
    with pytest.raises(ValueError):
        replace(sample(), **kwargs).encode()


def test_config_ack_and_capacity():
    assert not Config().enabled
    with pytest.raises(ValueError, match="acknowledgement"):
        Config(enabled=True)
    assert Config(enabled=True, durability="async_ram_v2").payload_bytes > 0
    assert retained_bytes(20000, 10) == 204800000
    for kwargs in ({"ring_capacity": 9}, {"emergency_slots": 128},
                   {"high_percent": 50}, {"wal_batch_bytes": 513}):
        with pytest.raises(ValueError):
            Config(**kwargs)
