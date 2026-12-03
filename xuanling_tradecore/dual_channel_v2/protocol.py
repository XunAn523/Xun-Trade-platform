"""Portable 512-byte little-endian v2 facts; no native layout/pointers on wire."""

from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass, fields
from enum import IntEnum

FRAME_SIZE = 512
MAGIC = b"XTDCV2\0\0"


class Kind(IntEnum):
    NEW = 1
    CANCEL = 2
    GRANT = 3
    FENCE = 4
    INTENT = 10
    SDK_ACCEPTED = 11
    SDK_REJECTED = 12
    UNKNOWN = 13
    CALLBACK = 14
    CONTROL = 15
    REFUSED = 16


class Status(IntEnum):
    RECEIVED_IN_MEMORY = 0
    WORKING = 1
    PARTIAL = 2
    FILLED = 3
    CANCELED = 4
    REJECTED = 5


_U64 = ("account", "generation", "epoch", "event_seq", "producer", "command_seq",
        "reference_seq", "deadline_ns", "timestamp_ns", "sdk_seq", "grant_seq", "grant_id",
        "lease_ns")
_I64 = ("price", "quantity", "cumulative", "hold", "quota")


@dataclass(frozen=True)
class Event:
    kind: Kind
    account: int
    generation: int
    epoch: int
    flags: int = 0
    side: int = 0
    status: int = 0
    event_seq: int = 0
    producer: int = 0
    command_seq: int = 0
    reference_seq: int = 0
    deadline_ns: int = 0
    timestamp_ns: int = 0
    sdk_seq: int = 0
    grant_seq: int = 0
    grant_id: int = 0
    lease_ns: int = 0
    price: int = 0
    quantity: int = 0
    cumulative: int = 0
    hold: int = 0
    quota: int = 0
    symbol: bytes = b""
    native_id: bytes = b""
    reason: bytes = b""
    sdk_source: int = 0
    reference_producer: int = 0
    executed_value: int = 0
    fees: int = 0
    trade_id: bytes = b""
    vendor_code: int = 0

    def encode(self) -> bytes:
        if type(self.kind) not in (int, Kind):
            raise ValueError("kind must be an integer or Kind")
        Kind(self.kind)
        for f in fields(self):
            value = getattr(self, f.name)
            if f.name not in ("kind", "symbol", "native_id", "reason", "trade_id") and type(value) is not int:
                raise ValueError(f"{f.name} must be a builtin integer")
        if min(self.account, self.generation, self.epoch) <= 0:
            raise ValueError("account/generation/epoch must be positive")
        b = bytearray(FRAME_SIZE)
        struct.pack_into("<8s6I", b, 0, MAGIC, 2, FRAME_SIZE, self.kind,
                         self.flags, self.side, self.status)
        struct.pack_into("<13Q5q", b, 32, *(getattr(self, n) for n in (*_U64, *_I64)))
        for name, at, size in (("symbol", 176, 32), ("native_id", 208, 64),
                               ("reason", 272, 96), ("trade_id", 400, 64)):
            value = getattr(self, name)
            if type(value) is not bytes or len(value) > size or b"\0" in value:
                raise ValueError(f"{name} must be bounded bytes without NUL")
            b[at:at + len(value)] = value
        struct.pack_into("<2Q", b, 368, self.sdk_source, self.reference_producer)
        struct.pack_into("<2q", b, 384, self.executed_value, self.fees)
        struct.pack_into("<q", b, 464, self.vendor_code)
        struct.pack_into("<I", b, 508, zlib.crc32(b[:508]))
        return bytes(b)

    @classmethod
    def decode(cls, data: bytes) -> Event:
        if type(data) is not bytes or len(data) != FRAME_SIZE:
            raise ValueError("v2 requires exactly 512 immutable bytes")
        magic, version, size, kind, flags, side, status = struct.unpack_from("<8s6I", data)
        if (magic, version, size) != (MAGIC, 2, FRAME_SIZE) or any(data[472:508]):
            raise ValueError("unsupported v2 header/reserved bytes")
        if zlib.crc32(data[:508]) != struct.unpack_from("<I", data, 508)[0]:
            raise ValueError("v2 CRC mismatch")
        values = dict(zip((*_U64, *_I64), struct.unpack_from("<13Q5q", data, 32)))
        result = cls(kind=Kind(kind), flags=flags, side=side, status=status, **values,
                     symbol=data[176:208].rstrip(b"\0"), native_id=data[208:272].rstrip(b"\0"),
                     reason=data[272:368].rstrip(b"\0"),
                     sdk_source=struct.unpack_from("<Q", data, 368)[0],
                     reference_producer=struct.unpack_from("<Q", data, 376)[0],
                     executed_value=struct.unpack_from("<q", data, 384)[0],
                     fees=struct.unpack_from("<q", data, 392)[0], trade_id=data[400:464].rstrip(b"\0"),
                     vendor_code=struct.unpack_from("<q", data, 464)[0])
        if result.encode() != data:
            raise ValueError("noncanonical v2 frame")
        return result
