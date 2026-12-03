"""Cold WAL reads only. A commit record is never treated as an SDK replay instruction."""

from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass
from pathlib import Path

from .config import Config
from .protocol import Event


@dataclass(frozen=True)
class Commit:
    counter: int
    seq: int
    segment_frames: int
    max_segments: int


class WalReader:
    def __init__(self, root: Path, config: Config):
        self.root = Path(root)
        self.config = config

    def commit(self) -> Commit:
        with (self.root / "commit.v2").open("rb") as stream:
            data = stream.read(1024)
        candidates = []
        for n in range(2):
            b = data[n * 512:(n + 1) * 512]
            if len(b) != 512 or b[:8] != b"XTDCWAL2":
                continue
            if struct.unpack_from("<II", b, 8) != (2, 512):
                continue
            if zlib.crc32(b[:508]) != struct.unpack_from("<I", b, 508)[0]:
                continue
            identity = struct.unpack_from("<3Q", b, 32)
            if identity != (self.config.account, self.config.generation, self.config.epoch):
                raise ValueError("WAL identity mismatch")
            counter = struct.unpack_from("<Q", b, 16)[0]
            seq, frames, segments = struct.unpack_from("<3Q", b, 56)
            if (any(b[24:32]) or any(b[88:508]) or not 1 <= frames <= 1048576 or
                    not 1 <= segments <= 65536 or seq > frames * segments):
                raise ValueError("invalid WAL commit budget")
            candidates.append(Commit(counter, seq, frames, segments))
        if not candidates:
            raise ValueError("no valid v2 WAL commit")
        return max(candidates, key=lambda c: c.counter)

    def read(self, start: int, upper_bound: int, limit: int = 256):
        """Clamp to the live durable watermark; failed flush bytes cannot advance OMS."""
        if start < 1 or upper_bound < 0 or not 1 <= limit <= 4096:
            raise ValueError("invalid WAL read range")
        commit = self.commit()
        last = min(commit.seq, upper_bound, start + limit - 1)
        seq = start
        while seq <= last:
            index, offset = divmod(seq - 1, commit.segment_frames)
            count = min(last - seq + 1, commit.segment_frames - offset)
            with (self.root / f"segment-{index}.v2wal").open("rb") as stream:
                stream.seek(offset * 512)
                data = stream.read(count * 512)
            if len(data) != count * 512:
                raise ValueError("truncated durable WAL")
            for i in range(count):
                e = Event.decode(data[i * 512:(i + 1) * 512])
                if (e.event_seq != seq or (e.account, e.generation, e.epoch) !=
                        (self.config.account, self.config.generation, self.config.epoch)):
                    raise ValueError("WAL fact sequence/identity mismatch")
                yield e
                seq += 1
