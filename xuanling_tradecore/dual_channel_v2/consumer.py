"""Independent cold OMS consumer, WAL catch-up and atomic query snapshots."""

from __future__ import annotations

import json
import os
from pathlib import Path

from xuntrade_omsems import _dual_v2

from xuanling_tradecore.oms.async_reducer_v2 import AsyncReducerV2

from .transport import Transport
from .wal_reader import WalReader


def write_snapshot(path: Path, state: dict):
    """Cold query artifact. Recovery replays WAL; this is not a deletion checkpoint."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(f".{os.getpid()}.tmp")
    with temporary.open("w", encoding="utf-8", newline="\n") as stream:
        json.dump(state, stream, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)
    if os.name != "nt":
        fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


class AsyncConsumer:
    def __init__(self, transport: Transport, root: Path, *, token: int):
        self.transport = transport
        self.reader = WalReader(root, transport.config)
        self.reducer = AsyncReducerV2(transport.config)
        self.snapshot_path = Path(root) / "oms" / "query.json"
        self.token = token
        self.gap_copies = 0
        self.closed = False
        _dual_v2.oms_begin(transport.handle, token)

    def _apply(self, event):
        self.reducer.apply(event)
        _dual_v2.oms_mark(self.transport.handle, self.token, self.reducer.applied_seq)

    def pump(self, budget: int = 128) -> int:
        if self.closed or not 1 <= budget <= 4096:
            raise ValueError("closed consumer or invalid budget")
        applied = self.reducer.applied_seq
        try:
            safe = self.transport.info()["durable_seq"]
            if safe > applied:
                for event in self.reader.read(applied + 1, safe, budget):
                    self._apply(event)
                    budget -= 1
            for _ in range(budget):
                event = self.transport.take(15)
                if event is None:
                    break
                if event.event_seq > self.reducer.applied_seq + 1:
                    # Only a rebuildable copy is discarded. Authoritative RAM/WAL is independent.
                    self.gap_copies += 1
                    continue
                self._apply(event)
        except Exception:
            _dual_v2.integrity_fault(self.transport.handle)
            raise
        return self.reducer.applied_seq - applied

    def snapshot(self):
        state = self.reducer.view(self.transport.info()["durable_seq"])
        state["gap_copies"] = self.gap_copies
        write_snapshot(self.snapshot_path, state)
        return state

    def close(self):
        if not self.closed:
            _dual_v2.oms_end(self.transport.handle, self.token)
            self.closed = True
