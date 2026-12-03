"""Independent durable query projection; never copies the live OMS order dictionary."""
from __future__ import annotations

import json
import os
import time
from pathlib import Path

from xuntrade_omsems import _dual_v2

from xuanling_tradecore.oms.async_reducer_v2 import AsyncReducerV2

from .transport import Transport
from .wal_reader import WalReader


def write_snapshot(path: Path, state: dict):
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


class SnapshotWorker:
    def __init__(self, transport: Transport, root: Path, *, token: int):
        self.transport = transport
        self.reducer = AsyncReducerV2(transport.config)
        self.reader = WalReader(root, transport.config)
        self.snapshot_path = Path(root) / "oms/query.json"
        self.token = token
        self.closed = False
        self.written_once = self.snapshot_path.exists()
        _dual_v2.snapshot_begin(transport.handle, token)

    def pump(self, budget=4096):
        if self.closed or not 1 <= budget <= 4096:
            raise ValueError("closed snapshot worker or invalid budget")
        before = self.reducer.applied_seq
        state = self.transport.info()
        target = min(state["durable_seq"], state["oms_applied_seq"])
        if target > before:
            for event in self.reader.read(before + 1, target, budget):
                self.reducer.apply(event)
            _dual_v2.snapshot_mark(self.transport.handle, self.token, self.reducer.applied_seq, False)
        return self.reducer.applied_seq - before

    def snapshot(self):
        status = self.transport.info()
        seq = self.reducer.applied_seq
        # A restarted projection replays from zero without replacing a newer existing query file.
        if seq < status["snapshot_written_seq"] or (self.written_once and seq == status["snapshot_written_seq"]):
            return None
        state = self.reducer.view(seq)
        state["snapshot_seq"] = seq
        state["query_consistency"] = "durable_prefix"
        write_snapshot(self.snapshot_path, state)
        _dual_v2.snapshot_mark(self.transport.handle, self.token, seq, True)
        self.written_once = True
        return state

    def run(self):
        failed = False
        next_snapshot = 0.0
        try:
            while not self.transport.info()["stop"] & 32:
                if self.transport.info()["pause"] & 32:
                    time.sleep(.005)
                    continue
                advanced = self.pump()
                if time.monotonic() >= next_snapshot:
                    self.snapshot()
                    next_snapshot = time.monotonic() + .25
                if not advanced:
                    time.sleep(.005)
            while self.pump():
                pass
            self.snapshot()
        except Exception:
            failed = True
            raise
        finally:
            self.close(failed=failed)

    def close(self, *, failed=False):
        if not self.closed:
            _dual_v2.snapshot_end(self.transport.handle, self.token, failed)
            self.closed = True
