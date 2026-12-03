"""Bounded opt-in diagnostics, no I/O, callbacks or trading decisions.

Each stream has one producing thread. Export only after all producers stop.
Timestamps use the same-host perf_counter_ns timebase, never wall time.
"""
from __future__ import annotations

import os
from threading import get_ident
from time import perf_counter_ns


class TraceStreamV1:
    def __init__(self, capacity: int):
        if type(capacity) is not int or not 1 <= capacity <= 65536:
            raise ValueError("trace capacity must be 1..65536 per stream")
        self._rows: list[tuple | None] = [None] * capacity
        self._used = self._dropped = 0
        self._producer: int | None = None
        self._pid = os.getpid()

    def record(self, stage: str, key: str = "", ticket: int = 0, value: int = 0) -> None:
        # Loss is explicit; diagnostics never turn a durable order into a retry.
        if self._producer is None:
            self._producer = get_ident()
        if (self._pid != os.getpid() or self._producer != get_ident()
                or self._used == len(self._rows) or len(stage) > 64 or len(key) > 256):
            self._dropped += 1
            return
        try:
            self._rows[self._used] = (perf_counter_ns(), stage, key, ticket, value)
            self._used += 1
        except MemoryError:
            self._dropped += 1

    def export(self) -> dict:
        return {"capacity": len(self._rows), "recorded": self._used,
                "dropped": self._dropped, "producer_thread": self._producer,
                "rows": self._rows[:self._used]}


class PipelineTraceV1:
    def __init__(self, capacity: int = 16384):
        self.owner = TraceStreamV1(capacity)
        self.writer = TraceStreamV1(capacity)

    def export(self) -> dict:
        return {"schema": "file-pipeline-timing-v1", "clock": "perf_counter_ns",
                "pid": os.getpid(), "columns": ["at_ns", "stage", "command_id", "ticket", "value"],
                "owner": self.owner.export(), "writer": self.writer.export()}
