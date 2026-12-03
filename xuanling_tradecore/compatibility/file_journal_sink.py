"""The only legacy import needed by the explicit async FileJournal composition."""

from __future__ import annotations

from dataclasses import asdict
from pathlib import Path
from threading import Event, Lock, get_ident

from emt_gateway.journal import FileJournal, JournalAppend

from xuanling_tradecore.persistence.async_journal_v1 import JournalEntryV1, JournalWriteReceiptV1
from xuanling_tradecore.persistence.pipeline_trace_v1 import PipelineTraceV1


class FileJournalSink:
    def __init__(self, path: Path, *, trace: PipelineTraceV1 | None = None):
        self._trace = trace
        self.path = path
        # The writer needs LSNs and receipts, not an ever-growing query history.
        # Reading/recovery belongs to a separate bounded, explicit operation.
        self._file = FileJournal(path, retained_records=0)
        self._initial_record_count = self._file.record_count
        self._writer: int | None = None
        self._stopped = Event()
        self._guard = Lock()

    @property
    def initial_record_count(self) -> int:
        return self._initial_record_count

    def bind_writer(self) -> None:
        with self._guard:
            if self._writer is not None or self._stopped.is_set():
                raise RuntimeError("file sink already claimed or closed")
            self._writer = get_ident()

    def write(self, entries: tuple[JournalEntryV1, ...]) -> JournalWriteReceiptV1:
        if self._writer != get_ident() or self._stopped.is_set():
            raise RuntimeError("file sink writer ownership mismatch")
        records = self._file.append_batch(
            tuple(
                JournalAppend(e.kind, e.command_id, e.correlation_id, e.payload_hash)
                for e in entries
            )
        )
        if self._trace is not None:
            timing = self._file.last_append_timing
            if timing is not None:
                for name, duration in asdict(timing).items():
                    self._trace.writer.record("file_" + name, entries[0].command_id or "", value=duration)
        return JournalWriteReceiptV1(records[0].lsn, records[-1].lsn, len(records))

    def stop_writer(self) -> None:
        if self._writer != get_ident():
            raise RuntimeError("file sink writer ownership mismatch")
        self._stopped.set()

    def close(self) -> None:
        with self._guard:
            if self._writer is not None and not self._stopped.is_set():
                raise RuntimeError("file sink writer is active; retain the file lease")
            self._stopped.set()
            self._file.close()

    def __enter__(self) -> FileJournalSink:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()
