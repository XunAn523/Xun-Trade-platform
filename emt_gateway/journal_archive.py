"""Asynchronous SSD archive for facts already committed to the mmap Journal.

The archive never participates in the proof required to cross a native
side-effect boundary. It receives identity-only copies after a committed mmap
frame and flushes them from a dedicated worker. A full or failed archive is
observable, but it never delays an EMT call or callback delivery.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from queue import Empty, Full, Queue
from re import fullmatch
from threading import Event, Lock, Thread
from typing import Protocol

from .journal import JournalAppend
from .segmented_archive import SegmentedArchiveStore


class JournalArchiveSink(Protocol):
    """A non-blocking best-effort replica of already durable Journal facts."""

    def offer(
        self,
        *,
        kind: str,
        command_id: str | None,
        correlation_id: str,
        payload_hash: str,
    ) -> bool:
        """Queue an identity-only archive record without waiting for SSD I/O."""

        ...


@dataclass(frozen=True)
class JournalArchiveSnapshot:
    """Observable archive progress; it is never an admission or READY proof."""

    accepting: bool
    queued: int
    offered: int
    rejected: int
    persisted: int
    failed: int
    last_error: str | None
    sealed_segments: int = 0
    retained_record_objects: int = 0
    pruned_segments: int = 0
    pending_records: int = 0
    pending_identity_bytes: int = 0
    writing_records: int = 0
    peak_pending_records: int = 0
    peak_pending_identity_bytes: int = 0


class AsyncFileJournalArchive(JournalArchiveSink):
    """Persist identity-only mmap-Journal replicas from one bounded worker.

    ``offer`` is intentionally a ``put_nowait`` operation.  If the bounded
    total pending record or identity-byte budget is full, it returns ``False``;
    credits include the batch currently being written. Callers must
    expose that condition to their archive/replay supervisor, but must not
    delay an otherwise proven native call or broker callback. The committed
    mmap frame remains the process-crash fence for this profile.
    """

    def __init__(
        self,
        path: str | Path,
        *,
        capacity: int = 16_384,
        maximum_batch_size: int = 128,
        maximum_segment_records: int = 4096,
        maximum_segment_bytes: int = 16 * 1024 * 1024,
        maximum_segments: int | None = None,
        maximum_pending_identity_bytes: int = 4 * 1024**2,
    ) -> None:
        if (type(capacity) is not int or not 1 <= capacity <= 65536
                or type(maximum_batch_size) is not int or not 1 <= maximum_batch_size <= 1024
                or type(maximum_pending_identity_bytes) is not int
                or not 1 <= maximum_pending_identity_bytes <= 64 * 1024**2):
            raise ValueError("archive record/batch/identity-byte budgets are outside bounds")
        self._capacity, self._byte_limit = capacity, maximum_pending_identity_bytes
        self._queue: Queue[tuple[JournalAppend, int]] = Queue(maxsize=capacity)
        self._journal = SegmentedArchiveStore(
            path,
            maximum_segment_records=maximum_segment_records,
            maximum_segment_bytes=maximum_segment_bytes,
            maximum_segments=maximum_segments,
        )
        self._maximum_batch_size = maximum_batch_size
        self._stop = Event()
        self._lock = Lock()
        self._close_lock = Lock()
        self._closed = False
        self._accepting = True
        self._offered = 0
        self._rejected = 0
        self._persisted = 0
        self._failed = 0
        self._pending_records = self._pending_bytes = self._writing = 0
        self._peak_records = self._peak_bytes = 0
        self._last_error: str | None = None
        self._worker = Thread(target=self._run, name="emt-journal-archive", daemon=True)
        try:
            self._worker.start()
        except BaseException:
            self._journal.close()
            raise

    def offer(
        self,
        *,
        kind: str,
        command_id: str | None,
        correlation_id: str,
        payload_hash: str,
    ) -> bool:
        # Bound encoding before allocation; invalid hints never poison the
        # already-durable trading fact or reach the replica writer.
        size = self._identity_size(kind, command_id, correlation_id, payload_hash)
        with self._lock:
            self._offered += 1
            if (not self._accepting or size is None or self._pending_records >= self._capacity
                    or self._pending_bytes + size > self._byte_limit):
                self._rejected += 1
                return False
            self._pending_records += 1
            self._pending_bytes += size
            try:
                entry = JournalAppend(kind, command_id, correlation_id, payload_hash)
                self._queue.put_nowait((entry, size))
            except Full:
                self._pending_records -= 1
                self._pending_bytes -= size
                self._rejected += 1
                return False
            except Exception:
                self._pending_records -= 1
                self._pending_bytes -= size
                self._rejected += 1
                self._last_error = "enqueue_failure"
                return False
            self._peak_records = max(self._peak_records, self._pending_records)
            self._peak_bytes = max(self._peak_bytes, self._pending_bytes)
            return True

    @staticmethod
    def _identity_size(kind: str, command_id: str | None, correlation_id: str,
                       payload_hash: str) -> int | None:
        values = (kind, correlation_id) if command_id is None else (kind, command_id, correlation_id)
        if (any(type(value) is not str or not 0 < len(value) <= 4096 for value in values)
                or type(payload_hash) is not str or fullmatch(r"[0-9a-f]{64}", payload_hash) is None):
            return None
        try:
            size = sum(len(value.encode("utf-8")) for value in values)
        except UnicodeEncodeError:
            return None
        # FileJournal's existing identity body limit is 4096. Charge the
        # retained hex digest too; object overhead is separately bounded by I.
        return size + 64 if size <= 4096 else None

    def snapshot(self) -> JournalArchiveSnapshot:
        with self._lock:
            storage = self._journal.snapshot()
            return JournalArchiveSnapshot(
                accepting=self._accepting,
                queued=self._pending_records - self._writing,
                offered=self._offered,
                rejected=self._rejected,
                persisted=self._persisted,
                failed=self._failed,
                last_error=self._last_error,
                sealed_segments=storage.sealed_segments,
                retained_record_objects=storage.retained_record_objects,
                pruned_segments=storage.pruned_segments,
                pending_records=self._pending_records,
                pending_identity_bytes=self._pending_bytes,
                writing_records=self._writing,
                peak_pending_records=self._peak_records,
                peak_pending_identity_bytes=self._peak_bytes,
            )

    def close(self, *, timeout_seconds: float = 5.0) -> None:
        if timeout_seconds <= 0:
            raise ValueError("archive close timeout must be positive")
        with self._close_lock:
            if self._closed:
                return
            with self._lock:
                self._accepting = False
            self._stop.set()
            self._worker.join(timeout=timeout_seconds)
            if self._worker.is_alive():
                # Keep the journal open under the live writer. A later close may retry.
                raise TimeoutError("archive worker did not stop; storage remains owned")
            self._journal.close()
            self._closed = True

    def __enter__(self) -> AsyncFileJournalArchive:
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.close()

    def _run(self) -> None:
        try:
            self._write_loop()
        except BaseException as exc:
            with self._lock:
                self._failed += self._pending_records
                self._pending_records = self._pending_bytes = self._writing = 0
                self._last_error = type(exc).__name__
                self._accepting = False
                self._stop.set()
            # All remaining accepted replicas now have an explicit failed
            # outcome. Never retry the uncertain batch or retain its payloads.
            while True:
                try:
                    self._queue.get_nowait()
                except Empty:
                    return

    def _write_loop(self) -> None:
        while True:
            try:
                first = self._queue.get(timeout=0.1)
            except Empty:
                if self._stop.is_set():
                    return
                continue
            batch = [first]
            with self._lock:
                self._writing = 1
            while len(batch) < self._maximum_batch_size:
                try:
                    candidate = self._queue.get_nowait()
                except Empty:
                    break
                batch.append(candidate)
                with self._lock:
                    self._writing += 1
            self._journal.append_batch(tuple(entry for entry, _ in batch))
            with self._lock:
                self._persisted += len(batch)
                self._pending_records -= len(batch)
                self._pending_bytes -= sum(size for _, size in batch)
                self._writing = 0
