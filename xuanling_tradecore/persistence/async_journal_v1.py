"""Explicit async file-journal composition; no legacy imports and no SDK calls."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from threading import Event, Thread
from typing import Callable, Mapping, Protocol

from xuntrade_omsems.journal_channel import JournalChannel, JournalChannelConfig, JournalCompletion

from xuanling_tradecore.persistence.pipeline_trace_v1 import PipelineTraceV1


@dataclass(frozen=True)
class JournalEntryV1:
    kind: str
    command_id: str | None
    correlation_id: str
    payload_hash: str


@dataclass(frozen=True)
class JournalWriteReceiptV1:
    first_lsn: int
    last_lsn: int
    records: int


class JournalSinkV1(Protocol):
    def bind_writer(self) -> None: ...
    def write(self, entries: tuple[JournalEntryV1, ...]) -> JournalWriteReceiptV1: ...
    def stop_writer(self) -> None: ...


class AsyncJournalFailure(RuntimeError):
    """Async writer or shutdown failed; never implies a safe business resend."""


class AsyncJournalCloseTimeout(AsyncJournalFailure):
    pass


def _row(entry: JournalEntryV1) -> tuple[str, str | None, str, str]:
    if type(entry) is not JournalEntryV1:
        raise TypeError("entries must contain immutable JournalEntryV1 values")
    fields = (entry.kind, entry.command_id, entry.correlation_id, entry.payload_hash)
    for index, value in enumerate(fields):
        if index == 1 and value is None:
            continue
        if type(value) is not str or not value or len(value) > 4096:
            raise ValueError("invalid or oversized journal identity")
    if re.fullmatch(r"[0-9a-f]{64}", entry.payload_hash) is None:
        raise ValueError("journal payload hash must be a lowercase SHA-256 digest")
    return fields


def encode_entries(entries: tuple[JournalEntryV1, ...], byte_limit: int) -> bytes | None:
    if type(entries) is not tuple or not 1 <= len(entries) <= 1024:
        raise ValueError("journal request must be a tuple of 1..1024 entries")
    # Producer-owned temporary serialization is bounded BEFORE building the
    # complete JSON string. The native pool retains its own independent copy.
    rows = []
    size = 6  # [1,[]]
    for entry in entries:
        row = _row(entry)
        size += 5 + sum(len(json.dumps(v, ensure_ascii=False).encode("utf-8")) for v in row)
        if rows:
            size += 1
        if size > byte_limit:
            return None
        rows.append(row)
    payload = json.dumps([1, rows], ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    if len(payload) > byte_limit:
        return None
    return payload


def decode_entries(payload: bytes, records: int) -> tuple[JournalEntryV1, ...]:
    data = json.loads(payload)
    if not isinstance(data, list) or len(data) != 2 or type(data[0]) is not int or data[0] != 1:
        raise ValueError("unsupported journal payload version")
    rows = data[1]
    if not isinstance(rows, list) or len(rows) != records or not 1 <= records <= 1024:
        raise ValueError("journal record count mismatch")
    result = []
    for row in rows:
        if not isinstance(row, list) or len(row) != 4:
            raise ValueError("malformed journal entry")
        entry = JournalEntryV1(*row)
        _row(entry)
        result.append(entry)
    return tuple(result)


class AsyncJournalV1:
    """One fixed writer. Caller retains sink ownership and closes it after join.

    A returned ticket means published, never durable. Consume completions with
    a handler; transport credit is reclaimed only after that handler returns.
    """

    def __init__(
        self,
        sinks: Mapping[int, JournalSinkV1],
        config: JournalChannelConfig = JournalChannelConfig(),
        *, trace: PipelineTraceV1 | None = None,
    ):
        if not 1 <= len(sinks) <= 64 or any(
            type(key) is not int or not 1 <= key < 2**64 for key in sinks
        ):
            raise ValueError("provide 1..64 journals with distinct nonzero uint64 IDs")
        if len({id(sink) for sink in sinks.values()}) != len(sinks):
            raise ValueError("a sink cannot have multiple journal IDs")
        self.trace = trace
        self.channel = JournalChannel(config)
        self._sinks = dict(sinks)
        self._ready, self._failed = Event(), Event()
        self._failure: str | None = None
        self._closed = False
        self._completion_consumer: object | None = None
        self._thread = Thread(target=self._run, name="xuntrade-file-journal-writer", daemon=True)
        self._thread.start()

    def wait_ready(self, timeout_seconds: float = 2.0) -> bool:
        self.channel.stats()  # Owner/epoch check before any wait.
        self._validate_timeout(timeout_seconds)
        return self._ready.wait(timeout_seconds) and not self._failed.is_set()

    def try_submit(self, journal: int, entries: tuple[JournalEntryV1, ...]) -> int | None:
        stats = self.channel.stats()
        if self._closed or stats["closing"]:
            raise AsyncJournalFailure("journal admission is closed")
        if self._failed.is_set():
            raise AsyncJournalFailure("journal writer fenced; reconcile outstanding work")
        if type(journal) is not int or journal not in self._sinks:
            raise ValueError("unknown journal ID")
        if not self._ready.is_set():
            return None
        if stats["inflight"] >= self.channel.config.inflight:
            return None
        payload = encode_entries(
            entries,
            min(
                self.channel.config.slot_bytes, self.channel.config.byte_limit - int(stats["bytes"])
            ),
        )
        if payload is None:
            return None
        return self.channel.try_submit(journal, len(entries), payload)

    def drain_completions(
        self, handler: Callable[[JournalCompletion], None], *, limit: int = 64
    ) -> int:
        if (
            self._completion_consumer is not None
            and getattr(handler, "__self__", None) is not self._completion_consumer
        ):
            raise AsyncJournalFailure("completion consumer is claimed by an owner")
        if type(limit) is not int or not 1 <= limit <= 65536:
            raise ValueError("completion budget must be in 1..65536")
        count = 0
        while count < limit:
            completion = self.channel.peek()
            if completion is None:
                break
            if self.trace is not None:
                self.trace.owner.record("completion_seen", ticket=completion.ticket, value=completion.outcome)
            handler(completion)
            self.channel.acknowledge(completion.ticket)
            count += 1
        return count

    def health(self) -> dict[str, object]:
        return {
            **self.channel.stats(),
            "ready": self._ready.is_set(),
            "failed": self._failed.is_set(),
            "failure": self._failure,
            "writer_alive": self._thread.is_alive(),
        }

    @property
    def journal_ids(self) -> tuple[int, ...]:
        self.channel.stats()
        return tuple(self._sinks)

    @property
    def initial_record_counts(self) -> dict[int, int | None]:
        self.channel.stats()
        counts: dict[int, int | None] = {}
        for key, sink in self._sinks.items():
            value = getattr(sink, "initial_record_count", None)
            counts[key] = value if type(value) is int and value >= 0 else None
        return counts

    def _claim_completion_consumer(self, consumer: object) -> None:
        self.channel.stats()
        if self._completion_consumer is not None:
            raise AsyncJournalFailure("journal completion consumer already claimed")
        self._completion_consumer = consumer

    @staticmethod
    def _validate_timeout(value: float) -> None:
        if type(value) not in (float, int) or not 0 <= value <= 3600:
            raise ValueError("timeout must be finite in [0, 3600]")

    def close(
        self,
        *,
        timeout_seconds: float = 2.0,
        handler: Callable[[JournalCompletion], None] | None = None,
    ) -> None:
        self._validate_timeout(timeout_seconds)
        self.channel.stats()
        if self._closed:
            return
        self.channel.request_close()
        self._thread.join(timeout_seconds)
        if self._thread.is_alive():
            raise AsyncJournalCloseTimeout("writer is still active; retain sinks and retry close")
        if handler is not None:
            self.drain_completions(handler, limit=self.channel.config.inflight)
        if not self.channel.finalize_close():
            raise AsyncJournalFailure(
                "unhandled completions or unfinished writer; drain/reconcile before close"
            )
        self._closed = True

    def _fail(self, exc: BaseException) -> None:
        self._failure = type(exc).__name__[:128]
        self._failed.set()

    def _run(self) -> None:
        bound: list[JournalSinkV1] = []
        try:
            self.channel.bind_writer()
            try:
                for sink in self._sinks.values():
                    sink.bind_writer()
                    bound.append(sink)
            except BaseException as exc:
                self._fail(exc)
            finally:
                self._ready.set()
            while True:
                try:
                    request = self.channel.receive()
                except MemoryError as exc:
                    # Binding settles a taken request as not_written if its
                    # Python result cannot be allocated. Drain the remaining
                    # requests under the failure latch instead of orphaning them.
                    self._fail(exc)
                    continue
                if request is None:
                    if self.channel.writer_should_stop():
                        break
                    self.channel.wait_request(10)
                    continue
                if self.trace is not None:
                    self.trace.writer.record("received", ticket=request.ticket)
                attempted = False
                outcome, first, last = 2, 0, 0
                if not self._failed.is_set():
                    try:
                        entries = decode_entries(request.payload, request.records)
                        sink = self._sinks[request.journal]
                        attempted = True
                        if self.trace is not None:
                            self.trace.writer.record("sink_begin", entries[0].command_id or "", request.ticket)
                        receipt = sink.write(entries)
                        if self.trace is not None:
                            self.trace.writer.record("sink_end", entries[0].command_id or "", request.ticket)
                        if (
                            type(receipt) is not JournalWriteReceiptV1
                            or any(
                                type(v) is not int
                                for v in (receipt.first_lsn, receipt.last_lsn, receipt.records)
                            )
                            or receipt.records != request.records
                            or not 1 <= receipt.first_lsn <= receipt.last_lsn < 2**64
                            or receipt.last_lsn - receipt.first_lsn + 1 != request.records
                        ):
                            raise ValueError("invalid durable journal receipt")
                        outcome, first, last = 0, receipt.first_lsn, receipt.last_lsn
                    except BaseException as exc:
                        self._fail(exc)
                        outcome = 1 if attempted else 2
                if self.trace is not None:
                    self.trace.writer.record("complete_publish", ticket=request.ticket, value=outcome)
                if not self.channel.complete(
                    request.ticket, outcome=outcome, first_lsn=first, last_lsn=last
                ):
                    raise AsyncJournalFailure("completion capacity invariant violated")
            for sink in bound:
                sink.stop_writer()
            bound.clear()
            self.channel.stop_writer()
        except BaseException as exc:
            self._fail(exc)
        finally:
            for sink in bound:
                try:
                    sink.stop_writer()
                except BaseException as exc:
                    self._fail(exc)
            self._ready.set()
