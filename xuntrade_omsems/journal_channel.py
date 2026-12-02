"""Typed C++20 SPSC channel. A missing native module never selects a Python fallback."""

from __future__ import annotations

from dataclasses import dataclass
from typing import cast

from . import _native

if not hasattr(_native, "_journal_create"):
    raise RuntimeError("native journal channel API v1 is required; rebuild the C++20 extension")


@dataclass(frozen=True)
class JournalChannelConfig:
    inflight: int = 256
    slot_bytes: int = 16384
    record_limit: int = 4096
    byte_limit: int = 4 * 1024 * 1024
    generation: int = 1


@dataclass(frozen=True)
class JournalRequest:
    ticket: int
    generation: int
    journal: int
    records: int
    payload: bytes


@dataclass(frozen=True)
class JournalCompletion:
    ticket: int
    generation: int
    journal: int
    first_lsn: int
    last_lsn: int
    outcome: int  # 0 durable, 1 unknown, 2 not_written


class JournalChannel:
    def __init__(self, config: JournalChannelConfig = JournalChannelConfig()):
        self.config = config
        self._handle = _native._journal_create(
            config.inflight,
            config.slot_bytes,
            config.record_limit,
            config.byte_limit,
            config.generation,
        )

    def _call(self, operation: int, a: int = 0, b: int = 0, c: int = 0, d: int = 0) -> object:
        return _native._journal_command(self._handle, operation, self.config.generation, a, b, c, d)

    def try_submit(self, journal: int, records: int, payload: bytes) -> int | None:
        return _native._journal_submit(
            self._handle, self.config.generation, journal, records, payload
        )

    def bind_writer(self) -> None:
        self._call(0)

    def receive(self) -> JournalRequest | None:
        raw = cast(tuple[int, int, int, int, bytes] | None, self._call(1))
        if raw is None:
            return None
        try:
            return JournalRequest(*raw)
        except BaseException:
            self.complete(raw[0], outcome=2)
            raise

    def complete(self, ticket: int, *, outcome: int, first_lsn: int = 0, last_lsn: int = 0) -> bool:
        return bool(self._call(2, ticket, outcome, first_lsn, last_lsn))

    def peek(self) -> JournalCompletion | None:
        raw = cast(tuple[int, int, int, int, int, int] | None, self._call(3))
        return None if raw is None else JournalCompletion(*raw)

    def acknowledge(self, ticket: int) -> None:
        self._call(4, ticket)

    def wait_request(self, milliseconds: int = 10) -> bool:
        return bool(self._call(5, milliseconds))

    def wait_completion(self, milliseconds: int = 10) -> bool:
        return bool(self._call(6, milliseconds))

    def request_close(self) -> None:
        self._call(7)

    def finalize_close(self) -> bool:
        return bool(self._call(8))

    def stats(self) -> dict[str, int | bool]:
        return cast(dict[str, int | bool], self._call(9))

    def writer_should_stop(self) -> bool:
        return bool(self._call(10))

    def stop_writer(self) -> None:
        self._call(11)
