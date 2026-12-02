"""Opt-in fixed spawn shards. One reactor retains credits through reply delivery.

The inherited sockets are trusted local transports, not public authentication.
Factories run only in children and must acquire their consistency-domain fence.
No restart, replay, routing fallback, process-wide affinity or global service changes.
"""

from __future__ import annotations

import multiprocessing as mp
import os
import re
import socket
import struct
from collections import deque
from dataclasses import dataclass, field
from multiprocessing.process import BaseProcess
from pathlib import Path
from threading import get_ident
from time import monotonic, sleep
from typing import Callable, Protocol

import msgspec

MAX_PACKET = 8192
MAX_PAYLOAD = 4096


@dataclass(frozen=True)
class AccountShardSpecV1:
    account_id: str
    domain_id: str
    epoch: int
    generation: str
    root: Path
    inflight: int = 16
    journal_slot_bytes: int = 1024
    history_capacity: int = 512

    def __post_init__(self) -> None:
        for name in (self.account_id, self.domain_id):
            if type(name) is not str or re.fullmatch(r"[A-Za-z0-9_-]{1,64}", name) is None:
                raise ValueError("shard identity must be a bounded path-safe identifier")
        if type(self.generation) is not str or not re.fullmatch(r"[0-9a-f]{32}", self.generation):
            raise ValueError("shard generation must be a UUID hex value")
        if type(self.epoch) is not int or not 1 <= self.epoch < 2**63:
            raise ValueError("invalid shard epoch")
        if not isinstance(self.root, Path) or not self.root.is_absolute():
            raise ValueError("one canonical absolute deployment root is required")
        if type(self.inflight) is not int or not 1 <= self.inflight <= 128:
            raise ValueError("shard inflight must be 1..128")
        if type(self.journal_slot_bytes) is not int or not 512 <= self.journal_slot_bytes <= 16384:
            raise ValueError("shard journal slots must be 512..16384 bytes")
        if type(self.history_capacity) is not int or not 1 <= self.history_capacity <= 4096:
            raise ValueError("shard command history must be 1..4096")


@dataclass(frozen=True)
class ShardHostBudgetV1:
    maximum_shards: int = 4
    maximum_owner_writer_threads: int = 8
    maximum_total_processes: int = 6
    maximum_total_threads: int = 40
    maximum_arena_bytes: int = 8 * 1024**2
    maximum_transport_bytes: int = 16 * 1024**2
    maximum_business_records: int = 4 * (4096 + 16)

    def check(self, specs: tuple[AccountShardSpecV1, ...]) -> dict[str, int]:
        if any(type(v) is not int or v <= 0 for v in vars(self).values()):
            raise ValueError("positive host budgets required")
        usage = {
            "shards": len(specs), "owner_writer_threads": 2 * len(specs),
            "compute_workers": 0,
            "total_processes": len(specs) + 2,  # controller + optional spawn tracker
            # Reserve native/Python runtime helpers too, not just two Python
            # business threads. Qualification records actual OS thread counts.
            "runtime_thread_allowance": 6 * len(specs) + 8,
            "total_threads": 8 * len(specs) + 8,
            "business_records": sum(s.history_capacity + 16 for s in specs),
            "callback_slots": sum(s.inflight for s in specs),
            "transport_associations": 2 * sum(s.inflight for s in specs),
            "arena_bytes": sum(s.inflight * s.journal_slot_bytes for s in specs),
            # Both ends' queued frames + receive buffers. Kernel buffers are
            # finite OS resources; they never grant additional business credits.
            "transport_bytes": sum(2 * (s.inflight + 3) * (MAX_PACKET + 4) for s in specs),
        }
        if (usage["shards"] > self.maximum_shards
                or usage["owner_writer_threads"] > self.maximum_owner_writer_threads
                or usage["total_processes"] > self.maximum_total_processes
                or usage["total_threads"] > self.maximum_total_threads
                or usage["arena_bytes"] > self.maximum_arena_bytes
                or usage["transport_bytes"] > self.maximum_transport_bytes):
            raise ValueError("fixed shard composition exceeds host budget")
        if usage["business_records"] > self.maximum_business_records:
            raise ValueError("fixed shard history exceeds host budget")
        return usage


class ShardWorkerV1(Protocol):
    def submit(self, serial: int, payload: bytes) -> bool: ...
    def tick(self) -> tuple[tuple[int, bytes], ...]: ...
    def close(self) -> None: ...


class _Packet(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    account: str
    domain: str
    epoch: int
    generation: str
    serial: int
    kind: str
    payload: bytes = b""


def _packet(spec: AccountShardSpecV1, kind: str, serial: int = 0, payload: bytes = b"") -> _Packet:
    return _Packet(spec.account_id, spec.domain_id, spec.epoch, spec.generation, serial, kind, payload)


def _validate(packet: _Packet, spec: AccountShardSpecV1) -> None:
    if ((packet.account, packet.domain, packet.epoch, packet.generation)
            != (spec.account_id, spec.domain_id, spec.epoch, spec.generation)
            or not 0 <= packet.serial < 2**63 or len(packet.payload) > MAX_PAYLOAD):
        raise RuntimeError("stale or unrelated shard packet")


class _Wire:
    def __init__(self, channel: socket.socket, capacity: int):
        self.channel = channel
        channel.setblocking(False)
        self.capacity = capacity
        self.output: deque[bytes] = deque()
        self.offset = 0
        self.input = bytearray()
        self.expected = 4

    def put(self, packet: _Packet) -> None:
        if len(self.output) >= self.capacity:
            raise RuntimeError("bounded shard output exhausted")
        encoded = msgspec.msgpack.encode(packet)
        if len(encoded) > MAX_PACKET:
            raise ValueError("shard packet too large")
        self.output.append(struct.pack("!I", len(encoded)) + encoded)

    def flush(self) -> None:
        # Bounded work per shard, including a bounded partial-send suffix.
        for _ in range(8):
            if not self.output:
                return
            try:
                count = self.channel.send(memoryview(self.output[0])[self.offset:])
            except BlockingIOError:
                return
            if count == 0:
                raise ConnectionError("shard transport closed")
            self.offset += count
            if self.offset == len(self.output[0]):
                self.output.popleft()
                self.offset = 0

    def receive(self) -> tuple[_Packet, ...]:
        result = []
        for _ in range(16):
            try:
                data = self.channel.recv(self.expected - len(self.input))
            except BlockingIOError:
                break
            if not data:
                if result:
                    break  # Deliver a final STOPPED frame before observing EOF.
                raise ConnectionError("shard peer exited")
            self.input.extend(data)
            if len(self.input) < self.expected:
                continue
            if self.expected == 4:
                size, = struct.unpack("!I", self.input)
                if not 4 < size <= MAX_PACKET:
                    raise ValueError("invalid bounded shard frame")
                self.expected = size + 4
            else:
                result.append(msgspec.msgpack.decode(self.input[4:], type=_Packet))
                self.input.clear()
                self.expected = 4
        return tuple(result)


def _run_shard(channel: socket.socket, spec: AccountShardSpecV1,
               factory: Callable[[AccountShardSpecV1], ShardWorkerV1]) -> None:
    worker = None
    wire = _Wire(channel, spec.inflight + 2)
    pending: set[int] = set()
    last = 0
    try:
        worker = factory(spec)
        wire.put(_packet(spec, "READY"))
        stopping = False
        while True:
            wire.flush()
            if stopping and not wire.output:
                return
            for packet in wire.receive():
                _validate(packet, spec)
                if packet.kind == "STOP" and packet.serial == 0 and not pending:
                    worker.close()
                    worker = None
                    stopping = True
                    wire.put(_packet(spec, "STOPPED"))
                elif (not stopping and packet.kind == "REQUEST" and packet.serial > last
                      and len(pending) < spec.inflight):
                    last = packet.serial
                    # Reserve bookkeeping before admitting any owner work.
                    pending.add(packet.serial)
                    if not worker.submit(packet.serial, packet.payload):
                        pending.remove(packet.serial)
                        wire.put(_packet(spec, "REJECTED", packet.serial))
                else:
                    raise RuntimeError("invalid shard request/order/stop")
            if worker is not None:
                for serial, payload in worker.tick():
                    if serial not in pending or type(payload) is not bytes or len(payload) > MAX_PAYLOAD:
                        raise RuntimeError("invalid worker completion")
                    wire.put(_packet(spec, "RESULT", serial, payload))
                    pending.remove(serial)
            sleep(0.0005)
    finally:
        # No successful STOPPED if draining fails. Process exit releases OS
        # ownership; durable facts still require recovery, never replay.
        try:
            if worker is not None:
                worker.close()
        finally:
            channel.close()


@dataclass(frozen=True)
class ShardTicketV1:
    account_id: str
    generation: str
    epoch: int
    serial: int


@dataclass(frozen=True)
class ShardReplyV1:
    status: str
    payload: bytes = b""


@dataclass
class _Shard:
    spec: AccountShardSpecV1
    process: BaseProcess
    wire: _Wire
    pid: int | None = None
    process_closed: bool = False
    pending: dict[int, ShardReplyV1 | None] = field(default_factory=dict)
    serial: int = 0
    ready: bool = False
    failed: bool = False
    stopping: bool = False
    stopped: bool = False


class AccountShardsV1:
    """Fixed independent resources; default disabled; reactor-thread confined.

    Factory must implement the reviewed one-owner/one-writer/no-compute profile.
    A different factory needs its own resource and execution-right acceptance.
    """

    def __init__(self, specs: tuple[AccountShardSpecV1, ...],
                 factory: Callable[[AccountShardSpecV1], ShardWorkerV1], *,
                 budget: ShardHostBudgetV1 = ShardHostBudgetV1(), enabled: bool = False):
        if not enabled:
            raise RuntimeError("account shard composition is explicitly disabled")
        if type(specs) is not tuple or len(specs) not in (1, 2, 4):
            raise ValueError("fixed composition supports 1, 2 or 4 shards")
        if (len({s.account_id for s in specs}) != len(specs)
                or len({s.domain_id for s in specs}) != len(specs)
                or len({s.generation for s in specs}) != len(specs)
                or len({s.root.resolve() for s in specs}) != 1):
            raise ValueError("duplicate consistency domain/identity or inconsistent root")
        self.resources = budget.check(specs)
        self._specs, self._factory = specs, factory
        self._thread, self._pid = get_ident(), os.getpid()
        self._shards: dict[str, _Shard] = {}
        self._started = self._closed = False
        self._rotation = 0

    def _check(self) -> None:
        if self._thread != get_ident() or self._pid != os.getpid():
            raise RuntimeError("shard controller belongs to its original reactor")

    def start(self, timeout: float = 30) -> None:
        self._check()
        deadline = self._deadline(timeout)
        if self._started or self._closed:
            raise RuntimeError("shard controller is one-shot")
        self._started = True
        try:
            for spec in self._specs:
                parent, child = socket.socketpair()
                process = mp.get_context("spawn").Process(
                    target=_run_shard, args=(child, spec, self._factory),
                    name="account-owner-" + spec.account_id,
                )
                shard = _Shard(spec, process, _Wire(parent, spec.inflight + 2))
                self._shards[spec.account_id] = shard
                try:
                    process.start()
                except BaseException:
                    del self._shards[spec.account_id]
                    parent.close()
                    raise
                finally:
                    child.close()
                shard.pid = process.pid
            while not all(s.ready for s in self._shards.values()):
                self.poll()
                if any(s.failed for s in self._shards.values()) or monotonic() >= deadline:
                    raise RuntimeError("shard startup failed or timed out")
                sleep(0.001)
        except BaseException:
            for account in tuple(self._shards):
                self.abort(account)
            raise

    @staticmethod
    def _deadline(timeout: float) -> float:
        if type(timeout) not in (float, int) or not 0 < timeout <= 60:
            raise ValueError("lifecycle timeout must be 0..60 seconds")
        return monotonic() + timeout

    def offer(self, account: str, payload: bytes) -> ShardTicketV1 | None:
        self._check()
        if type(payload) is not bytes or not 0 < len(payload) <= MAX_PAYLOAD:
            raise ValueError("bounded immutable payload required")
        shard = self._shards[account]
        if (self._closed or not shard.ready or shard.failed or shard.stopping
                or len(shard.pending) >= shard.spec.inflight):
            return None
        if shard.serial + 1 >= 2**63:
            raise RuntimeError("serial exhausted; explicit generation handoff required")
        serial = shard.serial + 1
        ticket = ShardTicketV1(account, shard.spec.generation, shard.spec.epoch, serial)
        shard.pending[serial] = None
        try:
            shard.wire.put(_packet(shard.spec, "REQUEST", serial, payload))
        except BaseException:
            del shard.pending[serial]
            raise
        shard.serial = serial
        return ticket

    @staticmethod
    def _fail(shard: _Shard) -> None:
        shard.failed = True
        shard.wire.channel.close()
        shard.wire.output.clear()
        shard.wire.input.clear()
        shard.wire.offset = 0
        # Retain terminal replies and all credits until explicit delivery.
        for serial, reply in shard.pending.items():
            if reply is None:
                shard.pending[serial] = ShardReplyV1("UNKNOWN")

    def poll(self) -> None:
        self._check()
        shards = tuple(self._shards.values())
        if not shards:
            return
        offset = self._rotation % len(shards)
        self._rotation = (offset + 1) % len(shards)
        for shard in shards[offset:] + shards[:offset]:
            if shard.failed or shard.stopped:
                continue
            try:
                shard.wire.flush()
                for packet in shard.wire.receive():
                    _validate(packet, shard.spec)
                    if packet.kind == "READY" and packet.serial == 0 and not shard.ready:
                        shard.ready = True
                    elif (packet.kind == "STOPPED" and packet.serial == 0 and shard.stopping
                          and not shard.pending):
                        shard.stopped = True
                    elif (packet.kind in ("RESULT", "REJECTED") and packet.serial in shard.pending
                          and shard.pending[packet.serial] is None):
                        shard.pending[packet.serial] = ShardReplyV1(packet.kind, packet.payload)
                    else:
                        raise RuntimeError("unexpected/duplicate shard response")
                if not shard.process.is_alive() and not shard.stopped:
                    raise RuntimeError("shard exited without shutdown proof")
            except (OSError, ValueError, RuntimeError, msgspec.DecodeError):
                self._fail(shard)

    def take(self, ticket: ShardTicketV1) -> ShardReplyV1 | None:
        self._check()
        if type(ticket) is not ShardTicketV1 or type(ticket.serial) is not int or ticket.serial <= 0:
            raise ValueError("invalid shard ticket")
        shard = self._shards[ticket.account_id]
        if (ticket.generation, ticket.epoch) != (shard.spec.generation, shard.spec.epoch):
            raise ValueError("stale ticket scope")
        reply = shard.pending[ticket.serial]
        if reply is not None:
            del shard.pending[ticket.serial]
        return reply

    def health(self) -> dict[str, dict[str, int | bool | None]]:
        self._check()
        return {name: {"pid": s.pid, "ready": s.ready, "failed": s.failed,
                       "stopped": s.stopped, "inflight": len(s.pending),
                       "undelivered": sum(v is not None for v in s.pending.values()),
                       "output_frames": len(s.wire.output), "receive_bytes": len(s.wire.input)}
                for name, s in self._shards.items()}

    def close(self, timeout: float = 30) -> None:
        self._check()
        deadline = self._deadline(timeout)
        if any(s.pending for s in self._shards.values()):
            raise RuntimeError("deliver all replies, including unknown outcomes, before shutdown")
        self._closed = True
        for shard in self._shards.values():
            if not shard.failed and not shard.stopping:
                shard.stopping = True
                shard.wire.put(_packet(shard.spec, "STOP"))
        while any(not s.failed and not s.stopped for s in self._shards.values()):
            self.poll()
            if monotonic() >= deadline:
                raise TimeoutError("shard drain incomplete; ownership retained; retry close")
            sleep(0.001)
        for shard in self._shards.values():
            if shard.process_closed:
                continue
            shard.process.join(max(0, deadline - monotonic()))
            if shard.process.is_alive():
                raise TimeoutError("shard exit not joined; retry close")
            if not shard.failed and shard.process.exitcode != 0:
                self._fail(shard)
            shard.wire.channel.close()
            shard.process.close()
            shard.process_closed = True
        if any(s.failed for s in self._shards.values()):
            raise RuntimeError("failed shards require durable recovery; shutdown not verified")

    def abort(self, account: str) -> None:
        """Contain only this controller's exact child. Never counts as clean close."""
        self._check()
        shard = self._shards[account]
        self._fail(shard)
        if shard.process_closed:
            return
        shard.process.join(0.1)
        if shard.process.is_alive():
            shard.process.terminate()
            shard.process.join(5)
        if shard.process.is_alive():
            shard.process.kill()
            shard.process.join(5)
        if shard.process.is_alive():
            raise RuntimeError("shard child containment failed")
        shard.process.close()
        shard.process_closed = True
