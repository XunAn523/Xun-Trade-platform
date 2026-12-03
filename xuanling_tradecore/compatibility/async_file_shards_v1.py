"""Child-only adapter for the explicit async FileJournal shard qualification.

This local file lease requires one canonical deployment root. It is not a
distributed fencing service, and does not replace the live Linux SDK fence.
"""

from __future__ import annotations

from contextlib import ExitStack
from dataclasses import dataclass
from hashlib import sha256
from typing import Callable

import msgspec
from emt_gateway.journal import FileJournal
from emt_gateway.native_api import NativeOrderPort
from xuntrade_omsems.journal_channel import JournalChannelConfig

from xuanling_tradecore.compatibility.async_file_gateway_v1 import (
    FileGatewayCallbacksV1,
    compose_async_file_gateway_v1,
)
from xuanling_tradecore.compatibility.file_journal_sink import FileJournalSink
from xuanling_tradecore.ems.journal_dispatch_v1 import (
    DispatchCommandV1,
    DispatchStateV1,
    ExecutionAuthorityV1,
    JournalDispatchConfigV1,
)
from xuanling_tradecore.persistence.async_journal_v1 import AsyncJournalV1
from xuanling_tradecore.persistence.pipeline_trace_v1 import PipelineTraceV1
from xuanling_tradecore.runtime.account_shards_v1 import AccountShardSpecV1


@dataclass(frozen=True)
class FileShardDependenciesV1:
    native: NativeOrderPort
    authority: Callable[[DispatchCommandV1], ExecutionAuthorityV1]
    stop_producers: Callable[[], None]


@dataclass(frozen=True)
class AsyncFileShardFactoryV1:
    dependencies: Callable[[AccountShardSpecV1, FileGatewayCallbacksV1], FileShardDependenciesV1]

    trace_capacity: int = 0

    def __post_init__(self):
        if type(self.trace_capacity) is not int or not 0 <= self.trace_capacity <= 65536:
            raise ValueError("trace capacity must be 0..65536")

    def __call__(self, spec: AccountShardSpecV1) -> AsyncFileShardWorkerV1:
        return AsyncFileShardWorkerV1(spec, self.dependencies, self.trace_capacity)


class AsyncFileShardWorkerV1:
    def __init__(self, spec: AccountShardSpecV1, dependencies: Callable, trace_capacity: int = 0):
        self._trace = PipelineTraceV1(trace_capacity) if trace_capacity else None
        self._spec = spec
        self._pending: dict[int, str] = {}
        self._files = ExitStack()
        self._journal = self._owner = self._deps = None
        self._closed = False
        try:
            domain = spec.root / spec.domain_id
            domain.mkdir(parents=True, exist_ok=True)
            # Stable across account aliases, generations and journal filenames.
            lease = self._files.enter_context(FileJournal(
                domain / "owner.lease", retained_records=1, max_recovery_bytes=4096,
                repair_tail=False,
            ))
            identity = sha256(msgspec.json.encode([
                spec.account_id, spec.domain_id, spec.epoch, spec.generation,
            ])).hexdigest()
            if lease.record_count:
                if lease.record_count != 1 or lease.records()[0].payload_hash != identity:
                    raise RuntimeError("prior generation requires controlled recovery and handoff")
            else:
                lease.append(kind="SHARD_GENERATION", command_id=None,
                             correlation_id=spec.generation, payload_hash=identity)
            root = domain / spec.generation
            root.mkdir(exist_ok=True)
            commands = self._files.enter_context(FileJournalSink(root / "commands.emtj", trace=self._trace))
            events = self._files.enter_context(FileJournalSink(root / "events.emtj", trace=self._trace))
            if commands.initial_record_count or events.initial_record_count:
                raise RuntimeError("nonempty shard requires controlled recovery")
            callbacks = FileGatewayCallbacksV1(spec.inflight)
            self._deps = dependencies(spec, callbacks)
            self._journal = AsyncJournalV1({1: commands, 2: events}, JournalChannelConfig(
                spec.inflight, spec.journal_slot_bytes, spec.inflight,
                spec.inflight * spec.journal_slot_bytes, spec.epoch,
            ), trace=self._trace)
            if not self._journal.wait_ready(5):
                raise RuntimeError("shard journal writer startup failed")
            self._owner = compose_async_file_gateway_v1(
                config=JournalDispatchConfigV1(
                    spec.account_id, "SHARD_QUALIFICATION", spec.generation, epoch=spec.epoch,
                    new_order_capacity=spec.history_capacity, callback_capacity=spec.inflight,
                ),
                journal=self._journal, native=self._deps.native, callbacks=callbacks,
                authority=self._deps.authority, enabled=True,
            )
        except BaseException:
            self.close()
            raise

    def submit(self, serial: int, payload: bytes) -> bool:
        if self._closed or len(self._pending) >= self._spec.inflight:
            return False
        command = msgspec.json.decode(payload, type=DispatchCommandV1)
        if self._trace is not None:
            self._trace.owner.record("child_received", command.command_id)
        # Dataclass decoding does not replace the explicit semantic validation.
        command.__post_init__()
        if (command.account_id, command.epoch) != (self._spec.account_id, self._spec.epoch):
            raise ValueError("cross-account or old epoch command")
        self._pending[serial] = command.command_id
        try:
            admitted = self._owner.admit(command)
        except BaseException:
            del self._pending[serial]
            raise
        if not admitted:
            del self._pending[serial]
        return admitted

    def tick(self) -> tuple[tuple[int, bytes], ...]:
        self._owner.tick()
        result = []
        for serial, command_id in tuple(self._pending.items()):
            snapshot = self._owner.snapshot(command_id)
            if snapshot.state in (DispatchStateV1.ACCEPTED, DispatchStateV1.REJECTED,
                                  DispatchStateV1.NOT_EXECUTED, DispatchStateV1.RECONCILE,
                                  DispatchStateV1.RESOLVED):
                payload = msgspec.json.encode({
                    "command_id": command_id, "state": snapshot.state.value,
                    "native_id": snapshot.native_id,
                    "reconciliation_required": snapshot.reconciliation_required,
                })
                if self._trace is not None:
                    self._trace.owner.record("reply_ready", command_id)
                result.append((serial, payload))
                del self._pending[serial]
        return tuple(result)

    def close(self) -> None:
        if self._closed:
            return
        if self._deps is not None:
            self._deps.stop_producers()
        if self._owner is not None:
            self._owner.close(timeout_seconds=10)
        elif self._journal is not None:
            self._journal.close(timeout_seconds=10)
        # Only after writer join and producer quiescence. Errors retain leases.
        self._files.close()
        self._closed = True
        if self._trace is not None and self._owner is not None:
            # Export only after writer join and file/lease close, never on hot path.
            path = self._spec.root / self._spec.domain_id / self._spec.generation / "pipeline-timing.json"
            path.write_bytes(msgspec.json.encode(self._trace.export()))
