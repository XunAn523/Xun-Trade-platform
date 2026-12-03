"""Explicit single-owner async FileJournal composition, disabled by default.

Only the owner mutates command state and publishes journal work. The fixed
writer never invokes a broker. No public API accepts a caller-supplied durable
receipt or bypasses CALL_STARTED. This is separate from UDS/mmap runtimes.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from enum import Enum
from threading import get_ident
from time import monotonic, perf_counter_ns, sleep
from typing import Callable, Protocol

from xuntrade_omsems.journal_channel import JournalCompletion

from xuanling_tradecore.persistence.async_journal_v1 import (
    AsyncJournalCloseTimeout,
    AsyncJournalFailure,
    AsyncJournalV1,
    JournalEntryV1,
)
from xuanling_tradecore.persistence.reconciliation_v1 import ReconciliationResolutionV1


def _text(value: str) -> None:
    if type(value) is not str or not value or len(value.encode("utf-8")) > 256:
        raise ValueError("identity must be 1..256 UTF-8 bytes")


def _positive(value: int, maximum: int = 2**63 - 1) -> None:
    if type(value) is not int or not 1 <= value <= maximum:
        raise ValueError("integer is outside the configured bounds")


class DispatchStateV1(str, Enum):
    QUEUED = "QUEUED"
    WAIT_CALL_STARTED = "WAIT_CALL_STARTED"
    READY_NATIVE = "READY_NATIVE"
    RESULT_PENDING = "RESULT_PENDING"
    WAIT_RESULT = "WAIT_RESULT"
    ACCEPTED = "ACCEPTED"
    REJECTED = "REJECTED"
    NOT_EXECUTED = "NOT_EXECUTED"
    RECONCILE = "RECONCILE"
    RESOLVED = "RESOLVED"


@dataclass(frozen=True)
class DispatchCommandV1:
    command_id: str
    correlation_id: str
    account_id: str
    epoch: int
    client_id: str
    payload_hash: str
    deadline_ns: int
    target_command_id: str | None = None

    def __post_init__(self) -> None:
        for text in (self.command_id, self.correlation_id, self.account_id, self.client_id):
            _text(text)
        _positive(self.epoch)
        _positive(self.deadline_ns)
        if (
            type(self.payload_hash) is not str
            or re.fullmatch(r"[0-9a-f]{64}", self.payload_hash) is None
        ):
            raise ValueError("payload_hash must be lowercase SHA-256")
        if self.target_command_id is not None:
            _text(self.target_command_id)


@dataclass(frozen=True)
class ExecutionAuthorityV1:
    account_id: str
    epoch: int
    fence_held: bool = False
    armed: bool = False
    kill_switch_clear: bool = False
    reservation_valid: bool = False

    def __post_init__(self) -> None:
        _text(self.account_id)
        _positive(self.epoch)
        if any(
            type(value) is not bool
            for value in (
                self.fence_held,
                self.armed,
                self.kill_switch_clear,
                self.reservation_valid,
            )
        ):
            raise TypeError("execution authority flags must be explicit bools")


@dataclass(frozen=True)
class NativeOutcomeV1:
    native_id: int | None
    error_code: int | None = None
    unknown: bool = False


@dataclass(frozen=True)
class CallbackFactV1:
    account_id: str
    venue_id: str
    session_id: str
    epoch: int
    command_id: str
    native_id: int
    producer_id: str
    sequence: int
    payload_hash: str
    terminal: bool = False
    ring_enqueue_ns: int = 0

    def __post_init__(self) -> None:
        for value in (
            self.account_id,
            self.venue_id,
            self.session_id,
            self.command_id,
            self.producer_id,
        ):
            _text(value)
        for value in (self.epoch, self.sequence):
            _positive(value)
        _positive(self.native_id, 2**64 - 1)
        if (
            type(self.terminal) is not bool
            or re.fullmatch(r"[0-9a-f]{64}", self.payload_hash) is None
        ):
            raise ValueError("invalid callback payload")
        if type(self.ring_enqueue_ns) is not int or self.ring_enqueue_ns < 0:
            raise ValueError("invalid callback timestamp")


class CallbackIngressV1(Protocol):
    def pop(self) -> CallbackFactV1 | None: ...
    def gap_detected(self) -> bool: ...
    def stop_accepting(self) -> None: ...
    @property
    def depth(self) -> int: ...


class _NativeExecutionV1(Protocol):
    def _invoke(
        self, command: DispatchCommandV1, target_native_id: int | None
    ) -> NativeOutcomeV1: ...


@dataclass(frozen=True)
class JournalDispatchConfigV1:
    account_id: str
    venue_id: str
    session_id: str
    epoch: int = 1
    command_journal: int = 1
    event_journal: int = 2
    new_order_capacity: int = 128
    cancel_capacity: int = 16
    callback_capacity: int = 128
    completion_budget: int = 32
    callback_budget: int = 16
    cancel_budget: int = 4
    new_order_budget: int = 4
    result_budget: int = 16
    round_budget_ns: int = 2_000_000
    producer_ids: tuple[str, ...] = ("sdk",)
    maximum_unresolved: int | None = None

    def __post_init__(self) -> None:
        for value in (self.account_id, self.venue_id, self.session_id):
            _text(value)
        for value in (self.epoch, self.command_journal, self.event_journal, self.round_budget_ns):
            _positive(value)
        for value in (
            self.new_order_capacity,
            self.cancel_capacity,
            self.callback_capacity,
            self.completion_budget,
            self.callback_budget,
            self.cancel_budget,
            self.new_order_budget,
            self.result_budget,
        ):
            _positive(value, 4096)
        if self.command_journal == self.event_journal:
            raise ValueError("command and callback journals must have distinct identities")
        if (
            type(self.producer_ids) is not tuple
            or not 1 <= len(self.producer_ids) <= 64
            or len(set(self.producer_ids)) != len(self.producer_ids)
        ):
            raise ValueError("provide 1..64 fixed callback producers")
        for value in self.producer_ids:
            _text(value)
        if self.maximum_unresolved is not None:
            _positive(self.maximum_unresolved, 8192)
            if self.maximum_unresolved <= self.cancel_capacity:
                raise ValueError(
                    "reconciliation capacity must reserve cancel slots and at least one new-order slot"
                )

    @property
    def reconciliation_capacity(self) -> int:
        return (
            self.maximum_unresolved
            if self.maximum_unresolved is not None
            else self.new_order_capacity + self.cancel_capacity
        )


@dataclass(frozen=True)
class DispatchSnapshotV1:
    command: DispatchCommandV1
    state: DispatchStateV1
    entered_native: bool
    native_id: int | None
    reason: str | None
    durable_terminal_callback: bool
    reconciliation_reference: str | None = None
    reconciliation_required: bool = False


@dataclass
class _OwnedCommand:
    command: DispatchCommandV1
    admitted_ns: int
    state: DispatchStateV1 = DispatchStateV1.QUEUED
    entered: bool = False
    native_id: int | None = None
    reason: str | None = None
    result_kind: str | None = None
    terminal: bool = False
    reconciliation_reference: str | None = None
    integrity_unknown: bool = False
    reconciled_outcome: str | None = None
    slot: int = -1
    indexed_state: DispatchStateV1 | None = None
    indexed_reserved: bool = False


@dataclass
class _Pending:
    journal: int
    kind: str
    entry: JournalEntryV1
    command: _OwnedCommand
    callback: CallbackFactV1 | None = None
    ticket: int | None = None
    published_ns: int = 0


class JournalDispatchV1:
    def __init__(
        self,
        *,
        config: JournalDispatchConfigV1,
        journal: AsyncJournalV1,
        native: _NativeExecutionV1,
        callbacks: CallbackIngressV1,
        authority: Callable[[DispatchCommandV1], ExecutionAuthorityV1],
        enabled: bool = False,
        clock: Callable[[], int] = perf_counter_ns,
        resolution_verifier: Callable[[ReconciliationResolutionV1], bool] | None = None,
    ) -> None:
        if type(enabled) is not bool:
            raise TypeError("enabled must be a bool")
        if not {config.command_journal, config.event_journal}.issubset(journal.journal_ids):
            raise ValueError("owner journal identities are not bound to this writer")
        counts = journal.initial_record_counts
        if (
            counts[config.command_journal] != 0
            or counts[config.event_journal] != 0
            or journal.channel.stats()["peak_inflight"] != 0
        ):
            raise RuntimeError(
                "existing/unknown journal state requires controlled recovery and generation handoff"
            )
        self.config, self.journal = config, journal
        self._native, self._callbacks, self._authority = native, callbacks, authority
        self._enabled, self._clock = enabled, clock
        self._resolution_verifier = resolution_verifier
        self._owner, self._pid = get_ident(), os.getpid()
        self._commands: dict[str, _OwnedCommand] = {}
        # Stable admission slots preserve the former full-scan order. Masks
        # cannot accumulate stale queue entries and are bounded by history size.
        self._records: list[_OwnedCommand | None] = [None] * (
            config.new_order_capacity + config.cancel_capacity
        )
        self._state_masks = {state: 0 for state in DispatchStateV1}
        self._cancel_mask = 0
        self._reserved_count = 0
        self._reconcile_mask = 0
        self._history_counts = [0, 0]
        self._client_index: set[tuple[bool, str]] = set()
        self._native_index: set[tuple[bool, int]] = set()
        self._pending: list[_Pending] = []
        self._callback_work: list[_Pending] = []
        self._sequences = {producer: 0 for producer in config.producer_ids}
        self._closed_reason: str | None = None
        self._in_tick = False
        self._shutdown_complete = False
        self._last_lsn = {config.command_journal: 0, config.event_journal: 0}
        self._metrics = dict(
            rounds=0,
            max_round_ns=0,
            max_native_ns=0,
            budget_overruns=0,
            max_queue_age_ns=0,
            max_callback_age_ns=0,
            duplicate_callbacks=0,
            ignored_completions=0,
            native_calls=0,
            durable_callbacks=0,
            max_journal_wait_ns=0,
            indexed_candidates=0,
        )
        journal.channel.stats()  # Enforce the same owner before accepting work.
        journal._claim_completion_consumer(self)

    def _check_owner(self) -> None:
        if self._pid != os.getpid() or self._owner != get_ident():
            raise RuntimeError("dispatch requires its original process and owner thread")

    def _refresh(self, record: _OwnedCommand) -> None:
        """Owner-only derived indexes; never grant authority or reclaim history."""
        bit = 1 << record.slot
        if record.indexed_state is not record.state:
            if record.indexed_state is not None:
                self._state_masks[record.indexed_state] &= ~bit
            self._state_masks[record.state] |= bit
            record.indexed_state = record.state
        reserved = self._needs_slot(record)
        self._reserved_count += int(reserved) - int(record.indexed_reserved)
        record.indexed_reserved = reserved
        if record.integrity_unknown or record.state is DispatchStateV1.RECONCILE:
            self._reconcile_mask |= bit
        else:
            self._reconcile_mask &= ~bit

    def _ready_records(self, state: DispatchStateV1, cancel: bool | None = None):
        mask = self._state_masks[state]
        if cancel is not None:
            mask &= self._cancel_mask if cancel else ~self._cancel_mask
        while mask:
            bit = mask & -mask
            mask ^= bit
            record = self._records[bit.bit_length() - 1]
            assert record is not None
            if record.state is state:
                self._metrics["indexed_candidates"] += 1
                yield record

    def close_admission(self, reason: str = "shutdown") -> None:
        self._check_owner()
        _text(reason)
        if self._closed_reason is None:
            self._closed_reason = reason
        # All still-working commands in this account may need authoritative
        # reconciliation after a gap or shutdown. Keep their journal pipeline
        # states intact so already-entered results can still become durable.
        for record in self._commands.values():
            if (
                record.entered
                and not record.terminal
                and record.state
                not in (
                    DispatchStateV1.RESOLVED,
                    DispatchStateV1.REJECTED,
                    DispatchStateV1.NOT_EXECUTED,
                )
            ):
                record.integrity_unknown = True
                self._refresh(record)

    def admit(self, command: DispatchCommandV1) -> bool:
        self._check_owner()
        if self._in_tick:
            raise RuntimeError("reentrant admission from native execution is forbidden")
        if type(command) is not DispatchCommandV1:
            raise TypeError("immutable DispatchCommandV1 required")
        if (command.account_id, command.epoch) != (self.config.account_id, self.config.epoch):
            raise ValueError("command scope does not match owner")
        existing = self._commands.get(command.command_id)
        if existing is not None:
            if existing.command != command:
                raise ValueError("command idempotency conflict")
            return True
        journal_health = self.journal.health()
        if (
            not self._enabled
            or self._closed_reason is not None
            or self._callbacks.gap_detected()
            or journal_health["failed"]
            or journal_health["closing"]
        ):
            return False
        is_cancel = command.target_command_id is not None
        reserved = self._reserved_count
        limit_for_lane = self.config.reconciliation_capacity - (
            0 if is_cancel else self.config.cancel_capacity
        )
        if reserved >= limit_for_lane:
            return False
        limit = self.config.cancel_capacity if is_cancel else self.config.new_order_capacity
        if self._history_counts[int(is_cancel)] >= limit:
            return False
        if (is_cancel, command.client_id) in self._client_index:
            raise ValueError("client identity already belongs to another command")
        if command.target_command_id is not None:
            target = self._commands.get(command.target_command_id)
            if target is None or target.state is not DispatchStateV1.ACCEPTED or target.terminal:
                return False
        record = _OwnedCommand(command, self._clock(), slot=len(self._commands))
        # Allocate derived integers and identity storage before publication.
        # Failure to insert the command must not leave a poisoned client key.
        key = (is_cancel, command.client_id)
        bit = 1 << record.slot
        queued = self._state_masks[DispatchStateV1.QUEUED] | bit
        cancel_mask = self._cancel_mask | bit if is_cancel else self._cancel_mask
        history_count = self._history_counts[int(is_cancel)] + 1
        reserved_count = self._reserved_count + 1
        try:
            self._client_index.add(key)
            self._commands[command.command_id] = record
        except BaseException:
            self._client_index.discard(key)
            raise
        self._records[record.slot] = record
        self._history_counts[int(is_cancel)] = history_count
        self._cancel_mask = cancel_mask
        self._state_masks[DispatchStateV1.QUEUED] = queued
        self._reserved_count = reserved_count
        record.indexed_state = DispatchStateV1.QUEUED
        record.indexed_reserved = True
        if self.journal.trace is not None:
            self.journal.trace.owner.record("admitted", command.command_id)
        return True

    def snapshot(self, command_id: str) -> DispatchSnapshotV1:
        self._check_owner()
        record = self._commands[command_id]
        return DispatchSnapshotV1(
            record.command,
            record.state,
            record.entered,
            record.native_id,
            record.reason,
            record.terminal,
            record.reconciliation_reference,
            record.integrity_unknown or record.state is DispatchStateV1.RECONCILE,
        )

    def health(self) -> dict[str, object]:
        self._check_owner()
        return {
            **self._metrics,
            "enabled": self._enabled,
            "closed_reason": self._closed_reason,
            "retained_commands": len(self._commands),
            "pending_journals": len(self._pending),
            "callback_work": len(self._callback_work),
            "reconciliation_capacity": self.config.reconciliation_capacity,
            "reconciliation_slots_used": self._reserved_count,
            "reconciliation_required": self._reconcile_mask.bit_count(),
            "journal": self.journal.health(),
            "oldest_pending_ns": max(
                (self._clock() - w.published_ns for w in self._pending), default=0
            ),
        }

    @staticmethod
    def _needs_slot(record: _OwnedCommand) -> bool:
        if record.integrity_unknown:
            return True
        if record.state in (
            DispatchStateV1.NOT_EXECUTED,
            DispatchStateV1.REJECTED,
            DispatchStateV1.RESOLVED,
        ):
            return False
        return not (record.state is DispatchStateV1.ACCEPTED and record.terminal)

    def pending_reconciliation(self) -> tuple[DispatchSnapshotV1, ...]:
        self._check_owner()
        return tuple(
            self.snapshot(key)
            for key, record in self._commands.items()
            if record.integrity_unknown or record.state is DispatchStateV1.RECONCILE
        )

    def resolve(self, evidence: ReconciliationResolutionV1) -> None:
        """Accept already-durable external evidence; never releases OMS money or rearms.

        The injected verifier must check authoritative persisted reconciliation
        facts. It is absent by default. Recovery still consults that evidence
        separately; a transient in-memory resolution is never a resend permit.
        """
        self._check_owner()
        if self._in_tick or type(evidence) is not ReconciliationResolutionV1:
            raise RuntimeError("resolution requires an immutable owner-side decision")
        record = self._commands[evidence.command_id]
        if (evidence.account_id, evidence.epoch, evidence.payload_hash) != (
            record.command.account_id,
            record.command.epoch,
            record.command.payload_hash,
        ):
            raise ValueError("reconciliation identity mismatch")
        if record.state is DispatchStateV1.RESOLVED:
            if (
                record.reconciliation_reference != evidence.evidence_sha256
                or record.reconciled_outcome != evidence.outcome
            ):
                raise ValueError("reconciliation evidence conflict")
            return
        if not record.integrity_unknown and record.state is not DispatchStateV1.RECONCILE:
            raise ValueError("command is not awaiting reconciliation")
        if record.state in {DispatchStateV1.RESULT_PENDING, DispatchStateV1.WAIT_RESULT} or any(
            w.command is record for w in self._pending + self._callback_work
        ):
            raise RuntimeError("settle transport work before applying reconciliation evidence")
        if self._resolution_verifier is None or self._resolution_verifier(evidence) is not True:
            raise RuntimeError("authoritative durable reconciliation evidence is required")
        record.reconciliation_reference = evidence.evidence_sha256
        record.integrity_unknown = False
        record.reconciled_outcome = evidence.outcome
        record.state, record.reason = DispatchStateV1.RESOLVED, "externally-reconciled"
        self._refresh(record)

    def _publish(self, work: _Pending) -> bool:
        # Reserve the Python association BEFORE native publication. No growing
        # ticket dict or allocation is needed after try_submit returns a ticket.
        if len(self._pending) >= self.journal.channel.config.inflight:
            return False
        work.published_ns = self._clock()
        self._pending.append(work)
        if self.journal.trace is not None:
            self.journal.trace.owner.record("submit_begin_" + work.kind, work.command.command.command_id)
        try:
            ticket = self.journal.try_submit(work.journal, (work.entry,))
        except AsyncJournalFailure:
            self._pending.pop()
            self.close_admission("journal-failed")
            work.command.state = DispatchStateV1.RECONCILE
            work.command.reason = "journal-failed"
            self._refresh(work.command)
            return False
        except BaseException:
            self._pending.pop()
            raise
        if ticket is None:
            self._pending.pop()
            return False
        work.ticket = ticket
        if self.journal.trace is not None:
            self.journal.trace.owner.record("published_" + work.kind, work.command.command.command_id, ticket)
        return True

    def _work(self, record: _OwnedCommand, kind: str) -> _Pending:
        command = record.command
        return _Pending(
            self.config.command_journal,
            kind,
            JournalEntryV1(kind, command.command_id, command.correlation_id, command.payload_hash),
            record,
        )

    def _on_completion(self, completion: JournalCompletion) -> None:
        self._check_owner()
        work = next((w for w in self._pending if w.ticket == completion.ticket), None)
        if work is None:
            self._metrics["ignored_completions"] += 1
            return
        if (
            completion.generation != self.journal.channel.config.generation
            or completion.journal != work.journal
        ):
            self.close_admission("completion-identity")
            work.command.state = DispatchStateV1.RECONCILE
            work.command.reason = "completion-identity"
            self._refresh(work.command)
            return
        self._pending.remove(work)
        self._metrics["max_journal_wait_ns"] = max(
            self._metrics["max_journal_wait_ns"], self._clock() - work.published_ns
        )
        record = work.command
        if completion.outcome != 0:
            self.close_admission("journal-outcome")
            record.state, record.reason = DispatchStateV1.RECONCILE, "journal-outcome"
            self._refresh(record)
            return
        if (
            completion.first_lsn != completion.last_lsn
            or completion.first_lsn <= self._last_lsn[work.journal]
        ):
            self.close_admission("completion-lsn")
            record.state, record.reason = DispatchStateV1.RECONCILE, "completion-lsn"
            self._refresh(record)
            return
        self._last_lsn[work.journal] = completion.last_lsn
        if work.callback is not None:
            self._metrics["durable_callbacks"] += 1
            record.terminal = record.terminal or work.callback.terminal
        elif work.kind == "CALL_STARTED":
            if record.state is DispatchStateV1.WAIT_CALL_STARTED:
                record.state = DispatchStateV1.READY_NATIVE
        elif record.state is DispatchStateV1.WAIT_RESULT:
            record.state = {
                "NATIVE_ACCEPTED": DispatchStateV1.ACCEPTED,
                "LOCAL_SEND_REJECTED": DispatchStateV1.REJECTED,
                "SUBMIT_UNKNOWN": DispatchStateV1.RECONCILE,
            }[work.kind]
            if record.state is DispatchStateV1.REJECTED:
                record.integrity_unknown = False
        self._refresh(record)

    def _collect_callbacks(self) -> None:
        if self._callbacks.gap_detected():
            self.close_admission("callback-gap")
        for _ in range(self.config.callback_budget):
            # Includes callbacks already published but not yet acknowledged.
            if (
                len(self._callback_work) + sum(w.callback is not None for w in self._pending)
                >= self.config.callback_capacity
            ):
                break
            callback = self._callbacks.pop()
            if callback is None:
                break
            if (
                type(callback) is not CallbackFactV1
                or (callback.account_id, callback.venue_id, callback.session_id, callback.epoch)
                != (
                    self.config.account_id,
                    self.config.venue_id,
                    self.config.session_id,
                    self.config.epoch,
                )
                or callback.producer_id not in self._sequences
            ):
                self.close_admission("callback-identity")
                continue
            record = self._commands.get(callback.command_id)
            if (
                record is None
                or not record.entered
                or (record.native_id is not None and record.native_id != callback.native_id)
            ):
                self.close_admission("callback-command")
                continue
            if self.journal.trace is not None:
                self.journal.trace.owner.record("callback_collected", callback.command_id, value=callback.ring_enqueue_ns)
            previous = self._sequences[callback.producer_id]
            if callback.sequence <= previous:
                self._metrics["duplicate_callbacks"] += 1
                continue
            if callback.sequence != previous + 1:
                self.close_admission("callback-sequence-gap")
            self._sequences[callback.producer_id] = callback.sequence
            self._metrics["max_callback_age_ns"] = max(
                self._metrics["max_callback_age_ns"],
                max(0, self._clock() - callback.ring_enqueue_ns),
            )
            self._callback_work.append(
                _Pending(
                    self.config.event_journal,
                    "NATIVE_CALLBACK",
                    JournalEntryV1(
                        "NATIVE_CALLBACK",
                        callback.command_id,
                        record.command.correlation_id,
                        callback.payload_hash,
                    ),
                    record,
                    callback,
                )
            )

    def _allowed(self, record: _OwnedCommand) -> bool:
        if self._closed_reason is not None or self._callbacks.gap_detected():
            return False
        authority = self._authority(record.command)
        return (
            type(authority) is ExecutionAuthorityV1
            and (authority.account_id, authority.epoch)
            == (self.config.account_id, self.config.epoch)
            and all(
                value is True
                for value in (
                    authority.fence_held,
                    authority.armed,
                    authority.kill_switch_clear,
                    authority.reservation_valid,
                )
            )
            and self._clock() < record.command.deadline_ns
        )

    def _execute(self, record: _OwnedCommand) -> None:
        try:
            allowed = self._allowed(record)
        except Exception:
            allowed = False
            self.close_admission("authority-unavailable")
        if not allowed:
            record.state, record.reason = DispatchStateV1.NOT_EXECUTED, "authority-or-deadline"
            self._refresh(record)
            return
        target_id = None
        if record.command.target_command_id is not None:
            target = self._commands[record.command.target_command_id]
            if target.state is not DispatchStateV1.ACCEPTED or target.terminal:
                record.state, record.reason = DispatchStateV1.NOT_EXECUTED, "cancel-target-invalid"
                self._refresh(record)
                return
            target_id = target.native_id
        # Mark the one-way boundary before calling external code. Even an
        # exception or early callback cannot put this command back in READY.
        record.entered, record.state = True, DispatchStateV1.RESULT_PENDING
        self._refresh(record)
        self._metrics["native_calls"] += 1
        started = self._clock()
        if self.journal.trace is not None:
            self.journal.trace.owner.record("native_begin", record.command.command_id)
        try:
            outcome = self._native._invoke(record.command, target_id)
            if type(outcome) is not NativeOutcomeV1 or type(outcome.unknown) is not bool:
                raise ValueError("invalid native outcome")
            if outcome.unknown:
                record.result_kind, record.reason = "SUBMIT_UNKNOWN", "native-unknown"
            elif type(outcome.native_id) is not int or not 0 <= outcome.native_id < 2**64:
                raise ValueError("invalid native ID")
            elif outcome.native_id == 0:
                if type(outcome.error_code) is not int:
                    raise ValueError("missing native rejection code")
                record.result_kind = "LOCAL_SEND_REJECTED"
            else:
                native_key = (record.command.target_command_id is not None, outcome.native_id)
                if native_key in self._native_index:
                    raise ValueError("native identity is already assigned to another command")
                self._native_index.add(native_key)
                record.native_id, record.result_kind = outcome.native_id, "NATIVE_ACCEPTED"
        except BaseException as exc:
            record.result_kind, record.reason = "SUBMIT_UNKNOWN", type(exc).__name__[:128]
            self.close_admission("native-unknown")
        finally:
            if self.journal.trace is not None:
                self.journal.trace.owner.record("native_end", record.command.command_id)
            self._metrics["max_native_ns"] = max(
                self._metrics["max_native_ns"], self._clock() - started
            )
        if record.result_kind == "SUBMIT_UNKNOWN":
            self.close_admission("native-unknown")

    def tick(self) -> None:
        self._check_owner()
        if self._shutdown_complete:
            raise RuntimeError("owner has finished shutdown")
        if self._in_tick:
            raise RuntimeError("owner tick is not reentrant")
        self._in_tick = True
        try:
            self._tick()
        except BaseException:
            self.close_admission("owner-failure")
            raise
        finally:
            self._in_tick = False

    def close(self, *, timeout_seconds: float = 2.0) -> None:
        """Disarm, settle owned work and join; never close caller-owned sinks.

        Timeout retains the owner, payloads, writer and file leases. The caller
        must quiesce the SDK/session before releasing its execution fence.
        """
        self._check_owner()
        self.journal._validate_timeout(timeout_seconds)
        if self._in_tick:
            raise RuntimeError("cannot close the owner from native execution")
        if self._shutdown_complete:
            return
        self.close_admission("shutdown")
        self._callbacks.stop_accepting()
        deadline = monotonic() + timeout_seconds
        active_states = {
            DispatchStateV1.QUEUED,
            DispatchStateV1.WAIT_CALL_STARTED,
            DispatchStateV1.READY_NATIVE,
            DispatchStateV1.RESULT_PENDING,
            DispatchStateV1.WAIT_RESULT,
        }
        while True:
            if (
                not self._pending
                and not self._callback_work
                and self._callbacks.depth == 0
                and not any(self._state_masks[state] for state in active_states)
            ):
                break
            if monotonic() >= deadline:
                raise AsyncJournalCloseTimeout("owner drain timed out; retain leases and retry")
            self.tick()
            if self.journal.health()["failed"]:
                # A fenced writer can settle already-published work but cannot
                # accept unpublished callbacks. Preserve their business state
                # as unresolved, without claiming callback durability.
                for work in self._callback_work:
                    work.command.state, work.command.reason = (
                        DispatchStateV1.RECONCILE,
                        "callback-not-durable",
                    )
                    self._refresh(work.command)
                self._callback_work.clear()
            sleep(min(0.001, max(0, deadline - monotonic())))
        self.journal.close(
            timeout_seconds=max(0, deadline - monotonic()), handler=self._on_completion
        )
        self._shutdown_complete = True

    def _tick(self) -> None:
        started = self._clock()
        journal_health = self.journal.health()
        if journal_health["failed"]:
            self.close_admission("journal-failed")
        if journal_health["closing"]:
            self.close_admission("journal-closing")
        self.journal.drain_completions(self._on_completion, limit=self.config.completion_budget)
        self._collect_callbacks()
        # Rotating publication priority is required even at I=1. Merely having
        # per-lane budgets can otherwise let callbacks fill every free slot.
        publication_lanes = ("callback", "result", "cancel", "new")
        offset = self._metrics["rounds"] % len(publication_lanes)
        for lane in publication_lanes[offset:] + publication_lanes[:offset]:
            self._publish_lane(lane)
        # Alternate the first native lane each round. A slow SDK invocation may
        # exhaust this round's time budget; it must not starve the other lane
        # on every subsequent round. SDK calls themselves cannot be preempted.
        execution_lanes = ((True, self.config.cancel_budget), (False, self.config.new_order_budget))
        if self._metrics["rounds"] % 2:
            execution_lanes = tuple(reversed(execution_lanes))
        for cancel, budget in execution_lanes:
            processed = 0
            for record in self._ready_records(DispatchStateV1.READY_NATIVE, cancel):
                if processed >= budget or self._clock() - started >= self.config.round_budget_ns:
                    break
                self._execute(record)
                processed += 1
        elapsed = self._clock() - started
        self._metrics["rounds"] += 1
        self._metrics["max_round_ns"] = max(self._metrics["max_round_ns"], elapsed)
        self._metrics["budget_overruns"] += elapsed > self.config.round_budget_ns

    def _publish_lane(self, lane: str) -> None:
        if lane == "callback":
            for work in tuple(self._callback_work[: self.config.callback_budget]):
                if not self._publish(work):
                    break
                self._callback_work.remove(work)
            return
        limit = {
            "result": self.config.result_budget,
            "cancel": self.config.cancel_budget,
            "new": self.config.new_order_budget,
        }[lane]
        count = 0
        state = DispatchStateV1.RESULT_PENDING if lane == "result" else DispatchStateV1.QUEUED
        for record in self._ready_records(state, None if lane == "result" else lane == "cancel"):
            if lane == "result":
                assert record.result_kind is not None
                if self._publish(self._work(record, record.result_kind)):
                    record.state = DispatchStateV1.WAIT_RESULT
            else:
                self._metrics["max_queue_age_ns"] = max(
                    self._metrics["max_queue_age_ns"], self._clock() - record.admitted_ns
                )
                if self._closed_reason is not None or self._clock() >= record.command.deadline_ns:
                    record.state, record.reason = DispatchStateV1.NOT_EXECUTED, "closed-or-expired"
                elif self._publish(self._work(record, "CALL_STARTED")):
                    record.state = DispatchStateV1.WAIT_CALL_STARTED
            self._refresh(record)
            count += 1
            if count == limit:
                break
