import json
import os
import subprocess
import sys
from dataclasses import replace
from pathlib import Path

import pytest
from emt_gateway.journal import FileJournal, JournalFailure
from tests.test_async_journal_dispatch import harness
from xuanling_tradecore.compatibility.async_file_gateway_v1 import (
    FileGatewayCallbacksV1,
    compose_async_file_gateway_v1,
)
from xuanling_tradecore.compatibility.async_file_recovery_v1 import recover_async_file_commands_v1
from xuanling_tradecore.compatibility.file_journal_sink import FileJournalSink
from xuanling_tradecore.domain import TradingDayEpoch
from xuanling_tradecore.ems.journal_dispatch_v1 import DispatchStateV1, JournalDispatchConfigV1
from xuanling_tradecore.oms import (
    Reservation,
    ReservationBook,
    ReservationRequirement,
    ReservationStatus,
)
from xuanling_tradecore.persistence.async_journal_v1 import AsyncJournalV1
from xuanling_tradecore.persistence.reconciliation_v1 import ReconciliationResolutionV1

CRASH_PROGRAM = r"""
import os, sys
from pathlib import Path
from time import sleep, perf_counter
from tests.test_async_journal_dispatch import Harness, State
root, point = Path(sys.argv[1]), sys.argv[2]
h = Harness(root)
effects = root / "sdk-effects.txt"
def side_effect(command_id):
    with effects.open("ab", buffering=0) as stream:
        stream.write((command_id+"\n").encode())
        os.fsync(stream.fileno())
    if command_id == "c1" and point == "sdk_entered":
        os._exit(77)
h.native.before_return = side_effect
assert h.owner.admit(h.command("prior"))
h.until(lambda: h.state("prior") is State.ACCEPTED)
assert h.owner.admit(h.command("c1"))
if point == "before_publish": os._exit(77)
if point == "after_publish":
    h.command_sink.release.clear()
    h.owner.tick()
    os._exit(77)
if point == "partial_write":
    file = h.command_sink.sink._file
    def partial(payload):
        file._file.write(payload[:len(payload)//2])
        os.fsync(file._file.fileno())
        os._exit(77)
    file._write_all_locked = partial
if point == "after_fsync":
    original = h.command_sink.write
    def synced(entries):
        receipt = original(entries)
        if entries[0].command_id == "c1": os._exit(77)
        return receipt
    h.command_sink.write = synced
h.owner.tick()
if point == "completion_unconsumed":
    deadline = perf_counter()+10
    while h.journal.channel.peek() is None:
        assert perf_counter()<deadline
        sleep(.001)
    os._exit(77)
deadline = perf_counter()+10
while True:
    assert perf_counter()<deadline
    h.owner.tick()
    if point == "after_return" and h.owner.snapshot("c1").entered_native:
        os._exit(77)
    sleep(.001)
"""


@pytest.mark.parametrize(
    "point,frames,effects",
    [
        ("before_publish", 2, 1),
        ("after_publish", 2, 1),
        ("partial_write", 2, 1),
        ("after_fsync", 3, 1),
        ("completion_unconsumed", 3, 1),
        ("sdk_entered", 3, 2),
        ("after_return", 3, 2),
    ],
)
def test_crash_boundary_recovers_valid_prefix_without_resending(tmp_path, point, frames, effects):
    result = subprocess.run(
        [sys.executable, "-c", CRASH_PROGRAM, str(tmp_path), point],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 77, result.stderr
    path = tmp_path / "command.emtj"
    size_before = path.stat().st_size
    plan = recover_async_file_commands_v1(path)
    assert len(plan) == (1 if frames == 2 else 2)
    assert all(command.disposition == "reconcile" for command in plan)
    assert recover_async_file_commands_v1(path) == plan
    with FileJournal(path) as old_reader:
        records = old_reader.records()
        assert len(records) == frames
        assert [r.kind for r in records[:2]] == ["CALL_STARTED", "NATIVE_ACCEPTED"]
    effect_lines = (tmp_path / "sdk-effects.txt").read_text().splitlines()
    assert len(effect_lines) == effects and len(set(effect_lines)) == effects
    evidence = {
        "point": point,
        "exit_code": result.returncode,
        "frames": frames,
        "sdk_effects": effect_lines,
        "recovery": [c.__dict__ for c in plan],
        "bytes_before": size_before,
        "bytes_after": path.stat().st_size,
        "old_reader_kinds": [r.kind for r in records],
    }
    if output := os.environ.get("XUNTRADE_FAULT_EVIDENCE"):
        destination = Path(output)
        destination.mkdir(parents=True, exist_ok=True)
        (destination / f"{point}.json").write_text(
            json.dumps(evidence, indent=2) + "\n", encoding="utf-8"
        )


def append(journal, kind, identity="c1", payload="a" * 64):
    return journal.append(
        kind=kind, command_id=identity, correlation_id="trace-" + identity, payload_hash=payload
    )


@pytest.mark.parametrize(
    "kinds,disposition",
    [
        (["COMMAND_PREPARED"], "not_sent"),
        (["CALL_STARTED"], "reconcile"),
        (["CALL_STARTED", "NATIVE_ACCEPTED"], "reconcile"),
        (["CALL_STARTED", "LOCAL_SEND_REJECTED"], "not_sent"),
        (["CALL_STARTED", "SUBMIT_UNKNOWN"], "reconcile"),
    ],
)
def test_recovery_classification_never_creates_a_send_queue(tmp_path, kinds, disposition):
    path = tmp_path / "command.emtj"
    with FileJournal(path) as file:
        for kind in kinds:
            append(file, kind)
    assert recover_async_file_commands_v1(path)[0].disposition == disposition


@pytest.mark.parametrize(
    "kinds",
    [
        ["NATIVE_ACCEPTED"],
        ["CALL_STARTED", "CALL_STARTED"],
        ["COMMAND_PREPARED", "NATIVE_ACCEPTED"],
        ["CALL_STARTED", "NATIVE_ACCEPTED", "LOCAL_SEND_REJECTED"],
        ["CALL_STARTED", "SUBMIT_UNKNOWN", "LOCAL_SEND_REJECTED"],
    ],
)
def test_invalid_recovery_transition_cannot_become_not_sent(tmp_path, kinds):
    path = tmp_path / "command.emtj"
    with FileJournal(path) as file:
        for kind in kinds:
            append(file, kind)
    with pytest.raises(JournalFailure):
        recover_async_file_commands_v1(path)


def test_recovery_budgets_never_drop_old_unresolved_records(tmp_path):
    path = tmp_path / "command.emtj"
    with FileJournal(path) as file:
        append(file, "CALL_STARTED", "first")
        append(file, "CALL_STARTED", "second")
    original = path.read_bytes()
    for options in ({"maximum_commands": 1}, {"maximum_records": 1}, {"maximum_bytes": 1}):
        with pytest.raises(JournalFailure):
            recover_async_file_commands_v1(path, **options)
        assert path.read_bytes() == original


def test_nonempty_or_unknown_journal_cannot_start_an_empty_owner(tmp_path):
    path = tmp_path / "command.emtj"
    with FileJournal(path) as file:
        append(file, "CALL_STARTED")
    with FileJournalSink(path) as commands, FileJournalSink(tmp_path / "event.emtj") as events:
        journal = AsyncJournalV1({1: commands, 2: events})
        assert journal.wait_ready(5)
        try:
            with pytest.raises(RuntimeError, match="controlled recovery"):
                compose_async_file_gateway_v1(
                    config=JournalDispatchConfigV1("account", "EMT", "session"),
                    journal=journal,
                    native=None,
                    callbacks=FileGatewayCallbacksV1(),
                    authority=lambda command: None,
                    enabled=True,
                )
        finally:
            journal.close(timeout_seconds=5)


def test_reconciliation_reserves_capacity_and_does_not_release_oms_money(tmp_path):
    book = ReservationBook()
    requirement = ReservationRequirement("TEST", cash_minor=1000)
    original = Reservation(
        "reservation",
        "c1",
        "account",
        TradingDayEpoch("2026-12-02"),
        "risk",
        "decision",
        requirement,
        requirement,
        ReservationStatus.ACTIVE,
        0,
        1,
    )
    book.create(original)
    verified = []

    def verify(evidence):
        verified.append(evidence.evidence_sha256)
        return evidence.evidence_sha256 == "e" * 64

    with harness(
        tmp_path,
        new_order_capacity=4,
        cancel_capacity=1,
        maximum_unresolved=2,
        resolution_verifier=verify,
    ) as h:
        h.native.raise_error = True
        assert h.owner.admit(h.command())
        assert not h.owner.admit(h.command("c2"))  # future unknown slot reserved BEFORE send
        h.until(lambda: h.state() is DispatchStateV1.RECONCILE)
        assert h.journal.health()["inflight"] == 0
        assert h.owner.health()["reconciliation_slots_used"] == 1
        assert len(h.owner.pending_reconciliation()) == 1
        assert book.reservation_for("c1") == original
        evidence = ReconciliationResolutionV1("c1", "account", 1, "a" * 64, "terminal", "e" * 64)
        with pytest.raises(ValueError):
            h.owner.resolve(replace(evidence, account_id="foreign"))
        with pytest.raises(RuntimeError):
            h.owner.resolve(replace(evidence, evidence_sha256="f" * 64))
        h.owner.resolve(evidence)
        h.owner.resolve(evidence)
        assert h.owner.health()["reconciliation_slots_used"] == 0
        assert not h.owner.pending_reconciliation()
        assert (
            book.reservation_for("c1") == original
        )  # only a committed OMS release may change money
        assert not h.owner.admit(h.command("c2"))  # reconciliation does not rearm the account
        assert len(h.native.calls) == 1 and verified == ["f" * 64, "e" * 64]


def test_unverified_resolution_is_rejected_and_writer_retains_no_history(tmp_path):
    with harness(tmp_path) as h:
        h.native.raise_error = True
        assert h.owner.admit(h.command())
        h.until(lambda: h.state() is DispatchStateV1.RECONCILE)
        with pytest.raises(RuntimeError, match="evidence"):
            h.owner.resolve(
                ReconciliationResolutionV1("c1", "account", 1, "a" * 64, "terminal", "e" * 64)
            )
        assert h.command_sink.sink._file.record_count == 2
        assert h.command_sink.sink._file.records() == ()
