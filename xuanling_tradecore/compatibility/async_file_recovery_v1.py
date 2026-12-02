"""Bounded, conservative recovery of the explicit FileJournal composition."""

from pathlib import Path

from emt_gateway.journal import FileJournal, JournalFailure

from xuanling_tradecore.persistence.reconciliation_v1 import RecoveredFileCommandV1


def recover_async_file_commands_v1(
    path: Path,
    *,
    maximum_commands: int = 144,
    maximum_records: int = 8192,
    maximum_bytes: int = 64 * 1024 * 1024,
) -> tuple[RecoveredFileCommandV1, ...]:
    """Read a valid prefix under the file lease; never reconstruct a send queue.

    Even NATIVE_ACCEPTED needs reconciliation after restart: the identity-only
    format does not restore the live SDK mapping or current order disposition.
    Exceeding a budget requires an explicit checkpoint/archive recovery path;
    taking only a recent tail would silently lose older unresolved commands.
    """
    if (
        type(maximum_commands) is not int
        or not 1 <= maximum_commands <= 8192
        or type(maximum_records) is not int
        or not 1 <= maximum_records <= 65536
    ):
        raise ValueError("invalid recovery record/command budget")
    with FileJournal(
        path, retained_records=maximum_records, max_recovery_bytes=maximum_bytes
    ) as journal:
        if journal.record_count > maximum_records:
            raise JournalFailure(
                "recovery record budget exceeded; no truncated recovery is allowed"
            )
        states = {}
        for record in journal.records():
            if record.kind not in {
                "COMMAND_PREPARED",
                "CALL_STARTED",
                "NATIVE_ACCEPTED",
                "LOCAL_SEND_REJECTED",
                "SUBMIT_UNKNOWN",
            }:
                raise JournalFailure("unexpected record kind in the command journal")
            if record.command_id is None:
                raise JournalFailure("command journal record has no command identity")
            previous = states.get(record.command_id)
            if previous is None:
                if len(states) >= maximum_commands:
                    raise JournalFailure("reconciliation command budget exceeded")
                if record.kind not in {"COMMAND_PREPARED", "CALL_STARTED"}:
                    raise JournalFailure("result has no preceding durable command identity")
            elif (record.correlation_id, record.payload_hash) != (
                previous.correlation_id,
                previous.payload_hash,
            ):
                raise JournalFailure("command identity changed within the journal")
            else:
                allowed = {
                    "COMMAND_PREPARED": {"COMMAND_PREPARED", "CALL_STARTED"},
                    "CALL_STARTED": {"NATIVE_ACCEPTED", "LOCAL_SEND_REJECTED", "SUBMIT_UNKNOWN"},
                    "NATIVE_ACCEPTED": {"SUBMIT_UNKNOWN"},
                    "LOCAL_SEND_REJECTED": {"SUBMIT_UNKNOWN"},
                    "SUBMIT_UNKNOWN": {"SUBMIT_UNKNOWN"},
                }
                if record.kind not in allowed[previous.kind]:
                    raise JournalFailure(
                        "duplicate or regressed command state; reconcile externally"
                    )
            states[record.command_id] = record
        return tuple(
            RecoveredFileCommandV1(
                command_id=record.command_id,
                correlation_id=record.correlation_id,
                payload_hash=record.payload_hash,
                last_kind=record.kind,
                last_lsn=record.lsn,
                disposition="not_sent"
                if record.kind in {"COMMAND_PREPARED", "LOCAL_SEND_REJECTED"}
                else "reconcile",
            )
            for record in states.values()
        )
