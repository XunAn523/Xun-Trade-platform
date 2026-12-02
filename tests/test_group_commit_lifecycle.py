from concurrent.futures import ThreadPoolExecutor
from threading import Event, current_thread
from time import perf_counter_ns

import emt_gateway.journal as module
import pytest
from emt_gateway.journal import (
    FileJournal,
    GroupCommitJournal,
    InMemoryJournal,
    JournalAppend,
    JournalCapacityError,
    JournalFailure,
    JournalWaitTimeout,
    JournalWriteFailure,
)

from test_group_commit_capacity import PausedSink, entry


@pytest.mark.parametrize("direct", [False, True])
def test_wait_timeout_keeps_credit_until_real_completion(direct):
    sink = PausedSink()
    journal = GroupCommitJournal(sink, direct_when_idle=direct, max_inflight_requests=1)
    try:
        with pytest.raises(JournalWaitTimeout) as error:
            journal.append_batch((entry(),), timeout_seconds=0.01)
        assert error.value.request_id == 1 and error.value.outcome == "unknown"
        assert sink.entered.wait(5)
        assert journal.capacity.requests == 1
        with pytest.raises(JournalCapacityError):
            journal.append_batch((entry(1),))
    finally:
        sink.release.set()
        journal.close()
    assert len(sink.records()) == sink.calls == 1
    assert journal.capacity.requests == journal.capacity.records == journal.capacity.bytes == 0


@pytest.mark.parametrize("direct", [False, True])
def test_close_timeout_is_not_success_and_can_be_retried(direct):
    sink = PausedSink()
    journal = GroupCommitJournal(sink, direct_when_idle=direct)
    with ThreadPoolExecutor(1) as pool:
        result = pool.submit(journal.append_batch, (entry(),))
        try:
            assert sink.entered.wait(5)
            for _ in range(2):
                with pytest.raises(JournalFailure, match="did not stop"):
                    journal.close(timeout_seconds=0.001)
            assert journal.lifecycle["admission_closed"]
            assert journal.capacity.requests == 1
            with pytest.raises(JournalFailure, match="closed"):
                journal.append_batch((entry(1),))
        finally:
            sink.release.set()
            assert len(result.result(5)) == 1
            journal.close(timeout_seconds=2)
    assert not journal.lifecycle["worker_alive"]
    assert not journal.lifecycle["direct_inflight"]
    assert journal.capacity.bytes == 0


@pytest.mark.parametrize(
    "mode",
    ["partial", "exception", "incomplete", "base_exception", "missing_record", "wrong_identity"],
)
def test_first_batch_failure_settles_all_admitted_records_and_fences(mode):
    class Broken(InMemoryJournal):
        def append_batch(self, entries):
            if mode == "partial":
                super().append_batch(entries[:1])
            if mode == "incomplete":
                return ()
            if mode == "missing_record":
                return (None,) * len(entries)
            if mode == "wrong_identity":
                return InMemoryJournal().append_batch((entry(999),))
            if mode == "base_exception":
                raise SystemExit("injected writer exit")
            raise OSError("injected write error")

    sink = Broken()
    journal = GroupCommitJournal(sink, max_batch_size=1)
    try:
        with pytest.raises(JournalWriteFailure) as error:
            journal.append_batch((entry(1), entry(2), entry(3)), timeout_seconds=2)
        assert error.value.outcome == "unknown"
        assert len(sink.records()) == (1 if mode == "partial" else 0)
        assert journal.capacity.requests == journal.capacity.records == journal.capacity.bytes == 0
        assert journal.lifecycle["writer_failed"]
        with pytest.raises(JournalFailure, match="worker failed"):
            journal.append_batch((entry(4),))
    finally:
        journal.close()


def test_failure_before_delegate_is_provably_not_written(monkeypatch):
    sink = InMemoryJournal()
    journal = GroupCommitJournal(sink)

    def fail():
        raise RuntimeError("injected batch selection failure")

    monkeypatch.setattr(journal, "_take_batch_locked", fail)
    try:
        with pytest.raises(JournalWriteFailure) as error:
            journal.append_batch((entry(),), timeout_seconds=2)
        assert error.value.outcome == "not_written"
        assert sink.records() == ()
        assert journal.capacity.records == 0
    finally:
        journal.close()


def test_fsync_failure_has_no_durability_claim_but_recovery_keeps_valid_prefix(
    tmp_path, monkeypatch
):
    path = tmp_path / "failed.emtj"
    file = FileJournal(path)
    journal = GroupCommitJournal(file)
    original = module.os.fsync

    def fail(fd):
        raise OSError("injected fsync failure")

    try:
        monkeypatch.setattr(module.os, "fsync", fail)
        with pytest.raises(JournalWriteFailure) as error:
            journal.append_batch((entry(),), timeout_seconds=10)
        assert error.value.outcome == "unknown"
        assert file.records() == ()
    finally:
        journal.close(timeout_seconds=10)
        monkeypatch.setattr(module.os, "fsync", original)
        file.close()
    with FileJournal(path) as recovered:
        assert [r.command_id for r in recovered.records()] == ["command-0"]


def test_partial_file_write_recovers_only_the_verified_prefix(tmp_path, monkeypatch):
    path = tmp_path / "partial.emtj"
    file = FileJournal(path)
    journal = GroupCommitJournal(file)
    original = file._write_all_locked
    first_size = file.frame_size(entry(1))

    def partial(payload):
        original(payload[: first_size + 7])
        raise OSError("injected partial second frame")

    monkeypatch.setattr(file, "_write_all_locked", partial)
    try:
        with pytest.raises(JournalWriteFailure) as error:
            journal.append_batch((entry(1), entry(2)), timeout_seconds=2)
        assert error.value.outcome == "unknown"
        assert file.records() == ()
    finally:
        journal.close()
        file.close()
    with FileJournal(path) as recovered:
        assert [r.command_id for r in recovered.records()] == ["command-1"]
    assert path.stat().st_size == first_size


def test_close_timeout_retains_the_real_file_lease(tmp_path):
    path = tmp_path / "owned.emtj"
    entered, release = Event(), Event()
    file = FileJournal(path)

    class Sink:
        def append_batch(self, entries):
            entered.set()
            assert release.wait(5)
            return file.append_batch(entries)

    journal = GroupCommitJournal(Sink())
    with ThreadPoolExecutor(1) as pool:
        result = pool.submit(journal.append_batch, (entry(),))
        try:
            assert entered.wait(5)
            with pytest.raises(JournalFailure, match="did not stop"):
                journal.close(timeout_seconds=0.001)
            with pytest.raises(JournalFailure):
                FileJournal(path)
        finally:
            release.set()
            assert len(result.result(5)) == 1
            journal.close()
            file.close()
    with FileJournal(path) as recovered:
        assert len(recovered.records()) == 1


def test_direct_failure_is_unknown_and_fences_future_requests():
    class Broken:
        def append_batch(self, entries):
            raise OSError("injected direct write failure")

    journal = GroupCommitJournal(Broken(), direct_when_idle=True)
    try:
        with pytest.raises(JournalWriteFailure) as error:
            journal.append_batch((entry(),))
        assert error.value.outcome == "unknown"
        assert journal.lifecycle["writer_failed"]
        with pytest.raises(JournalFailure, match="worker failed"):
            journal.append_batch((entry(1),))
    finally:
        journal.close()
    assert journal.capacity.bytes == 0


def test_byte_limit_splits_flushes_without_dropping_records():
    batches = []

    class Sink(InMemoryJournal):
        def append_batch(self, entries):
            batches.append(tuple(entries))
            return super().append_batch(entries)

    journal = GroupCommitJournal(Sink(), max_batch_size=64, max_batch_bytes=210)
    try:
        records = journal.append_batch(tuple(entry(i) for i in range(9)))
        assert len(records) == 9
        assert all(sum(journal._entry_bytes(e) for e in batch) <= 210 for batch in batches)
        assert len(batches) >= 5
    finally:
        journal.close()


@pytest.mark.parametrize("slots", [1, 8])
def test_priority_cannot_starve_ordinary_or_overtake_same_command(slots):
    sink = InMemoryJournal()
    journal = GroupCommitJournal(
        sink, max_batch_size=slots, max_batch_bytes=210, priority_kinds=("CALL_STARTED",)
    )
    normal = JournalAppend("NATIVE_ACCEPTED", "same", "first", "a" * 64)
    late = JournalAppend("CALL_STARTED", "same", "second", "a" * 64)
    try:
        journal.append_batch((normal, late, *(entry(i) for i in range(20))))
        records = sink.records()
        assert next(r.lsn for r in records if r.correlation_id == "first") <= (
            1 if slots == 1 else 2
        )
        assert next(r.lsn for r in records if r.correlation_id == "first") < next(
            r.lsn for r in records if r.correlation_id == "second"
        )
        assert len(records) == 22
    finally:
        journal.close()


def test_oldest_admission_deadline_is_not_restarted_after_slow_flush(monkeypatch):
    sink = PausedSink()
    journal = GroupCommitJournal(sink, max_wait_seconds=0.01)
    with ThreadPoolExecutor(2) as pool:
        first = pool.submit(journal.append_batch, (entry(),))
        try:
            assert sink.entered.wait(5)
            second = pool.submit(journal.append_batch, (entry(1),))
            # Use the real published request, then age its admission timestamp.
            with journal._condition:
                assert journal._condition.wait_for(lambda: bool(journal._pending), 2)
                journal._pending[0].reservation.admitted_ns = perf_counter_ns() - 1_000_000_000

            def unexpected_sleep(_):
                raise AssertionError("an already expired batch restarted its collection window")

            monkeypatch.setattr(module, "sleep", unexpected_sleep)
            original_wait = journal._condition.wait

            def checked_wait(timeout=None):
                if current_thread() is journal._worker and timeout is not None:
                    raise AssertionError("expired oldest admission must not start another wait")
                return original_wait(timeout)

            monkeypatch.setattr(journal._condition, "wait", checked_wait)
        finally:
            sink.release.set()
        assert len(first.result(5)) == len(second.result(5)) == 1
        journal.close()


@pytest.mark.parametrize("timeout", [-1, float("nan"), float("inf"), True, "1", 3601, 2**1024])
def test_invalid_wait_deadlines_do_not_publish(timeout):
    sink = InMemoryJournal()
    journal = GroupCommitJournal(sink)
    try:
        with pytest.raises(ValueError):
            journal.append_batch((entry(),), timeout_seconds=timeout)
        with pytest.raises(ValueError):
            journal.close(timeout_seconds=timeout)
        assert sink.records() == ()
    finally:
        journal.close()
