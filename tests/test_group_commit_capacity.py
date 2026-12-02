from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event, Lock, Thread, current_thread

import emt_gateway.journal as module
import pytest
from emt_gateway.journal import (
    GroupCommitJournal,
    InMemoryJournal,
    JournalAppend,
    JournalCapacityError,
)


def entry(index=0):
    return JournalAppend("CALL_STARTED", f"command-{index}", f"trace-{index}", "a" * 64)


class PausedSink(InMemoryJournal):
    def __init__(self):
        super().__init__()
        self.entered, self.release = Event(), Event()
        self.calls = 0
        self.active = 0
        self.peak_active = 0
        self.guard = Lock()

    def append_batch(self, entries):
        with self.guard:
            self.calls += 1
            self.active += 1
            self.peak_active = max(self.peak_active, self.active)
        self.entered.set()
        assert self.release.wait(5), "test sink was not released"
        try:
            return super().append_batch(entries)
        finally:
            with self.guard:
                self.active -= 1


@pytest.mark.parametrize(
    "option",
    [
        "max_inflight_requests",
        "max_inflight_records",
        "max_inflight_bytes",
        "max_record_bytes",
        "max_batch_size",
    ],
)
@pytest.mark.parametrize("value", [0, -1, True, 2**64, 1.5])
def test_invalid_limits_never_start_a_writer(option, value):
    with pytest.raises(ValueError):
        GroupCommitJournal(InMemoryJournal(), **{option: value})


@pytest.mark.parametrize(
    "options,entries",
    [
        ({"max_inflight_records": 1}, (entry(1), entry(2))),
        ({"max_inflight_bytes": 1}, (entry(),)),
        ({"max_record_bytes": 80}, (entry(),)),
    ],
)
def test_oversize_request_is_rejected_atomically(options, entries):
    sink = InMemoryJournal()
    journal = GroupCommitJournal(sink, **options)
    try:
        with pytest.raises(JournalCapacityError):
            journal.append_batch(entries)
        assert sink.records() == ()
        assert journal.capacity.requests == journal.capacity.records == journal.capacity.bytes == 0
    finally:
        journal.close()


def test_last_credit_has_exactly_one_winner_for_the_entire_batch():
    sink = PausedSink()
    journal = GroupCommitJournal(sink, max_inflight_requests=1, max_inflight_records=2)
    barrier = Barrier(9)
    rejected = Event()
    outcomes = []
    lock = Lock()

    def offer(index):
        barrier.wait(5)
        try:
            records = journal.append_batch((entry(index * 2), entry(index * 2 + 1)))
            value = ("completed", len(records))
        except JournalCapacityError:
            value = ("rejected", 0)
        with lock:
            outcomes.append(value)
            if len(outcomes) == 7:
                rejected.set()

    workers = [Thread(target=offer, args=(i,)) for i in range(8)]
    try:
        for worker in workers:
            worker.start()
        barrier.wait(5)
        assert sink.entered.wait(5) and rejected.wait(5)
        assert journal.capacity.requests == 1
        assert journal.capacity.records == 2
        assert journal.capacity.bytes > 0
    finally:
        sink.release.set()
        for worker in workers:
            worker.join(5)
            assert not worker.is_alive()
        journal.close()
    assert sorted(outcomes) == [("completed", 2)] + [("rejected", 0)] * 7
    assert len(sink.records()) == 2
    assert journal.capacity.requests == journal.capacity.records == journal.capacity.bytes == 0
    assert journal.capacity.peak_records == 2


@pytest.mark.parametrize("direct", [False, True])
def test_writing_and_direct_calls_share_capacity(direct):
    sink = PausedSink()
    journal = GroupCommitJournal(sink, direct_when_idle=direct, max_inflight_requests=1)
    with ThreadPoolExecutor(1) as pool:
        first = pool.submit(journal.append_batch, (entry(),))
        try:
            assert sink.entered.wait(5)
            with pytest.raises(JournalCapacityError):
                journal.append_batch((entry(1),))
            assert journal.capacity.requests == 1
        finally:
            sink.release.set()
            assert len(first.result(5)) == 1
            journal.close()
    assert sink.calls == 1
    assert journal.capacity.requests == 0


def test_completed_but_not_delivered_result_retains_capacity(monkeypatch):
    delivered, release = Event(), Event()

    class PausedDelivery(Event):
        def wait(self, timeout=None):
            result = super().wait(timeout)
            if current_thread().name == "paused-caller":
                delivered.set()
                assert release.wait(5)
            return result

    monkeypatch.setattr(module, "Event", PausedDelivery)
    journal = GroupCommitJournal(InMemoryJournal(), max_inflight_requests=1)
    worker = Thread(target=lambda: journal.append_batch((entry(),)), name="paused-caller")
    try:
        worker.start()
        assert delivered.wait(5)
        assert journal.capacity.requests == 1
        with pytest.raises(JournalCapacityError):
            journal.append_batch((entry(1),))
    finally:
        release.set()
        worker.join(5)
        journal.close()
    assert not worker.is_alive()
    assert journal.capacity.requests == 0


def test_pending_allocation_failure_releases_whole_reservation(monkeypatch):
    sink = InMemoryJournal()
    journal = GroupCommitJournal(sink)

    original = module._PendingAppend
    allocations = 0

    def fail(*args):
        nonlocal allocations
        allocations += 1
        if allocations == 2:
            raise MemoryError("injected descriptor allocation failure")
        return original(*args)

    monkeypatch.setattr(module, "_PendingAppend", fail)
    try:
        with pytest.raises(MemoryError):
            journal.append_batch((entry(), entry(1)))
        assert journal.capacity.requests == journal.capacity.records == journal.capacity.bytes == 0
        assert sink.records() == ()
        assert allocations == 2
    finally:
        journal.close()


def test_direct_and_worker_never_enter_delegate_concurrently():
    sink = PausedSink()
    journal = GroupCommitJournal(sink, direct_when_idle=True, max_wait_seconds=0)
    with ThreadPoolExecutor(2) as pool:
        first = pool.submit(journal.append_batch, (entry(),))
        try:
            assert sink.entered.wait(5)
            second = pool.submit(journal.append_batch, (entry(1), entry(2)))
        finally:
            sink.release.set()
        assert len(first.result(5)) == 1
        assert len(second.result(5)) == 2
        journal.close()
    assert sink.peak_active == 1
    assert journal.capacity.requests == journal.capacity.records == journal.capacity.bytes == 0


@pytest.mark.parametrize("dimension", ["records", "bytes"])
def test_other_dimensions_reject_even_with_request_slots_remaining(dimension):
    sink = PausedSink()
    sample = entry()
    encoded = (
        module._HEADER.size
        + module._COMMIT.size
        + sum(
            len(value.encode("utf-8"))
            for value in (sample.kind, sample.command_id, sample.correlation_id)
        )
    )
    options = (
        {"max_inflight_records": 1} if dimension == "records" else {"max_inflight_bytes": encoded}
    )
    journal = GroupCommitJournal(sink, max_inflight_requests=8, **options)
    with ThreadPoolExecutor(1) as pool:
        first = pool.submit(journal.append_batch, (sample,))
        try:
            assert sink.entered.wait(5)
            with pytest.raises(JournalCapacityError):
                journal.append_batch((entry(1),))
            assert journal.capacity.requests == 1
            assert journal.capacity.bytes == encoded
        finally:
            sink.release.set()
            first.result(5)
            journal.close()
    assert journal.capacity.bytes == 0


def test_byte_budget_counts_utf8_bytes_not_characters():
    sample = JournalAppend("回报", "账户", "跟踪", "a" * 64)
    journal = GroupCommitJournal(InMemoryJournal(), max_record_bytes=80)
    try:
        with pytest.raises(JournalCapacityError):
            journal.append_batch((sample,))
        assert journal.capacity.peak_requests == 0
    finally:
        journal.close()
