from threading import Barrier, Thread

import pytest
from emt_gateway._fastspi import NativeMpscRing
from emt_gateway.journal import FileJournal, JournalFailure
from tests.test_async_journal_dispatch import harness
from xuanling_tradecore.persistence.async_journal_v1 import AsyncJournalCloseTimeout
from xuanling_tradecore.runtime.lifecycle import (
    RuntimeLifecycleErrorV1,
    RuntimeLifecycleStateV1,
    RuntimeShutdownCoordinatorV1,
)


def test_drain_failure_retains_all_fences_and_retry_skips_completed_workers():
    calls, fail = [], [True]

    def pending(deadline):
        calls.append("pending")
        if fail[0]:
            raise TimeoutError("journal writer still owns the file")

    coordinator = RuntimeShutdownCoordinatorV1(
        stop_new_admissions=lambda reason: calls.append("admission"),
        drain_workers=(lambda deadline: calls.append("first"), pending),
        release_ownership_fences=(lambda: calls.append("fence"),),
    )
    coordinator.start_disarmed()
    with pytest.raises(RuntimeLifecycleErrorV1):
        coordinator.request_stop(reason="shutdown", deadline_monotonic_ns=1)
    assert calls == ["admission", "first", "pending"]
    assert coordinator.state is RuntimeLifecycleStateV1.FAILED_DISARMED
    fail[0] = False
    coordinator.request_stop(reason="retry", deadline_monotonic_ns=2)
    coordinator.request_stop(reason="idempotent", deadline_monotonic_ns=3)
    assert calls == ["admission", "first", "pending", "pending", "fence"]
    assert coordinator.state is RuntimeLifecycleStateV1.STOPPED_DISARMED


def test_fence_release_failure_does_not_repeat_completed_releases():
    calls, fail = [], [True]

    def release():
        calls.append("release-second")
        if fail[0]:
            raise OSError("release failed")

    coordinator = RuntimeShutdownCoordinatorV1(
        stop_new_admissions=lambda reason: calls.append("admission"),
        drain_workers=(lambda deadline: calls.append("drain"),),
        release_ownership_fences=(lambda: calls.append("release-first"), release),
    )
    coordinator.start_disarmed()
    with pytest.raises(RuntimeLifecycleErrorV1):
        coordinator.request_stop(reason="shutdown", deadline_monotonic_ns=1)
    fail[0] = False
    coordinator.request_stop(reason="retry", deadline_monotonic_ns=2)
    assert calls == ["admission", "drain", "release-first", "release-second", "release-second"]


def test_callback_native_close_linearizes_and_preserves_accepted_items():
    for _ in range(50):
        ring = NativeMpscRing(64)
        barrier = Barrier(3)
        accepted = []

        def produce(start):
            barrier.wait(5)
            for value in range(start, start + 32):
                if ring.try_push(value):
                    accepted.append(value)

        threads = [Thread(target=produce, args=(start,)) for start in (0, 32)]
        for thread in threads:
            thread.start()
        barrier.wait(5)
        ring.close()
        for thread in threads:
            thread.join(5)
            assert not thread.is_alive()
        drained = []
        while (value := ring.pop()) is not None:
            drained.append(value)
        assert sorted(drained) == sorted(accepted)
        assert not ring.try_push(65)
        with pytest.raises(RuntimeError, match="reinitialized"):
            ring.__init__(64)


def test_owner_timeout_retains_file_and_fence_then_shutdown_retry(tmp_path):
    with harness(tmp_path, blocked=True) as h:
        assert h.owner.admit(h.command())
        h.owner.tick()
        assert h.command_sink.entered.wait(5)
        released = []
        coordinator = RuntimeShutdownCoordinatorV1(
            stop_new_admissions=lambda reason: h.owner.close_admission(reason),
            drain_workers=(lambda deadline: h.owner.close(timeout_seconds=0.01),),
            release_ownership_fences=(lambda: released.append(True),),
        )
        coordinator.start_disarmed()
        with pytest.raises(RuntimeLifecycleErrorV1):
            coordinator.request_stop(reason="stop", deadline_monotonic_ns=1)
        assert not released and h.native.calls == []
        with pytest.raises(RuntimeError, match="active"):
            h.command_sink.sink.close()
        with pytest.raises(JournalFailure):
            FileJournal(h.command_sink.path)
        h.command_sink.release.set()
        # The second request uses a longer deadline without rearming anything.
        h.owner.close(timeout_seconds=5)
        coordinator.request_stop(reason="retry", deadline_monotonic_ns=2)
        assert released == [True] and h.native.calls == []
        assert h.journal.health()["inflight"] == 0
        assert h.journal.health()["writer_alive"] is False
        h.owner.close(timeout_seconds=0)


def test_owner_drain_settles_failed_unpublished_callbacks_and_retains_business_state(tmp_path):
    with harness(tmp_path, fail_at=2) as h:
        h.native.before_return = lambda identity: h.callbacks.enqueue(
            h.callback(identity, terminal=True)
        )
        assert h.owner.admit(h.command())
        h.until(lambda: h.journal.health()["failed"])
        h.owner.close(timeout_seconds=5)
        assert len(h.native.calls) == 1
        assert h.journal.health()["inflight"] == 0
        assert h.owner.health()["retained_commands"] == 1


def test_zero_deadline_does_not_report_success_for_active_writer(tmp_path):
    with harness(tmp_path, blocked=True) as h:
        assert h.owner.admit(h.command())
        h.owner.tick()
        assert h.command_sink.entered.wait(5)
        with pytest.raises(AsyncJournalCloseTimeout):
            h.owner.close(timeout_seconds=0)
        assert h.journal.health()["writer_alive"]


def test_old_reader_handoff_requires_join_and_explicit_sink_release(tmp_path):
    with harness(tmp_path) as h:
        assert h.owner.admit(h.command())
        h.until(lambda: h.state().value == "ACCEPTED")
        h.owner.close(timeout_seconds=5)
        assert h.journal.health()["writer_alive"] is False
        with pytest.raises(JournalFailure):
            FileJournal(h.command_sink.path)
        h.command_sink.sink.close()
        with FileJournal(h.command_sink.path) as old_version_reader:
            assert [row.kind for row in old_version_reader.records()] == [
                "CALL_STARTED",
                "NATIVE_ACCEPTED",
            ]
        assert len(h.native.calls) == 1
        assert h.owner.pending_reconciliation()[0].entered_native
