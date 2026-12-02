from contextlib import contextmanager
from dataclasses import replace
from threading import Event, Thread, get_ident
from time import perf_counter, perf_counter_ns, sleep

import pytest
from emt_gateway.journal import FileJournal
from xuanling_tradecore.compatibility.async_file_gateway_v1 import (
    FileGatewayCallbacksV1,
    compose_async_file_gateway_v1,
)
from xuanling_tradecore.compatibility.file_journal_sink import FileJournalSink
from xuanling_tradecore.ems.journal_dispatch_v1 import (
    CallbackFactV1,
    DispatchCommandV1,
    ExecutionAuthorityV1,
    JournalDispatchConfigV1,
)
from xuanling_tradecore.ems.journal_dispatch_v1 import (
    DispatchStateV1 as State,
)
from xuanling_tradecore.persistence.async_journal_v1 import AsyncJournalV1
from xuntrade_omsems.journal_channel import JournalChannelConfig


class GateSink:
    def __init__(self, path, *, blocked=False, fail_at=None):
        self.sink = FileJournalSink(path)
        self.path = path
        self.entered, self.release = Event(), Event()
        if not blocked:
            self.release.set()
        self.written = []
        self.fail_at = fail_at
        self.attempts = 0
        self.writer = None

    @property
    def initial_record_count(self):
        return self.sink.initial_record_count

    def bind_writer(self):
        self.writer = get_ident()
        self.sink.bind_writer()

    def write(self, entries):
        self.entered.set()
        assert self.release.wait(10)
        self.attempts += 1
        if self.attempts == self.fail_at:
            raise OSError("injected journal failure")
        receipt = self.sink.write(entries)
        self.written.extend(entries)
        return receipt

    def stop_writer(self):
        self.sink.stop_writer()


class FakeNative:
    def __init__(self):
        self.calls = []
        self.before_return = None
        self.result = 101
        self.raise_error = False
        self.error_lookup_fails = False

    def insert_order(self, *, command_id, client_order_id):
        self.calls.append((command_id, "order", get_ident()))
        if self.before_return:
            self.before_return(command_id)
        if self.raise_error:
            raise OSError("native outcome unknown")
        return (
            self.result + len([c for c in self.calls if c[1] == "order"]) - 1 if self.result else 0
        )

    def cancel_order(self, *, command_id, order_emt_id):
        assert order_emt_id == 101
        self.calls.append((command_id, "cancel", get_ident()))
        return 201

    def get_last_error_code(self):
        if self.error_lookup_fails:
            raise OSError("error lookup failed")
        return 7


class Harness:
    def __init__(
        self,
        root,
        *,
        blocked=False,
        fail_at=None,
        enabled=True,
        inflight=4,
        resolution_verifier=None,
        **config,
    ):
        root.mkdir(parents=True, exist_ok=True)
        self.command_sink = GateSink(root / "command.emtj", blocked=blocked, fail_at=fail_at)
        self.event_sink = GateSink(root / "event.emtj")
        self.journal = AsyncJournalV1(
            {1: self.command_sink, 2: self.event_sink},
            JournalChannelConfig(inflight, 512, inflight, 512 * inflight),
        )
        assert self.journal.wait_ready(5)
        self.callbacks = FileGatewayCallbacksV1(32)
        self.native = FakeNative()
        self.rights = ExecutionAuthorityV1("account", 1, True, True, True, True)
        self.owner = compose_async_file_gateway_v1(
            config=JournalDispatchConfigV1("account", "EMT", "session", **config),
            journal=self.journal,
            native=self.native,
            callbacks=self.callbacks,
            authority=lambda command: self.rights,
            enabled=enabled,
            resolution_verifier=resolution_verifier,
        )

    def command(self, identity="c1", **changes):
        return replace(
            DispatchCommandV1(
                identity,
                "trace-" + identity,
                "account",
                1,
                "client-" + identity,
                "a" * 64,
                perf_counter_ns() + 30_000_000_000,
            ),
            **changes,
        )

    def callback(self, identity="c1", **changes):
        return replace(
            CallbackFactV1("account", "EMT", "session", 1, identity, 101, "sdk", 1, "b" * 64),
            **changes,
        )

    def until(self, predicate):
        deadline = perf_counter() + 10
        while not predicate():
            assert perf_counter() < deadline, self.owner.health()
            self.owner.tick()
            sleep(0.001)

    def state(self, identity="c1"):
        return self.owner.snapshot(identity).state

    def close(self):
        self.command_sink.release.set()
        self.event_sink.release.set()
        self.owner.close_admission()
        self.journal.close(timeout_seconds=10, handler=self.owner._on_completion)
        self.command_sink.sink.close()
        self.event_sink.sink.close()


@contextmanager
def harness(root, **kwargs):
    test = Harness(root, **kwargs)
    try:
        yield test
    finally:
        test.close()


def test_real_file_confirmation_is_required_before_single_native_call(tmp_path):
    with harness(tmp_path, blocked=True) as h:
        command = h.command()
        assert h.owner.admit(command)
        h.owner.tick()
        assert h.command_sink.entered.wait(5)
        for _ in range(5):
            h.owner.tick()
        assert h.state() is State.WAIT_CALL_STARTED and h.native.calls == []

        def prove_barrier(_):
            assert h.command_sink.written[0].kind == "CALL_STARTED"
            assert get_ident() != h.command_sink.writer

        h.native.before_return = prove_barrier
        h.command_sink.release.set()
        h.until(lambda: h.state() is State.ACCEPTED)
        assert h.owner.admit(command)
        for _ in range(10):
            h.owner.tick()
        assert len(h.native.calls) == 1
    with FileJournal(tmp_path / "command.emtj") as recovered:
        assert [r.kind for r in recovered.records()] == ["CALL_STARTED", "NATIVE_ACCEPTED"]


@pytest.mark.parametrize(
    "field,value",
    [
        ("fence_held", False),
        ("armed", False),
        ("kill_switch_clear", False),
        ("reservation_valid", False),
        ("epoch", 2),
        ("account_id", "different"),
    ],
)
def test_authority_is_rechecked_after_durable_wait(tmp_path, field, value):
    with harness(tmp_path, blocked=True) as h:
        assert h.owner.admit(h.command())
        h.owner.tick()
        assert h.command_sink.entered.wait(5)
        h.rights = replace(h.rights, **{field: value})
        h.command_sink.release.set()
        h.until(lambda: h.state() is State.NOT_EXECUTED)
        assert h.native.calls == []
        assert h.command_sink.written[0].kind == "CALL_STARTED"


def test_deadline_expiry_during_write_does_not_send(tmp_path):
    with harness(tmp_path, blocked=True) as h:
        command = h.command(deadline_ns=perf_counter_ns() + 50_000_000)
        assert h.owner.admit(command)
        h.owner.tick()
        assert h.command_sink.entered.wait(5)
        sleep(0.08)
        h.command_sink.release.set()
        h.until(lambda: h.state() is State.NOT_EXECUTED)
        assert h.native.calls == []


@pytest.mark.parametrize("field,value", [("generation", 2), ("journal", 2), ("first_lsn", 0)])
def test_corrupt_confirmation_cannot_unlock_execution(tmp_path, field, value):
    with harness(tmp_path) as h:
        assert h.owner.admit(h.command())
        h.owner.tick()
        assert h.journal.channel.wait_completion(5000)
        receipt = h.journal.channel.peek()
        assert receipt is not None
        h.owner._on_completion(replace(receipt, **{field: value}))
        h.owner.tick()
        assert h.native.calls == [] and h.owner.health()["closed_reason"]


def test_duplicate_completion_does_not_repeat_native(tmp_path):
    with harness(tmp_path) as h:
        assert h.owner.admit(h.command())
        h.owner.tick()
        assert h.journal.channel.wait_completion(5000)
        receipt = h.journal.channel.peek()
        h.until(lambda: h.state() is State.ACCEPTED)
        h.owner._on_completion(receipt)
        h.owner.tick()
        assert len(h.native.calls) == 1
        assert h.owner.health()["ignored_completions"] == 1


def test_early_callback_then_duplicate_is_durable_once(tmp_path):
    with harness(tmp_path) as h:
        fact = h.callback(terminal=True)

        def early(_):
            assert h.callbacks.enqueue(fact)
            assert h.callbacks.enqueue(fact)

        h.native.before_return = early
        assert h.owner.admit(h.command())
        h.until(
            lambda: h.state() is State.ACCEPTED and h.owner.snapshot("c1").durable_terminal_callback
        )
        assert len(h.native.calls) == 1
        assert h.owner.health()["durable_callbacks"] == 1
        assert h.owner.health()["duplicate_callbacks"] == 1
        assert len(h.event_sink.written) == 1
        assert h.callbacks.native_available


@pytest.mark.parametrize(
    "changes",
    [
        {"session_id": "old"},
        {"epoch": 2},
        {"native_id": 999},
        {"command_id": "foreign"},
        {"producer_id": "foreign"},
        {"sequence": 2},
    ],
)
def test_wrong_callback_identity_or_sequence_fences_owner(tmp_path, changes):
    with harness(tmp_path) as h:
        assert h.owner.admit(h.command())
        h.until(lambda: h.state() is State.ACCEPTED)
        assert h.callbacks.enqueue(h.callback(**changes))
        h.owner.tick()
        assert h.owner.health()["closed_reason"]
        assert not h.owner.admit(h.command("c2"))


def test_cancel_capacity_and_single_slot_publication_make_progress(tmp_path):
    with harness(
        tmp_path,
        inflight=1,
        new_order_capacity=2,
        cancel_capacity=1,
        callback_budget=1,
        new_order_budget=1,
        cancel_budget=1,
    ) as h:
        assert h.owner.admit(h.command())
        h.until(lambda: h.state() is State.ACCEPTED)
        assert h.owner.admit(h.command("c2"))
        assert not h.owner.admit(h.command("c3"))
        assert h.owner.admit(h.command("cancel", target_command_id="c1"))
        for sequence in range(1, 9):
            assert h.callbacks.enqueue(h.callback(sequence=sequence))
        h.until(
            lambda: (
                h.state("cancel") is State.ACCEPTED
                and h.state("c2") is State.ACCEPTED
                and h.owner.health()["durable_callbacks"] == 8
            )
        )
        assert len(h.native.calls) == 3
        assert h.journal.health()["inflight"] == 0


def test_two_callback_producers_use_mpsc_and_only_owner_publishes(tmp_path):
    with harness(tmp_path, producer_ids=("a", "b")) as h:
        assert h.owner.admit(h.command())
        h.until(lambda: h.state() is State.ACCEPTED)
        results = []
        threads = [
            Thread(
                target=lambda p=p: results.append(h.callbacks.enqueue(h.callback(producer_id=p)))
            )
            for p in ("a", "b")
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join(5)
        assert results == [True, True]
        h.until(lambda: h.owner.health()["durable_callbacks"] == 2)
        assert h.event_sink.writer == h.command_sink.writer != get_ident()


@pytest.mark.parametrize("failure", ["exception", "zero", "error_lookup", "post_native_journal"])
def test_native_outcome_is_never_retried(tmp_path, failure):
    with harness(tmp_path, fail_at=2 if failure == "post_native_journal" else None) as h:
        h.native.raise_error = failure == "exception"
        h.native.result = 0 if failure in ("zero", "error_lookup") else 101
        h.native.error_lookup_fails = failure == "error_lookup"
        command = h.command()
        assert h.owner.admit(command)
        h.until(lambda: h.state() in (State.RECONCILE, State.REJECTED))
        assert h.state() is (State.REJECTED if failure == "zero" else State.RECONCILE)
        assert h.owner.admit(command)
        for _ in range(5):
            h.owner.tick()
        assert len(h.native.calls) == 1


def test_missing_pre_native_durability_fences_without_sdk(tmp_path):
    with harness(tmp_path, fail_at=1) as h:
        assert h.owner.admit(h.command())
        h.until(lambda: h.state() is State.RECONCILE)
        assert h.native.calls == []


def test_slow_sdk_and_owner_work_are_observed_and_round_stops(tmp_path):
    with harness(tmp_path, round_budget_ns=10_000_000) as h:
        h.native.before_return = lambda _: sleep(0.04)
        assert h.owner.admit(h.command())
        assert h.owner.admit(h.command("c2"))
        sleep(0.03)  # Simulated owner computation before the next bounded tick.
        h.until(lambda: len(h.native.calls) == 1)
        assert h.owner.health()["budget_overruns"] >= 1
        assert h.owner.health()["max_native_ns"] >= 30_000_000
        assert h.owner.health()["max_queue_age_ns"] >= 20_000_000
        h.until(lambda: h.state() is State.ACCEPTED and h.state("c2") is State.ACCEPTED)


def test_default_disabled_idempotency_and_owner_thread_contract(tmp_path):
    with harness(tmp_path, enabled=False) as h:
        assert not h.owner.admit(h.command())
        assert h.native.calls == []
    with harness(tmp_path / "enabled") as h:
        command = h.command()
        assert h.owner.admit(command)
        with pytest.raises(ValueError, match="idempotency"):
            h.owner.admit(replace(command, payload_hash="b" * 64))
        errors = []

        def other_thread():
            try:
                h.owner.tick()
            except RuntimeError as exc:
                errors.append(str(exc))

        t = Thread(target=other_thread)
        t.start()
        t.join(5)
        assert errors and h.native.calls == []


def test_callback_overflow_prevents_subsequent_native_entry(tmp_path):
    with harness(tmp_path) as h:
        assert h.owner.admit(h.command())
        h.until(lambda: h.state() is State.ACCEPTED)
        assert h.owner.admit(h.command("c2"))
        for sequence in range(1, 33):
            assert h.callbacks.enqueue(h.callback(sequence=sequence))
        assert not h.callbacks.enqueue(h.callback(sequence=33))
        h.owner.tick()
        assert h.owner.health()["closed_reason"] == "callback-gap"
        assert len(h.native.calls) == 1 and h.state("c2") is State.NOT_EXECUTED


def test_expired_before_publication_has_no_log_or_side_effect(tmp_path):
    with harness(tmp_path) as h:
        assert h.owner.admit(h.command(deadline_ns=perf_counter_ns() - 1))
        h.owner.tick()
        assert h.state() is State.NOT_EXECUTED
        assert h.command_sink.written == [] and h.native.calls == []


def test_owner_reentrancy_becomes_unknown_without_reexecution(tmp_path):
    with harness(tmp_path) as h:
        h.native.before_return = lambda _: h.owner.tick()
        assert h.owner.admit(h.command())
        h.until(lambda: h.state() is State.RECONCILE)
        assert len(h.native.calls) == 1


def test_duplicate_broker_identity_is_ambiguous(tmp_path):
    with harness(tmp_path) as h:
        assert h.owner.admit(h.command())
        h.until(lambda: h.state() is State.ACCEPTED)
        h.native.result = 100  # second fake invocation returns 101 again
        assert h.owner.admit(h.command("c2"))
        h.until(lambda: h.state("c2") is State.RECONCILE)
        assert len(h.native.calls) == 2
        assert h.owner.snapshot("c2").native_id is None


def test_completion_consumer_and_callback_ingress_cannot_be_shared(tmp_path):
    with harness(tmp_path) as h:
        with pytest.raises(RuntimeError, match="claimed"):
            compose_async_file_gateway_v1(
                config=h.owner.config,
                journal=h.journal,
                native=h.native,
                callbacks=h.callbacks,
                authority=lambda _: h.rights,
            )
        other_callbacks = FileGatewayCallbacksV1(4)
        with pytest.raises(RuntimeError, match="claimed"):
            compose_async_file_gateway_v1(
                config=h.owner.config,
                journal=h.journal,
                native=h.native,
                callbacks=other_callbacks,
                authority=lambda _: h.rights,
            )
        with pytest.raises(RuntimeError, match="claimed"):
            h.journal.drain_completions(lambda completion: None)
