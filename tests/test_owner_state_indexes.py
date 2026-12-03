from dataclasses import replace
from time import perf_counter_ns

import pytest
from tests.test_async_journal_dispatch import State, harness


def assert_index_contract(owner):
    records = list(owner._commands.values())
    occupied = set()
    for state in State:
        expected = [r for r in records if r.state is state]
        actual = list(owner._ready_records(state))
        assert actual == expected
        for r in actual:
            assert r.slot not in occupied
            occupied.add(r.slot)
    assert len(occupied) == len(records)
    reserved = sum(r.integrity_unknown or (r.state not in (State.NOT_EXECUTED, State.REJECTED, State.RESOLVED)
                   and not (r.state is State.ACCEPTED and r.terminal)) for r in records)
    assert owner.health()["reconciliation_slots_used"] == reserved
    assert owner.health()["reconciliation_required"] == sum(
        r.integrity_unknown or r.state is State.RECONCILE for r in records)
    assert len(owner._client_index) == len(records)
    assert sum(owner._history_counts) == len(records)
    assert len(owner._native_index) == sum(r.native_id is not None for r in records)
    assert len(owner._records) == owner.config.new_order_capacity + owner.config.cancel_capacity


@pytest.mark.parametrize("case", ["normal", "reject", "unknown", "prewrite", "postwrite", "expired", "duplicate-native"])
def test_indexes_match_contract_after_each_real_transition(tmp_path, case):
    with harness(tmp_path, fail_at=1 if case == "prewrite" else 2 if case == "postwrite" else None) as h:
        original = h.owner.tick

        def checked_tick():
            original()
            assert_index_contract(h.owner)

        h.owner.tick = checked_tick
        h.native.result = 0 if case == "reject" else 101
        h.native.raise_error = case == "unknown"
        command = h.command(deadline_ns=perf_counter_ns()-1) if case == "expired" else h.command()
        assert h.owner.admit(command)
        assert_index_contract(h.owner)
        h.until(lambda: h.state() in (State.ACCEPTED, State.REJECTED, State.RECONCILE, State.NOT_EXECUTED))
        if case in ("normal", "duplicate-native"):
            if case == "duplicate-native":
                h.native.result = 100
                assert h.owner.admit(h.command("duplicate"))
                h.until(lambda: h.state("duplicate") is State.RECONCILE)
            else:
                callback = h.callback(terminal=True)
                assert h.callbacks.enqueue(callback) and h.callbacks.enqueue(callback)
                h.until(lambda: h.owner.health()["durable_callbacks"] == 1)
                assert h.owner.health()["reconciliation_slots_used"] == 0
                assert h.owner.admit(command)  # retained idempotency, no new slot
                with pytest.raises(ValueError, match="client identity"):
                    h.owner.admit(replace(h.command("another"), client_id=command.client_id))
        h.owner.close_admission("test")
        assert_index_contract(h.owner)
        assert h.owner.admit(command)
        assert_index_contract(h.owner)


def test_idle_history_is_not_scanned_on_admission_health_or_tick(tmp_path):
    class NoIteration(dict):
        def values(self):
            raise AssertionError("hot path scanned retained history")

        def items(self):
            raise AssertionError("hot path scanned retained history")

    with harness(tmp_path, new_order_capacity=128) as h:
        for i in range(120):
            assert h.owner.admit(h.command(f"old-{i}", deadline_ns=perf_counter_ns()-1))
        h.until(lambda: all(h.state(f"old-{i}") is State.NOT_EXECUTED for i in range(120)))
        ordinary = h.owner._commands
        h.owner._commands = NoIteration(ordinary)
        try:
            for name in ("z-last", "a-next", "m-next"):
                assert h.owner.admit(h.command(name))
            h.until(lambda: all(h.state(name) is State.ACCEPTED for name in ("z-last", "a-next", "m-next")))
            assert [x[0] for x in h.native.calls] == ["z-last", "a-next", "m-next"]
            h.owner.health()
            for _ in range(50):
                h.owner.tick()
        finally:
            h.owner._commands = dict(h.owner._commands)
        assert_index_contract(h.owner)


def test_failed_admission_does_not_reserve_client_or_capacity(tmp_path):
    class FailInsert(dict):
        def __setitem__(self, key, value):
            raise MemoryError("injected allocation failure")

    with harness(tmp_path) as h:
        ordinary = h.owner._commands
        h.owner._commands = FailInsert(ordinary)
        command = h.command()
        try:
            with pytest.raises(MemoryError):
                h.owner.admit(command)
            assert not h.owner._client_index
            assert h.owner.health()["reconciliation_slots_used"] == 0
            assert not any(h.owner._state_masks.values())
        finally:
            h.owner._commands = ordinary
        assert h.owner.admit(command)
        h.until(lambda: h.state() is State.ACCEPTED)
        assert len(h.native.calls) == 1


def test_verified_resolution_releases_credit_once_without_removing_identity(tmp_path):
    from xuanling_tradecore.persistence.reconciliation_v1 import ReconciliationResolutionV1

    with harness(tmp_path, resolution_verifier=lambda evidence: evidence.evidence_sha256 == "d" * 64) as h:
        h.native.raise_error = True
        command = h.command()
        assert h.owner.admit(command)
        h.until(lambda: h.state() is State.RECONCILE and not h.owner.health()["pending_journals"])
        assert h.owner.health()["reconciliation_slots_used"] == 1
        evidence = ReconciliationResolutionV1(command.command_id, "account", 1, command.payload_hash,
                                              "terminal", "d" * 64)
        h.owner.resolve(evidence)
        h.owner.resolve(evidence)
        assert_index_contract(h.owner)
        assert h.owner.health()["reconciliation_slots_used"] == 0
        assert h.owner.admit(command)
        assert len(h.native.calls) == 1
