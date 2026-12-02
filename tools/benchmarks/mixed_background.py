"""Bounded real projection/snapshot/archive workload on isolated synthetic facts.

This is NOT the projection of the identity-only trading FileJournal. It cannot
authorize SDK execution and never accesses the trading owner's journal lease.
"""

from __future__ import annotations

import multiprocessing as mp
from dataclasses import asdict
from pathlib import Path
from time import monotonic, perf_counter_ns, sleep

import msgspec
from emt_gateway.journal_archive import AsyncFileJournalArchive
from xuanling_tradecore.domain import (
    AttributionBinding,
    ConsumerAccountBinding,
    ConsumerStrategyBinding,
    ConsumerTrace,
    DecisionContext,
    OrderOrigin,
    RiskSnapshot,
    TradingDayEpoch,
)
from xuanling_tradecore.oms import (
    MmapOmsFactJournalFull,
    OmsOrderIntent,
    OrderBook,
    ReservationRequirement,
)
from xuanling_tradecore.oms.journal_tail import SegmentedJournalTail
from xuanling_tradecore.oms.segmented_fact_journal import SegmentedOmsFactJournal
from xuanling_tradecore.persistence.frozen_consumer_snapshot import FrozenConsumerSnapshot
from xuanling_tradecore.persistence.order_projection_store import OrderProjectionStore

SCOPE = ("mixed-reader", "historical-consumer", "historical-account")


def _admit(book, index):
    account = ConsumerAccountBinding(
        binding_id="a", binding_version=1, consumer_id=SCOPE[0], consumer_account_id=SCOPE[1],
        account_id=SCOPE[2], account_display_name="offline history", venue_id="PAPER",
        adapter_instance_id="disabled", active=True,
    )
    strategy = ConsumerStrategyBinding(
        binding_id="s", binding_version=1, consumer_id=SCOPE[0], consumer_account_id=SCOPE[1],
        consumer_account_binding_id="a", strategy_id="history", active=True,
    )
    attribution = AttributionBinding(
        attribution_binding_id="t", consumer_account_binding_id="a", consumer_strategy_binding_id="s",
        consumer_id=SCOPE[0], consumer_account_id=SCOPE[1], strategy_id="history", binding_version=1,
    )
    day = TradingDayEpoch("2026-12-02")
    intent = OmsOrderIntent(
        consumer_trace=ConsumerTrace(
            consumer_id=SCOPE[0], consumer_account_id=SCOPE[1], account_id=SCOPE[2],
            strategy_id="history", strategy_order_id=f"history-{index}", attribution_binding_id="t",
            binding_version=1, order_origin=OrderOrigin.STRATEGY,
        ), trading_day=day, symbol="SZ.000010", market="SZ", side="BUY", price_type="LIMIT",
        business_type="CASH", quantity=100, protection_price_ticks=163, limit_price_ticks=161,
        execution_parameters={"algo": "DIRECT"},
    )
    risk = RiskSnapshot(
        risk_snapshot_id="r", account_id=SCOPE[2], trading_day=day, rule_bundle_hash="a" * 64,
        captured_monotonic_ns=10, expires_monotonic_ns=1000, available_cash_minor=10**12,
        available_margin_minor=5000, sellable_quantities={"SZ.000010": 10000},
        borrowable_quantities={"SZ.000010": 5000},
    )
    decision = DecisionContext(
        decision_context_id="d", account_id=SCOPE[2], trading_day=day, risk_snapshot_id="r",
        risk_rule_bundle_hash="a" * 64, protection_price_ticks=163, fee_model_version="1",
        margin_model_version="1", reservation_model_version="1", decided_monotonic_ns=11,
    )
    deadline = monotonic() + 10
    while True:
        try:
            return book.admit(intent=intent, account_binding=account, strategy_binding=strategy,
                              attribution_binding=attribution, risk_snapshot=risk,
                              decision_context=decision,
                              reservation_requirement=ReservationRequirement("SZ.000010", cash_minor=1000),
                              now_monotonic_ns=20)
        except MmapOmsFactJournalFull:
            if monotonic() >= deadline:
                raise
            sleep(0.001)


def _project(store, tail):
    while (batch := tail.read_next()) is not None:
        assert store.apply(batch)


def _work(root: Path, channel) -> None:
    journal = tail = store = archive = None
    pins = []
    try:
        root.mkdir(mode=0o700, exist_ok=False)
        journal = SegmentedOmsFactJournal(root=root / "facts", journal_id="mixed-history-v1",
                                         segment_frames=16, disk_budget_bytes=4 * 1024**2)
        book = OrderBook(journal=journal, persist_recovery_seed=True)
        store = OrderProjectionStore(root / "projection", journal_id=journal.journal_id,
                                     profile_hash=journal.profile_hash, initialize=True,
                                     maximum_database_bytes=16 * 1024**2)
        tail = SegmentedJournalTail(journal)
        ids = [_admit(book, i).order.order.oms_order_id for i in range(32)]
        _project(store, tail)
        pinned_watermark, pinned_count = store.snapshot_descriptor(SCOPE)
        pinned_page = store.snapshot_page(SCOPE, watermark=pinned_watermark, count=pinned_count,
                                         start=0, end=16)
        archive = AsyncFileJournalArchive(
            root / "archive.emtj", capacity=64, maximum_batch_size=16,
            maximum_pending_identity_bytes=128 * 1024, maximum_segment_records=32,
            maximum_segment_bytes=65536, maximum_segments=4,
        )
        # Replica offers replay identities from this already committed bounded
        # historical source; they are never trading admission proofs.
        for index in range(64):
            archive.offer(kind="HISTORY_COPY", command_id=ids[index % len(ids)],
                          correlation_id=f"copy-{index}", payload_hash="a" * 64)
        channel.send_bytes(b'READY')
        started = monotonic()
        queries = query_ns = query_max = loops = archive_offers = 0
        next_history = next_pin = 0.0
        try:
            while True:
                if channel.poll():
                    if channel.recv_bytes(16) != b'STOP':
                        raise RuntimeError("invalid background control")
                    break
                elapsed = monotonic() - started
                if elapsed >= 130:
                    raise TimeoutError("qualification background lifetime exceeded")
                if len(ids) < 64 and elapsed >= next_history:
                    ids.append(_admit(book, len(ids)).order.order.oms_order_id)
                    _project(store, tail)
                    next_history = elapsed + 0.25
                if len(pins) < 4 and elapsed >= next_pin:
                    path = root / f"snapshot-{len(pins)}"
                    store.freeze_snapshot(path, SCOPE)
                    pins.append(FrozenConsumerSnapshot(path))
                    next_pin = elapsed + 0.25
                before = perf_counter_ns()
                # Fixed work per round, bounded pages and at most four pins.
                for index in range(8):
                    assert store.lookup(SCOPE, ids[(loops + index) % len(ids)]) is not None
                    assert store.events_after(SCOPE, 0, limit=16).events
                    assert store.snapshot_page(SCOPE, watermark=pinned_watermark, count=pinned_count,
                                               start=0, end=16) == pinned_page
                    if pins:
                        assert len(pins[index % len(pins)].read_orders(0, 16)) == 16
                elapsed_ns = perf_counter_ns() - before
                queries += 32
                query_ns += elapsed_ns
                query_max = max(query_max, elapsed_ns)
                # Archive traffic is capped independently of query throughput.
                if archive_offers < min(16384, int(elapsed * 128) + 1):
                    archive.offer(kind="HISTORY_COPY", command_id=ids[archive_offers % len(ids)],
                                  correlation_id=f"live-copy-{archive_offers}", payload_hash="b" * 64)
                    archive_offers += 1
                loops += 1
                sleep(0.001)
        finally:
            archive.close(timeout_seconds=10)
        status = archive.snapshot()
        assert status.pending_records == status.pending_identity_bytes == 0
        assert status.offered == status.persisted + status.failed + status.rejected
        assert status.failed == 0
        channel.send_bytes(msgspec.json.encode({
            "status": "stopped", "queries": queries, "query_service_ns": query_ns,
            "maximum_query_round_ns": query_max, "snapshots": len(pins),
            "seed_orders": len(ids), "projected_lsn": store.cursor.next_lsn - 1,
            "snapshot_pin_unchanged": True, "archive": asdict(status),
            "disk_bytes": sum(p.stat().st_size for p in root.rglob("*") if p.is_file()),
            "scope": "independent bounded synthetic historical source, no trading lease or SDK",
        }))
    finally:
        for pin in pins:
            pin.close()
        if archive is not None:
            archive.close(timeout_seconds=10)
        if tail is not None:
            tail.close()
        if store is not None:
            store.close()
        if journal is not None:
            journal.close()
        channel.close()


class MixedBackground:
    def __init__(self, root: Path):
        context = mp.get_context("spawn")
        self.channel, self._child = context.Pipe()
        self.process = context.Process(target=_work, args=(root, self._child), name="mixed-history")
        self.pid = None
        self._closed = self._stop_sent = False

    def start(self):
        self.process.start()
        self.pid = self.process.pid
        self._child.close()
        if not self.channel.poll(30) or self.channel.recv_bytes(16) != b'READY':
            raise RuntimeError("background did not become ready")

    def stop(self):
        if self._closed:
            raise RuntimeError("background already stopped")
        if not self._stop_sent:
            self.channel.send_bytes(b'STOP')
            self._stop_sent = True
        if not self.channel.poll(30):
            raise TimeoutError("background drain deadline")
        report = msgspec.json.decode(self.channel.recv_bytes(65536))
        self.process.join(10)
        if self.process.is_alive() or self.process.exitcode != 0 or report["status"] != "stopped":
            raise RuntimeError("background shutdown not verified")
        self.channel.close()
        self.process.close()
        self._closed = True
        return report

    def abort(self):
        if self._closed:
            return
        self.channel.close()
        self._child.close()
        if self.pid is not None:
            self.process.join(0.1)
            if self.process.is_alive():
                self.process.terminate()
                self.process.join(5)
            if self.process.is_alive():
                self.process.kill()
                self.process.join(5)
            if self.process.is_alive():
                raise RuntimeError("exact background child containment failed")
            self.process.close()
        self._closed = True
