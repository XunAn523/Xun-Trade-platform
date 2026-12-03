from threading import Thread
from time import sleep

import pytest
from tools.benchmarks.hybrid_mixed_load import MixedLoadConfig, run_mixed
from tools.benchmarks.pipeline_timing import analyze
from xuanling_tradecore.persistence.pipeline_trace_v1 import PipelineTraceV1, TraceStreamV1


def test_trace_has_fixed_storage_explicit_loss_and_thread_ownership():
    trace = TraceStreamV1(2)
    trace.record("first")
    wrong = Thread(target=lambda: trace.record("wrong-thread"))
    wrong.start()
    wrong.join()
    trace.record("second")
    trace.record("overflow")
    data = trace.export()
    assert len(trace._rows) == 2
    assert [r[1] for r in data["rows"]] == ["first", "second"]
    assert data["dropped"] == 2


@pytest.mark.parametrize("capacity", [0, -1, 65537, True])
def test_invalid_trace_capacity(capacity):
    with pytest.raises(ValueError):
        TraceStreamV1(capacity)


def test_spawn_trace_covers_exact_end_to_end_path_and_lost_trace_is_not_accepted(tmp_path):
    result = run_mixed(MixedLoadConfig(duration_seconds=2, shards=1), mixed=False,
                       trace_capacity=16384, journal_root=tmp_path)
    assert result["checks"]["all_completed"]
    assert result["timing"]["complete"]
    trace = result["raw_traces"]["a0"]
    assert trace["owner"]["producer_thread"] != trace["writer"]["producer_thread"]
    for order, joined in zip(result["raw_orders"], result["timing"]["orders"]):
        assert sum(joined["stages_ns"].values()) == order["latency_ns"]
        assert joined["file_nested"]["call"]["flush_ns"] > 0
        assert joined["callback_events"][0][4] > 0
    trace["writer"]["dropped"] = 1
    assert not analyze(result["raw_traces"], result["raw_orders"])["complete"]
    assert not list(tmp_path.iterdir())


def test_trace_overflow_does_not_stop_or_reexecute_orders(tmp_path):
    result = run_mixed(MixedLoadConfig(duration_seconds=2, shards=1), mixed=False,
                       trace_capacity=2, journal_root=tmp_path)
    assert result["checks"]["all_completed"] and result["checks"]["exact_durable_counts"]
    assert not result["checks"]["timing_complete"]
    assert all(s["inflight"] == 0 for s in result["shutdown"].values())


def test_injected_flush_delay_is_measured_without_weakening_durability(tmp_path, monkeypatch):
    import emt_gateway.journal as journal_module
    from xuanling_tradecore.compatibility.file_journal_sink import FileJournalSink
    from xuanling_tradecore.persistence.async_journal_v1 import AsyncJournalV1, JournalEntryV1

    trace = PipelineTraceV1(64)
    sink = FileJournalSink(tmp_path / "timed.emtj", trace=trace)
    original = journal_module.os.fsync

    def slow(fd):
        sleep(0.025)
        return original(fd)

    monkeypatch.setattr(journal_module.os, "fsync", slow)
    journal = AsyncJournalV1({1: sink}, trace=trace)
    try:
        assert journal.wait_ready(5)
        assert journal.try_submit(1, (JournalEntryV1("CALL_STARTED", "one", "trace", "a" * 64),))
        done = []
        journal.close(timeout_seconds=10, handler=done.append)
        assert len(done) == 1 and done[0].outcome == 0
        rows = trace.export()["writer"]["rows"]
        assert next(r[4] for r in rows if r[1] == "file_flush_ns") >= 25_000_000
    finally:
        journal.close(timeout_seconds=10)
        sink.close()
    with journal_module.FileJournal(tmp_path / "timed.emtj") as recovered:
        assert recovered.record_count == 1
