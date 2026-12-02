import os
import subprocess
import sys
from dataclasses import replace
from pathlib import Path
from threading import Event, Thread, get_ident

import pytest
import xuntrade_omsems.journal_channel as binding
from emt_gateway.journal import FileJournal, JournalAppend, JournalFailure
from xuanling_tradecore.compatibility.file_journal_sink import FileJournalSink
from xuanling_tradecore.persistence.async_journal_v1 import (
    AsyncJournalCloseTimeout,
    AsyncJournalFailure,
    AsyncJournalV1,
    JournalEntryV1,
    JournalWriteReceiptV1,
    decode_entries,
    encode_entries,
)
from xuntrade_omsems import _native
from xuntrade_omsems.journal_channel import JournalChannel, JournalChannelConfig


def entry(index=1):
    return JournalEntryV1("CALL_STARTED", f"command-{index}", f"trace-{index}", "a" * 64)


class MemorySink:
    def __init__(self):
        self.rows = []
        self.thread = None
        self.stopped = False

    def bind_writer(self):
        assert self.thread is None
        self.thread = get_ident()

    def write(self, entries):
        assert get_ident() == self.thread
        first = len(self.rows) + 1
        self.rows.extend(entries)
        return JournalWriteReceiptV1(first, len(self.rows), len(entries))

    def stop_writer(self):
        assert get_ident() == self.thread
        self.stopped = True


def finish(journal):
    completed = []
    journal.close(timeout_seconds=5, handler=completed.append)
    assert (
        journal.health()["inflight"]
        == journal.health()["records"]
        == journal.health()["bytes"]
        == 0
    )
    return completed


@pytest.mark.parametrize("value", [True, -1, 2**80, "4", 0])
def test_native_configuration_rejects_invalid_values(value):
    with pytest.raises((ValueError, TypeError, OverflowError)):
        JournalChannel(JournalChannelConfig(inflight=value))


def test_native_payload_requires_owned_immutable_bytes():
    channel = JournalChannel(JournalChannelConfig(inflight=1, slot_bytes=8, byte_limit=8))
    try:
        for payload in (bytearray(b"abc"), memoryview(b"abc"), "abc"):
            with pytest.raises(TypeError):
                channel.try_submit(1, 1, payload)
        with pytest.raises(TypeError):
            channel.try_submit(True, 1, b"abc")
        with pytest.raises(ValueError, match="generation"):
            _native._journal_submit(channel._handle, 2, 1, 1, b"abc")
        assert channel.stats()["inflight"] == 0
    finally:
        channel.request_close()
        assert channel.finalize_close()


def test_inputs_are_copied_and_multiple_journal_ranges_stay_separate(tmp_path):
    first, second = FileJournalSink(tmp_path / "one.emtj"), FileJournalSink(tmp_path / "two.emtj")
    journal = AsyncJournalV1({11: first, 22: second})
    assert journal.wait_ready()
    try:
        batch = (entry(1), entry(2))
        ticket1 = journal.try_submit(11, batch)
        del batch
        ticket2 = journal.try_submit(22, (entry(3),))
        completions = finish(journal)
        assert [(c.ticket, c.journal, c.first_lsn, c.last_lsn, c.outcome) for c in completions] == [
            (ticket1, 11, 1, 2, 0),
            (ticket2, 22, 1, 1, 0),
        ]
        assert first._writer == second._writer != get_ident()
    finally:
        journal.close(handler=lambda _: None)
        first.close()
        second.close()
    with FileJournal(first.path) as restored:
        assert [record.command_id for record in restored.records()] == ["command-1", "command-2"]
    with FileJournal(second.path) as restored:
        assert [record.command_id for record in restored.records()] == ["command-3"]


def test_async_and_sync_files_have_identical_logical_records_and_old_codec(tmp_path):
    entries = (entry(1), replace(entry(2), kind="回报", correlation_id='汉字 "quoted"\n'))
    with FileJournal(tmp_path / "sync.emtj") as sync:
        sync.append_batch(
            tuple(
                JournalAppend(e.kind, e.command_id, e.correlation_id, e.payload_hash)
                for e in entries
            )
        )
    with FileJournalSink(tmp_path / "async.emtj") as sink:
        journal = AsyncJournalV1({1: sink})
        assert journal.wait_ready()
        assert journal.try_submit(1, entries) == 1
        assert finish(journal)[0].outcome == 0
    rows = []
    for name in ("sync.emtj", "async.emtj"):
        with FileJournal(tmp_path / name) as restored:
            rows.append([replace(r, monotonic_ns=0) for r in restored.records()])
    assert rows[0] == rows[1]


def test_bad_inputs_and_full_capacity_do_not_publish_partial_requests():
    sink = MemorySink()
    journal = AsyncJournalV1(
        {1: sink}, JournalChannelConfig(inflight=1, slot_bytes=512, byte_limit=512)
    )
    assert journal.wait_ready()
    try:
        for entries in ((), [entry()], (replace(entry(), payload_hash="bad"),)):
            with pytest.raises((TypeError, ValueError)):
                journal.try_submit(1, entries)
        with pytest.raises(ValueError):
            journal.try_submit(9, (entry(),))
        assert journal.try_submit(1, (replace(entry(), correlation_id="x" * 1000),)) is None
        assert journal.try_submit(1, (entry(),)) == 1
        assert journal.try_submit(1, (entry(2),)) is None
        completions = finish(journal)
        assert len(completions) == len(sink.rows) == 1
    finally:
        journal.close(handler=lambda _: None)


def test_handler_failure_keeps_completion_and_credit():
    journal = AsyncJournalV1({1: MemorySink()}, JournalChannelConfig(inflight=1))
    assert journal.wait_ready()
    assert journal.try_submit(1, (entry(),)) == 1

    def broken(_):
        raise RuntimeError("owner handling failure")

    with pytest.raises(RuntimeError, match="owner handling"):
        journal.close(handler=broken)
    assert journal.health()["inflight"] == 1
    completion = journal.channel.peek()
    assert completion.ticket == 1
    assert finish(journal) == [completion]


def test_close_requires_completion_handling():
    journal = AsyncJournalV1({1: MemorySink()})
    assert journal.wait_ready()
    journal.try_submit(1, (entry(),))
    with pytest.raises(AsyncJournalFailure, match="unhandled"):
        journal.close()
    assert finish(journal)[0].outcome == 0


def test_close_releases_gil_and_timeout_retains_file_lease(tmp_path):
    entered, release = Event(), Event()

    class Blocked(FileJournalSink):
        def write(self, entries):
            entered.set()
            assert release.wait(5)
            return super().write(entries)

    sink = Blocked(tmp_path / "owned.emtj")
    journal = AsyncJournalV1({1: sink})
    assert journal.wait_ready()
    journal.try_submit(1, (entry(),))
    assert entered.wait(5)
    try:
        with pytest.raises(AsyncJournalCloseTimeout):
            journal.close(timeout_seconds=0.001)
        with pytest.raises(RuntimeError, match="active"):
            sink.close()
        with pytest.raises(JournalFailure):
            FileJournal(sink.path)
    finally:
        release.set()
        assert finish(journal)[0].outcome == 0
        sink.close()


def test_sink_failure_fences_and_settles_later_requests_without_writing():
    entered, release = Event(), Event()

    class Broken(MemorySink):
        def write(self, entries):
            entered.set()
            assert release.wait(5)
            raise OSError("injected sync failure")

    sink = Broken()
    journal = AsyncJournalV1({1: sink})
    assert journal.wait_ready()
    journal.try_submit(1, (entry(),))
    assert entered.wait(5)
    journal.try_submit(1, (entry(2),))
    release.set()
    completions = finish(journal)
    assert [c.outcome for c in completions] == [1, 2]
    assert sink.rows == [] and sink.stopped
    assert journal.health()["failed"]


def test_python_receive_allocation_failure_settles_and_fences(monkeypatch):
    def allocation_failure(*args):
        raise MemoryError("injected Python request allocation")

    monkeypatch.setattr(binding, "JournalRequest", allocation_failure)
    sink = MemorySink()
    journal = AsyncJournalV1({1: sink})
    assert journal.wait_ready()
    journal.try_submit(1, (entry(),))
    assert finish(journal)[0].outcome == 2
    assert sink.rows == []


def test_malformed_wire_payload_cannot_reach_the_sink():
    sink = MemorySink()
    journal = AsyncJournalV1({1: sink})
    assert journal.wait_ready()
    journal.channel.try_submit(1, 1, b"[9,[]]")
    assert finish(journal)[0].outcome == 2
    assert sink.rows == []


def test_second_writer_cannot_claim_a_file_sink(tmp_path):
    with FileJournalSink(tmp_path / "single.emtj") as sink:
        first = AsyncJournalV1({1: sink})
        assert first.wait_ready()
        second = AsyncJournalV1({1: sink})
        assert not second.wait_ready()
        with pytest.raises(AsyncJournalFailure, match="fenced"):
            second.try_submit(1, (entry(),))
        second.close()
        assert first.try_submit(1, (entry(),)) == 1
        assert finish(first)[0].outcome == 0


def test_wrong_owner_thread_cannot_publish():
    journal = AsyncJournalV1({1: MemorySink()})
    assert journal.wait_ready()
    errors = []

    def intruder():
        try:
            journal.try_submit(1, (entry(),))
        except RuntimeError as error:
            errors.append(str(error))

    thread = Thread(target=intruder)
    thread.start()
    thread.join(2)
    assert errors and "owner thread mismatch" in errors[0]
    assert finish(journal) == []


def test_codec_exact_byte_boundary_and_roundtrip():
    entries = (replace(entry(), correlation_id='测\\试\n"'),)
    payload = encode_entries(entries, 4096)
    assert decode_entries(payload, 1) == entries
    assert encode_entries(entries, len(payload)) == payload
    assert encode_entries(entries, len(payload) - 1) is None


def test_explicit_shutdown_allows_normal_interpreter_exit(tmp_path):
    code = """
import sys
from pathlib import Path
from xuanling_tradecore.compatibility.file_journal_sink import FileJournalSink
from xuanling_tradecore.persistence.async_journal_v1 import AsyncJournalV1,JournalEntryV1
with FileJournalSink(Path(sys.argv[1])) as sink:
    journal=AsyncJournalV1({1:sink})
    assert journal.wait_ready()
    assert journal.try_submit(1,(JournalEntryV1('CALL_STARTED','cmd','trace','a'*64),))==1
    results=[]
    journal.close(timeout_seconds=5, handler=results.append)
    assert len(results)==1 and results[0].outcome==0
"""
    result = subprocess.run(
        [sys.executable, "-X", "utf8", "-c", code, str(tmp_path / "exit.emtj")],
        cwd=Path(__file__).resolve().parents[1],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr


def test_compatibility_public_exports_remain_available_on_first_import():
    code = """
import sys
import xuanling_tradecore.compatibility as compatibility
assert 'emt_gateway' not in sys.modules
for name in compatibility.__all__:
    assert getattr(compatibility,name) is not None
assert 'vnemttrader' not in sys.modules
"""
    result = subprocess.run(
        [sys.executable, "-X", "utf8", "-c", code], capture_output=True, text=True, timeout=15
    )
    assert result.returncode == 0, result.stderr


def test_missing_native_channel_cannot_fall_back_to_python():
    code = """
import sys
sys.modules['xuntrade_omsems._native']=None
try:
    from xuntrade_omsems.journal_channel import JournalChannel
    JournalChannel()
except (ImportError,RuntimeError):
    sys.exit(0)
raise AssertionError('native dependency was silently bypassed')
"""
    result = subprocess.run(
        [sys.executable, "-X", "utf8", "-c", code], capture_output=True, text=True, timeout=15
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.skipif(not hasattr(os, "fork"), reason="requires Linux/POSIX fork")
def test_inherited_native_channel_rejects_use_after_fork():
    channel = JournalChannel()
    child = os.fork()
    if child == 0:
        try:
            channel.stats()
        except RuntimeError as error:
            os._exit(0 if "fork" in str(error) else 2)
        os._exit(3)
    try:
        _, status = os.waitpid(child, 0)
        assert os.waitstatus_to_exitcode(status) == 0
    finally:
        channel.request_close()
        assert channel.finalize_close()


@pytest.mark.parametrize(
    "receipt",
    [
        None,
        JournalWriteReceiptV1(0, 0, 1),
        JournalWriteReceiptV1(1, 2, 1),
        JournalWriteReceiptV1(True, 1, 1),
    ],
)
def test_invalid_sink_receipt_never_becomes_a_durable_completion(receipt):
    class Broken(MemorySink):
        def write(self, entries):
            super().write(entries)
            return receipt

    sink = Broken()
    journal = AsyncJournalV1({1: sink})
    assert journal.wait_ready()
    journal.try_submit(1, (entry(),))
    assert finish(journal)[0].outcome == 1
    assert journal.health()["failed"] and len(sink.rows) == 1
