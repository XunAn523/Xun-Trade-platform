from threading import Event
from time import monotonic, sleep
from unittest.mock import patch

import pytest
from emt_gateway.journal_archive import AsyncFileJournalArchive


def offer(archive, **kwargs):
    return archive.offer(**{"kind": "K", "command_id": "c", "correlation_id": "r",
                            "payload_hash": "a" * 64, **kwargs})


def test_archive_credits_cover_writing_batch_and_bytes_until_fsync(tmp_path):
    archive = AsyncFileJournalArchive(tmp_path / "a.emtj", capacity=2,
                                      maximum_pending_identity_bytes=134)
    entered, release = Event(), Event()
    original = archive._journal.append_batch

    def blocked(rows):
        entered.set()
        assert release.wait(5)
        return original(rows)

    try:
        with patch.object(archive._journal, "append_batch", side_effect=blocked):
            assert offer(archive)
            assert entered.wait(2)
            assert offer(archive)
            assert not offer(archive)
            status = archive.snapshot()
            assert status.pending_records == 2
            assert status.pending_identity_bytes == 134
            assert status.writing_records == 1
            with pytest.raises(TimeoutError):
                archive.close(timeout_seconds=0.01)
            assert archive.snapshot().pending_records == 2
            release.set()
            archive.close()
        status = archive.snapshot()
        assert status.persisted == 2 and status.rejected == 1
        assert status.pending_records == status.pending_identity_bytes == status.writing_records == 0
        assert status.peak_pending_records == 2
    finally:
        release.set()
        archive.close()


def test_archive_invalid_and_oversized_hints_do_not_poison_replica_writer(tmp_path):
    with AsyncFileJournalArchive(tmp_path / "a.emtj", maximum_pending_identity_bytes=67) as archive:
        for values in ({"correlation_id": "r" * 4097}, {"correlation_id": "界" * 1400},
                       {"payload_hash": "bad"}, {"kind": ""}, {"command_id": 1},
                       {"correlation_id": "\ud800"}, {"correlation_id": "rr"}):
            assert not offer(archive, **values)
        assert offer(archive)
    status = archive.snapshot()
    assert status.persisted == 1 and status.rejected == 7 and status.failed == 0
    assert status.pending_records == status.pending_identity_bytes == 0


def test_archive_failure_settles_writing_and_queued_credits_once(tmp_path):
    archive = AsyncFileJournalArchive(tmp_path / "a.emtj", capacity=3, maximum_batch_size=1)
    entered, release = Event(), Event()

    def failed(rows):
        entered.set()
        assert release.wait(5)
        raise OSError("injected replica disk failure")

    try:
        with patch.object(archive._journal, "append_batch", side_effect=failed):
            assert offer(archive)
            assert entered.wait(2)
            assert offer(archive) and offer(archive)
            release.set()
            deadline = monotonic() + 3
            while archive.snapshot().failed != 3 and monotonic() < deadline:
                sleep(0.001)
            assert not offer(archive)
            archive.close()
        status = archive.snapshot()
        assert status.offered == status.failed + status.rejected == 4
        assert status.persisted == status.pending_records == status.pending_identity_bytes == 0
        assert archive._queue.empty()
    finally:
        release.set()
        archive.close()


@pytest.mark.parametrize("kwargs", [{"capacity": True}, {"capacity": 65537},
                                    {"maximum_batch_size": 1025},
                                    {"maximum_pending_identity_bytes": 0}])
def test_invalid_archive_budget_creates_no_files(tmp_path, kwargs):
    with pytest.raises(ValueError):
        AsyncFileJournalArchive(tmp_path / "a.emtj", **kwargs)
    assert not list(tmp_path.iterdir())
