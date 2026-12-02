import tracemalloc
from unittest.mock import patch

import pytest
from tools.benchmarks.hybrid_profile import profile_file_owner


def test_profile_captures_real_writer_fsync_and_owner_without_side_effect_duplication(tmp_path):
    result = profile_file_owner(orders=4, journal_root=tmp_path)
    measurement = result["measurement"]
    assert measurement["completed"] == 4
    assert measurement["command_records"] == 8
    assert measurement["event_records"] == 4
    assert measurement["unresolved"] == 0
    assert any("fsync" in row["function"] for row in result["writer_profile"])
    assert any(row["function"] == "encode_entries" for row in result["main_profile"])
    assert result["traced_peak_bytes"] >= result["traced_current_bytes"]
    assert not tracemalloc.is_tracing()


def test_profile_failure_releases_instrumentation_and_invalid_bounds_start_no_work():
    with patch("tools.benchmarks.hybrid_profile.run", side_effect=RuntimeError("injected")):
        with pytest.raises(RuntimeError, match="injected"):
            profile_file_owner(orders=1)
    assert not tracemalloc.is_tracing()
    for orders in (True, 0, 513):
        with pytest.raises(ValueError, match="orders"):
            profile_file_owner(orders=orders)
