import pytest
from tools.benchmarks.hybrid_mixed_load import MixedLoadConfig, run_mixed


@pytest.mark.parametrize("mixed", [False, True])
def test_real_mixed_workload_has_separate_pids_exact_facts_and_closed_credits(tmp_path, mixed):
    result = run_mixed(MixedLoadConfig(duration_seconds=2, shards=1), mixed=mixed, journal_root=tmp_path)
    assert result["status"] == "passed", result["checks"]
    assert result["offered"] == result["completed"] == 4
    assert result["unresolved"] == result["rejected"] == result["failed"] == 0
    if mixed:
        background = result["background"]
        assert background["queries"] > 0 and background["projected_lsn"] > 64
        assert background["archive"]["pending_records"] == 0
        assert background["archive"]["sealed_segments"] > 0
        assert background["archive"]["peak_pending_records"] <= 64
        assert background["archive"]["peak_pending_identity_bytes"] <= 128 * 1024
        assert background["disk_bytes"] < 64 * 1024**2
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("kwargs", [{"duration_seconds": 121}, {"shards": 3},
                                    {"rate_per_account": 9}, {"burst_size": 17},
                                    {"duration_seconds": 120, "rate_per_account": 8},
                                    {"maximum_threads": 12}, {"roundtrip_limit_ms": 0}])
def test_mixed_configuration_rejects_unbounded_run_before_start(kwargs):
    with pytest.raises(ValueError, match="budgets"):
        MixedLoadConfig(**kwargs)
