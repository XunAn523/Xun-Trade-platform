import pytest
from tools.benchmarks.journal_channel import run_trial


@pytest.mark.parametrize("mode", ["lock", "spsc"])
@pytest.mark.parametrize("profile", ["python_boundary", "file_journal"])
@pytest.mark.parametrize("rate", [0, 100])
def test_benchmark_accounts_for_rejection_and_durable_recovery(tmp_path, mode, profile, rate):
    result = run_trial(
        mode=mode, profile=profile, count=32, capacity=2, rate=rate, journal_root=tmp_path
    )
    assert result["completed"] + result["rejected"] == 32
    assert result["unresolved"] == result["failed"] == 0
    assert result["peak_inflight"] <= 2
    assert result["latency"]["count"] == result["completed"]
    assert result["generator_lateness"]["count"] == 32
    if profile == "file_journal":
        assert result["recovered_records"] == result["completed"]


@pytest.mark.parametrize(
    "kwargs",
    [
        {"count": True},
        {"capacity": 0},
        {"rate": float("nan")},
        {"rate": 0.00001},
        {"count": 100001},
    ],
)
def test_benchmark_rejects_unbounded_workload(kwargs):
    with pytest.raises(ValueError):
        run_trial(mode="spsc", profile="python_boundary", **kwargs)
