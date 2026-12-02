from tools.benchmarks.group_commit_baseline import run_group_commit


def test_group_commit_benchmark_reconciles_durable_records_and_credits(tmp_path):
    result = run_group_commit(
        submitters=4, requests=4, records_per_request=2, inflight=1, journal_root=tmp_path
    )
    assert result["offered"] == result["completed"] + result["rejected"] == 16
    assert result["failed"] == result["unresolved"] == 0
    assert result["recovered_records"] == result["completed"] * 2
    assert result["capacity"]["peak_requests"] == 1
    assert result["capacity"]["records"] == 0
    assert result["capacity"]["bytes"] == 0
    assert sum(result["flush_batch_sizes"]) == result["recovered_records"]
