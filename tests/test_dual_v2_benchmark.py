import copy
import sys

import pytest
from tools.benchmarks.dual_channel_ems_tails import observations, tail_summary
from tools.benchmarks.dual_channel_outliers import inspect
from tools.benchmarks.dual_channel_tail_probe import ProbeRuntime, Recorder, summarize
from tools.benchmarks.dual_channel_v2 import (
    METRICS,
    analyze,
    hot_latency_gate,
    isolate_workers,
    quantiles,
    run_trial,
)
from xuanling_tradecore.dual_channel_v2.config import Config
from xuntrade_omsems import _dual_v2


@pytest.mark.parametrize("extra", [
    {"rate": 100000}, {"orders": 10001}, {"warmup": 257}, {"ems_highest": True},
    {"driver_above_normal": True}, {"efficiency_pools": False},
])
def test_short_probe_limits(tmp_path, extra):
    options = {"rate": 500000, "orders": 10000, "efficiency_pools": True, **extra}
    with pytest.raises(ValueError, match="priority 15"):
        run_trial(tmp_path / "invalid", priority_15=True, **options)
    assert not (tmp_path / "invalid").exists()


def test_isolation_never_expands_worker_affinity_or_touches_owner():
    class Process:
        def __init__(self, cpus):
            self.cpus = cpus

        def cpu_affinity(self, new=None):
            if new is not None:
                self.cpus = list(new)
            return self.cpus

    workers = {role: Process([1, 2, 3]) for role in ("capture", "wal", "oms", "snapshot", "owner")}
    placement = isolate_workers(workers, (4, 8, 3, True))
    assert all(cpus == [1] for cpus in placement["workers"].values())
    assert workers["owner"].cpus == [1, 2, 3]
    with pytest.raises(ValueError, match="partition"):
        isolate_workers(workers, (4, 8, 7, False))
    with pytest.raises(RuntimeError, match="no allowed"):
        isolate_workers(workers, (4, 8, 1, False))


def test_driver_priority_conflict(tmp_path):
    with pytest.raises(ValueError, match="choose one driver thread priority"):
        run_trial(tmp_path / "invalid", driver_highest=True, driver_above_normal=True)


def test_strict_hot_latency_includes_all_offers(tmp_path):
    spans = {"scheduled_to_strategy": [99_999, 100_000]}
    gate = hot_latency_gate(spans, 2, limit_ns=100_000)
    assert not gate["passed"] and gate["orders_at_or_above_limit"] == 1
    assert gate["orders_at_or_above_1ms"] == 0
    assert not hot_latency_gate(spans, 3, limit_ns=100_000)["complete"]
    with pytest.raises(ValueError, match="conflicting"):
        run_trial(tmp_path / "bad", efficiency_pools=True, driver_pool=True)


def test_hot_latency_gate_requires_all_planned_orders():
    assert hot_latency_gate({"scheduled_to_strategy": [999999]}, 1)["passed"]
    assert not hot_latency_gate({"scheduled_to_strategy": [1000000]}, 1)["passed"]
    assert not hot_latency_gate({"scheduled_to_strategy": [1000]}, 2)["passed"]
    assert not hot_latency_gate({"scheduled_to_strategy": []}, 0)["passed"]


def test_nearest_rank_quantiles_and_empty():
    assert quantiles(range(1, 10001)) == {"count": 10000, "p50_us": 5, "p99_us": 9.9,
                                          "p999_us": 9.99, "max_us": 10}
    assert quantiles([])["p99_us"] is None
    with pytest.raises(ValueError, match="negative"):
        quantiles([-1])


def test_trace_budget_validation():
    for n in (-1, 1, 7, 9, 2**21, True, .5):
        with pytest.raises(ValueError, match="trace_capacity"):
            Config(trace_capacity=n)
    assert Config(trace_capacity=0).trace_capacity == 0


def fixture():
    driver = {"rows": [[1, 1, 10, 11, 30, 31, 40, 11, 1, 1, ""]], "errors": 0, "settled": True}
    lanes = [{"dropped": 0, "rows": [[20, 1, 0, 0, 1, 1], [21, 1, 0, 0, 2, 1],
                                     [15, 1, 10, 1, 3, 1], [22, 2, 11, 1, 3, 1],
                                     [35, 3, 14, 1, 3, 1]]},
             {"dropped": 0, "rows": [[t + 1, seq, 0, 0, 4, 0] for t, seq in [(15, 1), (22, 2), (35, 3)]]},
             {"dropped": 0, "rows": [[60, 3, 1, 0, 5, 0]]},
             {"dropped": 0, "rows": [[50, seq, 0, 0, 6, 0] for seq in (1, 2, 3)]}]
    return driver, lanes


def test_batch_ack_expansion_and_invalid_measurements():
    driver, lanes = fixture()
    report, samples = analyze(driver, lanes, True)
    assert not report["errors"]
    assert samples["fact_to_durable"] == [45, 38, 25]
    assert samples["command_to_sdk"] == [9]
    assert samples["to_owner"] == []  # Legacy fixture.
    with_pickup = copy.deepcopy(lanes)
    with_pickup[0]["rows"][0][2] = 14
    result, timed = analyze(driver, with_pickup, True)
    assert not result["errors"]
    assert timed["to_owner"] == [3] and timed["owner_to_sdk"] == [6]
    with_pickup[0]["rows"][0][2] = 21
    assert analyze(driver, with_pickup, True)[0]["errors"]
    assert samples["sdk_to_reply"] == [9]
    assert samples["reply_to_callback"] == [1]
    assert samples["callback_to_fact"] == [4]
    assert samples["fact_to_strategy"] == [5]
    assert samples["scheduled_to_strategy"] == [30]
    broken = copy.deepcopy(lanes)
    broken[0]["rows"][-1][2] = 10
    assert analyze(driver, broken, True)[0]["errors"]
    for mutation in ("overflow", "duplicate", "missing", "causality", "overlap"):
        broken = copy.deepcopy(lanes)
        if mutation == "overflow":
            broken[0]["dropped"] = 1
        elif mutation == "duplicate":
            broken[0]["rows"].append(broken[0]["rows"][0])
        elif mutation == "missing":
            broken[3]["rows"].pop()
        elif mutation == "causality":
            broken[0]["rows"][0][0] = 1
        elif mutation == "overlap":
            broken[2]["rows"].append([65, 2, 1, 0, 5, 0])
        assert analyze(driver, broken, True)[0]["errors"]


@pytest.mark.parametrize("trace,deadline", [(True, 5000), (False, 5000), (True, 0)])
def test_native_driver_actual_five_process_chain(tmp_path, trace, deadline):
    report, samples = run_trial(tmp_path / "run", orders=32, warmup=8, rate=500, trace=trace,
                                deadline_ms=deadline, lanes=4 if trace else 1,
                                driver_above_normal=sys.platform == "win32" and not trace,
                                driver_highest=sys.platform == "win32" and trace,
                                ems_highest=sys.platform == "win32" and trace,
                                ems_performance_pool=bool(_dual_v2.owner_pool_mask()) and trace,
                                driver_pool=bool(_dual_v2.owner_pool_mask()) and trace,
                                efficiency_pools=all(_dual_v2.efficiency_pool_masks()) and not trace)
    assert report["config"]["ems_efficiency_pools"] == (all(_dual_v2.efficiency_pool_masks()) and not trace)
    assert report["driver_pool"] == (bool(_dual_v2.owner_pool_mask()) and trace)
    assert report["config"]["ems_highest"] == (sys.platform == "win32" and trace)
    assert report["config"]["ems_performance_pool"] == (bool(_dual_v2.owner_pool_mask()) and trace)
    assert report["driver_above_normal"] == (sys.platform == "win32" and not trace)
    assert report["measurement_valid"], report["errors"]
    assert report["counts"]["offered"] == 32
    assert len({v["pid"] for v in report["final"]["workers"].values()}) == 5
    assert all(v["exitcode"] == 0 for v in report["final"]["workers"].values())
    if deadline:
        assert report["counts"]["sdk_accepted"] == 32
        assert len(samples["callback_to_strategy"]) == 32
        assert len(samples["scheduled_to_strategy"]) == len(samples["reply_to_callback"]) == 32
        if trace:
            for i in range(32):
                assert samples["to_owner"][i] + samples["owner_to_sdk"][i] == samples["command_to_sdk"][i]
                assert sum(samples[k][i] for k in (
                    "scheduling_lateness", "command_to_sdk", "sdk_call", "sdk_to_reply",
                    "reply_to_callback", "callback_to_fact", "fact_to_strategy",
                )) == samples["scheduled_to_strategy"][i]
        for name in METRICS:
            if trace:
                assert len(samples[name]) == (96 if name.startswith("fact_") else 32)
    else:
        assert report["counts"]["expired"] == report["counts"]["refused"] == 32
        assert all(not samples[name] for name in METRICS)
    if not trace:
        assert all(not samples[name] for name in METRICS if name != "callback_to_strategy")


def test_probe_bounded_recording():
    rec = Recorder(capacity=2)
    measured = rec.wrap("fixture", lambda: 42)
    assert [measured() for _ in range(3)] == [42, 42, 42]
    assert len(rec.rows) == 2 and rec.dropped == 1
    assert all(row[2] >= row[1] and row[3] >= 0 for row in rec.rows)


def test_outlier_timeline_matches_known_intervals():
    driver, lanes = fixture()
    result = inspect({"driver": driver, "traces": lanes})
    assert result["command_to_sdk"]["max_ns"] == 9
    assert result["sdk_call"]["max_ns"] == 1
    assert result["callback_to_strategy"]["max_ns"] == 9
    assert result["fact_to_oms"]["max_ns"] == 35
    assert result["fact_to_durable"]["max_ns"] == 45


def test_ems_tail_segments_and_causality():
    driver, lanes = fixture()
    raw = {"driver": driver, "traces": lanes}
    row = observations(raw, "fixture")[0]
    assert row["durations_ns"] == {
        "command_to_sdk": 9, "sdk_call": 1, "callback_to_strategy": 9,
        "attempt_to_intent": 4, "intent_to_sdk": 5,
        "callback_to_fact": 4, "fact_to_strategy": 5, "scheduling_lateness": 1,
    }
    assert row["prior_unfinished_at_attempt"] == 0
    # A fact after strategy receipt must never become a plausible tail attribution.
    driver["rows"][0][6] = 34
    with pytest.raises(ValueError, match="noncausal"):
        observations(raw, "broken")


def test_ems_tail_rank_ties_and_dominance():
    driver, lanes = fixture()
    base = observations({"driver": driver, "traces": lanes}, "fixture")[0]
    rows = [copy.deepcopy(base) for _ in range(1000)]
    rows[-1]["durations_ns"].update(command_to_sdk=20000, attempt_to_intent=19995)
    rows[-1]["prior_unfinished_at_attempt"] = 2
    result = tail_summary(rows, "command_to_sdk")
    assert result["p999_rank_one_based"] == 999
    assert result["tail_at_or_above_p999_count"] == 1000  # Includes all equal-to-threshold samples.
    assert result["strictly_above_p999_count"] == 1
    assert result["dominant_segment_counts"] == {"intent_to_sdk": 999, "attempt_to_intent": 1}
    assert result["over_10us_count"] == result["tail_prior_unfinished_count"] == 1
    assert sum(result["tail_segment_share"].values()) == pytest.approx(1)


def test_ems_prior_unfinished_counts_actual_overlap():
    raw = {"driver": {"rows": []}, "traces": []}
    for index, shift in enumerate((0, 14, 100)):
        driver, lanes = fixture()
        row = driver["rows"][0]
        row[0] += index
        row[2:7] = [stamp + shift for stamp in row[2:7]]
        raw["driver"]["rows"].append(row)
        for trace in lanes[0]["rows"]:
            trace[0] += shift
            if trace[4] in (1, 2):
                trace[1] += index
            else:
                trace[1] += 3 * index
                trace[3] += index
        raw["traces"].append(lanes[0])
    rows = observations(raw, "overlap")
    assert [row["prior_unfinished_at_attempt"] for row in rows] == [0, 1, 0]


def test_flush_cpu_pairing_and_batch_queue_decomposition():
    traces = [{"rows": [[10, 1, 10, 1, 3, 1], [11, 1, 0, 0, 4, 0], [70, 1, 1, 0, 5, 0]]}]
    for stage in range(7, 12):
        begin = 20 + (stage - 7) * 10
        traces[0]["rows"].extend([[begin + 10, 1, begin, 1, stage, 0],
                                   [begin + 10, 1, 2, 1, stage + 5, 0]])
    result = summarize({"driver": {"begin_ns": 1, "end_ns": 100}, "traces": traces},
                       {"rows": [["oms_pump", 71, 90, 5, 0, 1]], "dropped": 0})
    assert not result["errors"]
    flush = result["stages"]["wal_data_flush"]["largest_spans"][0]
    assert flush["thread_cpu_ns"] == 2 and flush["non_cpu_ns_estimate"] == 8
    batch = result["slowest_batches"][0]
    assert batch["first_fact_to_ack_ns"] == 60
    assert batch["published_to_final_encode_ns"] == 10
    assert batch["final_encode_to_ack_ns"] == 50


def test_diagnostic_five_process_spans(tmp_path):
    import gzip
    import json

    folder = tmp_path / "probe"
    report, _ = run_trial(folder, orders=64, warmup=8, rate=500, runtime_factory=ProbeRuntime)
    assert report["measurement_valid"], report["errors"]
    raw = json.loads(gzip.decompress((folder / "raw.json.gz").read_bytes()))
    oms = json.loads(gzip.decompress((folder / "wal/oms-probe.json.gz").read_bytes()))
    # Short trials need not include a periodic snapshot after warmup; validate all recorded spans.
    assert oms["dropped"] == 0 and all(not r[0].startswith("snapshot_") for r in oms["rows"])
    detail = summarize(raw, oms)
    assert "wal_data_flush" in detail["stages"] and "oms_pump" in detail["stages"]
    assert all(r[2] >= r[1] for r in oms["rows"])
