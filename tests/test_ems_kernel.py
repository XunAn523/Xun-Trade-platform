import json

import pytest
from tools.benchmarks import ems_kernel as kernel
from tools.benchmarks.ems_kernel import bracket, overlap


def test_nested_interrupts_are_clipped_and_not_double_counted():
    assert overlap([(35, 45), (2, 21), (11, 24), (12, 17), (44, 55)], 10, 40) == 19
    assert overlap([(9, 10), (20, 30)], 10, 20) == 0


def test_kernel_correlation_requires_both_sides_and_no_migration():
    switch = [(1, 24, 1), (50, 24, -1)]
    assert bracket(switch, 10, 40, 24)
    assert not bracket(switch, 10, 40, 25)
    assert not bracket(switch[:1], 10, 40, 24)
    assert not bracket(switch[1:], 10, 40, 24)
    assert not bracket([switch[0], (20, 24, -1), (30, 24, 1), switch[1]], 10, 40, 24)


def test_interrupt_overlap_follows_running_cpu_through_migration():
    # CPU 24 runs until t=20. CPU 25 picks up the thread at t=40.
    switches = [(2, 24, 1), (20, 24, -1), (40, 25, 1), (90, 25, -1)]
    events = {24: [(2, 30, 68), (13, 17, 67), (41, 60, 67)],
              25: [(2, 39, 68), (46, 65, 69)]}
    data = kernel.kernel_interval(switches, events, 10, 50, 1_000_000_000)
    assert data["coverage"] == "verified"
    assert data["switch_outs"] == data["migrations"] == 1
    assert data["running_cpus"] == [24, 25]
    assert data["off_cpu_ns"] == 20 and data["unexplained_ns"] == 6
    assert data["isr_ns"] == 4 and data["dpc_ns"] == data["combined_ns"] == 14
    # A stall can begin before the order arrived and outlast it.
    off = kernel.kernel_interval(switches, events, 21, 38, 1_000_000_000)
    assert off["off_cpu_ns"] == 17 and not off["combined_ns"] and not off["running_cpus"]


@pytest.mark.parametrize("switches", [
    [], [(2, 1, 1)], [(40, 1, -1)], [(2, 1, 1), (40, 2, -1)],
    [(2, 1, 1), (15, 1, 1), (40, 1, -1)],
])
def test_partial_or_contradictory_switches_leave_overlap_unknown(switches):
    trace = kernel.kernel_interval(switches, {1: [(2, 40, 67)]}, 10, 20, 1_000_000_000)
    assert trace["coverage"] != "verified" and "combined_ns" not in trace


def sample():
    return dict(sequence=257, producer=1, attempt=30_000, driver_late=30_000, attempt_ns=130_000,
                pre_release_ns=130_100, post_release_ns=130_200, observed_ns=179_900,
                prepare=100, release_window=100, handoff_min=49_700, observed_to_owner=100,
                ahead=2, depth=3, handlers=1, previous_poll_ns=79_900, previous_cpu=24, cpu=24,
                cycle_start_ns=79_000, cycle_end_ns=179_900, thread_cycles=800,
                to_owner=50_000, owner_to_sdk=0, sdk=0, sdk_to_reply=0, reply_to_callback=0,
                callback=20_000, callback_to_fact=15_000, fact_to_strategy=5_000,
                scheduled_to_strategy=100_000, owner_tid=1, driver_tid=2, qpc_ticks=100_000,
                qpc_hz=1_000_000_000, anchor_ns=100_000, anchor_width_ns=0)


def test_per_order_limits_coverage_and_dominant_phase(monkeypatch, tmp_path):
    row = sample()
    monkeypatch.setattr(kernel, "read_run", lambda *a: [row])
    stats = dict(frequency=1_000_000_000, first=1000, last=300_000)
    events = {24: [(140_000, 150_000, 68)], 16: [(105_000, 110_000, 67)]}
    switches = {1: [(5000, 24, 1), (280_000, 24, -1)],
                2: [(5000, 16, 1), (280_000, 16, -1)]}
    trial = kernel.correlate(tmp_path / "diagnostic.csv", stats, events, switches)
    assert trial["coverage"] == "bracketed"
    assert trial["thresholds"]["scheduled_to_strategy"] == {"ge_30us": 1, "ge_50us": 1, "ge_100us": 1}
    assert trial["thresholds"]["to_owner"] == {"ge_30us": 1, "ge_50us": 1, "ge_100us": 0}
    assert trial["thresholds"]["driver_late"] == {"ge_30us": 1, "ge_50us": 0, "ge_100us": 0}
    assert trial["thresholds"]["poll_gap"]["ge_100us"] == 1
    event, = trial["anomalies"]
    assert event["largest_phase"] == "to_owner"
    assert event["evidence"]["driver_late"]["isr_ns"] == 5000
    assert event["evidence"]["to_owner"]["combined_ns"] == 10_000
    assert {"to_owner.dpc", "driver_late.isr", "backlog_at_poll"} <= set(event["labels"])
    stats["first"] = 129_999
    trial = kernel.correlate(tmp_path / "diagnostic.csv", stats, events, switches)
    assert trial["coverage"] == "outside"
    assert trial["anomalies"][0]["evidence"]["driver_late"]["coverage"] == "outside"


def test_samples_only_cli_preserves_unexplained_orders(monkeypatch, tmp_path):
    result = tmp_path / "out.json"
    (tmp_path / "etw-0.csv").touch()
    monkeypatch.setattr(kernel, "read_run", lambda *a: [sample()])
    monkeypatch.setattr("sys.argv", ["ems_kernel", "--samples-only", str(tmp_path), "--output", str(result)])
    kernel.main()
    report = json.loads(result.read_text())
    assert report["mode"] == "samples_only" and report["anomaly_count"] == 1
    order, = report["runs"][0]["anomalies"]
    assert order["evidence"]["to_owner"]["coverage"] == "samples_only"
    assert "incomplete_kernel_coverage" in order["labels"]


def test_hidden_etw_buffer_loss_does_not_imply_off_cpu(monkeypatch, tmp_path):
    monkeypatch.setattr(kernel, "read_run", lambda *a: [sample()])
    stats = dict(frequency=1_000_000_000, first=1000, last=300_000)
    switches = {1: [(5000, 24, 1), (280_000, 24, -1)],
                2: [(5000, 16, -1), (280_000, 16, 1)]}
    trial = kernel.correlate(tmp_path / "test.csv", stats, {}, switches)
    assert trial["schedule_verified"] == {"owner": True, "driver": False}
    evidence = trial["anomalies"][0]["evidence"]["driver_late"]
    assert evidence["coverage"] == "unverified_schedule" and "off_cpu_ns" not in evidence


def test_corrupt_pickup_and_clock_metadata_are_rejected():
    with pytest.raises(ValueError, match="pickup timeline"):
        kernel.validate_diagnostics([{**sample(), "release_window": 1}], False)
    with pytest.raises(ValueError, match="ETW metadata"):
        kernel.validate_diagnostics([sample(), {**sample(), "owner_tid": 3}], True)


def test_modules_are_clipped_and_nested_windows_never_add_up():
    events = {2: [(0, 80_000, 68, "one.sys"), (50_000, 110_000, 69, "one.sys"),
                  (70_000, 90_000, 67, "unknown")]}
    data = kernel.kernel_interval([(0, 2, 1), (200_000, 2, -1)], events, 10_000, 100_000, 1_000_000_000)
    assert data["module_overlap_ns"] == {"dpc/one.sys": 90_000, "isr/unknown": 20_000}
    assert data["combined_ns"] == 90_000
    order = {"scheduled_to_strategy": 100_000, "evidence": {"to_owner": data, "handoff": data}}
    gap = {"scheduled_to_strategy": 100_000, "evidence": {"poll_gap": data}}
    result = kernel.module_summary(events, [order, gap], 1_000_000_000)
    assert result["dpc/one.sys"]["events"] == 2
    assert result["dpc/one.sys"]["late_orders_with_50us_overlap"] == 1
    assert result["isr/unknown"]["late_orders_with_overlap"] == 1
    assert result["isr/unknown"]["late_orders_with_50us_overlap"] == 0
