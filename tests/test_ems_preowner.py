import csv
from collections import Counter

import pytest
from tools.benchmarks import ems_preowner as pre


@pytest.mark.parametrize("flags", [
    ["--efficiency-pools"],
    ["--efficiency-pools", "--fast-only", "--baseline-calibrated"],
    ["--fast-only"],
    ["--fast-only", "--efficiency-pools", "--driver-highest"],
    ["--fast-only", "--efficiency-pools", "--above-normal"],
])
def test_priority_15_only_for_short_isolated_probes(monkeypatch, tmp_path, flags, capsys):
    monkeypatch.setattr("sys.argv", ["ems_preowner", "before", "after", str(tmp_path / "out"),
                                    "--priority-15", *flags])
    with pytest.raises(SystemExit) as error:
        pre.main()
    assert error.value.code == 2 and "priority 15" in capsys.readouterr().err
    assert not (tmp_path / "out").exists()


def test_counterbalanced_rate_and_build_order():
    runs = list(pre.schedule(4))
    assert len(runs) == len(set(runs)) == 48
    leaders = Counter()
    for a, b in zip(runs[::2], runs[1::2], strict=True):
        assert a[:3] == b[:3] and {a[3], b[3]} == {"before", "after"}
        leaders[a[1], a[3]] += 1
    assert leaders == {
        (pre.SLOW, "before"): 2,
        (pre.SLOW, "after"): 2,
        (pre.FAST, "before"): 10,
        (pre.FAST, "after"): 10,
    }
    for block in range(4):
        for build in ("before", "after"):
            counts = Counter(rate for i, rate, _, name in runs if i == block and name == build)
            assert counts == {pre.SLOW: 1, pre.FAST: 5}
            assert (
                counts[pre.SLOW] * pre.COUNT / pre.SLOW == counts[pre.FAST] * pre.COUNT / pre.FAST
            )


def test_late_runs_and_attempt_gaps_reset_at_trial_boundary(monkeypatch):
    monkeypatch.setattr(pre, "COUNT", 3)
    assert pre.late_streaks([0, 120000, 111000, 110000, 100000, 90000], pre.SLOW) == {
        "threshold_ns": 100000,
        "streaks": 2,
        "longest_orders": 2,
        "attempt_gaps_over_threshold": 1,
        "max_attempt_gap_ns": 130000,
    }
    with pytest.raises(ValueError, match="nonmonotonic"):
        pre.late_streaks([12000, 0], pre.SLOW)


def test_owner_gap_reconstructs_callback_facts_and_concurrent_offers():
    rows = [
        dict(sequence=i, attempt=a, driver_late=0, taken=t, to_intent=t - a + 1,
             command=t - a + 2, sdk=1, scheduled_to_strategy=f - a + 2, fact_to_strategy=2)
        for i, a, t, f in [(1, 0, 1, 6), (2, 10, 60, 65), (3, 20, 50, 55)]
    ]
    gap = pre.owner_gap(rows)
    assert gap["left"] == (6, "callback_fact", 1)
    assert gap["right"] == (50, "pickup", 3)
    assert gap["gap_ns"] == 44 and gap["attempts_inside"] == 2
    assert gap["max_attempt_gap_inside_ns"] == 10


@pytest.mark.parametrize("duration,expected", [(999999, "passed"), (1000000, "failed"), (15953000, "failed")])
def test_sub_millisecond_limit_includes_schedule_and_fails_closed(tmp_path, duration, expected):
    values = {"driver_late": [duration // 2], "command": [duration - duration // 2],
              "scheduled_to_strategy": [duration]}
    gate = pre.latency_gate(values, [tmp_path / "case.csv"])
    assert gate["status"] == expected
    assert gate["orders_at_or_above_limit"] == int(duration >= 1000000)
    assert gate["slowest"]["sequence"] == 257
    result = {"cohorts": {"test": {"after": {"latency_gate": gate}}}}
    if expected == "passed":
        pre.require_sub_ms(result)
    else:
        with pytest.raises(SystemExit, match="below 1 ms"):
            pre.require_sub_ms(result)
    gate["status"] = "unavailable"
    with pytest.raises(SystemExit, match="unavailable"):
        pre.require_sub_ms(result)


@pytest.mark.parametrize("elapsed,passed", [(99999, True), (100000, False), (100001, False)])
def test_strict_100us_gate_includes_late_driver(tmp_path, elapsed, passed):
    values = {"driver_late": [elapsed - 1000], "command": [1000], "scheduled_to_strategy": [elapsed]}
    gate = pre.latency_gate(values, [tmp_path / "fast.csv"], pre.HUNDRED_US)
    result = {"cohorts": {"fast": {"after": {"gate_100us": gate}}}}
    assert gate["at_or_above_limit"]["command"] == 0
    assert gate["orders_at_or_above_limit"] == int(not passed)
    if passed:
        pre.require_under_100us(result)
    else:
        with pytest.raises(SystemExit, match="100 us"):
            pre.require_under_100us(result)
    gate["status"] = "unavailable"
    with pytest.raises(SystemExit):
        pre.require_under_100us(result)


def test_elapsed_time_reconstruction_and_integrity(tmp_path, monkeypatch):
    monkeypatch.setattr(pre, "COUNT", 2)
    path = tmp_path / "sample.csv"
    fields = "command sdk callback to_intent intent_to_sdk driver_late to_owner owner_to_sdk callback_to_fact fact_to_strategy".split()
    rows = [
        [20100, 0, 200, 19900, 200, 0, 20000, 100, 100, 100],
        [400, 100, 200, 300, 100, 2000, 200, 200, 100, 100],
    ]

    def write():
        with path.open("w", newline="", encoding="ascii") as stream:
            out = csv.writer(stream)
            out.writerow(fields)
            out.writerows(rows)

    write()
    data = pre.analyze([path], pre.SLOW)
    # The slowest send and the late arrival are different orders.
    assert data["metrics"]["scheduled_to_sdk"]["max"] == 20100
    assert data["metrics"]["scheduled_to_owner"]["mean"] == 11100
    assert data["max_pickup_window"] == [[258, 12000, 12200], [257, 0, 20000]]
    assert data["pre_dominant"] == 1
    assert data["latency_gate"]["status"] == "unavailable"
    fields.extend(["sdk_to_reply", "reply_to_callback", "scheduled_to_strategy"])
    rows[0].extend([300, 100, 20700])
    rows[1].extend([0, 0, 2700])
    write()
    trace = pre.analyze([path], pre.SLOW)
    assert trace["metrics"]["scheduled_to_strategy"]["max"] == 20700
    assert trace["latency_gate"]["status"] == "passed"
    assert trace["process_faults"]["total"] is None
    fields.append("run_process_faults")
    rows[0].append(7)
    rows[1].append(7)
    write()
    assert pre.analyze([path], pre.SLOW)["process_faults"]["total"] == 7
    rows[0][-1] += 1
    write()
    with pytest.raises(ValueError, match="page fault count"):
        pre.analyze([path], pre.SLOW)
    fields.pop()
    rows[0].pop()
    rows[1].pop()
    rows[0][-1] += 1
    write()
    with pytest.raises(ValueError, match="inconsistent strategy phases"):
        pre.read_run(path, pre.SLOW)
    rows[0][-1] -= 1
    rows[0][0] += 1
    write()
    with pytest.raises(ValueError, match="inconsistent phases"):
        pre.read_run(path, pre.SLOW)
    rows.pop()
    write()
    with pytest.raises(ValueError, match="incomplete"):
        pre.read_run(path, pre.SLOW)


def test_calibrated_baseline_freezes_same_observation(monkeypatch, tmp_path):
    from tools.benchmarks import ems_cpu

    plan = dict(masks=[7, 32768], efficient_masks=[7, 112])
    calls, flags = [], []
    monkeypatch.setattr(ems_cpu, "plan", lambda: calls.append(1) or plan)
    monkeypatch.setattr(pre.subprocess, "run", lambda args, **kwargs: flags.append(args))
    monkeypatch.setattr(pre, "compare", lambda *args: {})
    monkeypatch.setattr("sys.argv", ["ems_preowner", "before", "after", str(tmp_path / "out"),
                                    "--priority-15", "--efficiency-pools", "--fast-only",
                                    "--baseline-priority-15", "--baseline-calibrated", "--blocks", "1"])
    pre.main()
    assert len(calls) == 1 and len(flags) == 10
    for cmd in flags:
        mask = "7,112" if cmd[0].name == "before" else "7,32768"
        assert f"--cpu-pools={mask}" in cmd
