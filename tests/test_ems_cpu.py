import pytest
from tools.benchmarks.ems_cpu import choose, counter_delta, schedule_pools

LAYOUT = {"halves": [0xff, 0xff00], "allowed": 0xfffff, "l2": [15, 240, 3840, 61440]}
LIVE = {cpu: {"busy_pct": cpu, "irq_per_s": 10, "dpc_per_s": 5} for cpu in range(16)}


def test_select_two_complete_groups_and_exclude_busiest_peer():
    plan = choose(LAYOUT, LIVE)
    assert plan["masks"] == [7, 112] and plan["hot_l2"] == [15, 240]
    assert plan["source"] == "live"
    assert "score" not in LIVE[0]
    assert choose({**LAYOUT, "l2": [15]}, LIVE)["masks"] == [0, 0]
    assert choose({**LAYOUT, "l2": [15, 7, 240]}, LIVE)["masks"] == [0, 0]
    assert choose(LAYOUT, {})["source"] == "original-halves"


def test_history_must_match_topology_and_cover_all_cores():
    history = {"layout": LAYOUT, "cores": {
        str(cpu): {"switches_per_s": 12, "dpc_p99_us": 1, "dpc_max_us": 2, "dpc_us_per_s": 40,
                   "isr_p99_us": 1, "isr_max_us": 2, "isr_us_per_s": 30} for cpu in LIVE}}
    for cpu in range(4):
        history["cores"][str(cpu)]["dpc_max_us"] = 200
        history["cores"][str(cpu)]["dpc_p99_us"] = 100
    plan = choose(LAYOUT, LIVE, history)
    assert plan["source"] == "live+etw"
    assert plan["masks"][0] == 112
    assert choose(LAYOUT, LIVE, {**history, "layout": {}})["source"] == "live"
    del history["cores"]["5"]
    assert choose(LAYOUT, LIVE, history)["source"] == "live"


def test_cpu_counter_overflow_and_invalid_time():
    assert counter_delta([(10, 20, 0xfffffffe, 8)], [(15, 40, 1, 10)], .5)[0] == {
        "busy_pct": 75, "irq_per_s": 6, "dpc_per_s": 4}
    with pytest.raises(ValueError):
        counter_delta([(10, 20, 1, 2)], [(9, 19, 1, 2)], 1)


def test_burst_counts_nested_interrupt_once_and_excludes_idle_gaps():
    from tools.benchmarks.ems_cpu import burst_metrics

    # 60 us + 40 us with a 1 us gap. The ISR inside the first DPC is already covered.
    result = burst_metrics([(610, 1010), (0, 600), (1, 201), (1021, 1521)], 10_000_000, 2)
    assert result == {"burst_max_us": 100.0, "burst_ge50_per_s": 1.0, "burst_ge100_per_s": 0.5}
    assert not any(burst_metrics([], 10_000_000, 1).values())


def test_back_to_back_interrupts_demote_the_noisy_cluster():
    row = dict(switches_per_s=1, dpc_p99_us=1, dpc_max_us=65, dpc_us_per_s=1,
               isr_p99_us=1, isr_max_us=1, isr_us_per_s=1)
    cores = {str(i): {**row, "burst_max_us": 165 if i < 4 else 65,
                      "burst_ge50_per_s": 1, "burst_ge100_per_s": int(i < 4)} for i in LIVE}
    history = {"layout": LAYOUT, "cores": cores}
    quiet = {i: LIVE[0] for i in LIVE}
    assert choose(LAYOUT, quiet, history)["masks"] == [112, 1792]
    del cores["0"]["burst_max_us"]
    assert choose(LAYOUT, quiet, history)["masks"] == [7, 112]


def test_driver_gets_quieter_migratable_pair_without_changing_original_masks():
    quiet = {i: LIVE[0] for i in LIVE}
    core = dict(switches_per_s=1, dpc_p99_us=1, dpc_max_us=70, dpc_us_per_s=1,
                isr_p99_us=1, isr_max_us=1, isr_us_per_s=1, burst_max_us=70,
                burst_ge50_per_s=1, burst_ge100_per_s=0)
    history = {"layout": LAYOUT, "cores": {str(i): dict(core) for i in LIVE}}
    for i in range(4, 16):
        history["cores"][str(i)]["burst_ge100_per_s"] = 0.2
    before = choose(LAYOUT, quiet, history)
    result = schedule_pools(before)
    assert result["efficient_masks"] == before["masks"] == [7, 112]
    assert result["masks"] == [48, 3] and result["hot_l2"] == [240, 15]
    assert schedule_pools(choose(LAYOUT, quiet))["masks"] == [7, 112]
    assert schedule_pools(choose(LAYOUT, {}))["masks"] == [0, 0]
