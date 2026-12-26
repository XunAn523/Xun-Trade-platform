from tools.benchmarks.ems_attribution import PHASES, classify, installed


def test_thresholds_use_entire_span_not_one_stage():
    def row(n):
        phases = dict.fromkeys(PHASES, 0)
        phases.update(driver_late=10000, to_owner=n-10000)
        return {**phases, "sequence": n, "scheduled_to_strategy": n, "callback": 0}

    report, cases = classify(row(n) for n in (29999, 30000, 50000, 100000))
    assert report["thresholds"]["scheduled_to_strategy"] == {"ge_30us": 3, "ge_50us": 2, "ge_100us": 1}
    assert report["thresholds"]["to_owner"]["ge_100us"] == 0
    assert report["largest_phase"]["ge_100us"] == {"to_owner": 1}
    assert [r["sequence"] for r in cases] == [30000, 50000, 100000]
    assert installed([[1]], {"scheduling_lateness": []})[0]["coverage"] == "incomplete"
