import csv
from collections import Counter

import pytest
from tools.benchmarks import ems_preowner as pre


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
    rows[0][0] += 1
    write()
    with pytest.raises(ValueError, match="inconsistent phases"):
        pre.read_run(path, pre.SLOW)
    rows.pop()
    write()
    with pytest.raises(ValueError, match="incomplete"):
        pre.read_run(path, pre.SLOW)
