"""Post-drain per-order phase attribution for the installed offline probe and paired native runs."""
import argparse
import json
from collections import Counter
from pathlib import Path

from tools.benchmarks.ems_kernel import LIMITS, PHASES
from tools.benchmarks.ems_preowner import read_run

SAMPLE_NAMES = {"driver_late": "scheduling_lateness", "sdk": "sdk_call"}
METRICS = ("scheduled_to_strategy", "to_owner", "callback", "driver_late")


def classify(rows):
    counts = {name: Counter() for name in METRICS}
    leading = {limit: Counter() for limit in LIMITS}
    anomalies = []
    total = 0
    for r in rows:
        total += 1
        span = r["scheduled_to_strategy"]
        if sum(r[k] for k in PHASES) != span or min(r[k] for k in PHASES) < 0:
            raise ValueError("inconsistent per-order timeline")
        if span < LIMITS[0]:
            continue
        key = max(PHASES, key=r.get)
        for limit in LIMITS:
            if span >= limit:
                leading[limit][key] += 1
            for metric in METRICS:
                if r[metric] >= limit:
                    counts[metric][limit] += 1
        anomalies.append({"sequence": r["sequence"], "scheduled_to_strategy": span,
                          "largest_phase": key, "phases_ns": {k: r[k] for k in PHASES}})
    summary = {
        "orders": total, "coverage": "stage_timestamps_only",
        "thresholds": {name: {f"ge_{n // 1000}us": hits[n] for n in LIMITS} for name, hits in counts.items()},
        "largest_phase": {f"ge_{n // 1000}us": dict(leading[n]) for n in LIMITS},
    }
    return summary, anomalies


def installed(rows, samples):
    # Rejected or missing rows must never shift indices between stage arrays.
    n = len(rows)
    names = [SAMPLE_NAMES.get(k, k) for k in PHASES] + ["scheduled_to_strategy", "callback_to_strategy"]
    if not n or any(len(samples[key]) != n for key in names):
        return {"coverage": "incomplete", "orders": n}, []
    return classify({"sequence": row[0], "scheduled_to_strategy": samples["scheduled_to_strategy"][i],
                     "callback": samples["callback_to_strategy"][i],
                     **{key: samples[SAMPLE_NAMES.get(key, key)][i] for key in PHASES}}
                    for i, row in enumerate(rows))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = {}
    for arm in ("before", "after"):
        trials = {}
        for f in sorted(args.directory.glob(f"*-500000-*-{arm}.csv")):
            summary, anomalies = classify(read_run(f, 500000))
            trials[f.name] = {**summary, "anomalies": anomalies}
        if not trials:
            parser.error(f"no native 500k trials for {arm}")
        result[arm] = trials
    if {k.removesuffix("before.csv") for k in result["before"]} != {
            k.removesuffix("after.csv") for k in result["after"]}:
        parser.error("missing paired trial")
    args.output.write_text(json.dumps(result, indent=2), encoding="utf8")


if __name__ == "__main__":
    main()
