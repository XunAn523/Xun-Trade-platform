"""Reconstruct EMS tails from existing evidence without adding hot-path probes."""
from __future__ import annotations

import argparse
import gzip
import hashlib
import heapq
import json
import math
from collections import Counter
from pathlib import Path

from tools.benchmarks.dual_channel_v2 import analyze, quantiles

PARTS = {
    "command_to_sdk": ("attempt_to_intent", "intent_to_sdk"),
    "sdk_call": (),
    "callback_to_strategy": ("callback_to_fact", "fact_to_strategy"),
}


def observations(raw, run_name):
    """Fact timestamps precede publication; segments are not pure queue/CPU times."""
    sdk = {1: {}, 2: {}}
    facts = {}
    for lane in raw["traces"]:
        for stamp, key, value, command, stage, producer in lane["rows"]:
            if stage in sdk:
                sdk[stage][producer, key] = stamp
            elif stage == 3:
                facts[producer, command, value] = stamp
    pending = []
    result = []
    # Only measured rows: warmup traces are present but are not observations.
    for row in sorted(raw["driver"]["rows"], key=lambda row: row[3]):
        seq, producer, scheduled, attempt, reply, cb_enter, cb_seen, kind, *_ = row
        if kind != 11 or not cb_seen:
            raise ValueError("EMS tail decomposition requires completed accepted commands")
        while pending and pending[0] <= attempt:
            heapq.heappop(pending)
        enter, exit_ns = sdk[1][producer, seq], sdk[2][producer, seq]
        intent, fact = facts[producer, seq, 10], facts[producer, seq, 14]
        stamps = {
            "scheduled": scheduled, "attempt": attempt, "intent": intent,
            "sdk_enter": enter, "sdk_exit": exit_ns, "reply": reply,
            "callback_enter": cb_enter, "callback_fact": fact, "callback_seen": cb_seen,
        }
        if any(a > b for a, b in zip(list(stamps.values()), list(stamps.values())[1:])):
            raise ValueError("noncausal EMS timeline")
        durations = {
            "command_to_sdk": enter - attempt, "sdk_call": exit_ns - enter,
            "callback_to_strategy": cb_seen - cb_enter,
            "attempt_to_intent": intent - attempt, "intent_to_sdk": enter - intent,
            "callback_to_fact": fact - cb_enter, "fact_to_strategy": cb_seen - fact,
            "scheduling_lateness": attempt - scheduled,
        }
        result.append({"run": run_name, "producer": producer, "command_seq": seq,
                       "prior_unfinished_at_attempt": len(pending),
                       "timestamps_ns": stamps, "durations_ns": durations})
        heapq.heappush(pending, cb_seen)
    return result


def tail_summary(rows, metric):
    if not rows:
        raise ValueError("empty EMS sample")
    ordered = sorted(rows, key=lambda row: (row["durations_ns"][metric], row["run"], row["command_seq"]))
    rank = math.ceil(len(ordered) * .999)
    at_rank = ordered[rank - 1]
    threshold = at_rank["durations_ns"][metric]
    tail = [row for row in ordered if row["durations_ns"][metric] >= threshold]
    total = sum(row["durations_ns"][metric] for row in tail)
    parts = PARTS[metric]
    dominant = Counter()
    for row in tail:
        if parts:
            durations = row["durations_ns"]
            winners = [part for part in parts if durations[part] == max(durations[p] for p in parts)]
            dominant[winners[0] if len(winners) == 1 else "tie"] += 1
    values = [row["durations_ns"][metric] for row in rows]
    return {
        "metrics": quantiles(values), "p999_rank_one_based": rank,
        "p999_sample": at_rank, "max_sample": ordered[-1],
        "tail_at_or_above_p999_count": len(tail),
        "strictly_above_p999_count": sum(value > threshold for value in values),
        "over_10us_count": sum(value > 10000 for value in values),
        "over_100us_count": sum(value > 100000 for value in values),
        "over_1ms_count": sum(value > 1000000 for value in values),
        "dominant_segment_counts": dict(dominant),
        "tail_segment_share": {part: sum(row["durations_ns"][part] for row in tail) / total
                               if total else None for part in parts},
        "tail_prior_unfinished_count": sum(row["prior_unfinished_at_attempt"] != 0 for row in tail),
        "tail_samples": tail,
    }


def reconstruct(directory):
    baseline_bytes = (directory / "report.json").read_bytes()
    baseline = json.loads(baseline_bytes)
    if len({run["rate_offered_per_second"] for run in baseline["runs"]}) != 1:
        raise ValueError("do not pool different offered rates")
    groups = {False: {}, True: {}}
    rows, runs = [], []
    for run in baseline["runs"]:
        payload = (directory / run["raw_file"]).read_bytes()
        if hashlib.sha256(payload).hexdigest() != run["raw_sha256"]:
            raise ValueError("raw checksum mismatch")
        raw = json.loads(gzip.decompress(payload))
        enabled = run["trace_enabled"]
        checked, samples = analyze(raw["driver"], raw["traces"], enabled)
        if not run["measurement_valid"] or checked["errors"] or checked["metrics"] != run["metrics"]:
            raise ValueError("published measurement does not match raw evidence")
        for metric, values in samples.items():
            groups[enabled].setdefault(metric, []).extend(values)
        if enabled:
            rows.extend(observations(raw, run["name"]))
        runs.append({"name": run["name"], "raw_file": run["raw_file"], "raw_sha256": run["raw_sha256"],
                     "trace_enabled": enabled, "metrics": checked["metrics"],
                     "clock_min_step_ns": raw["driver"]["clock_min_step_ns"],
                     "resources": run["resources"]})
    return {
        "schema": 1, "source": baseline["source"],
        "baseline_report_sha256": hashlib.sha256(baseline_bytes).hexdigest(),
        "scope": "Reanalysis of saved offline samples; no new latency run or OS scheduling trace",
        "limitations": [
            "attempt precedes queue push; no command dequeue timestamp",
            "fact timestamp precedes publication; no reply publication timestamp",
            "segments contain both execution and waits; no per-sample CPU/context-switch evidence",
            "process-wide page-fault counts include drain/marshalling and are not hard-fault counts",
            "trace off/on are separate rounds, not per-event causal controls",
        ],
        "rate_offered_per_second": baseline["runs"][0]["rate_offered_per_second"],
        "runs": runs,
        "trace_comparison": {"on" if enabled else "off": {metric: quantiles(values)
                             for metric, values in samples.items()} for enabled, samples in groups.items()},
        "tails": {metric: tail_summary(rows, metric) for metric in PARTS},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    report = reconstruct(args.input)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"verified {len(report['runs'])} rounds; "
          f"decomposed {report['tails']['command_to_sdk']['metrics']['count']} EMS commands")


if __name__ == "__main__":
    main()
