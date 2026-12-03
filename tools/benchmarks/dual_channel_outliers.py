"""Reconstruct maximum-latency timelines from saved native benchmark evidence."""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
from collections import defaultdict
from pathlib import Path


def inspect(raw):
    stages = {n: {} for n in range(1, 7)}
    for lane in raw["traces"]:
        for stamp, key, value, correlation, stage, producer in lane["rows"]:
            if stage in stages:
                stages[stage][(producer, key) if stage in (1, 2) else key] = (stamp, value, correlation, producer)
    commands = {(r[1], r[0]): r for r in raw["driver"]["rows"] if r[7] == 11 and r[6]}
    facts = defaultdict(dict)
    for seq, (stamp, kind, command, producer) in stages[3].items():
        facts[producer, command][kind] = (seq, stamp)
    durable = {}
    previous = 0
    for last, (stamp, first, _, _) in sorted(stages[5].items()):
        for seq in range(first, last + 1):
            durable[seq] = (stamp, first, last, previous)
        previous = stamp
    result = {}
    for name, values in [
        ("command_to_sdk", [(stages[1][key][0] - row[3], key) for key, row in commands.items()]),
        ("sdk_call", [(stages[2][key][0] - stages[1][key][0], key) for key in commands]),
        ("callback_to_strategy", [(row[6] - row[5], key) for key, row in commands.items()]),
    ]:
        duration, key = max(values)
        row = commands[key]
        times = {"scheduled": row[2], "attempt": row[3], "intent": facts[key][10][1],
                 "sdk_enter": stages[1][key][0], "sdk_exit": stages[2][key][0],
                 "result_fact": facts[key][11][1], "reply": row[4], "callback_enter": row[5],
                 "callback_fact": facts[key][14][1], "callback_seen": row[6]}
        result[name] = {"max_ns": duration, "producer": key[0], "command_seq": key[1],
                        "timestamps_ns": times, "relative_to_attempt_us": {k: (v - row[3]) / 1000 for k, v in times.items()},
                        "over_100us": sum(v > 100000 for v, _ in values),
                        "over_1ms": sum(v > 1000000 for v, _ in values), "count": len(values)}
    for name, ends in [("fact_to_oms", {k: v[0] for k, v in stages[6].items()}),
                       ("fact_to_durable", {k: v[0] for k, v in durable.items()})]:
        duration, seq = max((ends[seq] - stamp, seq) for seq, (stamp, _, command, producer) in stages[3].items()
                            if (producer, command) in commands)
        stamp, kind, command, producer = stages[3][seq]
        ack, first, last, prior_ack = durable[seq]
        result[name] = {"max_ns": duration, "fact_seq": seq, "kind": kind, "producer": producer,
                        "command_seq": command, "published_ns": stamp, "captured_ns": stages[4][seq][0],
                        "durable_ns": ack, "oms_ns": stages[6][seq][0],
                        "previous_oms_ns": stages[6].get(seq - 1, [0])[0],
                        "batch_first": first, "batch_last": last, "previous_batch_ack_ns": prior_ack}
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    report = json.loads((args.input / "report.json").read_text())
    result = {"baseline_source": report["source"], "runs": []}
    for run in report["runs"]:
        if not run["trace_enabled"]:
            continue
        payload = (args.input / run["raw_file"]).read_bytes()
        if hashlib.sha256(payload).hexdigest() != run["raw_sha256"]:
            raise ValueError("raw checksum mismatch")
        findings = inspect(json.loads(gzip.decompress(payload)))
        for key, value in findings.items():
            if value["max_ns"] / 1000 != run["metrics"][key]["max_us"]:
                raise ValueError("maximum does not match published baseline")
        result["runs"].append({"name": run["name"], "raw_sha256": run["raw_sha256"], "outliers": findings})
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(f"verified {len(result['runs'])} traced rounds and all five maxima per round")


if __name__ == "__main__":
    main()
