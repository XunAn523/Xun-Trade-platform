"""Paired opt-in/off timing overhead observation; all trials retained."""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from tools.benchmarks.hybrid_mixed_load import MixedLoadConfig, run_mixed
from tools.quality.run_acceptance import revision


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if revision()["working_tree_dirty"]:
        raise ValueError("overhead observation requires a clean commit")
    result = {"source": revision(), "runs": [],
              "scope": "three paired 10s control trials; shared host variability, no causal speedup claim"}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    for repeat in range(3):
        for capacity in ((0, 16384) if repeat % 2 == 0 else (16384, 0)):
            row = run_mixed(MixedLoadConfig(duration_seconds=10), mixed=False, trace_capacity=capacity)
            row["repeat"] = repeat
            result["runs"].append(row)
            args.output.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            print(json.dumps({"repeat": repeat, "trace": bool(capacity), "status": row["status"]}), flush=True)
    return 0 if all(r["status"] == "passed" for r in result["runs"]) else 1


if __name__ == "__main__":
    raise SystemExit(main())
