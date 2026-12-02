"""Bounded concurrent synchronous FileJournal submitters; NOT an open-loop capacity claim."""

from __future__ import annotations

import argparse
import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
from time import perf_counter_ns

from emt_gateway.journal import (
    FileJournal,
    GroupCommitJournal,
    JournalAppend,
    JournalCapacityError,
    JournalFailure,
)
from tools.benchmarks.offline_pipeline import distribution, storage_info
from tools.quality.run_acceptance import revision
from xuntrade_omsems.compute import backend_info


def run_group_commit(
    *, submitters=4, requests=32, records_per_request=2, inflight=4, journal_root=None
):
    if any(
        type(v) is not int or v < 1 for v in (submitters, requests, records_per_request, inflight)
    ):
        raise ValueError("workload values must be positive integers")
    if submitters > 32 or inflight > 1024 or submitters * requests * records_per_request > 100000:
        raise ValueError("workload exceeds benchmark bounds")
    barrier = Barrier(submitters)
    with TemporaryDirectory(prefix="xuntrade-group-", dir=journal_root) as directory:
        path = Path(directory) / "journal.emtj"
        with FileJournal(path, timing_history_capacity=100000) as file:
            journal = GroupCommitJournal(file, max_inflight_requests=inflight)

            def produce(producer):
                samples = []
                barrier.wait(10)
                for index in range(requests):
                    entries = tuple(
                        JournalAppend(
                            "CALL_STARTED",
                            f"p{producer}-r{index}-{i}",
                            f"t{producer}-{index}-{i}",
                            "a" * 64,
                        )
                        for i in range(records_per_request)
                    )
                    start = perf_counter_ns()
                    try:
                        journal.append_batch(entries)
                        outcome = "completed"
                    except JournalCapacityError:
                        outcome = "rejected"
                    except JournalFailure:
                        outcome = "failed"
                    samples.append((outcome, perf_counter_ns() - start))
                return samples

            started = perf_counter_ns()
            try:
                with ThreadPoolExecutor(submitters) as pool:
                    futures = [pool.submit(produce, i) for i in range(submitters)]
                    samples = [sample for future in futures for sample in future.result()]
            finally:
                journal.close()
            elapsed = perf_counter_ns() - started
            usage = asdict(journal.capacity)
            flushes = file.timing_history()
        with FileJournal(path) as recovered:
            recovered_records = len(recovered.records())
        counts = {
            name: sum(outcome == name for outcome, _ in samples)
            for name in ("completed", "rejected", "failed")
        }
        if counts["failed"] or recovered_records != counts["completed"] * records_per_request:
            raise RuntimeError("group-commit recovery/accounting failure")
        if any(usage[name] for name in ("requests", "records", "bytes")):
            raise RuntimeError("group-commit transport credits leaked")
        return {
            "source": revision(),
            "composition": "concurrent_sync_group_commit_v1",
            "load_model": "closed loop, fixed submitter threads; no stable capacity or SDK SLA claim",
            "backend": backend_info(),
            "storage": storage_info(Path(directory)),
            "submitters": submitters,
            "requests_per_submitter": requests,
            "records_per_request": records_per_request,
            "offered": len(samples),
            **counts,
            "unresolved": 0,
            "recovered_records": recovered_records,
            "capacity": usage,
            "elapsed_ns": elapsed,
            "completed_wait": distribution(
                [ns for outcome, ns in samples if outcome == "completed"]
            ),
            "rejected_wait": distribution([ns for outcome, ns in samples if outcome == "rejected"]),
            "durable_flush": distribution([timing.flush_ns for timing in flushes]),
            "flush_batch_sizes": [timing.entry_count for timing in flushes],
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--submitters", type=int, default=4)
    parser.add_argument("--requests", type=int, default=32)
    parser.add_argument("--records-per-request", type=int, default=2)
    parser.add_argument("--inflight", type=int, default=4)
    parser.add_argument("--journal-root", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--allow-dirty", action="store_true")
    args = parser.parse_args()
    if revision()["working_tree_dirty"] and not args.allow_dirty:
        raise ValueError("formal evidence requires a clean commit")
    result = run_group_commit(
        submitters=args.submitters,
        requests=args.requests,
        records_per_request=args.records_per_request,
        inflight=args.inflight,
        journal_root=args.journal_root,
    )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(
        json.dumps(
            {
                "output": str(args.output),
                "completed": result["completed"],
                "rejected": result["rejected"],
            }
        )
    )


if __name__ == "__main__":
    main()
