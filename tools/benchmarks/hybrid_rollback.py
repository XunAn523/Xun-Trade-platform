"""Read a drained new journal with an actual earlier isolated wheel installation.

This proves file-format handoff only: the earlier process has no SDK or write
authorization. Nonempty journals still require reconciliation before any restart.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from zipfile import ZipFile

import msgspec
from tools.benchmarks.shard_fixture import FakeShardDependencies, command_for, specs_for
from tools.quality.run_acceptance import revision
from xuanling_tradecore.compatibility.async_file_recovery_v1 import recover_async_file_commands_v1
from xuanling_tradecore.compatibility.async_file_shards_v1 import AsyncFileShardFactoryV1
from xuanling_tradecore.runtime.account_shards_v1 import AccountShardsV1

READER = """
import hashlib,json,pathlib,sys
import emt_gateway.journal as module
assert pathlib.Path(module.__file__).resolve().is_relative_to(pathlib.Path(sys.prefix).resolve())
rows=[]
for name in sys.argv[1:]:
    with module.FileJournal(name,repair_tail=False) as journal:
        rows.append({'records':journal.record_count,'kinds':[r.kind for r in journal.records()]})
print(json.dumps({'module':module.__file__,'module_sha256':hashlib.sha256(pathlib.Path(module.__file__).read_bytes()).hexdigest(),'prefix':sys.prefix,'journals':rows}))
"""


def run(baseline_report: Path) -> dict:
    baseline = json.loads(baseline_report.read_text(encoding="utf-8"))
    wheel = baseline_report.parent / "dist" / baseline["wheel"]
    if hashlib.sha256(wheel.read_bytes()).hexdigest() != baseline["wheel_sha256"]:
        raise ValueError("baseline wheel hash mismatch")
    environment = Path(baseline["isolated_environment"])
    python = environment / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    if not python.is_file() or baseline["source"]["commit"] == revision()["commit"]:
        raise ValueError("an actual earlier installed wheel is required")
    with ZipFile(wheel) as archive:
        expected_module = hashlib.sha256(archive.read("emt_gateway/journal.py")).hexdigest()
    with TemporaryDirectory(prefix="rollback-qualification-") as directory:
        specs = specs_for(Path(directory), 1, 4)
        runtime = AccountShardsV1(specs, AsyncFileShardFactoryV1(FakeShardDependencies()), enabled=True)
        try:
            runtime.start()
            tickets = [runtime.offer("a0", command_for(specs[0], i)) for i in range(4)]
            deadline = monotonic() + 15
            while tickets and monotonic() < deadline:
                runtime.poll()
                for ticket in tuple(tickets):
                    reply = runtime.take(ticket)
                    if reply is not None:
                        assert reply.status == "RESULT" and msgspec.json.decode(reply.payload)["state"] == "ACCEPTED"
                        tickets.remove(ticket)
                sleep(0.001)
            assert not tickets
            runtime.close()
            root = specs[0].root / specs[0].domain_id / specs[0].generation
            paths = [root / "commands.emtj", root / "events.emtj"]
            before = [hashlib.sha256(p.read_bytes()).hexdigest() for p in paths]
            result = subprocess.run([str(python), "-I", "-c", READER, *map(str, paths)],
                                    cwd=environment, capture_output=True, text=True, timeout=30, check=True)
            read = json.loads(result.stdout)
            assert read["module_sha256"] == expected_module
            assert [r["records"] for r in read["journals"]] == [8, 4]
            assert [hashlib.sha256(p.read_bytes()).hexdigest() for p in paths] == before
            recovered = recover_async_file_commands_v1(paths[0])
            assert len(recovered) == 4
            assert all(row.disposition == "reconcile" for row in recovered)
            return {"source": revision(), "baseline_source": baseline["source"],
                    "baseline_wheel_sha256": baseline["wheel_sha256"], "old_reader": read,
                    "journal_hashes_before_after": before, "sdk_calls_before_handoff": 4,
                    "sdk_calls_in_old_reader": 0, "recovered_reconcile": len(recovered),
                    "shutdown": runtime.health(), "status": "passed",
                    "scope": "drained file-format handoff only; no version restart or trading reauthorization"}
        finally:
            for account, status in runtime.health().items():
                if not status["stopped"]:
                    runtime.abort(account)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline-report", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if revision()["working_tree_dirty"]:
        raise ValueError("formal rollback qualification requires clean source")
    result = run(args.baseline_report)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
