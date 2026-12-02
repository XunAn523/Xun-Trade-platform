"""Bounded, separately built ASan/UBSan or TSan native tests on Linux."""

from __future__ import annotations

import argparse
import json
import os
import platform
import shutil
from pathlib import Path

from tools.quality.run_acceptance import ROOT, revision, run_bounded


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sanitizer", choices=("address", "thread"), required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--cmake", default=shutil.which("cmake"))
    parser.add_argument(
        "--disable-aslr",
        action="store_true",
        help="per-process Linux setarch -R; does not change host sysctl",
    )
    parser.add_argument("--allow-dirty", action="store_true")
    args = parser.parse_args()
    source = revision()
    if platform.system() != "Linux" or not args.cmake:
        raise RuntimeError("Linux and an explicit/installed CMake are required")
    if source["working_tree_dirty"] and not args.allow_dirty:
        raise ValueError("formal sanitizer evidence requires a clean commit")
    output = args.output_dir.resolve()
    output.mkdir(parents=True, exist_ok=True)
    build = output / "build"
    cmake = str(Path(args.cmake).resolve())
    ctest = str(Path(cmake).with_name("ctest"))
    commands = [
        [
            cmake,
            "-S",
            str(ROOT),
            "-B",
            str(build),
            "-DCMAKE_BUILD_TYPE=RelWithDebInfo",
            "-DXUNTRADE_BUILD_PYTHON=OFF",
            f"-DXUNTRADE_SANITIZER={args.sanitizer}",
        ],
        [cmake, "--build", str(build), "-j", "4"],
        [ctest, "--test-dir", str(build), "--output-on-failure"],
    ]
    if args.disable_aslr:
        commands[-1] = ["setarch", platform.machine(), "-R", *commands[-1]]
    env = {
        **os.environ,
        "ASAN_OPTIONS": "detect_leaks=1:halt_on_error=1",
        "UBSAN_OPTIONS": "halt_on_error=1:print_stacktrace=1",
        "TSAN_OPTIONS": "halt_on_error=1",
    }
    runs = []
    for index, command in enumerate(commands):
        run = run_bounded(command, output / f"{index}.log", 180, env=env)
        runs.append({"command": command, **run})
        if run["status"] != "passed":
            break
    report = {
        "source": source,
        "sanitizer": args.sanitizer,
        "disable_aslr": args.disable_aslr,
        "status": "passed"
        if len(runs) == 3 and all(r["status"] == "passed" for r in runs)
        else "failed",
        "runs": runs,
    }
    (output / "summary.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"status": report["status"], "output": str(output)}))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
