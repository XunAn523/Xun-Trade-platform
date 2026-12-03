"""Build and install the wheel with lock-pinned runtime dependencies, outside source imports."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path
from zipfile import ZipFile

from .run_acceptance import ROOT, revision, run_bounded


def snapshot_sources(destination: Path) -> str:
    """Copy only packaging inputs, excluding ignored incremental build outputs."""
    names = (
        subprocess.check_output(["git", "ls-files", "-coz", "--exclude-standard"], cwd=ROOT)
        .decode("utf-8")
        .split("\0")
    )
    roots = {"xuntrade_omsems", "xuanling_tradecore", "emt_gateway", "native", "contracts"}
    files = {"pyproject.toml", "setup.py", "README.md", "MANIFEST.in", "CMakeLists.txt"}
    digest = hashlib.sha256()
    for name in sorted(set(names) - {""}):
        path = Path(name)
        if path.parts[0] not in roots and name not in files:
            continue
        source = (ROOT / path).resolve()
        if not source.is_relative_to(ROOT) or not source.is_file():
            continue
        target = destination / path
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target)
        digest.update(name.encode("utf-8") + b"\0" + source.read_bytes())
    return digest.hexdigest()


def smoke(output: Path) -> dict:
    output = output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    uv = [sys.executable, "-m", "uv"]
    # In CI uv is bootstrapped into the setup-python interpreter, outside .venv.
    probe = subprocess.run([*uv, "--version"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    if probe.returncode:
        uv = ["uv"]
    commands = [
        [
            *uv,
            "export",
            "--locked",
            "--no-dev",
            "--no-emit-project",
            "--output-file",
            str(output / "runtime.txt"),
        ],
        [*uv, "build", "--sdist", "--python", sys.executable, "--out-dir", str(output / "dist")],
    ]
    source = revision()
    fresh_source = Path(tempfile.mkdtemp(prefix="clean-source-", dir=output)).resolve()
    assert fresh_source.is_relative_to(output)
    source_fingerprint = snapshot_sources(fresh_source)
    commands[1].append(str(fresh_source))
    for i, command in enumerate(commands):
        result = run_bounded(command, output / f"prepare-{i}.log", 300)
        if result["status"] != "passed":
            raise RuntimeError(f"wheel preparation failed: {result}")
    sdists = list((output / "dist").glob("*.tar.gz"))
    if len(sdists) != 1:
        raise RuntimeError("sdist directory must contain exactly one artifact")
    sdist = sdists[0]
    required = [
        "native/third_party/rigtorp/SPSCQueue.h",
        "native/third_party/rigtorp/LICENSE",
        "native/third_party/dependencies.json",
        "native/src/journal_channel_python.cpp",
        "native/benchmarks/journal_queue.cpp",
        "native/third_party/boost/boost/atomic/ipc_atomic.hpp",
        "native/third_party/boost/LICENSE",
        "native/src/dual_channel_v2/python.cpp",
        "native/src/dual_channel_v2/persistence.cpp",
    ]
    with tarfile.open(sdist) as archive:
        for suffix in required:
            matches = [m for m in archive.getmembers() if m.name.endswith("/" + suffix)]
            if len(matches) != 1 or not matches[0].isfile():
                raise RuntimeError(f"sdist missing or duplicating {suffix}")
            stream = archive.extractfile(matches[0])
            if stream is None or stream.read() != (fresh_source / suffix).read_bytes():
                raise RuntimeError(f"sdist source mismatch: {suffix}")
    result = run_bounded(
        [
            *uv,
            "build",
            "--wheel",
            "--python",
            sys.executable,
            "--out-dir",
            str(output / "dist"),
            str(sdist),
        ],
        output / "build-from-sdist.log",
        300,
    )
    if result["status"] != "passed":
        raise RuntimeError(f"wheel build from sdist failed: {result}")
    wheels = list((output / "dist").glob("*.whl"))
    if len(wheels) != 1:
        raise RuntimeError("wheel directory must contain exactly one artifact")
    wheel = wheels[0]
    with ZipFile(wheel) as archive:
        names = archive.namelist()
        if any(name.startswith("xuanling_tradecore/consumer/emt_") for name in names):
            raise RuntimeError("wheel contains stale pre-migration Consumer modules")
        if "xuanling_tradecore/compatibility/emt_consumer/emt_submit_worker_v1.py" not in names:
            raise RuntimeError("wheel is missing the current EMT composition namespace")
        licenses = [
            name for name in names if name.endswith("/licenses/native/third_party/rigtorp/LICENSE")
        ]
        if (
            len(licenses) != 1
            or archive.read(licenses[0]) != (fresh_source / required[1]).read_bytes()
        ):
            raise RuntimeError("wheel must include the exact upstream SPSC MIT license")
        boost_licenses = [name for name in names if name.endswith("/licenses/native/third_party/boost/LICENSE")]
        if len(boost_licenses) != 1 or archive.read(boost_licenses[0]) != (fresh_source / "native/third_party/boost/LICENSE").read_bytes():
            raise RuntimeError("wheel must include the exact Boost BSL-1.0 license")
    environment = Path(tempfile.mkdtemp(prefix="wheel-env-", dir=output)).resolve()
    assert environment.is_relative_to(output)
    result = run_bounded(
        [*uv, "venv", "--python", sys.executable, str(environment)], output / "venv.log", 120
    )
    if result["status"] != "passed":
        raise RuntimeError(f"wheel environment failed: {result}")
    python = environment / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    result = run_bounded(
        [
            *uv,
            "pip",
            "install",
            "--python",
            str(python),
            "--requirement",
            str(output / "runtime.txt"),
            "--no-deps",
            str(wheel),
        ],
        output / "install.log",
        300,
    )
    if result["status"] != "passed":
        raise RuntimeError(f"wheel installation failed: {result}")
    script = output / "verify_installed.py"
    script.write_text(
        """import importlib, json, pathlib, sys, tempfile
from xuntrade_omsems import compute
from xuntrade_omsems.cli import main
environment=pathlib.Path(sys.prefix).resolve()
module=importlib.import_module("xuntrade_omsems._native")
assert pathlib.Path(module.__file__).resolve().is_relative_to(environment)
assert "site-packages" in str(module.__file__)
dual=importlib.import_module("xuntrade_omsems._dual_v2")
assert pathlib.Path(dual.__file__).resolve().is_relative_to(environment)
from xuanling_tradecore.dual_channel_v2.config import Config
from xuanling_tradecore.dual_channel_v2.protocol import Event,Kind
from xuanling_tradecore.dual_channel_v2.transport import Transport
from xuanling_tradecore.dual_channel_v2.consumer import AsyncConsumer
import uuid,time
config=Config(enabled=True,durability="async_ram_v2",ring_capacity=16,retained_capacity=32,
    emergency_slots=2,max_orders=16,lock_pages=False)
transport=Transport(uuid.uuid4().hex,config,create=True)
event=Event(Kind.GRANT,1,1,1,grant_seq=1,grant_id=1,quota=1000,lease_ns=time.monotonic_ns()+1000000000)
assert dual.roundtrip(event.encode())==event.encode()
owner=dual.offline_owner(transport.handle,1,11)
capture=dual.capture(transport.handle,2)
assert transport.push(12,event) and dual.owner_step(owner)
assert dual.capture_step(capture)
with tempfile.TemporaryDirectory() as directory:
    wal=dual.wal(transport.handle,directory,512,2,2,1000000,3)
    assert dual.wal_step(wal,True)
    consumer=AsyncConsumer(transport,pathlib.Path(directory),token=4)
    assert consumer.pump()==1 and consumer.reducer.view(transport.info()["durable_seq"])["quota"]==1000
    consumer.close()
    del wal
assert compute.backend_info()["cxx_standard"] == 202002
assert compute.backend_info()["engine"] == "cpp20"
importlib.import_module("emt_gateway._fastspi")
ring=importlib.import_module("emt_gateway._fastspi").NativeMpscRing(1)
assert ring.try_push(1)
ring.close()
assert not ring.try_push(2) and ring.pop()==1 and ring.pop() is None
if sys.platform == "linux": importlib.import_module("xuanling_tradecore._fastspi_v2")
assert main(["self-check", "--require-native"]) == 0
from xuanling_tradecore.compatibility.file_journal_sink import FileJournalSink
from xuanling_tradecore.persistence.async_journal_v1 import AsyncJournalV1, JournalEntryV1
from emt_gateway.journal import FileJournal
with tempfile.TemporaryDirectory() as directory:
    path=pathlib.Path(directory)/"wheel.emtj"
    with FileJournalSink(path) as sink:
        journal=AsyncJournalV1({1:sink})
        assert journal.wait_ready(5)
        ticket=journal.try_submit(1,(JournalEntryV1("CALL_STARTED","wheel-c","wheel-t","a"*64),))
        assert ticket is not None
        completed=[]
        journal.close(timeout_seconds=10,handler=completed.append)
        assert len(completed)==1 and completed[0].ticket==ticket and completed[0].outcome==0
        assert journal.health()["inflight"]==0
    with FileJournal(path) as recovered:
        assert len(recovered.records())==1 and recovered.records()[0].command_id=="wheel-c"
    from xuanling_tradecore.compatibility.async_file_gateway_v1 import FileGatewayCallbacksV1, compose_async_file_gateway_v1
    from xuanling_tradecore.ems.journal_dispatch_v1 import JournalDispatchConfigV1, DispatchCommandV1
    with FileJournalSink(pathlib.Path(directory)/"owner-c.emtj") as c, FileJournalSink(pathlib.Path(directory)/"owner-e.emtj") as e:
        owned=AsyncJournalV1({1:c,2:e})
        assert owned.wait_ready(5)
        owner=compose_async_file_gateway_v1(config=JournalDispatchConfigV1("wheel","EMT","fake"),journal=owned,
            native=None,callbacks=FileGatewayCallbacksV1(),authority=lambda command:None)
        assert not owner.admit(DispatchCommandV1("c","t","wheel",1,"client","a"*64,1))
        owner.close(timeout_seconds=10)
        assert not owned.health()["writer_alive"] and owned.health()["inflight"]==0
    from emt_gateway.journal_archive import AsyncFileJournalArchive
    with AsyncFileJournalArchive(pathlib.Path(directory)/"archive.emtj",capacity=1,maximum_pending_identity_bytes=67) as archive:
        assert not archive.offer(kind="K",command_id="c",correlation_id="rr",payload_hash="a"*64)
        assert archive.offer(kind="K",command_id="c",correlation_id="r",payload_hash="a"*64)
    assert archive.snapshot().persisted==1 and archive.snapshot().pending_records==0
    from xuanling_tradecore.runtime.account_shards_v1 import AccountShardSpecV1,AccountShardsV1
    from xuanling_tradecore.compatibility.async_file_shards_v1 import AsyncFileShardFactoryV1
    try:
        AccountShardsV1((AccountShardSpecV1("wheel","funds",1,"a"*32,pathlib.Path(directory)),),AsyncFileShardFactoryV1(lambda *args:None))
    except RuntimeError as error:
        assert "disabled" in str(error)
    else:
        raise AssertionError("installed shards must default disabled")
print(json.dumps({"installed_native":module.__file__,"prefix":sys.prefix,"compiler_standard":202002}))
""",
        encoding="utf-8",
    )
    # -I excludes source/PYTHONPATH. The venv has only runtime requirements and the built wheel.
    result = run_bounded(
        [str(python), "-I", str(script)],
        output / "smoke.log",
        60,
        env={**os.environ, "XUNTRADE_BACKEND": "native", "CC": "unavailable", "CXX": "unavailable"},
        cwd=environment,
    )
    payload = {
        "source": source,
        "source_snapshot_sha256": source_fingerprint,
        "wheel": wheel.name,
        "wheel_sha256": hashlib.sha256(wheel.read_bytes()).hexdigest(),
        "sdist": sdist.name,
        "sdist_sha256": hashlib.sha256(sdist.read_bytes()).hexdigest(),
        "build_input": "verified sdist, not the source checkout",
        "vendored_license_verified": True,
        "status": result["status"],
        "isolated_environment": str(environment),
        "runtime_requirements_sha256": hashlib.sha256(
            (output / "runtime.txt").read_bytes()
        ).hexdigest(),
        "verification": result,
    }
    (output / "wheel-report.json").write_text(
        json.dumps(payload, indent=2) + "\n", encoding="utf-8"
    )
    return payload


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=ROOT / "build/acceptance/wheel")
    args = parser.parse_args()
    result = smoke(args.output_dir)
    print(json.dumps(result))
    return 0 if result["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
