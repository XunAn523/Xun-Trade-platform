"""Offline five-worker latency measurement; traffic loop is C++20 with the GIL released."""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import math
import os
import platform
import subprocess
import threading
from collections import Counter
from contextlib import contextmanager
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path

import psutil
from xuanling_tradecore.dual_channel_v2.config import Config
from xuanling_tradecore.dual_channel_v2.protocol import Event, Kind
from xuanling_tradecore.dual_channel_v2.runtime import OfflineRuntime
from xuanling_tradecore.dual_channel_v2.wal_reader import WalReader
from xuntrade_omsems import _dual_v2

ROOT = Path(__file__).resolve().parents[2]
METRICS = ("command_to_sdk", "sdk_call", "callback_to_strategy", "fact_to_oms", "fact_to_durable")
DRIVER_COLUMNS = ["sequence", "producer", "scheduled_ns", "attempt_ns", "reply_ns",
                  "callback_enter_ns", "callback_seen_ns", "reply_kind", "callback_pushed",
                  "command_pushed", "reason"]
TRACE_COLUMNS = ["timestamp_ns", "key", "value", "command_sequence", "stage", "producer"]


def quantiles(values):
    """Exact nearest rank; raw integer ns retained, displayed as microseconds."""
    values = sorted(values)
    if not values:
        return {"count": 0, "p50_us": None, "p99_us": None, "p999_us": None, "max_us": None}
    if values[0] < 0:
        raise ValueError("negative latency / invalid clock causality")
    return {"count": len(values),
            **{name: values[math.ceil(len(values) * p) - 1] / 1000
               for name, p in (("p50_us", .5), ("p99_us", .99), ("p999_us", .999))},
            "max_us": values[-1] / 1000}


def analyze(driver, traces, enabled):
    rows = driver["rows"]
    errors = []
    counts = Counter(offered=len(rows))
    reasons = Counter()
    samples = {name: [] for name in (*METRICS, "command_to_reply", "scheduled_to_reply",
                                    "scheduling_lateness", "fact_to_capture", "sdk_to_reply",
                                    "reply_to_callback", "scheduled_to_strategy", "callback_to_fact",
                                    "fact_to_strategy", "to_owner", "owner_to_sdk")}
    stages = {n: {} for n in range(1, 17)}
    for lane in traces:
        if lane["dropped"]:
            errors.append("trace overflow")
        for stamp, key, value, correlation, stage, producer in lane["rows"]:
            if stage not in stages:
                errors.append("unknown trace stage")
                continue
            identity = (producer, key) if stage in (1, 2) else key
            if identity in stages[stage]:
                errors.append(f"duplicate stage {stage}")
            stages[stage][identity] = (stamp, value, correlation, producer)
    durable = {}
    for last, (stamp, first, _, _) in stages[5].items():
        if first < 1 or last < first or last - first >= 2048:
            errors.append("invalid durable batch interval")
            continue
        for seq in range(first, last + 1):
            if seq in durable:
                errors.append("overlapping durable batch")
            durable[seq] = stamp
    callback_facts = {}
    if enabled:
        for stamp, kind, seq, producer in stages[3].values():
            if kind == 14:  # Exactly one synthetic fill per accepted offline command.
                if (producer, seq) in callback_facts:
                    errors.append("duplicate callback fact")
                callback_facts[producer, seq] = stamp
    identities = set()

    def latency(name, start, end):
        if not start or not end or end < start:
            errors.append(f"missing/negative {name}")
        else:
            samples[name].append(end - start)

    for seq, producer, scheduled, attempt, reply, cb_enter, cb_seen, kind, cb_pushed, pushed, reason in rows:
        key = (producer, seq)
        if key in identities:
            errors.append("duplicate offered identity")
        identities.add(key)
        if not attempt:
            counts["unattempted"] += 1
            errors.append("unattempted offered command")
            continue
        # Equality is allowed at sub-clock resolution.
        latency("scheduling_lateness", scheduled, attempt)
        if not pushed:
            counts["ingress_full"] += 1
            reasons["INGRESS_FULL"] += 1
            continue
        counts["enqueued"] += 1
        if not reply:
            counts["missing_reply"] += 1
            errors.append("missing command reply")
            continue
        latency("command_to_reply", attempt, reply)
        latency("scheduled_to_reply", scheduled, reply)
        label = {11: "sdk_accepted", 12: "sdk_rejected", 13: "unknown", 16: "refused"}.get(kind)
        if label is None:
            errors.append("unexpected reply kind")
            continue
        counts[label] += 1
        if kind != 11:
            reasons[reason or label] += 1
        if reason == "DEADLINE_EXPIRED":
            counts["expired"] += 1
        if reason == "NOT_EXECUTED_PRE_SDK":
            counts["pre_sdk_recheck_refused"] += 1  # Could be expiry, fence or stop; do not mislabel.
        if enabled and kind in (11, 12, 13):
            enter, pickup = stages[1].get(key, (0, 0))[:2]
            if pickup:  # Old traces stored zero in the value field.
                latency("to_owner", attempt, pickup)
                latency("owner_to_sdk", pickup, enter)
            exit_ns = stages[2].get(key, (0,))[0]
            latency("command_to_sdk", attempt, enter)
            latency("sdk_call", enter, exit_ns)
            latency("sdk_to_reply", exit_ns, reply)
        if kind == 11:
            counts["callback_published"] += cb_pushed
            counts["callback_visible"] += bool(cb_seen)
            if not cb_pushed:
                errors.append("callback ingress failure")
            latency("callback_to_strategy", cb_enter, cb_seen)
            latency("reply_to_callback", reply, cb_enter)
            latency("scheduled_to_strategy", scheduled, cb_seen)
            if enabled:
                published = callback_facts.get(key, 0)
                latency("callback_to_fact", cb_enter, published)
                latency("fact_to_strategy", published, cb_seen)
    selected_facts = []
    if enabled:
        all_facts = set(stages[3])
        if all_facts != set(stages[4]) or all_facts != set(stages[6]) or all_facts != set(durable):
            errors.append("incomplete fact/capture/OMS/durable trace coverage")
        for seq, (stamp, _, command_seq, producer) in stages[3].items():
            if (producer, command_seq) not in identities:
                continue
            selected_facts.append(seq)
            latency("fact_to_capture", stamp, stages[4].get(seq, (0,))[0])
            latency("fact_to_oms", stamp, stages[6].get(seq, (0,))[0])
            latency("fact_to_durable", stamp, durable.get(seq, 0))
        expected_calls = counts["sdk_accepted"] + counts["sdk_rejected"] + counts["unknown"]
        for stage in (1, 2):
            if len(identities & stages[stage].keys()) != expected_calls:
                errors.append("SDK trace count mismatch")
    if driver["errors"] or not driver["settled"]:
        errors.append("native driver error or drain timeout")
    counts["facts_measured"] = len(selected_facts) if enabled else None
    for name in ("refused", "expired", "sdk_rejected", "unknown", "ingress_full", "missing_reply",
                 "unattempted", "pre_sdk_recheck_refused"):
        counts.setdefault(name, 0)
    return {"counts": dict(counts), "reasons": dict(reasons), "errors": sorted(set(errors)),
            "metrics": {name: quantiles(values) for name, values in samples.items()}}, samples


def revision():
    def git(*args):
        return subprocess.check_output(["git", *args], cwd=ROOT, text=True, encoding="utf-8").strip()
    inputs = [ROOT / "CMakeLists.txt", ROOT / "setup.py"]
    for folder in ("native/include/xuntrade/dual_channel_v2", "native/src/dual_channel_v2"):
        inputs.extend(p for p in (ROOT / folder).rglob("*") if p.is_file())
    files = {p.relative_to(ROOT).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
             for p in sorted(inputs)}
    binary = Path(_dual_v2.__file__)
    # Rebuild is mandatory after a native edit. Hash both inputs and the loaded binary for provenance.
    if binary.stat().st_mtime_ns < max(p.stat().st_mtime_ns for p in inputs):
        raise RuntimeError("native source newer than loaded extension; rebuild and copy Release module")
    return {"commit": git("rev-parse", "HEAD"), "dirty": bool(git("status", "--porcelain")),
            "native_inputs_sha256": files, "extension_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
            "extension_file": binary.name, "python": platform.python_version(), "cplusplus": 202002}


def isolate_workers(processes, pools):
    """Narrow only the four dedicated offline workers. They exit with this trial."""
    owner, driver, background, calibrated = pools
    if not owner or not driver or not background or owner & driver or background & (owner | driver):
        raise ValueError("invalid offline CPU partition")
    placement = {"owner": owner, "driver": driver, "background": background,
                 "calibrated": bool(calibrated), "workers": {}}
    for role in ("capture", "wal", "oms", "snapshot"):
        proc = processes[role]
        cpus = sorted(cpu for cpu in proc.cpu_affinity() if background & (1 << cpu))
        if not cpus:
            raise RuntimeError(f"no allowed background CPU for {role}")
        proc.cpu_affinity(cpus)
        if sorted(proc.cpu_affinity()) != cpus:
            raise RuntimeError(f"CPU affinity mismatch for {role}")
        placement["workers"][role] = cpus
    return placement


@contextmanager
def monitor_affinity(mask):
    if not mask:
        yield
        return
    import ctypes

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.GetCurrentThread.restype = ctypes.c_void_p
    thread = kernel.GetCurrentThread()
    pin = kernel.SetThreadAffinityMask
    pin.argtypes = (ctypes.c_void_p, ctypes.c_size_t)
    pin.restype = ctypes.c_size_t
    previous = pin(thread, mask)
    if not previous:
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        yield
    finally:
        if not pin(thread, previous):
            raise ctypes.WinError(ctypes.get_last_error())


def resource_snapshot(processes):
    result = {}
    for role, process in processes.items():
        try:
            with process.oneshot():
                mem = process.memory_info()._asdict()
                cpu = process.cpu_times()
                io = process.io_counters()._asdict()
                result[role] = {"pid": process.pid, "cpu_seconds": cpu.user + cpu.system,
                                "rss_bytes": mem["rss"], "page_faults": mem.get("num_page_faults"),
                                "threads": process.num_threads(), "io": io}
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            result[role] = {"unavailable": True}
    return {"timestamp_ns": _dual_v2.clock_ns(), "processes": result,
            "host_available_bytes": psutil.virtual_memory().available}


def resource_summary(rows):
    result = {}
    if len(rows) < 2:
        return result
    seconds = (rows[-1]["timestamp_ns"] - rows[0]["timestamp_ns"]) / 1e9
    for role in rows[0]["processes"]:
        values = [r["processes"][role] for r in rows if not r["processes"][role].get("unavailable")]
        if len(values) != len(rows):
            result[role] = {"incomplete": True}
            continue
        first, last = values[0], values[-1]
        result[role] = {"cpu_seconds": last["cpu_seconds"] - first["cpu_seconds"],
                        "cpu_one_core_percent": 100 * (last["cpu_seconds"] - first["cpu_seconds"]) / seconds,
                        "peak_sampled_rss_bytes": max(v["rss_bytes"] for v in values),
                        "peak_sampled_threads": max(v["threads"] for v in values),
                        "page_faults_delta": (last["page_faults"] - first["page_faults"]
                                              if first["page_faults"] is not None else None),
                        "io_delta": {k: last["io"][k] - first["io"][k] for k in first["io"]}}
    return {"window_seconds": seconds, "samples": len(rows), "processes": result,
            "peak_sampled_sum_rss_bytes": max(sum(p.get("rss_bytes", 0) for p in r["processes"].values()) for r in rows),
            "rss_note": "shared mappings are counted in each process; sum is not unique physical memory",
            "cpu_note": "100% means one logical CPU; driver/monitor included; window includes drain and result marshalling"}


def power2(n):
    return max(8, 1 << (n - 1).bit_length())


def hot_latency_gate(samples, offered, *, limit_ns=1_000_000):
    """Do not let a missing order or a delayed offer disappear from acceptance."""
    spans = samples["scheduled_to_strategy"]
    violations = sum(t >= limit_ns for t in spans)
    complete = offered > 0 and len(spans) == offered
    return {"passed": complete and not violations, "complete": complete,
            "exclusive_limit_ns": limit_ns, "orders_at_or_above_limit": violations,
            "orders_at_or_above_1ms": sum(t >= 1_000_000 for t in spans), "max_ns": max(spans, default=None)}


def run_trial(directory: Path, *, orders=10000, warmup=256, rate=500, lanes=4,
              trace=True, deadline_ms=5000, drain_seconds=30, lock_pages=False, runtime_factory=OfflineRuntime,
              ems_catch_up=False, ems_above_normal=False, driver_above_normal=False,
              ems_highest=False, ems_performance_pool=False, driver_pool=False, driver_highest=False,
              efficiency_pools=False, priority_15=False):
    if priority_15 and (not efficiency_pools or rate != 500_000 or not 1 <= orders <= 10_000
                        or not 0 <= warmup <= 256 or ems_highest or ems_above_normal
                        or driver_highest or driver_above_normal):
        raise ValueError("priority 15 requires a short 500k trial with isolated pools and no other priority")
    if efficiency_pools and (ems_performance_pool or driver_pool):
        raise ValueError("conflicting hot CPU pools")
    if driver_above_normal and driver_highest:
        raise ValueError("choose one driver thread priority")
    directory.mkdir(parents=True, exist_ok=False)
    total = orders + warmup
    # One grant plus three facts per accepted offline order. Keep the emergency
    # reserve even if capture loses its CPU for the entire bounded probe.
    ring_capacity = max(1024, power2(1 + 3 * total + 64)) if priority_15 else 1024
    cfg = Config(enabled=True, durability="async_ram_v2", ring_capacity=ring_capacity,
                 retained_capacity=power2(total * 6 + 64), max_orders=power2(total * 2),
                 emergency_slots=64, lock_pages=lock_pages, ems_catch_up=ems_catch_up,
                 ems_above_normal=ems_above_normal, ems_highest=ems_highest,
                 ems_performance_pool=ems_performance_pool, ems_efficiency_pools=efficiency_pools,
                 wal_max_segments=math.ceil((total * 3 + 1) / 8192),
                 trace_capacity=power2(total * 8 + 64) if trace else 0)
    selection = None
    probe_masks = (0, 0)
    if priority_15:
        from tools.benchmarks.ems_cpu import plan
        selection = plan()
        probe_masks = tuple(selection["masks"])
    runtime = runtime_factory(directory / "wal", cfg, native_ingress=True,
                              **({"probe_15": True, "probe_masks": probe_masks} if priority_15 else {}))
    raw = {"config": asdict(cfg), "rate": rate, "lanes": lanes,
           "driver_above_normal": driver_above_normal, "driver_pool": driver_pool,
           "driver_highest": driver_highest,
           "driver_columns": DRIVER_COLUMNS, "trace_columns": TRACE_COLUMNS,
           "deadline_ms": deadline_ms, "resource_samples": []}
    stop_monitor = threading.Event()
    monitor = None
    try:
        runtime.start()
        processes = {role: psutil.Process(p.pid) for role, p in runtime.processes.items()}
        if priority_15:
            raw["placement"] = isolate_workers(processes, _dual_v2.probe_pool_masks(*probe_masks))
            raw["placement"]["selection"] = selection
        lease = _dual_v2.clock_ns() + int((total / rate + drain_seconds * 3 + 60) * 1e9)
        if not runtime.grant(Event(Kind.GRANT, 1, 1, 1, grant_seq=1, grant_id=1,
                                   quota=total * 100, lease_ns=lease)):
            raise RuntimeError("grant ingress failed")
        runtime._wait(lambda: runtime.status()["oms_applied_seq"] == 1 and runtime.status()["durable_seq"] == 1)
        cbseq = 0
        if warmup:
            raw["warmup"] = _dual_v2.benchmark(runtime.transport.handle, os.getpid(), warmup, rate, 1, 0,
                                              lanes, 5_000_000_000, int(drain_seconds * 1e9),
                                              driver_above_normal, driver_pool, driver_highest, efficiency_pools,
                                              priority_15, *probe_masks)
            if not raw["warmup"]["settled"]:
                raise RuntimeError("warmup did not drain")
            cbseq = raw["warmup"]["callback_sequence"]
        processes["driver_monitor"] = psutil.Process(os.getpid())

        monitor_ready = threading.Event()
        monitor_errors = []

        def sample():
            try:
                with monitor_affinity(raw.get("placement", {}).get("background")):
                    monitor_ready.set()
                    # A full baseline is already taken below. Avoid starting a second
                    # resource query concurrently with the 20 ms offer window.
                    while not stop_monitor.wait(.1):
                        snapshot = resource_snapshot(processes)
                        snapshot["watermarks"] = runtime.transport.info()
                        raw["resource_samples"].append(snapshot)
                        if any(p.exitcode is not None for p in runtime.processes.values()):
                            _dual_v2.stop(runtime.transport.handle, 16)
            except Exception as exc:
                monitor_errors.append(str(exc))
                monitor_ready.set()
                _dual_v2.stop(runtime.transport.handle, 16)

        def capture_boundary():
            snapshot = resource_snapshot(processes)
            snapshot["watermarks"] = runtime.transport.info()
            raw["resource_samples"].append(snapshot)

        capture_boundary()
        monitor = threading.Thread(target=sample, name="v2-resource-monitor", daemon=True)
        monitor.start()
        if not monitor_ready.wait(5) or monitor_errors:
            raise RuntimeError(f"monitor startup failed: {monitor_errors}")
        raw["driver"] = _dual_v2.benchmark(runtime.transport.handle, os.getpid(), orders, rate,
                                          warmup + 1, cbseq, lanes, int(deadline_ms * 1e6),
                                          int(drain_seconds * 1e9), driver_above_normal, driver_pool, driver_highest,
                                          efficiency_pools, priority_15, *probe_masks)
        stop_monitor.set()
        monitor.join(5)
        if monitor.is_alive() or monitor_errors:
            raise RuntimeError(f"monitor failure: {monitor_errors}")
        capture_boundary()
        raw["final"] = runtime.close()
        raw["oms"] = runtime.read_model()
    except Exception as exc:
        raw["failure"] = f"{type(exc).__name__}: {exc}"
        runtime._abort_workers()
        raw["final"] = runtime.status()
    finally:
        stop_monitor.set()
        if monitor:
            monitor.join(5)
    # Export after quiescence, including failed rounds. No benchmark artifact I/O in the hot interval.
    raw["traces"] = _dual_v2.trace_dump(runtime.transport.handle)
    if "driver" not in raw:
        raw["driver"] = {"rows": [], "errors": 1, "settled": False}
    report, samples = analyze(raw["driver"], raw["traces"], trace)
    if trace and len(samples["to_owner"]) != len(samples["command_to_sdk"]):
        report["errors"].append("incomplete EMS pickup timeline")
    report["rate_offered_per_second"] = rate
    report["trace_enabled"] = trace
    report["driver_above_normal"] = driver_above_normal
    report["driver_pool"] = driver_pool
    report["driver_highest"] = driver_highest
    report["priority_15"] = priority_15
    report["placement"] = raw.get("placement")
    if raw["final"]["locked"] != lock_pages:
        report["errors"].append("shared page residency mismatch")
    report["config"] = asdict(cfg)
    report["resources"] = resource_summary(raw["resource_samples"])
    watermarks = [s["watermarks"] for s in raw["resource_samples"] if "watermarks" in s]
    report["peak_sampled_oms_lag_events"] = max((s["published_seq"] - s["oms_applied_seq"] for s in watermarks), default=0)
    report["peak_sampled_snapshot_lag_events"] = max((max(0, s["oms_applied_seq"] - s["snapshot_written_seq"]) for s in watermarks), default=0)
    report["final"] = raw["final"]
    report["clock_min_step_ns"] = raw["driver"].get("clock_min_step_ns")
    if "hot_end_ns" in raw["driver"]:
        duration = (raw["driver"]["hot_end_ns"] - raw["driver"]["begin_ns"]) / 1e9
        report["traffic_seconds"] = duration
        report["cold_drain_seconds"] = (raw["driver"]["end_ns"] - raw["driver"]["hot_end_ns"]) / 1e9
        report["accepted_per_second"] = report["counts"].get("sdk_accepted", 0) / duration
    if raw.get("failure"):
        report["errors"].append(raw["failure"])
    if "warmup" in raw:
        warm_report, _ = analyze(raw["warmup"], raw["traces"], trace)
        report["warmup_counts"] = warm_report["counts"]
        report["errors"].extend(warm_report["errors"])
    final = raw["final"]
    if final["fault"] or final["reply_gap"] or final["unexecuted_on_close"]:
        report["errors"].append("runtime fault/reply gap/unexecuted commands")
    if len({final[k] for k in ("published_seq", "captured_seq", "durable_seq", "oms_applied_seq")}) != 1:
        report["errors"].append("final watermarks disagree")
    if final["snapshot_fault"] or final["snapshot_written_seq"] != final["oms_applied_seq"]:
        report["errors"].append("query snapshot did not converge")
    all_rows = raw["driver"]["rows"] + raw.get("warmup", {}).get("rows", [])
    calls = sum(r[7] in (11, 12, 13) for r in all_rows)
    filled = sum(bool(r[6]) for r in all_rows)
    holds = sum(r[7] in (11, 13) for r in all_rows) - filled
    if final["sdk_calls"] != calls or final["spent"] != filled * 100 or final["held"] != holds * 100:
        report["errors"].append("native call/funds reconciliation failed")
    oms = raw.get("oms", {})
    if (oms.get("risk_held"), oms.get("risk_spent"), oms.get("cash_delta")) != (final["held"], final["spent"], -filled * 100):
        report["errors"].append("OMS funds reconciliation failed")
    try:
        reader = WalReader(directory / "wal", cfg)
        verified = 0
        for start in range(1, final["durable_seq"] + 1, 4096):
            verified += sum(1 for _ in reader.read(start, final["durable_seq"], 4096))
        report["wal_verified_frames"] = verified
        if verified != final["published_seq"] or reader.commit().seq != verified:
            report["errors"].append("WAL prefix reconciliation failed")
    except Exception as exc:
        report["errors"].append(f"WAL verification: {exc}")
    report["wal_file_sha256"] = {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                                  for p in (directory / "wal").glob("*.v2*")}
    report["errors"] = sorted(set(report["errors"]))
    report["measurement_valid"] = not report["errors"]
    report["hot_latency_gate"] = hot_latency_gate(samples, orders)
    report["gate_100us"] = hot_latency_gate(samples, orders, limit_ns=100_000)
    if priority_15 and trace:
        from tools.benchmarks.ems_attribution import installed
        report["tail_attribution"], raw["tail_orders"] = installed(raw["driver"]["rows"], samples)
    raw["report"] = report
    payload = gzip.compress(json.dumps(raw, ensure_ascii=False, separators=(",", ":")).encode(), mtime=0)
    (directory / "raw.json.gz").write_bytes(payload)
    report["raw_sha256"] = hashlib.sha256(payload).hexdigest()
    return report, samples


def aggregate(runs, samples):
    result = []
    for rate in sorted({r["rate_offered_per_second"] for r in runs}):
        for enabled in (False, True):
            indices = [i for i, r in enumerate(runs) if r["rate_offered_per_second"] == rate and r["trace_enabled"] == enabled]
            if not indices:
                continue
            result.append({"rate": rate, "trace_enabled": enabled, "rounds": len(indices),
                           "measurement_valid": all(runs[i]["measurement_valid"] for i in indices),
                           "counts": dict(sum((Counter({k: v for k, v in runs[i]["counts"].items() if v is not None}) for i in indices), Counter())),
                           "metrics": {name: quantiles([v for i in indices for v in samples[i][name]])
                                       for name in samples[indices[0]]}})
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--orders", type=int, default=10000)
    parser.add_argument("--warmup", type=int, default=256)
    parser.add_argument("--rates", type=int, nargs="+", default=[500, 2000])
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--driver-pool", action="store_true", help="Keep driver off the EMS performance cores")
    driver = parser.add_mutually_exclusive_group()
    driver.add_argument("--driver-above-normal", action="store_true", help="Windows only, offline traffic interval")
    driver.add_argument("--driver-highest", action="store_true", help="Windows driver thread highest, non-realtime")
    priority = parser.add_mutually_exclusive_group()
    priority.add_argument("--ems-above-normal", action="store_true", help="Windows EMS thread above normal")
    priority.add_argument("--ems-highest", action="store_true", help="Windows EMS thread highest, non-realtime")
    parser.add_argument("--priority-15", action="store_true", help="Both hot threads in short 500k probes only")
    parser.add_argument("--efficiency-pools", action="store_true", help="Separate Windows efficiency-core groups")
    parser.add_argument("--require-under-100us", action="store_true", help="Strictly below 100 us including schedule")
    parser.add_argument("--require-sub-ms", action="store_true",
                        help="Require every scheduled order to reach the strategy in under 1 ms")
    parser.add_argument("--lock-pages", action="store_true", help="Require pinned shared RAM, order table and samples")
    parser.add_argument("--ems-performance-pool", action="store_true", help="Windows hybrid CPU, EMS only")
    parser.add_argument("--ems-catch-up", action="store_true", help="allow a second order on backlogged lanes")
    parser.add_argument("--allow-dirty", action="store_true", help="diagnostic only")
    args = parser.parse_args()
    source = revision()
    if source["dirty"] and not args.allow_dirty:
        parser.error("formal measurements require a clean committed source")
    args.output.mkdir(parents=True, exist_ok=False)
    report = {"schema": 1, "source": source, "time_utc": datetime.now(timezone.utc).isoformat(),
              "host": {"os": platform.platform(), "machine": platform.machine(),
                       "logical_cpus": psutil.cpu_count(), "physical_cpus": psutil.cpu_count(logical=False),
                       "ram_bytes": psutil.virtual_memory().total},
              "scope": "offline SDK, one native driver across four lanes, Windows/Linux development profile",
              "method": "open loop; no admission retry; exact nearest-rank quantiles; trace off/on AB BA AB",
              "runs": []}
    all_samples = []
    for rate in args.rates:
        for repeat in range(args.rounds):
            for enabled in ((False, True) if repeat % 2 == 0 else (True, False)):
                name = f"r{rate}-n{repeat + 1}-trace{int(enabled)}"
                print(f"starting {name}", flush=True)
                trial, samples = run_trial(
                    args.output / name, orders=args.orders, warmup=args.warmup, rate=rate, trace=enabled,
                    ems_catch_up=args.ems_catch_up, lock_pages=args.lock_pages, ems_above_normal=args.ems_above_normal,
                    ems_highest=args.ems_highest, ems_performance_pool=args.ems_performance_pool,
                    driver_above_normal=args.driver_above_normal, driver_pool=args.driver_pool,
                    driver_highest=args.driver_highest, efficiency_pools=args.efficiency_pools,
                    priority_15=args.priority_15,
                )
                trial["name"] = name
                trial["raw_file"] = f"{name}/raw.json.gz"
                report["runs"].append(trial)
                all_samples.append(samples)
                report["aggregate"] = aggregate(report["runs"], all_samples)
                (args.output / "report.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
                print(json.dumps({"name": name, "valid": trial["measurement_valid"], "counts": trial["counts"],
                                  "errors": trial["errors"]}), flush=True)
    if args.require_under_100us and (not report["runs"] or any(not r["gate_100us"]["passed"] for r in report["runs"])):
        print("Hot latency check failed. See gate_100us for each run in report.json.")
        return 1
    if args.require_sub_ms and any(not r["hot_latency_gate"]["passed"] for r in report["runs"]):
        print("Hot latency check failed. See hot_latency_gate for each run in report.json.")
        return 1
    return 0 if all(r["measurement_valid"] for r in report["runs"]) else 1


if __name__ == "__main__":
    raise SystemExit(main())
