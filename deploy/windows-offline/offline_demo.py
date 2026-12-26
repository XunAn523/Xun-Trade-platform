"""Exercise the installed Windows offline backend with temporary synthetic orders."""

import argparse
import json
import sys
from contextlib import nullcontext
from pathlib import Path
from tempfile import TemporaryDirectory, mkdtemp


def main() -> int:
    # -I loads the installed package. Only the benchmark harness comes from the checkout.
    root = Path(__file__).resolve().parents[2]
    sys.path.append(str(root))
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify-500k", action="store_true",
                        help="Retain raw results and fail on any hot span >= 100 us.")
    verify = parser.parse_args().verify_500k
    from tools.benchmarks.dual_channel_v2 import run_trial
    from xuntrade_omsems import _dual_v2

    masks = _dual_v2.efficiency_pool_masks()
    efficient = all(masks)
    mask = masks[0] if efficient else _dual_v2.owner_pool_mask()
    performance = bool(mask) and not efficient
    probe_15 = verify and efficient
    if probe_15 and not _dual_v2.probe_pool_masks()[2]:
        probe_15 = False
    highest = bool(mask) and not probe_15

    if verify:
        base = root / "build" / "acceptance"
        base.mkdir(parents=True, exist_ok=True)
        folder_context = nullcontext(mkdtemp(prefix="offline-500k-", dir=base))
    else:
        folder_context = TemporaryDirectory(prefix="XunTrade-demo-")
    orders, warmup, rate = (10000, 256, 500000) if verify else (128, 16, 2000)
    with folder_context as folder:
        result, samples = run_trial(
            Path(folder) / "offline", orders=orders, warmup=warmup, rate=rate, ems_catch_up=True,
            ems_above_normal=sys.platform == "win32" and not mask,
            ems_highest=highest, ems_performance_pool=performance,
            efficiency_pools=efficient, lock_pages=bool(mask),
            driver_highest=highest, priority_15=probe_15,
        )
        if verify:
            report = Path(folder) / "summary.json"
            report.write_text(json.dumps(result, indent=2), encoding="utf-8")
            print("500000 orders/s | report", report)
            for name in ("scheduling_lateness", "to_owner", "command_to_sdk", "callback_to_strategy",
                         "scheduled_to_strategy"):
                metric = result["metrics"][name]
                print(name, "P99.9/max (us)", metric["p999_us"], metric["max_us"],
                      "| >=100 us", sum(v >= 100_000 for v in samples[name]))
        if probe_15:
            placement = result["placement"]
            if not placement or len(placement["workers"]) != 4:
                raise RuntimeError("Unverified offline CPU partition")
            masks = (placement["owner"], placement["driver"])
            mask = masks[0]
            if [*masks, placement["background"]] != placement["selection"]["effective"]:
                raise RuntimeError("CPU plan changed")
            print("Pool selection", placement["selection"]["source"],
                  "| cold workers", hex(placement["background"]))
        if (result["driver_highest"] != highest or result["priority_15"] != probe_15
                or result["driver_pool"] or result["driver_above_normal"]):
            raise RuntimeError("Unexpected driver thread priority")
        if result["final"]["locked"] != bool(mask):
            raise RuntimeError("Unexpected shared page residency")
        if not result["config"]["ems_catch_up"]:
            raise RuntimeError("EMS catch-up configuration missing")
        if (result["config"]["ems_highest"] != highest
                or result["config"]["ems_performance_pool"] != performance
                or result["config"]["ems_efficiency_pools"] != efficient
                or result["config"]["ems_above_normal"] != (sys.platform == "win32" and not mask)):
            raise RuntimeError("Windows EMS thread policy missing")
        stages = ("scheduling_lateness", "to_owner", "owner_to_sdk", "sdk_call", "sdk_to_reply",
                  "reply_to_callback", "callback_to_fact", "fact_to_strategy", "scheduled_to_strategy")
        if any(len(samples[k]) != orders for k in stages):
            print("Incomplete offline timeline", result["counts"], result["reasons"], result["errors"],
                  file=sys.stderr)
            return 1
        counts = result["counts"]
        print("Short offline priority 15", result["priority_15"])
        print("EMS highest", result["config"]["ems_highest"], "| EMS pool", hex(mask),
              "| driver pool", hex(masks[1]) if efficient else "unrestricted",
              "| driver highest", result["driver_highest"],
              "| locked", result["final"]["locked"], "| max scheduled-to-strategy (us)", max(samples["scheduled_to_strategy"]) / 1000)
        print("OFFLINE SDK | EMS catch-up enabled | accepted", counts.get("sdk_accepted"),
              "| callbacks", counts.get("callback_visible"),
              "| verified WAL records incl. warmup and grant", result.get("wal_verified_frames"))
        if verify and not result["gate_100us"]["passed"]:
            print("Strict hot latency check failed", result["gate_100us"], file=sys.stderr)
            return 1
        if mask and not result["hot_latency_gate"]["passed"]:
            print("Hot path reached 1 ms or missed an order", result["hot_latency_gate"], file=sys.stderr)
            return 1
        if (not result["measurement_valid"] or counts.get("callback_visible") != orders
                or result.get("wal_verified_frames") != 1 + 3 * (orders + warmup)):
            print("Offline verification failed", result["errors"], file=sys.stderr)
            return 1
    print("PASS | Five workers drained.", "Results retained." if verify else "Temporary benchmark files removed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
