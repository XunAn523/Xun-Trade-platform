"""Exercise the installed Windows offline backend with temporary synthetic orders."""

import sys
from pathlib import Path
from tempfile import TemporaryDirectory


def main() -> int:
    # -I loads the installed package. Only the benchmark harness comes from the checkout.
    sys.path.append(str(Path(__file__).resolve().parents[2]))
    from tools.benchmarks.dual_channel_v2 import run_trial
    from xuntrade_omsems import _dual_v2

    mask = _dual_v2.owner_pool_mask()

    with TemporaryDirectory(prefix="XunTrade-demo-") as folder:
        result, samples = run_trial(
            Path(folder) / "offline", orders=128, warmup=16, rate=2000, ems_catch_up=True,
            ems_above_normal=sys.platform == "win32" and not mask,
            ems_highest=bool(mask), ems_performance_pool=bool(mask), lock_pages=bool(mask),
            driver_highest=bool(mask),
        )
        if result["driver_highest"] != bool(mask) or result["driver_pool"] or result["driver_above_normal"]:
            raise RuntimeError("Unexpected driver thread priority")
        if result["final"]["locked"] != bool(mask):
            raise RuntimeError("Unexpected shared page residency")
        if not result["config"]["ems_catch_up"]:
            raise RuntimeError("EMS catch-up configuration missing")
        if (result["config"]["ems_highest"] != bool(mask)
                or result["config"]["ems_performance_pool"] != bool(mask)
                or result["config"]["ems_above_normal"] != (sys.platform == "win32" and not mask)):
            raise RuntimeError("Windows EMS thread policy missing")
        stages = ("scheduling_lateness", "scheduled_to_strategy", "callback_to_fact", "fact_to_strategy")
        if any(len(samples[k]) != 128 for k in stages):
            raise RuntimeError("Incomplete offline driver or callback timeline")
        counts = result["counts"]
        print("EMS highest", result["config"]["ems_highest"], "| performance pool", hex(mask),
              "| driver highest", result["driver_highest"],
              "| locked", result["final"]["locked"], "| max scheduled-to-strategy (us)", max(samples["scheduled_to_strategy"]) / 1000)
        print("OFFLINE SDK | EMS catch-up enabled | accepted", counts.get("sdk_accepted"),
              "| callbacks", counts.get("callback_visible"),
              "| verified WAL records incl. warmup and grant", result.get("wal_verified_frames"))
        if mask and not result["hot_latency_gate"]["passed"]:
            print("Hot path reached 1 ms or missed an order", result["hot_latency_gate"], file=sys.stderr)
            return 1
        if (not result["measurement_valid"] or counts.get("callback_visible") != 128
                or result.get("wal_verified_frames") != 433):
            print("Offline verification failed", result["errors"], file=sys.stderr)
            return 1
    print("PASS | Five workers drained. Temporary benchmark files removed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
