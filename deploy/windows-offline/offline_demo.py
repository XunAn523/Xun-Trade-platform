"""Exercise the installed Windows offline backend with temporary synthetic orders."""

import sys
from pathlib import Path
from tempfile import TemporaryDirectory


def main() -> int:
    # -I loads the installed package. Only the benchmark harness comes from the checkout.
    sys.path.append(str(Path(__file__).resolve().parents[2]))
    from tools.benchmarks.dual_channel_v2 import run_trial

    with TemporaryDirectory(prefix="XunTrade-demo-") as folder:
        result, samples = run_trial(
            Path(folder) / "offline", orders=128, warmup=16, rate=2000, ems_catch_up=True,
            ems_above_normal=sys.platform == "win32",
        )
        if not result["config"]["ems_catch_up"]:
            raise RuntimeError("EMS catch-up configuration missing")
        if sys.platform == "win32" and not result["config"]["ems_above_normal"]:
            raise RuntimeError("Windows EMS thread policy missing")
        stages = ("scheduling_lateness", "scheduled_to_strategy", "callback_to_fact", "fact_to_strategy")
        if any(len(samples[k]) != 128 for k in stages):
            raise RuntimeError("Incomplete offline driver or callback timeline")
        counts = result["counts"]
        print("EMS above normal", result["config"]["ems_above_normal"])
        print("OFFLINE SDK | EMS catch-up enabled | accepted", counts.get("sdk_accepted"),
              "| callbacks", counts.get("callback_visible"),
              "| verified WAL records incl. warmup and grant", result.get("wal_verified_frames"))
        if (not result["measurement_valid"] or counts.get("callback_visible") != 128
                or result.get("wal_verified_frames") != 433):
            print("Offline verification failed", result["errors"], file=sys.stderr)
            return 1
    print("PASS | Five workers drained. Temporary benchmark files removed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
