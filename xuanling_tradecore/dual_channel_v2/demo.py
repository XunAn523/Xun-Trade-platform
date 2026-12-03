"""Runnable offline dual-channel smoke example. Not a latency benchmark or live broker."""

import argparse
import json
import time
from pathlib import Path

from .config import Config
from .protocol import Event, Kind
from .runtime import OfflineRuntime


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path, help="new empty WAL directory")
    parser.add_argument("--orders", type=int, default=12)
    parser.add_argument("--unlocked-test-ram", action="store_true",
                        help="explicit development-only opt-out of strict page locking")
    args = parser.parse_args()
    if not 1 <= args.orders <= 512:
        parser.error("orders must be between 1 and 512")
    config = Config(enabled=True, durability="async_ram_v2", ring_capacity=64, emergency_slots=8,
                    retained_capacity=1024, max_orders=max(32, 1 << (2 * args.orders).bit_length()),
                    wal_segment_frames=128, wal_max_segments=32, lock_pages=not args.unlocked_test_ram)
    with OfflineRuntime(args.root, config) as runtime:
        deadline = time.monotonic_ns() + 60_000_000_000
        runtime.grant(Event(Kind.GRANT, 1, 1, 1, grant_seq=1, grant_id=1,
                            quota=args.orders * 100, lease_ns=deadline))
        runtime._wait(lambda: runtime.status()["published_seq"] >= 1)
        for seq in range(1, args.orders + 1):
            if not runtime.submit(Event(Kind.NEW, 1, 1, 1, producer=1, command_seq=seq,
                                        side=1, symbol=b"SSE.600000", price=100, quantity=1,
                                        deadline_ns=deadline)):
                raise RuntimeError("command ring full")
            until = time.monotonic() + 10
            while (reply := runtime.take()) is None:
                if time.monotonic() >= until:
                    raise TimeoutError("offline SDK reply missing")
                time.sleep(0.001)
            if reply.kind != Kind.SDK_ACCEPTED:
                raise RuntimeError(f"command refused: {reply.reason!r}")
    print(json.dumps({"runtime": runtime.status(), "oms": runtime.read_model()}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
