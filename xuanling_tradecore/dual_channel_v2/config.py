"""Explicit bounded RAM/retention contract. No production latency SLA is inferred."""

import sys
from dataclasses import dataclass, fields
from math import ceil, isfinite

from .protocol import FRAME_SIZE


def retained_bytes(peak_events: int, stall_seconds: float, safety_factor: float = 2) -> int:
    if (type(peak_events) is not int or peak_events <= 0 or
            not isfinite(stall_seconds) or stall_seconds <= 0 or
            not isfinite(safety_factor) or safety_factor < 1):
        raise ValueError("invalid event-rate/stall/safety budget")
    return ceil(peak_events * FRAME_SIZE * stall_seconds * safety_factor)


@dataclass(frozen=True)
class Config:
    enabled: bool = False
    durability: str = "disabled"
    account: int = 1
    generation: int = 1
    epoch: int = 1
    ring_capacity: int = 256
    retained_capacity: int = 4096
    max_orders: int = 4096
    emergency_slots: int = 32
    high_percent: int = 70
    low_percent: int = 50
    max_undurable_ns: int = 15_000_000_000
    lock_pages: bool = True
    wal_batch_bytes: int = 1_048_576
    wal_batch_ns: int = 1_000_000
    wal_segment_frames: int = 8192
    wal_max_segments: int = 64
    trace_capacity: int = 0
    ems_catch_up: bool = False  # One more order per already backlogged lane, after a full pass.

    # Scoped to Owner.run on Windows. The default keeps the caller's scheduling policy.
    ems_above_normal: bool = False
    ems_highest: bool = False
    ems_performance_pool: bool = False
    ems_efficiency_pools: bool = False

    def __post_init__(self):
        for field in fields(self):
            if field.name not in ("enabled", "lock_pages", "durability", "trace_capacity", "ems_catch_up",
                                  "ems_above_normal", "ems_highest", "ems_performance_pool", "ems_efficiency_pools"):
                value = getattr(self, field.name)
                if type(value) is not int or not 0 < value < 2**63:
                    raise ValueError(f"invalid integer budget: {field.name}")
        if type(self.enabled) is not bool or type(self.lock_pages) is not bool:
            raise ValueError("enable/lock_pages must be bool")
        for name in ("ems_above_normal", "ems_highest", "ems_performance_pool", "ems_efficiency_pools"):
            value = getattr(self, name)
            if type(value) is not bool or (value and sys.platform != "win32"):
                raise ValueError(f"{name} requires bool and can only be enabled on Windows")
        if self.ems_performance_pool and self.ems_efficiency_pools:
            raise ValueError("choose one EMS CPU pool")
        if self.ems_above_normal and self.ems_highest:
            raise ValueError("choose one EMS thread priority")
        if type(self.ems_catch_up) is not bool:
            raise ValueError("ems_catch_up must be bool")
        if self.enabled and self.durability != "async_ram_v2":
            raise ValueError("explicit async_ram_v2 acknowledgement required")
        for name in ("account", "generation", "epoch", "max_undurable_ns"):
            if type(getattr(self, name)) is not int or not 0 < getattr(self, name) < 2**63:
                raise ValueError(f"invalid {name}")
        for name in ("ring_capacity", "retained_capacity", "max_orders"):
            n = getattr(self, name)
            if type(n) is not int or n < 8 or n > 1_048_576 or n & (n - 1):
                raise ValueError(f"{name} must be a bounded power of two")
        n = self.trace_capacity
        if type(n) is not int or (n != 0 and (n < 8 or n > 1_048_576 or n & (n - 1))):
            raise ValueError("trace_capacity must be zero or a bounded power of two")
        if not 2 <= self.emergency_slots < self.ring_capacity // 2:
            raise ValueError("insufficient emergency headroom")
        if not 0 < self.low_percent < self.high_percent < 100:
            raise ValueError("invalid watermark hysteresis")
        if (self.wal_batch_bytes < FRAME_SIZE or self.wal_batch_bytes > 1_048_576 or
                self.wal_batch_bytes % FRAME_SIZE or not 0 < self.wal_batch_ns <= 1_000_000_000 or
                not 1 <= self.wal_segment_frames <= 1_048_576 or
                not 1 <= self.wal_max_segments <= 65536):
            raise ValueError("invalid bounded WAL configuration")

    @property
    def payload_bytes(self) -> int:
        """Lower bound; native layout, order tables and process overhead are extra."""
        return (self.retained_capacity + 16 * self.ring_capacity) * FRAME_SIZE
