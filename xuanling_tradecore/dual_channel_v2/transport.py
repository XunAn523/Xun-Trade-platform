"""Cold setup/strategy endpoint only. The native owner does not call these wrappers."""

from xuntrade_omsems import _dual_v2

from .config import Config
from .protocol import Event


class Transport:
    def __init__(self, name: str, config: Config, *, create: bool = False):
        if not config.enabled:
            raise ValueError("v2 is disabled")
        self.config = config
        self.name = name
        self.handle = _dual_v2.open(name, create, (
            config.account, config.generation, config.epoch, config.ring_capacity,
            config.retained_capacity, config.max_orders, config.emergency_slots,
            config.high_percent, config.low_percent, config.max_undurable_ns,
            config.trace_capacity), config.lock_pages)

    def push(self, ring: int, event: Event) -> bool:
        return _dual_v2.push(self.handle, ring, event.encode())

    def take(self, ring: int) -> Event | None:
        data = _dual_v2.take(self.handle, ring)
        return None if data is None else Event.decode(data)

    def info(self) -> dict:
        return _dual_v2.info(self.handle)
