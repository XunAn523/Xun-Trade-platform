"""Single-consumer asynchronous OMS; contains no SDK execution or EMS admission call."""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass

from xuanling_tradecore.dual_channel_v2.config import Config
from xuanling_tradecore.dual_channel_v2.protocol import Event, Kind, Status


@dataclass
class Order:
    request: Event
    state: str = "DISPATCH_INTENT"
    native_id: bytes = b""
    cumulative: int = 0
    remaining: int = 0
    executed_value: int = 0
    fees: int = 0
    terminal: bool = False


class AsyncReducerV2:
    def __init__(self, config: Config):
        self.config = config
        self.applied_seq = 0
        self.orders: dict[tuple[int, int], Order] = {}
        self.cancels: dict[tuple[int, int], dict] = {}
        self.risk_held = self.risk_spent = self.quota = self.cash_delta = self.fees = 0
        self.grant_seq = self.grant_id = self.lease_ns = 0
        self.positions: dict[bytes, int] = {}
        self.reconciliation_required = False
        self.fenced = False
        self._recent: OrderedDict[int, bytes] = OrderedDict()

    @staticmethod
    def key(event: Event) -> tuple[int, int]:
        return event.producer, event.command_seq

    def apply(self, e: Event) -> bool:
        if (e.account, e.generation, e.epoch) != (self.config.account, self.config.generation, self.config.epoch):
            raise ValueError("OMS fact identity mismatch")
        encoded = e.encode()
        if e.event_seq <= self.applied_seq:
            previous = self._recent.get(e.event_seq)
            if e.event_seq < 1 or (previous is not None and previous != encoded):
                raise ValueError("OMS conflicting duplicate")
            return False
        if e.event_seq != self.applied_seq + 1:
            raise ValueError("OMS requires a continuous prefix")
        key = self.key(e)
        if e.kind == Kind.CONTROL:
            if e.reason == b"FENCED":
                self.fenced = True
            else:
                if e.grant_seq <= self.grant_seq or e.grant_id <= self.grant_id or e.quota < 0:
                    raise ValueError("OMS invalid grant sequence")
                self.grant_seq, self.grant_id = e.grant_seq, e.grant_id
                self.quota, self.lease_ns = e.quota, e.lease_ns
        elif e.kind == Kind.INTENT:
            if key in self.orders or key in self.cancels or len(self.orders) + len(self.cancels) >= self.config.max_orders:
                raise ValueError("OMS identity capacity/conflict")
            if e.flags & 1:
                target = (e.reference_producer, e.reference_seq)
                if target not in self.orders or not e.native_id or e.native_id != self.orders[target].native_id:
                    raise ValueError("OMS cancel target mismatch")
                self.cancels[key] = {"target": target, "state": "DISPATCH_INTENT"}
            else:
                if e.price <= 0 or e.quantity <= 0 or e.hold != e.price * e.quantity or e.side not in (1, 2):
                    raise ValueError("OMS invalid new-order hold")
                if not self.grant_seq or self.risk_held + self.risk_spent + e.hold > self.quota:
                    raise ValueError("OMS intent exceeds the preauthorized budget")
                self.orders[key] = Order(e, remaining=e.hold)
                self.risk_held += e.hold
        elif e.kind in (Kind.SDK_ACCEPTED, Kind.SDK_REJECTED, Kind.UNKNOWN, Kind.REFUSED):
            state = {Kind.SDK_ACCEPTED: "SDK_ACCEPTED", Kind.SDK_REJECTED: "SDK_REJECTED",
                     Kind.UNKNOWN: "EXECUTION_UNKNOWN", Kind.REFUSED: "NOT_EXECUTED"}[e.kind]
            if key in self.cancels:
                if self.cancels[key]["state"] != "DISPATCH_INTENT":
                    raise ValueError("OMS duplicate cancel result")
                self.cancels[key]["state"] = state
            else:
                order = self._order(e)
                if order.state != "DISPATCH_INTENT" or (e.kind == Kind.SDK_ACCEPTED and not e.native_id):
                    raise ValueError("OMS invalid SDK outcome")
                order.state, order.native_id = state, e.native_id
                if e.kind in (Kind.SDK_REJECTED, Kind.REFUSED):
                    self.risk_held -= order.remaining
                    order.remaining = 0
                    order.terminal = True
            if e.kind == Kind.UNKNOWN:
                self.reconciliation_required = True
        elif e.kind == Kind.CALLBACK:
            if e.flags & 2:
                self.reconciliation_required = self.fenced = True
            else:
                self._callback(e)
        else:
            raise ValueError("command or unknown kind in OMS fact stream")
        self.applied_seq = e.event_seq
        self._recent[e.event_seq] = encoded
        if len(self._recent) > 1024:
            self._recent.popitem(last=False)
        return True

    def _order(self, e: Event) -> Order:
        order = self.orders.get(self.key(e))
        if order is None or (order.request.symbol, order.request.side, order.request.price, order.request.quantity) != (e.symbol, e.side, e.price, e.quantity):
            raise ValueError("OMS order identity/fields mismatch")
        return order

    def _callback(self, e: Event):
        order = self._order(e)
        state = {Status.WORKING: "BROKER_ACCEPTED", Status.PARTIAL: "PARTIAL", Status.FILLED: "FILLED",
                 Status.CANCELED: "CANCELED", Status.REJECTED: "BROKER_REJECTED"}.get(e.status)
        if (state is None or not e.native_id or e.native_id != order.native_id or
                not order.cumulative <= e.cumulative <= e.quantity or e.executed_value < order.executed_value or
                e.fees < order.fees or (e.cumulative > 0 and e.executed_value <= 0) or
                (e.cumulative == order.cumulative and e.executed_value != order.executed_value) or
                (e.status == Status.FILLED and e.cumulative != e.quantity) or
                (e.status == Status.WORKING and e.cumulative != 0) or
                (e.status == Status.PARTIAL and not 0 < e.cumulative < e.quantity) or
                (order.terminal and (state != order.state or e.cumulative != order.cumulative))):
            raise ValueError("OMS callback lifecycle/accounting mismatch")
        delta = e.cumulative - order.cumulative
        risk_cost = delta * e.price
        remaining = 0 if e.status >= Status.FILLED else order.remaining - risk_cost
        if e.hold != remaining:
            raise ValueError("OMS/native hold mismatch")
        cash = e.executed_value - order.executed_value
        fee = e.fees - order.fees
        self.risk_held -= order.remaining - remaining
        self.risk_spent += risk_cost
        self.cash_delta += (-cash if e.side == 1 else cash) - fee
        self.fees += fee
        self.positions[e.symbol] = self.positions.get(e.symbol, 0) + (delta if e.side == 1 else -delta)
        order.state, order.remaining, order.cumulative = state, remaining, e.cumulative
        order.executed_value, order.fees = e.executed_value, e.fees
        order.terminal = e.status >= Status.FILLED

    def view(self, durable_seq: int) -> dict:
        unresolved = [key for key, order in self.orders.items()
                      if order.state in ("DISPATCH_INTENT", "EXECUTION_UNKNOWN")]
        return {
            "schema_version": 2, "account": self.config.account, "generation": self.config.generation,
            "epoch": self.config.epoch, "oms_applied_seq": self.applied_seq, "durable_seq": durable_seq,
            "undurable_applied_events": max(0, self.applied_seq - durable_seq),
            "risk_held": self.risk_held, "risk_spent": self.risk_spent, "quota": self.quota,
            "risk_available": max(0, self.quota - self.risk_held - self.risk_spent),
            "cash_delta": self.cash_delta, "fees": self.fees,
            "position_deltas": {key.hex(): value for key, value in self.positions.items()},
            "reconciliation_required": self.reconciliation_required or bool(unresolved),
            "unresolved_execution": unresolved, "fenced": self.fenced,
            "orders": [{"producer": key[0], "command_seq": key[1], "symbol_hex": o.request.symbol.hex(),
                        "side": o.request.side, "price": o.request.price, "quantity": o.request.quantity,
                        "state": o.state, "native_id_hex": o.native_id.hex(), "cumulative": o.cumulative,
                        "remaining": o.remaining, "executed_value": o.executed_value, "fees": o.fees}
                       for key, o in sorted(self.orders.items())],
            "cancels": [{"producer": key[0], "command_seq": key[1], **value}
                        for key, value in sorted(self.cancels.items())],
        }
