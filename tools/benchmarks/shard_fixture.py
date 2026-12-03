"""Explicit fake SDK used only by shard qualification tools and tests."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from time import perf_counter_ns

import msgspec
from xuanling_tradecore.compatibility.async_file_shards_v1 import FileShardDependenciesV1
from xuanling_tradecore.ems.journal_dispatch_v1 import (
    CallbackFactV1,
    DispatchCommandV1,
    ExecutionAuthorityV1,
)
from xuanling_tradecore.runtime.account_shards_v1 import AccountShardSpecV1


@dataclass(frozen=True)
class FakeShardDependencies:
    gate: object = None
    gated_account: str = "a0"
    exit_account: str | None = None
    stop_gate: object = None

    def __call__(self, spec, callbacks):
        fixture = self

        class Native:
            sequence = 0

            def insert_order(self, *, command_id, client_order_id):
                if spec.account_id == fixture.exit_account:
                    os._exit(77)  # Only the isolated qualification child.
                if spec.account_id == fixture.gated_account and fixture.gate is not None:
                    if not fixture.gate.wait(15):
                        raise RuntimeError("fixture gate deadline")
                self.sequence += 1
                assert callbacks.enqueue(CallbackFactV1(
                    spec.account_id, "SHARD_QUALIFICATION", spec.generation, spec.epoch,
                    command_id, self.sequence, "sdk", self.sequence, "b" * 64, terminal=True,
                    ring_enqueue_ns=perf_counter_ns(),
                ))
                return self.sequence

            def cancel_order(self, **kwargs):
                raise AssertionError("cancel excluded from finite shard fixture")

            def get_last_error_code(self):
                return 0

        def stop_producers():
            if fixture.stop_gate is not None and not fixture.stop_gate.wait(15):
                raise RuntimeError("fixture producer shutdown deadline")

        return FileShardDependenciesV1(
            Native(), lambda _: ExecutionAuthorityV1(
                spec.account_id, spec.epoch, True, True, True, True,
            ), stop_producers,
        )


def specs_for(root: Path, count: int, inflight: int = 4) -> tuple[AccountShardSpecV1, ...]:
    return tuple(AccountShardSpecV1(
        f"a{i}", f"funds{i}", 1, f"{i + 1:032x}", root.resolve(), inflight,
    ) for i in range(count))


def command_for(spec: AccountShardSpecV1, index: int) -> bytes:
    identity = f"order-{index}"
    return msgspec.json.encode(DispatchCommandV1(
        identity, "trace-" + identity, spec.account_id, spec.epoch, identity,
        "a" * 64, perf_counter_ns() + 60_000_000_000,
    ))
