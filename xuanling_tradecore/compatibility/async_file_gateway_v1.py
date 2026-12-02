"""Opt-in FileJournal owner factory; no SDK loading, login, arming or default-route change."""

from __future__ import annotations

import os
from threading import Event, get_ident
from typing import Callable

from emt_gateway.fastspi import FastSpiMpscRing
from emt_gateway.gateway import _invoke_native_once
from emt_gateway.native_api import NativeOrderPort

from xuanling_tradecore.ems.journal_dispatch_v1 import (
    CallbackFactV1,
    DispatchCommandV1,
    ExecutionAuthorityV1,
    JournalDispatchConfigV1,
    JournalDispatchV1,
    NativeOutcomeV1,
)
from xuanling_tradecore.persistence.async_journal_v1 import AsyncJournalV1
from xuanling_tradecore.persistence.reconciliation_v1 import ReconciliationResolutionV1


class FileGatewayCallbacksV1:
    """Keep the existing C11 MPSC ingress; producers never publish journal work."""

    def __init__(self, capacity: int = 128):
        if type(capacity) is not int or not 1 <= capacity <= 4096:
            raise ValueError("callback capacity must be 1..4096")
        self._ring = FastSpiMpscRing(capacity, require_native=True)
        if not self._ring.close_supported:
            raise RuntimeError("async lifecycle requires the native callback close API")
        self._gap = Event()
        self._stopping = Event()
        self._consumer, self._pid, self._claimed = get_ident(), os.getpid(), False

    def _claim(self) -> None:
        if self._claimed or self._consumer != get_ident() or self._pid != os.getpid():
            raise RuntimeError("callback ingress owner already claimed or on a different thread")
        self._claimed = True

    def enqueue(self, fact: CallbackFactV1) -> bool:
        if self._pid != os.getpid():
            raise RuntimeError("callback ingress cannot be inherited across fork")
        if type(fact) is not CallbackFactV1:
            raise TypeError("immutable normalized callback required")
        if self._stopping.is_set():
            self._gap.set()
            return False
        if self._ring.try_push(fact) is not None:
            return True
        self._gap.set()
        return False

    def pop(self) -> CallbackFactV1 | None:
        if self._consumer != get_ident() or self._pid != os.getpid():
            raise RuntimeError("callback consumption requires its original owner")
        return self._ring.pop()

    def gap_detected(self) -> bool:
        return self._gap.is_set()

    def stop_accepting(self) -> None:
        if self._consumer != get_ident() or self._pid != os.getpid():
            raise RuntimeError("callback shutdown requires its original owner")
        self._stopping.set()
        self._ring.close()

    @property
    def depth(self) -> int:
        return self._ring.depth

    @property
    def native_available(self) -> bool:
        return self._ring.native_available


class _FileNativePort:
    def __init__(self, native: NativeOrderPort):
        self._native = native

    def _invoke(self, command: DispatchCommandV1, target_native_id: int | None) -> NativeOutcomeV1:
        if command.target_command_id is None:
            native_id, failure = _invoke_native_once(
                lambda: self._native.insert_order(
                    command_id=command.command_id, client_order_id=command.client_id
                )
            )
        else:
            if target_native_id is None:
                raise RuntimeError("cancel has no proven owner-local native mapping")
            native_id, failure = _invoke_native_once(
                lambda: self._native.cancel_order(
                    command_id=command.command_id, order_emt_id=target_native_id
                )
            )
        if failure is not None:
            return NativeOutcomeV1(None, unknown=True)
        if native_id == 0:
            try:
                return NativeOutcomeV1(0, error_code=int(self._native.get_last_error_code()))
            except Exception:
                return NativeOutcomeV1(None, unknown=True)
        return NativeOutcomeV1(native_id)


def compose_async_file_gateway_v1(
    *,
    config: JournalDispatchConfigV1,
    journal: AsyncJournalV1,
    native: NativeOrderPort,
    callbacks: FileGatewayCallbacksV1,
    authority: Callable[[DispatchCommandV1], ExecutionAuthorityV1],
    enabled: bool = False,
    resolution_verifier: Callable[[ReconciliationResolutionV1], bool] | None = None,
) -> JournalDispatchV1:
    """Explicit composition seam. Authority must bind to deployment fence/guard.

    The factory creates no session and grants no execution rights. Only fake
    SDK acceptance is currently supplied; live EMT/Consumer wiring is separate.
    """
    callbacks._claim()
    return JournalDispatchV1(
        config=config,
        journal=journal,
        native=_FileNativePort(native),
        callbacks=callbacks,
        authority=authority,
        enabled=enabled,
        resolution_verifier=resolution_verifier,
    )
