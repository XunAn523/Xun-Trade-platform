"""Explicit offline composition with isolated execution, consumption and query workers."""

from __future__ import annotations

import json
import multiprocessing as mp
import os
import time
from pathlib import Path
from uuid import uuid4

from xuntrade_omsems import _dual_v2

from .config import Config
from .consumer import AsyncConsumer
from .protocol import Event, Kind
from .snapshot import SnapshotWorker
from .transport import Transport


def _worker(role: str, name: str, config: Config, root: str, probe_15: bool = False,
            probe_masks: tuple[int, int] = (0, 0)):
    transport = Transport(name, config)
    token = os.getpid()
    if role == "owner":
        handle = _dual_v2.offline_owner(
            transport.handle, token, int(Kind.SDK_ACCEPTED), config.ems_catch_up, config.ems_above_normal,
            config.ems_highest, config.ems_performance_pool, config.ems_efficiency_pools, probe_15, *probe_masks,
        )
        _dual_v2.owner_run(handle)
    elif role == "capture":
        handle = _dual_v2.capture(transport.handle, token)
        _dual_v2.capture_run(handle)
    elif role == "wal":
        handle = _dual_v2.wal(transport.handle, root, config.wal_batch_bytes,
                              config.wal_segment_frames, config.wal_max_segments,
                              config.wal_batch_ns, token)
        _dual_v2.wal_run(handle)
    elif role == "oms":
        consumer = AsyncConsumer(transport, Path(root), token=token)
        try:
            while not transport.info()["stop"] & 8:
                if transport.info()["pause"] & 8:
                    time.sleep(0.005)
                    continue
                if not consumer.pump(1024):
                    consumer.wait()
            consumer.pump(4096)
        finally:
            consumer.close()
    elif role == "snapshot":
        SnapshotWorker(transport, Path(root), token=token).run()
    else:
        raise ValueError("unknown v2 worker")


class OfflineRuntime:
    """Guardian owns the shared mapping until all workers exit. No live broker support."""

    def __init__(self, root: Path, config: Config, *, name: str | None = None, native_ingress: bool = False,
                 probe_15: bool = False, probe_masks: tuple[int, int] = (0, 0)):
        if (len(probe_masks) != 2 or any(type(v) is not int or not 0 <= v < 2**64 for v in probe_masks)
                or (any(probe_masks) and (not probe_15 or not _dual_v2.probe_pool_masks(*probe_masks)[3]))):
            raise ValueError("invalid CPU probe masks")
        self._probe_masks = probe_masks
        if type(probe_15) is not bool or (probe_15 and (
                not native_ingress or not config.ems_efficiency_pools or config.ems_highest or config.ems_above_normal)):
            raise ValueError("priority 15 requires an isolated native offline probe")
        self._probe_15 = probe_15
        if not config.enabled:
            raise ValueError("explicit v2 enable/async durability acknowledgement required")
        self.root = Path(root).resolve()
        self.config = config
        self.name = name or uuid4().hex
        self.transport = Transport(self.name, config, create=True)
        self.processes: dict[str, mp.Process] = {}
        self.context = mp.get_context("spawn")
        self.closed = False
        self.closing = False
        self.unexecuted_on_close: list[dict] = []
        self.started = False
        self.native_ingress = native_ingress
        for role in range(8 if native_ingress else 4, 9):
            _dual_v2.claim(self.transport.handle, role, os.getpid())

    def _spawn(self, role: str):
        p = self.context.Process(target=_worker, name=f"v2-{role}",
                                 args=(role, self.name, self.config, str(self.root), self._probe_15 and role == "owner",
                                       self._probe_masks if role == "owner" else (0, 0)))
        p.start()
        self.processes[role] = p

    def _wait(self, condition, timeout: float = 30, *, include_snapshot=False):
        end = time.monotonic() + timeout
        while not condition():
            failed = [(name, p.exitcode) for name, p in self.processes.items()
                      if p.exitcode is not None and p.exitcode != 0 and (name != "snapshot" or include_snapshot)]
            if failed:
                if any(name != "snapshot" for name, _ in failed):
                    _dual_v2.integrity_fault(self.transport.handle)
                raise RuntimeError(f"v2 worker failure: {failed}")
            if time.monotonic() >= end:
                raise TimeoutError(f"v2 wait exceeded budget: {self.transport.info()}")
            time.sleep(0.005)

    def start(self, *, start_oms: bool = True):
        if self.started or self.closed:
            raise ValueError("runtime cannot be started twice")
        self.started = True
        try:
            # Cold preparation and strict page locking must complete before granting execution.
            self._spawn("wal")
            self._spawn("capture")
            self._wait(lambda: self.transport.info()["ready"] & 6 == 6)
            self._spawn("owner")
            if start_oms:
                self._spawn("oms")
                self._spawn("snapshot")
            mask = 47 if start_oms else 7
            self._wait(lambda: self.transport.info()["ready"] & mask == mask, include_snapshot=True)
        except Exception:
            self._abort_workers()
            raise
        return self

    def _active(self):
        if not self.started or self.closed or self.closing:
            raise RuntimeError("runtime is not active")

    def submit(self, event: Event) -> bool:
        self._active()
        if self.native_ingress:
            raise RuntimeError("ingress belongs to the native driver")
        if event.producer not in range(1, 5) or event.kind not in (Kind.NEW, Kind.CANCEL):
            raise ValueError("expected a command on one of four producer lanes")
        return self.transport.push((4 if event.kind == Kind.CANCEL else 0) + event.producer - 1, event)

    def grant(self, event: Event) -> bool:
        self._active()
        if event.kind not in (Kind.GRANT, Kind.FENCE):
            raise ValueError("expected preauthorized control message")
        return self.transport.push(12, event)

    def take(self, producer: int = 1) -> Event | None:
        if self.native_ingress:
            raise RuntimeError("reply endpoints belong to the native driver")
        if producer not in range(1, 5):
            raise ValueError("invalid producer")
        return self.transport.take(8 + producer - 1)

    def inject_offline_callback(self, event: Event) -> bool:
        self._active()
        if event.kind != Kind.CALLBACK:
            raise ValueError("expected offline callback")
        return self.transport.push(13, event)

    def pause_oms(self, value: bool = True):
        _dual_v2.pause(self.transport.handle, 8, value)

    def pause_wal(self, value: bool = True):
        _dual_v2.pause(self.transport.handle, 4, value)

    def pause_snapshot(self, value: bool = True):
        _dual_v2.pause(self.transport.handle, 32, value)

    def restart_snapshot(self):
        self._active()
        previous = self.processes.get("snapshot")
        if previous:
            _dual_v2.stop(self.transport.handle, 32)
            previous.join(10)
            if previous.is_alive():
                raise TimeoutError("snapshot writer has not exited")
            _dual_v2.snapshot_end(self.transport.handle, previous.pid)
        self._spawn("snapshot")
        self._wait(lambda: self.transport.info()["ready"] & 32, include_snapshot=True)

    def restart_oms(self):
        self._active()
        previous = self.processes.get("oms")
        if previous:
            _dual_v2.stop(self.transport.handle, 8)
            previous.join(10)
            if previous.is_alive():
                raise TimeoutError("OMS has not exited; second consumer forbidden")
            # The supervisor has joined this exact process; releasing its stale claim is safe.
            _dual_v2.oms_end(self.transport.handle, previous.pid)
        self._spawn("oms")
        self._wait(lambda: self.transport.info()["ready"] & 8 == 8)

    def read_model(self) -> dict:
        with (self.root / "oms" / "query.json").open("r", encoding="utf-8") as stream:
            state = json.load(stream)
        current = self.transport.info()
        state["query_status"] = {"current_oms_seq": current["oms_applied_seq"],
                                 "lag_events": max(0, current["oms_applied_seq"] - state["oms_applied_seq"]),
                                 "worker_alive": bool(self.processes.get("snapshot") and self.processes["snapshot"].is_alive()),
                                 "fault": current["snapshot_fault"]}
        return state

    def status(self) -> dict:
        state = self.transport.info()
        state["sdk_profile"] = "offline_test_only"
        state["unexecuted_on_close"] = self.unexecuted_on_close
        state["workers"] = {name: {"pid": p.pid, "exitcode": p.exitcode} for name, p in self.processes.items()}
        return state

    def _stop_worker(self, role: str, mask: int):
        p = self.processes.get(role)
        if p:
            _dual_v2.stop(self.transport.handle, mask)
            p.join(10)
            if p.is_alive() or p.exitcode != 0:
                raise RuntimeError(f"{role} did not stop cleanly; retained RAM remains owned by guardian")

    def _abort_workers(self):
        _dual_v2.stop(self.transport.handle, 47)
        for p in self.processes.values():
            p.join(2)
            if p.is_alive():
                p.terminate()
                p.join(5)

    def close(self):
        if self.closed:
            return self.status()
        self.closing = True
        try:
            self.pause_wal(False)
            self._stop_worker("owner", 1)
            for lane in range(8):
                while (event := self.transport.take(lane)) is not None:
                    self.unexecuted_on_close.append({"producer": event.producer,
                                                    "command_seq": event.command_seq,
                                                    "reason": "NOT_EXECUTED_SHUTDOWN"})
            target = self.transport.info()["published_seq"]
            self._wait(lambda: self.transport.info()["captured_seq"] == target)
            self._stop_worker("capture", 2)
            self._stop_worker("wal", 4)
            if self.transport.info()["durable_seq"] != target:
                raise RuntimeError("undurable tail remains; close is not accepted")
            if "oms" in self.processes:
                self.pause_oms(False)
                self._wait(lambda: self.transport.info()["oms_applied_seq"] == target)
                self._stop_worker("oms", 8)
            if "snapshot" in self.processes:
                self.pause_snapshot(False)
                self._wait(lambda: self.transport.info()["snapshot_written_seq"] == target, include_snapshot=True)
                self._stop_worker("snapshot", 32)
            self.closed = True
            return self.status()
        except Exception:
            self._abort_workers()
            # Keep self.transport alive for offline examination. Do not claim a drained close.
            raise

    def __enter__(self):
        return self.start()

    def __exit__(self, *exc):
        self.close()
