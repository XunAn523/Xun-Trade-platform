"""Fail-closed runtime lifecycle orchestration.

This module owns process shutdown ordering only.  It deliberately does not
construct adapters or move account state to READY: composition supplies the
already-acquired ownership fences and the bounded worker participants.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from enum import Enum

from ..domain._validation import require_nonnegative, require_text


class RuntimeLifecycleStateV1(str, Enum):
    CREATED = "CREATED"
    RUNNING_DISARMED = "RUNNING_DISARMED"
    STOPPING_DISARMED = "STOPPING_DISARMED"
    STOPPED_DISARMED = "STOPPED_DISARMED"
    FAILED_DISARMED = "FAILED_DISARMED"


class RuntimeLifecycleErrorV1(RuntimeError):
    """A lifecycle transition was unsafe or failed while stopping."""


class RuntimeShutdownCoordinatorV1:
    """Stop admission before workers, then release ownership only at the end."""

    def __init__(
        self,
        *,
        stop_new_admissions: Callable[[str], None],
        drain_workers: Sequence[Callable[[int], None]],
        release_ownership_fences: Sequence[Callable[[], None]],
    ) -> None:
        self._stop_new_admissions = stop_new_admissions
        self._drain_workers = tuple(drain_workers)
        self._release_ownership_fences = tuple(release_ownership_fences)
        self._state = RuntimeLifecycleStateV1.CREATED
        self._admission_stopped = False
        self._drained_count = 0
        self._released_count = 0

    @property
    def state(self) -> RuntimeLifecycleStateV1:
        return self._state

    def start_disarmed(self) -> None:
        """Enter the only automatic start state; no account is armed here."""

        if self._state is not RuntimeLifecycleStateV1.CREATED:
            raise RuntimeLifecycleErrorV1("runtime can start only once")
        self._state = RuntimeLifecycleStateV1.RUNNING_DISARMED

    def request_stop(self, *, reason: str, deadline_monotonic_ns: int) -> None:
        """Stop or explicitly retry; failed drains retain all ownership fences.

        A participant that raises must support retry. Successfully completed
        participants are not called again, including fence releases.
        """

        reason = require_text(reason, "runtime stop reason", max_length=160)
        require_nonnegative(deadline_monotonic_ns, "runtime shutdown deadline")
        if self._state is RuntimeLifecycleStateV1.STOPPED_DISARMED:
            return
        if self._state not in (
            RuntimeLifecycleStateV1.RUNNING_DISARMED,
            RuntimeLifecycleStateV1.FAILED_DISARMED,
        ):
            raise RuntimeLifecycleErrorV1("runtime is not running in the disarmed state")

        self._state = RuntimeLifecycleStateV1.STOPPING_DISARMED
        try:
            if not self._admission_stopped:
                self._stop_new_admissions(reason)
                self._admission_stopped = True
            while self._drained_count < len(self._drain_workers):
                self._drain_workers[self._drained_count](deadline_monotonic_ns)
                self._drained_count += 1
            # Never enter this phase while any worker may still call the SDK
            # or touch a journal. A finally block here would allow two owners.
            while self._released_count < len(self._release_ownership_fences):
                self._release_ownership_fences[self._released_count]()
                self._released_count += 1
        except BaseException as exc:
            self._state = RuntimeLifecycleStateV1.FAILED_DISARMED
            raise RuntimeLifecycleErrorV1(
                "runtime shutdown failed; unfinished ownership retained"
            ) from exc
        self._state = RuntimeLifecycleStateV1.STOPPED_DISARMED
