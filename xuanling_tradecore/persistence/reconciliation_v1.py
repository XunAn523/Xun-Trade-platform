"""Identity-only reconciliation evidence; no replay or broker invocation API."""

from dataclasses import dataclass

from xuanling_tradecore.domain._validation import require_positive, require_sha256, require_text


@dataclass(frozen=True)
class ReconciliationResolutionV1:
    command_id: str
    account_id: str
    epoch: int
    payload_hash: str
    outcome: str
    evidence_sha256: str

    def __post_init__(self) -> None:
        require_text(self.command_id, "reconciliation command", max_length=256)
        require_text(self.account_id, "reconciliation account", max_length=256)
        require_positive(self.epoch, "reconciliation epoch")
        require_sha256(self.payload_hash, "reconciliation payload hash")
        require_sha256(self.evidence_sha256, "durable external evidence hash")
        if self.outcome not in ("not_sent", "terminal"):
            raise ValueError("reconciliation must prove no send or a terminal disposition")


@dataclass(frozen=True)
class RecoveredFileCommandV1:
    command_id: str
    correlation_id: str
    payload_hash: str
    last_kind: str
    last_lsn: int
    disposition: str
