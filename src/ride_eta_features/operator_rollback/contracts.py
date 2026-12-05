"""Contracts for urgent operator rollback, batch version pinning, and retention adjudication.

The module models the incident workflow described by operations:

* a faulty markup operator generation (``bad_version_id``) is urgently withdrawn;
* a rollback receipt names the exact dispatch batch from which the switch takes
  effect (``effective_from_batch_id``);
* every dispatch batch is pinned to exactly one operator version before computation
  and keeps that pin for its whole lifetime (no half-new / half-old batch);
* already-dispatched batches keep immutable, version-bound result snapshots for review;
* rollback retries are idempotent at the rollback order, ledger, and capacity layers;
* a system-adjudicated retention policy governs historical batch snapshots and cache.
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from enum import Enum
from typing import Any, Mapping, Sequence


class BatchState(str, Enum):
    """Lifecycle state of one driver-request dispatch batch."""

    PENDING = "PENDING"            # Registered, not yet claimed/computed (未出派)
    COMPUTING = "COMPUTING"        # Version pin acquired; batch computation in flight
    DISPATCHED = "DISPATCHED"      # 已出派; immutable result snapshot frozen
    COMPLETED = "COMPLETED"        # Downstream trip completed / archived
    CANCELLED = "CANCELLED"        # Cancelled before dispatch


class RollbackStatus(str, Enum):
    """State machine of an urgent rollback order."""

    REQUESTED = "REQUESTED"
    APPLIED = "APPLIED"
    FAILED = "FAILED"


class ReviewStatus(str, Enum):
    """Review/hold state of a frozen batch result used as incident evidence."""

    NONE = "NONE"
    UNDER_REVIEW = "UNDER_REVIEW"   # Auto-placed hold on revoked-version batches
    REVIEWED_KEEP = "REVIEWED_KEEP"  # Review closed: keep indefinitely
    REVIEWED_RELEASED = "REVIEWED_RELEASED"  # Review closed: eligible for retention purge


class LedgerStep(str, Enum):
    """Deterministic saga steps recorded in the append-only rollback ledger."""

    ROLLBACK_REQUESTED = "ROLLBACK_REQUESTED"
    REVOKE_BAD_VERSION = "REVOKE_BAD_VERSION"
    ACTIVATE_REPLACEMENT = "ACTIVATE_REPLACEMENT"
    EVICT_OLD_CACHE = "EVICT_OLD_CACHE"
    MARK_BOUNDARY = "MARK_BOUNDARY"
    PRESERVE_REVIEW_HOLDS = "PRESERVE_REVIEW_HOLDS"


#: Canonical saga step order; each step has a deterministic idempotency key.
SAGA_STEPS: tuple[str, ...] = tuple(step.value for step in LedgerStep)


class OperatorRollbackError(RuntimeError):
    """Base class for operator rollback workflow failures."""


class RollbackRequestError(OperatorRollbackError, ValueError):
    """Invalid rollback request (missing version, unknown generation, bad window)."""


class BatchPinConflictError(OperatorRollbackError):
    """A batch already pinned to one version cannot be routed to another."""

    def __init__(self, batch_id: str, pinned_version_id: str, requested_version_id: str) -> None:
        self.batch_id = batch_id
        self.pinned_version_id = pinned_version_id
        self.requested_version_id = requested_version_id
        super().__init__(
            f"Batch {batch_id} is immutable-pinned to {pinned_version_id}; "
            f"refusing to route it to {requested_version_id}."
        )


class BatchProvenanceError(OperatorRollbackError):
    """A result payload's version/fingerprint does not match the batch pin."""


class RollbackStepFailure(OperatorRollbackError):
    """A saga step failed (possibly via injected fault); the order stays retryable."""

    def __init__(self, step: str, message: str) -> None:
        self.step = step
        super().__init__(f"Rollback step {step} failed: {message}")


@dataclass(frozen=True)
class RollbackRequest:
    """Client-supplied urgent withdrawal request; ``rollback_id`` is the idempotency token."""

    rollback_id: str
    bad_version_id: str
    family: str = "dispatch_surge_markup"
    reason: str = ""
    requested_by: str = "ops_oncall"
    effective_ts: float | None = None
    replacement_version_id: str | None = None
    restore_from_version_id: str | None = None
    restore_ttl_sec: float = 86400.0
    idempotency_key: str | None = None
    note: str = ""

    def __post_init__(self) -> None:
        if not self.rollback_id or not str(self.rollback_id).strip():
            raise RollbackRequestError("rollback_id is required and serves as the idempotency token.")
        if not self.bad_version_id or not str(self.bad_version_id).strip():
            raise RollbackRequestError("bad_version_id is required.")
        if not self.replacement_version_id and not self.restore_from_version_id:
            raise RollbackRequestError(
                "Provide replacement_version_id (an existing ACTIVE generation) or "
                "restore_from_version_id (a known-good generation to clone into a restore generation)."
            )

    @property
    def dedupe_key(self) -> str:
        return self.idempotency_key or f"rollback-idem:{self.rollback_id}"

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "RollbackRequest":
        return cls(
            rollback_id=str(raw["rollback_id"]),
            bad_version_id=str(raw["bad_version_id"]),
            family=str(raw.get("family", "dispatch_surge_markup")),
            reason=str(raw.get("reason", "")),
            requested_by=str(raw.get("requested_by", "ops_oncall")),
            effective_ts=(float(raw["effective_ts"]) if raw.get("effective_ts") is not None else None),
            replacement_version_id=(
                str(raw["replacement_version_id"]) if raw.get("replacement_version_id") else None
            ),
            restore_from_version_id=(
                str(raw["restore_from_version_id"]) if raw.get("restore_from_version_id") else None
            ),
            restore_ttl_sec=float(raw.get("restore_ttl_sec", 86400.0)),
            idempotency_key=(str(raw["idempotency_key"]) if raw.get("idempotency_key") else None),
            note=str(raw.get("note", "")),
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class DispatchBatchRecord:
    """Persisted batch registry row including its immutable version pin."""

    batch_id: str
    family: str
    batch_seq: int
    request_count: int
    zone_ids: tuple[str, ...]
    state: str
    registered_at: float
    pinned_version_id: str | None = None
    pinned_fingerprint: str | None = None
    pin_source: str | None = None
    pin_rollback_id: str | None = None
    claimed_at: float | None = None
    dispatched_at: float | None = None
    updated_at: float | None = None

    @classmethod
    def from_row(cls, row: Any) -> "DispatchBatchRecord":
        return cls(
            batch_id=str(row["batch_id"]),
            family=str(row["family"]),
            batch_seq=int(row["batch_seq"]),
            request_count=int(row["request_count"]),
            zone_ids=tuple(str(z) for z in json.loads(str(row["zone_ids_json"]))),
            state=str(row["state"]),
            registered_at=float(row["registered_at"]),
            pinned_version_id=(str(row["pinned_version_id"]) if row["pinned_version_id"] is not None else None),
            pinned_fingerprint=(
                str(row["pinned_fingerprint"]) if row["pinned_fingerprint"] is not None else None
            ),
            pin_source=(str(row["pin_source"]) if row["pin_source"] is not None else None),
            pin_rollback_id=(
                str(row["pin_rollback_id"]) if row["pin_rollback_id"] is not None else None
            ),
            claimed_at=(float(row["claimed_at"]) if row["claimed_at"] is not None else None),
            dispatched_at=(float(row["dispatched_at"]) if row["dispatched_at"] is not None else None),
            updated_at=(float(row["updated_at"]) if row["updated_at"] is not None else None),
        )

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["zone_ids"] = list(self.zone_ids)
        return payload


@dataclass(frozen=True)
class BatchSnapshotRecord:
    """Frozen, version-bound result artifact of a dispatched batch."""

    batch_id: str
    family: str
    version_id: str
    config_fingerprint: str
    batch_checksum: str
    result_kind: str
    result: dict[str, Any]
    request_ids: tuple[str, ...]
    dispatched_at: float
    retained_until: float
    review_hold: bool
    review_status: str
    review_reason: str | None = None
    review_closed_at: float | None = None
    created_at: float | None = None

    @classmethod
    def from_row(cls, row: Any) -> "BatchSnapshotRecord":
        return cls(
            batch_id=str(row["batch_id"]),
            family=str(row["family"]),
            version_id=str(row["version_id"]),
            config_fingerprint=str(row["config_fingerprint"]),
            batch_checksum=str(row["batch_checksum"]),
            result_kind=str(row["result_kind"]),
            result=dict(json.loads(str(row["result_json"]))),
            request_ids=tuple(str(x) for x in json.loads(str(row["request_ids_json"]))),
            dispatched_at=float(row["dispatched_at"]),
            retained_until=float(row["retained_until"]),
            review_hold=bool(int(row["review_hold"])),
            review_status=str(row["review_status"]),
            review_reason=(str(row["review_reason"]) if row["review_reason"] is not None else None),
            review_closed_at=(
                float(row["review_closed_at"]) if row["review_closed_at"] is not None else None
            ),
            created_at=(float(row["created_at"]) if row["created_at"] is not None else None),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "family": self.family,
            "version_id": self.version_id,
            "config_fingerprint": self.config_fingerprint,
            "batch_checksum": self.batch_checksum,
            "result_kind": self.result_kind,
            "result": self.result,
            "request_ids": list(self.request_ids),
            "dispatched_at": self.dispatched_at,
            "retained_until": self.retained_until,
            "review_hold": self.review_hold,
            "review_status": self.review_status,
            "review_reason": self.review_reason,
            "review_closed_at": self.review_closed_at,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class CapacityLine:
    """One zone capacity deduction line for a batch commit."""

    zone_id: str
    units: float = 1.0

    @classmethod
    def from_any(cls, raw: Any) -> "CapacityLine":
        if isinstance(raw, CapacityLine):
            return raw
        if isinstance(raw, Mapping):
            return cls(zone_id=str(raw["zone_id"]), units=float(raw.get("units", 1.0)))
        if isinstance(raw, (tuple, list)) and len(raw) >= 1:
            units = float(raw[1]) if len(raw) > 1 else 1.0
            return cls(zone_id=str(raw[0]), units=units)
        raise RollbackRequestError(f"Invalid capacity line: {raw!r}")


@dataclass(frozen=True)
class CapacityReservationRecord:
    """One idempotent zone capacity reservation/deduction event."""

    reservation_id: str
    idempotency_key: str
    batch_id: str
    zone_id: str
    units: float
    direction: str
    status: str
    created_at: float
    rollback_id: str | None = None
    detail: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_row(cls, row: Any) -> "CapacityReservationRecord":
        return cls(
            reservation_id=str(row["reservation_id"]),
            idempotency_key=str(row["idempotency_key"]),
            rollback_id=(str(row["rollback_id"]) if row["rollback_id"] is not None else None),
            batch_id=str(row["batch_id"]),
            zone_id=str(row["zone_id"]),
            units=float(row["units"]),
            direction=str(row["direction"]),
            status=str(row["status"]),
            created_at=float(row["created_at"]),
            detail=dict(json.loads(str(row["detail_json"]))),
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class RollbackReceipt:
    """The withdrawal receipt. It explicitly states the batch boundary where the rollback starts."""

    rollback_id: str
    status: str
    family: str
    bad_version_id: str
    bad_config_fingerprint: str
    replacement_version_id: str
    replacement_config_fingerprint: str
    reason: str
    requested_by: str
    requested_at: float
    effective_ts: float
    effective_from_batch_id: str | None
    effective_from_batch_seq: int | None
    boundary_rule: str
    boundary_statement: str = ""
    attempt_count: int = 1
    idempotent_replay: bool = False
    restored_from_version_id: str | None = None
    switch_ts: float | None = None
    cache_evicted_rows: int = 0
    ledger_step_count: int = 0
    steps: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    dispatched_frozen_batch_ids: tuple[str, ...] = field(default_factory=tuple)
    in_flight_honored_old_batch_ids: tuple[str, ...] = field(default_factory=tuple)
    rerouted_pending_batch_ids: tuple[str, ...] = field(default_factory=tuple)
    preserved_artifacts: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    capacity: dict[str, Any] = field(default_factory=dict)
    last_error: str | None = None
    applied_at: float | None = None
    receipt_digest: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "rollback_id": self.rollback_id,
            "status": self.status,
            "idempotent_replay": self.idempotent_replay,
            "family": self.family,
            "bad_version_id": self.bad_version_id,
            "bad_config_fingerprint": self.bad_config_fingerprint,
            "replacement_version_id": self.replacement_version_id,
            "replacement_config_fingerprint": self.replacement_config_fingerprint,
            "restored_from_version_id": self.restored_from_version_id,
            "reason": self.reason,
            "requested_by": self.requested_by,
            "requested_at": self.requested_at,
            "effective_ts": self.effective_ts,
            "switch_ts": self.switch_ts,
            # The headline answer: from which batch the withdrawal takes effect.
            "effective_from_batch_id": self.effective_from_batch_id,
            "effective_from_batch_seq": self.effective_from_batch_seq,
            "boundary_rule": self.boundary_rule,
            "boundary_statement": self.boundary_statement,
            "attempt_count": self.attempt_count,
            "cache_evicted_rows": self.cache_evicted_rows,
            "ledger_step_count": self.ledger_step_count,
            "steps": list(self.steps),
            "dispatched_frozen_batch_ids": list(self.dispatched_frozen_batch_ids),
            "in_flight_honored_old_batch_ids": list(self.in_flight_honored_old_batch_ids),
            "rerouted_pending_batch_ids": list(self.rerouted_pending_batch_ids),
            "preserved_artifacts": list(self.preserved_artifacts),
            "capacity": self.capacity,
            "last_error": self.last_error,
            "applied_at": self.applied_at,
            "receipt_digest": self.receipt_digest,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "RollbackReceipt":
        return cls(
            rollback_id=str(raw["rollback_id"]),
            status=str(raw["status"]),
            family=str(raw.get("family", "")),
            bad_version_id=str(raw.get("bad_version_id", "")),
            bad_config_fingerprint=str(raw.get("bad_config_fingerprint", "")),
            replacement_version_id=str(raw.get("replacement_version_id", "") or ""),
            replacement_config_fingerprint=str(raw.get("replacement_config_fingerprint", "")),
            reason=str(raw.get("reason", "")),
            requested_by=str(raw.get("requested_by", "")),
            requested_at=float(raw.get("requested_at", 0.0)),
            effective_ts=float(raw.get("effective_ts", 0.0)),
            effective_from_batch_id=(
                str(raw["effective_from_batch_id"]) if raw.get("effective_from_batch_id") else None
            ),
            effective_from_batch_seq=(
                int(raw["effective_from_batch_seq"]) if raw.get("effective_from_batch_seq") is not None else None
            ),
            boundary_rule=str(raw.get("boundary_rule", "")),
            boundary_statement=str(raw.get("boundary_statement", "")),
            attempt_count=int(raw.get("attempt_count", 1)),
            idempotent_replay=bool(raw.get("idempotent_replay", False)),
            restored_from_version_id=(
                str(raw["restored_from_version_id"]) if raw.get("restored_from_version_id") else None
            ),
            switch_ts=(float(raw["switch_ts"]) if raw.get("switch_ts") is not None else None),
            cache_evicted_rows=int(raw.get("cache_evicted_rows", 0)),
            ledger_step_count=int(raw.get("ledger_step_count", 0)),
            steps=tuple(dict(s) for s in raw.get("steps", ())),
            dispatched_frozen_batch_ids=tuple(raw.get("dispatched_frozen_batch_ids", ())),
            in_flight_honored_old_batch_ids=tuple(raw.get("in_flight_honored_old_batch_ids", ())),
            rerouted_pending_batch_ids=tuple(raw.get("rerouted_pending_batch_ids", ())),
            preserved_artifacts=tuple(dict(a) for a in raw.get("preserved_artifacts", ())),
            capacity=dict(raw.get("capacity", {})),
            last_error=str(raw["last_error"]) if raw.get("last_error") else None,
            applied_at=(float(raw["applied_at"]) if raw.get("applied_at") is not None else None),
            receipt_digest=str(raw.get("receipt_digest", "")),
        )


@dataclass(frozen=True)
class BatchCommitOutcome:
    """Result of an idempotent dispatch commit (pin verification + frozen snapshot + capacity)."""

    batch: DispatchBatchRecord
    snapshot: BatchSnapshotRecord
    reservations: tuple[CapacityReservationRecord, ...]
    capacity_balances: dict[str, dict[str, float]]
    replayed: bool
    provenance_verified: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch": self.batch.to_dict(),
            "snapshot": self.snapshot.to_dict(),
            "reservations": [r.to_dict() for r in self.reservations],
            "capacity_balances": self.capacity_balances,
            "replayed": self.replayed,
            "provenance_verified": self.provenance_verified,
        }


@dataclass(frozen=True)
class RetentionPolicy:
    """System-adjudicated retention horizons for batches, cache, and audit records.

    Ruling (see docs/ROLLBACK.md):
    * revoked-version dispatched batches are incident evidence: an automatic review
      hold keeps them until review closes; ``revoked_batch_retention_days`` is the
      fallback horizon for batches never explicitly reviewed;
    * ordinary dispatched batch snapshots live ``normal_batch_retention_days``;
    * operator cache is derivable state: revoked-generation cache is evicted at
      rollback time and remaining cache rows expire after ``cache_retention_days``;
    * rollback orders, the append-only ledger, and capacity events are audit records
      retained ``audit_retention_days`` and are never purged by batch GC.
    """

    normal_batch_retention_days: float = 90.0
    revoked_batch_retention_days: float = 365.0
    cache_retention_days: float = 7.0
    audit_retention_days: float = 730.0

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any] | None) -> "RetentionPolicy":
        raw = raw or {}
        return cls(
            normal_batch_retention_days=float(raw.get("normal_batch_retention_days", 90.0)),
            revoked_batch_retention_days=float(raw.get("revoked_batch_retention_days", 365.0)),
            cache_retention_days=float(raw.get("cache_retention_days", 7.0)),
            audit_retention_days=float(raw.get("audit_retention_days", 730.0)),
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def ruling(self) -> dict[str, Any]:
        """Human- and machine-readable retention adjudication."""

        day = 86400.0
        return {
            "policy": self.to_dict(),
            "horizons_sec": {
                "normal_batch_snapshot": self.normal_batch_retention_days * day,
                "revoked_version_batch_snapshot": self.revoked_batch_retention_days * day,
                "feature_cache_meta": self.cache_retention_days * day,
                "rollback_ledger_and_orders": self.audit_retention_days * day,
                "capacity_reservations": "INDEFINITE_AUDIT",
            },
            "rules": [
                "已出派且由被撤回算子产出的批次：自动加复核冻结标记，结果快照只读保留至复核结案；"
                "未进入复核流程的，自出派时刻起保留 365 天兜底。",
                "普通已出派历史批次结果快照保留 90 天；复核标记 REVIEWED_KEEP 的批次永久保留。",
                "撤回执行时立即驱逐被撤回版本的全部特征缓存；其余可重算缓存保留 7 天后由 GC 清理。",
                "撤回单、撤回台账与区域运力流水作为审计台账保留 730 天，不随批次清理删除。",
                "任何清理只删除超过保留期且无复核冻结的记录；dry_run 只报告不删除。",
            ],
        }


@dataclass(frozen=True)
class RetentionReport:
    """Outcome of one retention enforcement / dry-run."""

    generated_at: float
    now_ts: float
    dry_run: bool
    policy: dict[str, Any]
    deleted: dict[str, int] = field(default_factory=dict)
    kept: dict[str, int] = field(default_factory=dict)
    protected_holds: int = 0
    details: tuple[dict[str, Any], ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "generated_at": self.generated_at,
            "now_ts": self.now_ts,
            "dry_run": self.dry_run,
            "policy": self.policy,
            "deleted": dict(self.deleted),
            "kept": dict(self.kept),
            "protected_holds": self.protected_holds,
            "details": list(self.details),
        }
