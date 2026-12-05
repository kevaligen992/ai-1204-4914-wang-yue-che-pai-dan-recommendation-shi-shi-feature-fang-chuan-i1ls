"""Public facade for urgent operator rollback and batch version pinning."""

from __future__ import annotations

from typing import Any, Mapping, Sequence

from ride_eta_features.core.watermark_wal_db import WatermarkWalStore, load_policy
from ride_eta_features.operator_rollback.contracts import (
    BatchCommitOutcome,
    DispatchBatchRecord,
    RetentionPolicy,
    RetentionReport,
    RollbackReceipt,
    RollbackRequest,
)
from ride_eta_features.operator_rollback.markup_operator import MarkupEtaOperator
from ride_eta_features.operator_rollback.rollback_engine import OperatorRollbackEngine
from ride_eta_features.transform_ver_router.service import TransformVersionRouterService


class OperatorRollbackService:
    """Public service coordinating batch pinning, frozen dispatch commits, and rollback."""

    def __init__(
        self,
        store: WatermarkWalStore,
        router_service: TransformVersionRouterService | None = None,
        policy: Mapping[str, Any] | None = None,
        default_family: str = "dispatch_surge_markup",
    ) -> None:
        self._store = store
        self._policy = dict(policy) if policy is not None else load_policy()
        rb_cfg = self._policy.get("operator_rollback", {}) or {}
        self.default_family = str(rb_cfg.get("default_family", default_family))
        retention = RetentionPolicy.from_dict(rb_cfg.get("retention", {}))
        self.router = router_service or TransformVersionRouterService(
            store=store,
            default_family=str(self._policy.get("transform_router", {}).get(
                "default_family", "dispatch_supply_eta"
            )),
        )
        self.engine = OperatorRollbackEngine(
            store=store,
            router=self.router,
            retention_policy=retention,
        )
        self.markup_operator = MarkupEtaOperator()

    # ------------------------------------------------------------- batch workflow

    def register_pending_batch(
        self,
        batch_id: str,
        requests: Sequence[Mapping[str, Any]],
        *,
        family: str | None = None,
        registered_at: float | None = None,
        batch_seq: int | None = None,
        zone_ids: Sequence[str] | None = None,
    ) -> DispatchBatchRecord:
        """Register a not-yet-dispatched batch of driver requests."""

        zones = zone_ids
        if zones is None:
            zones = [str(r.get("zone_id", r.get("origin_zone_id", "zone_unknown"))) for r in requests]
        return self.engine.register_batch(
            batch_id,
            family=family or self.default_family,
            request_count=len(requests),
            zone_ids=zones,
            registered_at=registered_at,
            batch_seq=batch_seq,
        )

    def pin_batch(
        self,
        batch_id: str,
        *,
        at_ts: float | None = None,
        family: str | None = None,
        version_id: str | None = None,
        rollback_id: str | None = None,
    ) -> DispatchBatchRecord:
        """Acquire (or return the existing immutable) version pin for a batch.

        A pin request for a batch not yet registered creates a minimal registry row;
        the engine itself keeps pinning strict and immutable once written.
        """

        fam = family or self.default_family
        if self.engine.get_batch(batch_id) is None:
            self.engine.register_batch(batch_id, family=fam, request_count=0, zone_ids=())
        return self.engine.pin_batch_version(
            batch_id,
            at_ts=at_ts,
            family=fam,
            version_id=version_id,
            rollback_id=rollback_id,
        )

    def run_markup_batch(
        self,
        batch_id: str,
        requests: Sequence[Mapping[str, Any]],
        at_ts: float,
        *,
        family: str | None = None,
        peak_windows: Sequence[Sequence[float]] | None = None,
        capacity_plan: Sequence[Mapping[str, Any]] | None = None,
        idempotency_key: str | None = None,
        version_id: str | None = None,
        rollback_id: str | None = None,
        review_hold: bool = False,
        registered_at: float | None = None,
        computed_at: float | None = None,
    ) -> BatchCommitOutcome:
        """Register -> pin one version -> compute markup ETA for ALL requests -> freeze + deduct.

        This is the single entry point for the incident batch path. The pin is acquired
        before computation and is immutable, so every request in the batch is computed
        under exactly one operator generation. Retrying the same ``batch_id`` replays
        the frozen result and capacity deductions exactly once.
        """

        fam = family or self.default_family
        existing = self.engine.get_batch(batch_id)
        if existing is None:
            self.register_pending_batch(
                batch_id, requests, family=fam, registered_at=registered_at
            )
        pin = self.engine.pin_batch_version(
            batch_id,
            at_ts=at_ts,
            family=fam,
            version_id=version_id,
            rollback_id=rollback_id,
        )
        spec = self.router.get_version(pin.pinned_version_id or "")
        if spec is None:  # pragma: no cover - defensive
            raise KeyError(f"Pinned version missing: {pin.pinned_version_id}")

        result = self.markup_operator.compute_batch(
            batch_id=batch_id,
            requests=list(requests),
            version=spec,
            at_ts=float(at_ts),
            peak_windows=peak_windows,
            computed_at=computed_at,
        )

        plan = capacity_plan
        if plan is None:
            zone_units: dict[str, float] = {}
            for req in requests:
                zone = str(req.get("zone_id", req.get("origin_zone_id", "zone_unknown")))
                zone_units[zone] = zone_units.get(zone, 0.0) + 1.0
            plan = [{"zone_id": z, "units": u} for z, u in sorted(zone_units.items())]

        return self.engine.commit_batch_dispatch(
            batch_id=batch_id,
            result_payload=result.to_dict(),
            capacity_plan=plan,
            idempotency_key=idempotency_key,
            result_kind="MARKUP_ETA_BATCH",
            dispatched_at=computed_at,
            review_hold=review_hold,
        )

    def commit_batch(
        self,
        batch_id: str,
        result_payload: Mapping[str, Any],
        *,
        capacity_plan: Sequence[Mapping[str, Any]] = (),
        idempotency_key: str | None = None,
        review_hold: bool = False,
    ) -> BatchCommitOutcome:
        """Commit a batch result produced by any upstream operator under its existing pin."""

        return self.engine.commit_batch_dispatch(
            batch_id,
            result_payload,
            capacity_plan=capacity_plan,
            idempotency_key=idempotency_key,
            review_hold=review_hold,
        )

    # ------------------------------------------------------------- rollback API

    def issue_rollback(
        self,
        request: RollbackRequest | Mapping[str, Any],
        *,
        raise_on_failure: bool = False,
    ) -> RollbackReceipt:
        """Issue and execute an urgent rollback; same rollback_id retries/replays safely."""

        return self.engine.issue_rollback(request, raise_on_failure=raise_on_failure)

    def retry_rollback(
        self, rollback_id: str, *, raise_on_failure: bool = False
    ) -> RollbackReceipt:
        """Resume a failed rollback using the originally persisted request."""

        return self.engine.retry_rollback(rollback_id, raise_on_failure=raise_on_failure)

    def get_receipt(self, rollback_id: str) -> RollbackReceipt | None:
        return self.engine.get_rollback(rollback_id)

    def list_rollbacks(self, limit: int = 50) -> list[RollbackReceipt]:
        return self.engine.list_rollbacks(limit=limit)

    def inject_fault(self, step: str, times: int = 1) -> None:
        """Inject a saga step failure for failure-and-retry drills."""

        self.engine.inject_fault(step, times=times)

    # ------------------------------------------------------------- queries/review

    def list_batches(self, family: str | None = None, state: str | None = None) -> list[dict[str, Any]]:
        return [b.to_dict() for b in self.engine.list_batches(family=family, state=state)]

    def get_batch_detail(self, batch_id: str) -> dict[str, Any] | None:
        batch = self.engine.get_batch(batch_id)
        if batch is None:
            return None
        snapshot = self.engine.get_snapshot(batch_id)
        reservations = self.engine.list_reservations(batch_id)
        return {
            "batch": batch.to_dict(),
            "snapshot": snapshot.to_dict() if snapshot is not None else None,
            "reservations": [r.to_dict() for r in reservations],
            "capacity_balances": self.engine.capacity_balances(),
        }

    def hold_batch_for_review(self, batch_id: str, reason: str = "") -> dict[str, Any]:
        snap = self.engine.hold_batch_for_review(batch_id, reason=reason or "ops review hold")
        return snap.to_dict()

    def close_batch_review(self, batch_id: str, decision: str) -> dict[str, Any]:
        snap = self.engine.close_batch_review(batch_id, decision)
        return snap.to_dict()

    def capacity_balances(self, zone_id: str | None = None) -> dict[str, dict[str, float]]:
        return self.engine.capacity_balances(zone_id)

    # ------------------------------------------------------------- retention

    def retention_ruling(self) -> dict[str, Any]:
        return self.engine.retention_ruling()

    def enforce_retention(
        self, now_ts: float | None = None, *, dry_run: bool = False
    ) -> RetentionReport:
        return self.engine.enforce_retention(now_ts=now_ts, dry_run=dry_run)
