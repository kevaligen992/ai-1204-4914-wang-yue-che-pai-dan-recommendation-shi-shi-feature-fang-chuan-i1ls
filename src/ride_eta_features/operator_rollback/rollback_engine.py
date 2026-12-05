"""SQLite WAL engine for urgent operator rollback, batch pinning, capacity, and retention.

Design invariants implemented here:

1. **One batch, one version.** ``dispatch_batches.pinned_version_id`` is written once
   at claim time and never changed; a second pin to a different generation raises.
2. **Frozen evidence.** ``batch_result_snapshots`` is insert-once per batch and stores
   the full result bound to ``(version_id, config_fingerprint, checksum)``. Rollback
   only flips review-hold columns; it never rewrites result bytes.
3. **Retry idempotency.** The rollback saga journals every step under
   ``rb:{rollback_id}:{step}``; retries skip journaled steps. Orders are keyed by the
   client rollback id and an extra unique idempotency key.
4. **Capacity exactly-once.** Every deduction has a unique idempotency key; the balance
   upsert happens only when the reservation insert wins. Replaying a commit/rollback
   therefore never deducts a zone twice.
5. **Retention adjudication.** GC deletes only expired, non-held records; cache for
   revoked generations is swept immediately; audit tables are retained separately.
"""

from __future__ import annotations

import json
import sqlite3
from dataclasses import replace
from typing import Any, Callable, Mapping, Sequence

from ride_eta_features.core.watermark_wal_db import WatermarkWalStore, canonical_digest
from ride_eta_features.operator_rollback.contracts import (
    BatchCommitOutcome,
    BatchPinConflictError,
    BatchProvenanceError,
    BatchSnapshotRecord,
    BatchState,
    CapacityLine,
    CapacityReservationRecord,
    DispatchBatchRecord,
    LedgerStep,
    RetentionPolicy,
    RetentionReport,
    RollbackReceipt,
    RollbackRequest,
    RollbackStepFailure,
    RollbackStatus,
    ReviewStatus,
    SAGA_STEPS,
    RollbackRequestError,
)
from ride_eta_features.transform_ver_router.contracts import TransformVersionSpec
from ride_eta_features.transform_ver_router.service import TransformVersionRouterService

DAY_SECONDS = 86400.0


class OperatorRollbackEngine:
    """Transactional state machine backing the operator rollback workflow."""

    def __init__(
        self,
        store: WatermarkWalStore,
        router: TransformVersionRouterService | None = None,
        retention_policy: RetentionPolicy | None = None,
    ) -> None:
        self._store = store
        self._router = router or TransformVersionRouterService(store)
        self._retention = retention_policy or RetentionPolicy()
        # step name -> number of forced failures remaining (chaos / failure drills)
        self._faults: dict[str, int] = {}

    # ------------------------------------------------------------------ faults

    def inject_fault(self, step: str, times: int = 1) -> None:
        """Force the next ``times`` executions of a saga step to fail (drill only)."""

        if step not in SAGA_STEPS:
            raise RollbackRequestError(f"Unknown saga step for fault injection: {step}")
        self._faults[step] = max(0, int(times))

    def _maybe_fail(self, step: str) -> None:
        remaining = self._faults.get(step, 0)
        if remaining > 0:
            self._faults[step] = remaining - 1
            raise RollbackStepFailure(step, "injected failure for rollback drill")

    # ------------------------------------------------------------- batch registry

    def register_batch(
        self,
        batch_id: str,
        *,
        family: str,
        request_count: int,
        zone_ids: Sequence[str] = (),
        registered_at: float | None = None,
        batch_seq: int | None = None,
    ) -> DispatchBatchRecord:
        """Register a dispatch batch (idempotent by batch_id) in PENDING state."""

        now_ts = self._store.now_ts() if registered_at is None else float(registered_at)
        zones = tuple(sorted({str(z) for z in zone_ids if str(z)}))
        with self._store.connection() as conn:
            existing = conn.execute(
                "SELECT * FROM dispatch_batches WHERE batch_id = ?", (batch_id,)
            ).fetchone()
            if existing is not None:
                return DispatchBatchRecord.from_row(existing)
            if batch_seq is None:
                row = conn.execute(
                    "SELECT COALESCE(MAX(batch_seq), 0) + 1 AS next_seq "
                    "FROM dispatch_batches WHERE family = ?",
                    (family,),
                ).fetchone()
                batch_seq = int(row["next_seq"])
            conn.execute(
                """
                INSERT INTO dispatch_batches (
                    batch_id, family, batch_seq, request_count, zone_ids_json, state,
                    registered_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    batch_id,
                    family,
                    int(batch_seq),
                    int(request_count),
                    json.dumps(list(zones), ensure_ascii=False),
                    BatchState.PENDING.value,
                    now_ts,
                    now_ts,
                ),
            )
            row = conn.execute(
                "SELECT * FROM dispatch_batches WHERE batch_id = ?", (batch_id,)
            ).fetchone()
        return DispatchBatchRecord.from_row(row)

    def get_batch(self, batch_id: str) -> DispatchBatchRecord | None:
        with self._store.connection() as conn:
            row = conn.execute(
                "SELECT * FROM dispatch_batches WHERE batch_id = ?", (batch_id,)
            ).fetchone()
        return DispatchBatchRecord.from_row(row) if row is not None else None

    def list_batches(
        self,
        family: str | None = None,
        state: str | BatchState | None = None,
    ) -> list[DispatchBatchRecord]:
        clauses: list[str] = []
        params: list[Any] = []
        if family is not None:
            clauses.append("family = ?")
            params.append(family)
        if state is not None:
            clauses.append("state = ?")
            params.append(state.value if isinstance(state, BatchState) else str(state))
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._store.connection() as conn:
            rows = conn.execute(
                f"SELECT * FROM dispatch_batches {where} ORDER BY family ASC, batch_seq ASC, batch_id ASC",
                params,
            ).fetchall()
        return [DispatchBatchRecord.from_row(r) for r in rows]

    # -------------------------------------------------------------- version pin

    def pin_batch_version(
        self,
        batch_id: str,
        *,
        at_ts: float | None = None,
        family: str | None = None,
        version_id: str | None = None,
        pin_source: str = "ROUTE_RESOLVE",
        rollback_id: str | None = None,
    ) -> DispatchBatchRecord:
        """Acquire the immutable one-version pin for a batch before computation.

        If the batch already has a pin, the existing pin is returned. Requesting a
        different generation raises :class:`BatchPinConflictError` so a batch can
        never be computed half-new / half-old.
        """

        batch = self.get_batch(batch_id)
        if batch is None:
            raise KeyError(f"Dispatch batch not found: {batch_id}")
        if batch.state == BatchState.CANCELLED.value:
            raise BatchPinConflictError(batch_id, batch.pinned_version_id or "<none>", "<cancelled>")

        if batch.pinned_version_id is not None:
            if version_id is not None and version_id != batch.pinned_version_id:
                raise BatchPinConflictError(batch_id, batch.pinned_version_id, version_id)
            return batch

        resolved: TransformVersionSpec | None
        if version_id is not None:
            resolved = self._router.get_version(version_id)
            if resolved is None:
                raise RollbackRequestError(f"Transform version not found for pin: {version_id}")
        else:
            ts = float(at_ts if at_ts is not None else self._store.now_ts())
            resolved = self._router.resolve_active(
                at_ts=ts, family=family or batch.family
            )
            if resolved is None:
                raise RollbackRequestError(
                    f"No ACTIVE operator version covers ts={ts} for family={family or batch.family}"
                )

        now_ts = self._store.now_ts()
        with self._store.connection() as conn:
            # Conditional update: only pin if still unpinned (guards concurrent claims).
            cursor = conn.execute(
                """
                UPDATE dispatch_batches
                SET pinned_version_id = ?, pinned_fingerprint = ?, pin_source = ?,
                    pin_rollback_id = COALESCE(?, pin_rollback_id),
                    state = CASE WHEN state = 'PENDING' THEN 'COMPUTING' ELSE state END,
                    claimed_at = COALESCE(claimed_at, ?), updated_at = ?
                WHERE batch_id = ? AND pinned_version_id IS NULL
                """,
                (
                    resolved.version_id,
                    resolved.config_fingerprint,
                    pin_source,
                    rollback_id,
                    now_ts,
                    now_ts,
                    batch_id,
                ),
            )
            if int(cursor.rowcount) == 0:
                row = conn.execute(
                    "SELECT * FROM dispatch_batches WHERE batch_id = ?", (batch_id,)
                ).fetchone()
                current = DispatchBatchRecord.from_row(row)
                if version_id is not None and current.pinned_version_id != version_id:
                    raise BatchPinConflictError(
                        batch_id, current.pinned_version_id or "<none>", version_id
                    )
                return current
            row = conn.execute(
                "SELECT * FROM dispatch_batches WHERE batch_id = ?", (batch_id,)
            ).fetchone()
        return DispatchBatchRecord.from_row(row)

    # ------------------------------------------------------------- capacity ops

    def reserve_capacity(
        self,
        *,
        batch_id: str,
        zone_id: str,
        units: float,
        idempotency_key: str,
        direction: str = "RESERVE",
        status: str = "COMMITTED",
        rollback_id: str | None = None,
        detail: Mapping[str, Any] | None = None,
        created_at: float | None = None,
    ) -> tuple[CapacityReservationRecord, bool]:
        """Insert one idempotent capacity deduction and update the zone balance.

        Returns ``(record, created)``; ``created=False`` means the exact same effect
        was already applied by a retry and no balance mutation happened.
        """

        if float(units) <= 0:
            raise RollbackRequestError("Capacity units must be strictly positive.")
        now_ts = self._store.now_ts() if created_at is None else float(created_at)
        reservation_id = f"cap_{canonical_digest({'key': idempotency_key})[:16]}"
        detail_json = json.dumps(dict(detail or {}), sort_keys=True, ensure_ascii=False)
        with self._store.connection() as conn:
            conn.execute(
                """
                INSERT OR IGNORE INTO zone_capacity_reservations (
                    reservation_id, idempotency_key, rollback_id, batch_id, zone_id,
                    units, direction, status, detail_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    reservation_id,
                    idempotency_key,
                    rollback_id,
                    batch_id,
                    zone_id,
                    float(units),
                    direction,
                    status,
                    detail_json,
                    now_ts,
                ),
            )
            created_row = conn.execute("SELECT changes() AS c").fetchone()
            created = int(created_row["c"]) == 1
            if created:
                if direction in ("RESERVE", "DEDUCT"):
                    conn.execute(
                        """
                        INSERT INTO zone_capacity_balances (
                            zone_id, reserved_units, committed_units, released_units,
                            reservation_count, updated_at
                        ) VALUES (?, ?, ?, 0, 1, ?)
                        ON CONFLICT(zone_id) DO UPDATE SET
                            reserved_units = reserved_units + excluded.reserved_units,
                            committed_units = committed_units + excluded.committed_units,
                            reservation_count = reservation_count + 1,
                            updated_at = excluded.updated_at
                        """,
                        (zone_id, float(units), float(units), now_ts),
                    )
                elif direction == "RELEASE":
                    conn.execute(
                        """
                        INSERT INTO zone_capacity_balances (
                            zone_id, reserved_units, committed_units, released_units,
                            reservation_count, updated_at
                        ) VALUES (?, 0, 0, ?, 1, ?)
                        ON CONFLICT(zone_id) DO UPDATE SET
                            released_units = released_units + excluded.released_units,
                            reservation_count = reservation_count + 1,
                            updated_at = excluded.updated_at
                        """,
                        (zone_id, float(units), now_ts),
                    )
            row = conn.execute(
                "SELECT * FROM zone_capacity_reservations WHERE idempotency_key = ?",
                (idempotency_key,),
            ).fetchone()
        return CapacityReservationRecord.from_row(row), created

    def capacity_balances(self, zone_id: str | None = None) -> dict[str, dict[str, float]]:
        with self._store.connection() as conn:
            if zone_id is not None:
                row = conn.execute(
                    "SELECT * FROM zone_capacity_balances WHERE zone_id = ?", (zone_id,)
                ).fetchone()
                rows = [row] if row is not None else []
            else:
                rows = conn.execute(
                    "SELECT * FROM zone_capacity_balances ORDER BY zone_id ASC"
                ).fetchall()
        return {
            str(r["zone_id"]): {
                "reserved_units": float(r["reserved_units"]),
                "committed_units": float(r["committed_units"]),
                "released_units": float(r["released_units"]),
                "reservation_count": int(r["reservation_count"]),
            }
            for r in rows
        }

    def list_reservations(self, batch_id: str | None = None) -> list[CapacityReservationRecord]:
        with self._store.connection() as conn:
            if batch_id is not None:
                rows = conn.execute(
                    "SELECT * FROM zone_capacity_reservations WHERE batch_id = ? ORDER BY created_at ASC",
                    (batch_id,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM zone_capacity_reservations ORDER BY created_at ASC"
                ).fetchall()
        return [CapacityReservationRecord.from_row(r) for r in rows]

    # ------------------------------------------------------------- dispatch commit

    def commit_batch_dispatch(
        self,
        batch_id: str,
        result_payload: Mapping[str, Any],
        *,
        capacity_plan: Sequence[CapacityLine | Mapping[str, Any] | Sequence[Any]] = (),
        idempotency_key: str | None = None,
        result_kind: str = "MARKUP_ETA_BATCH",
        dispatched_at: float | None = None,
        review_hold: bool = False,
        review_status: str = ReviewStatus.NONE.value,
    ) -> BatchCommitOutcome:
        """Freeze a computed batch result and deduct zone capacity exactly once.

        The batch must already carry an immutable pin. The result's version and
        fingerprint must match the pin (prevents cache/old results being passed off
        as a new batch). Repeated commits with the same ``batch_id`` replay the
        frozen snapshot and reservations without any new capacity deduction.
        """

        batch = self.get_batch(batch_id)
        if batch is None:
            raise KeyError(f"Dispatch batch not found: {batch_id}")
        if batch.pinned_version_id is None or batch.pinned_fingerprint is None:
            raise BatchProvenanceError(
                f"Batch {batch_id} has no version pin; pin it before committing dispatch."
            )

        # Fast idempotent replay: a frozen snapshot already exists for this batch.
        existing_snapshot = self.get_snapshot(batch_id)
        if existing_snapshot is not None:
            reservations = tuple(r for r in self.list_reservations(batch_id))
            balances = self.capacity_balances()
            return BatchCommitOutcome(
                batch=batch,
                snapshot=existing_snapshot,
                reservations=reservations,
                capacity_balances=balances,
                replayed=True,
                provenance_verified=True,
            )

        payload = dict(result_payload)
        result_version = str(payload.get("version_id", ""))
        result_fp = str(payload.get("config_fingerprint", ""))
        if result_version != batch.pinned_version_id or result_fp != batch.pinned_fingerprint:
            raise BatchProvenanceError(
                f"Result provenance {result_version}/{result_fp[:12]} does not match batch pin "
                f"{batch.pinned_version_id}/{(batch.pinned_fingerprint or '')[:12]}; "
                "refusing to freeze a cross-version or cache-stale result as this batch."
            )
        checksum = str(payload.get("batch_checksum") or canonical_digest(payload))
        request_ids = tuple(
            str(line.get("request_id")) for line in payload.get("lines", ()) if isinstance(line, Mapping)
        )
        if not request_ids:
            request_ids = tuple(str(r) for r in payload.get("request_ids", ()))
        now_ts = self._store.now_ts() if dispatched_at is None else float(dispatched_at)
        retained_until = now_ts + self._retention.normal_batch_retention_days * DAY_SECONDS
        hold = 1 if review_hold else 0

        lines = [CapacityLine.from_any(line) for line in capacity_plan]
        plan_key = idempotency_key or f"dispatch-commit:{batch_id}"

        with self._store.connection() as conn:
            conn.execute(
                """
                INSERT INTO batch_result_snapshots (
                    batch_id, family, version_id, config_fingerprint, batch_checksum,
                    result_kind, result_json, request_ids_json, dispatched_at, retained_until,
                    review_hold, review_status, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    batch_id,
                    batch.family,
                    batch.pinned_version_id,
                    batch.pinned_fingerprint,
                    checksum,
                    result_kind,
                    json.dumps(payload, sort_keys=True, ensure_ascii=False),
                    json.dumps(list(request_ids), ensure_ascii=False),
                    now_ts,
                    retained_until,
                    hold,
                    review_status,
                    now_ts,
                ),
            )
            conn.execute(
                """
                UPDATE dispatch_batches
                SET state = ?, dispatched_at = COALESCE(dispatched_at, ?), updated_at = ?
                WHERE batch_id = ?
                """,
                (BatchState.DISPATCHED.value, now_ts, now_ts, batch_id),
            )
            for line in lines:
                # Deterministic per (commit, batch, zone) key: a retried commit or a
                # duplicate zone line can only win the insert once.
                key = f"{plan_key}:cap:{batch_id}:{line.zone_id}"
                rid = f"cap_{canonical_digest({'key': key})[:16]}"
                conn.execute(
                    """
                    INSERT OR IGNORE INTO zone_capacity_reservations (
                        reservation_id, idempotency_key, rollback_id, batch_id, zone_id,
                        units, direction, status, detail_json, created_at
                    ) VALUES (?, ?, NULL, ?, ?, ?, 'RESERVE', 'COMMITTED', '{}', ?)
                    """,
                    (rid, key, batch_id, line.zone_id, float(line.units), now_ts),
                )
                winner = conn.execute("SELECT changes() AS c").fetchone()
                if int(winner["c"]) == 1:
                    conn.execute(
                        """
                        INSERT INTO zone_capacity_balances (
                            zone_id, reserved_units, committed_units, released_units,
                            reservation_count, updated_at
                        ) VALUES (?, ?, ?, 0, 1, ?)
                        ON CONFLICT(zone_id) DO UPDATE SET
                            reserved_units = reserved_units + excluded.reserved_units,
                            committed_units = committed_units + excluded.committed_units,
                            reservation_count = reservation_count + 1,
                            updated_at = excluded.updated_at
                        """,
                        (line.zone_id, float(line.units), float(line.units), now_ts),
                    )

        snapshot = self.get_snapshot(batch_id)
        assert snapshot is not None
        batch_record = self.get_batch(batch_id)
        assert batch_record is not None
        reservations = tuple(self.list_reservations(batch_id))
        return BatchCommitOutcome(
            batch=batch_record,
            snapshot=snapshot,
            reservations=reservations,
            capacity_balances=self.capacity_balances(),
            replayed=False,
            provenance_verified=True,
        )

    def get_snapshot(self, batch_id: str) -> BatchSnapshotRecord | None:
        with self._store.connection() as conn:
            row = conn.execute(
                "SELECT * FROM batch_result_snapshots WHERE batch_id = ?", (batch_id,)
            ).fetchone()
        return BatchSnapshotRecord.from_row(row) if row is not None else None

    def list_snapshots(
        self,
        *,
        family: str | None = None,
        version_id: str | None = None,
        review_status: str | None = None,
    ) -> list[BatchSnapshotRecord]:
        clauses: list[str] = []
        params: list[Any] = []
        if family is not None:
            clauses.append("family = ?")
            params.append(family)
        if version_id is not None:
            clauses.append("version_id = ?")
            params.append(version_id)
        if review_status is not None:
            clauses.append("review_status = ?")
            params.append(review_status)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._store.connection() as conn:
            rows = conn.execute(
                f"SELECT * FROM batch_result_snapshots {where} "
                "ORDER BY dispatched_at ASC, batch_id ASC",
                params,
            ).fetchall()
        return [BatchSnapshotRecord.from_row(r) for r in rows]

    # ------------------------------------------------------------- review holds

    def hold_batch_for_review(
        self, batch_id: str, reason: str = "urgent rollback evidence", requested_by: str = "ops"
    ) -> BatchSnapshotRecord:
        snapshot = self.get_snapshot(batch_id)
        if snapshot is None:
            raise KeyError(f"Batch snapshot not found: {batch_id}")
        now_ts = self._store.now_ts()
        with self._store.connection() as conn:
            conn.execute(
                """
                UPDATE batch_result_snapshots
                SET review_hold = 1,
                    review_status = ?,
                    review_reason = COALESCE(review_reason, ?)
                WHERE batch_id = ?
                """,
                (ReviewStatus.UNDER_REVIEW.value, f"{requested_by}: {reason}", batch_id),
            )
        updated = self.get_snapshot(batch_id)
        assert updated is not None
        return updated

    def close_batch_review(
        self, batch_id: str, decision: str, *, requested_by: str = "reviewer"
    ) -> BatchSnapshotRecord:
        """Close review with KEEP (indefinite retention) or RELEASE (GC eligible)."""

        decision_upper = str(decision).strip().upper()
        if decision_upper not in ("KEEP", "RELEASE"):
            raise RollbackRequestError("review decision must be 'KEEP' or 'RELEASE'.")
        snapshot = self.get_snapshot(batch_id)
        if snapshot is None:
            raise KeyError(f"Batch snapshot not found: {batch_id}")
        now_ts = self._store.now_ts()
        status = (
            ReviewStatus.REVIEWED_KEEP.value
            if decision_upper == "KEEP"
            else ReviewStatus.REVIEWED_RELEASED.value
        )
        hold_flag = 1 if decision_upper == "KEEP" else 0
        with self._store.connection() as conn:
            conn.execute(
                """
                UPDATE batch_result_snapshots
                SET review_hold = ?, review_status = ?, review_closed_at = ?,
                    review_reason = COALESCE(review_reason, ?)
                WHERE batch_id = ?
                """,
                (hold_flag, status, now_ts, f"{requested_by} closed review: {decision_upper}", batch_id),
            )
        updated = self.get_snapshot(batch_id)
        assert updated is not None
        return updated

    # ----------------------------------------------------------- rollback saga

    def _ledger_key(self, rollback_id: str, step: str) -> str:
        return f"rb:{rollback_id}:{step}"

    def _load_ledger_steps(self, rollback_id: str) -> dict[str, dict[str, Any]]:
        with self._store.connection() as conn:
            rows = conn.execute(
                "SELECT step, payload_json FROM rollback_ledger_entries WHERE rollback_id = ?",
                (rollback_id,),
            ).fetchall()
        return {str(r["step"]): json.loads(str(r["payload_json"])) for r in rows}

    def _record_ledger(
        self,
        rollback_id: str,
        step: str,
        entry_type: str,
        payload: Mapping[str, Any],
        created_at: float | None = None,
    ) -> dict[str, Any]:
        """Insert a journaled saga step idempotently; return the stored payload."""

        key = self._ledger_key(rollback_id, step)
        entry_id = f"rle_{canonical_digest({'key': key})[:16]}"
        now_ts = self._store.now_ts() if created_at is None else float(created_at)
        payload_json = json.dumps(dict(payload), sort_keys=True, ensure_ascii=False)
        with self._store.connection() as conn:
            conn.execute(
                """
                INSERT OR IGNORE INTO rollback_ledger_entries (
                    entry_id, idempotency_key, rollback_id, step, entry_type,
                    payload_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (entry_id, key, rollback_id, step, entry_type, payload_json, now_ts),
            )
            row = conn.execute(
                "SELECT payload_json FROM rollback_ledger_entries WHERE idempotency_key = ?",
                (key,),
            ).fetchone()
        return dict(json.loads(str(row["payload_json"])))

    def _load_order_row(self, rollback_id: str) -> sqlite3.Row | None:
        with self._store.connection() as conn:
            return conn.execute(
                "SELECT * FROM rollback_orders WHERE rollback_id = ?", (rollback_id,)
            ).fetchone()

    def get_rollback(self, rollback_id: str) -> RollbackReceipt | None:
        row = self._load_order_row(rollback_id)
        if row is None:
            return None
        receipt_json = row["receipt_json"]
        if receipt_json:
            receipt = RollbackReceipt.from_dict(json.loads(str(receipt_json)))
            # Stored receipt reflects the terminal execution; a fresh lookup is not a replay.
            return receipt
        return None

    def list_rollbacks(self, limit: int = 50) -> list[RollbackReceipt]:
        with self._store.connection() as conn:
            rows = conn.execute(
                "SELECT receipt_json FROM rollback_orders ORDER BY created_at DESC, rollback_id ASC LIMIT ?",
                (max(1, int(limit)),),
            ).fetchall()
        receipts: list[RollbackReceipt] = []
        for r in rows:
            if r["receipt_json"]:
                receipts.append(RollbackReceipt.from_dict(json.loads(str(r["receipt_json"]))))
        return receipts

    def _persist_order(
        self,
        request: RollbackRequest,
        status: RollbackStatus,
        *,
        attempt_count: int,
        effective_ts: float,
        receipt: RollbackReceipt | None = None,
        last_error: str | None = None,
        effective_from_batch_id: str | None = None,
        effective_from_batch_seq: int | None = None,
        switch_ts: float | None = None,
        created_at: float | None = None,
    ) -> None:
        now_ts = self._store.now_ts()
        created = created_at if created_at is not None else now_ts
        receipt_json = json.dumps(receipt.to_dict(), sort_keys=True, ensure_ascii=False) if receipt else None
        with self._store.connection() as conn:
            conn.execute(
                """
                INSERT INTO rollback_orders (
                    rollback_id, idempotency_key, family, bad_version_id,
                    replacement_version_id, restore_from_version_id, reason, requested_by,
                    status, attempt_count, effective_ts, switch_ts,
                    effective_from_batch_id, effective_from_batch_seq, request_json,
                    receipt_json, last_error, created_at, updated_at, applied_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(rollback_id) DO UPDATE SET
                    status = excluded.status,
                    attempt_count = excluded.attempt_count,
                    switch_ts = excluded.switch_ts,
                    effective_from_batch_id = excluded.effective_from_batch_id,
                    effective_from_batch_seq = excluded.effective_from_batch_seq,
                    request_json = excluded.request_json,
                    receipt_json = excluded.receipt_json,
                    last_error = excluded.last_error,
                    updated_at = excluded.updated_at,
                    applied_at = excluded.applied_at,
                    replacement_version_id = COALESCE(excluded.replacement_version_id, rollback_orders.replacement_version_id)
                """,
                (
                    request.rollback_id,
                    request.dedupe_key,
                    request.family,
                    request.bad_version_id,
                    receipt.replacement_version_id if receipt is not None else request.replacement_version_id,
                    request.restore_from_version_id,
                    request.reason,
                    request.requested_by,
                    status.value,
                    attempt_count,
                    effective_ts,
                    switch_ts,
                    effective_from_batch_id,
                    effective_from_batch_seq,
                    json.dumps(request.to_dict(), sort_keys=True, ensure_ascii=False),
                    receipt_json,
                    last_error,
                    created,
                    now_ts,
                    (now_ts if status == RollbackStatus.APPLIED else None),
                ),
            )

    def issue_rollback(
        self,
        request: RollbackRequest | Mapping[str, Any],
        *,
        raise_on_failure: bool = False,
    ) -> RollbackReceipt:
        """Execute (or idempotently replay/retry) an urgent rollback saga.

        A second call with the same ``rollback_id`` after APPLIED returns the original
        receipt with ``idempotent_replay=True`` and performs zero new side effects.
        A call after FAILED resumes the saga; journaled steps are not re-executed.
        """

        req = request if isinstance(request, RollbackRequest) else RollbackRequest.from_dict(request)
        effective_ts = float(req.effective_ts if req.effective_ts is not None else self._store.now_ts())

        existing_row = self._load_order_row(req.rollback_id)
        if existing_row is not None and str(existing_row["status"]) == RollbackStatus.APPLIED.value:
            stored = self.get_rollback(req.rollback_id)
            if stored is not None:
                return self._mark_replay(stored)

        if existing_row is None:
            attempt_count = 1
            created_at = self._store.now_ts()
            # Create the order row first so a crash/failure leaves a retryable record.
            self._persist_order(
                req,
                RollbackStatus.REQUESTED,
                attempt_count=attempt_count,
                effective_ts=effective_ts,
                created_at=created_at,
            )
        else:
            attempt_count = int(existing_row["attempt_count"]) + 1
            created_at = float(existing_row["created_at"])
            self._persist_order(
                req,
                RollbackStatus.REQUESTED,
                attempt_count=attempt_count,
                effective_ts=effective_ts,
                created_at=created_at,
            )

        journal = self._load_ledger_steps(req.rollback_id)
        step_payloads: dict[str, dict[str, Any]] = dict(journal)
        completed_steps: list[dict[str, Any]] = []
        last_error: str | None = None

        def run_step(step: str, entry_type: str, fn: Callable[[], Mapping[str, Any]]) -> dict[str, Any]:
            if step in journal:
                payload = journal[step]
                completed_steps.append(
                    {"step": step, "entry_type": entry_type, "replayed_from_ledger": True, **payload}
                )
                return payload
            self._maybe_fail(step)
            payload = dict(fn())
            stored_payload = self._record_ledger(req.rollback_id, step, entry_type, payload)
            step_payloads[step] = stored_payload
            completed_steps.append(
                {"step": step, "entry_type": entry_type, "replayed_from_ledger": False, **stored_payload}
            )
            return stored_payload

        try:
            # Step 1: record the withdrawal request itself in the append-only ledger.
            run_step(
                LedgerStep.ROLLBACK_REQUESTED.value,
                "ROLLBACK_REQUESTED",
                lambda: {
                    "rollback_id": req.rollback_id,
                    "family": req.family,
                    "bad_version_id": req.bad_version_id,
                    "replacement_version_id": req.replacement_version_id,
                    "restore_from_version_id": req.restore_from_version_id,
                    "reason": req.reason,
                    "requested_by": req.requested_by,
                    "effective_ts": effective_ts,
                },
            )

            # Step 2: revoke the faulty generation (routing status only; window/fp preserved).
            bad_spec = self._router.get_version(req.bad_version_id)
            if bad_spec is None:
                raise RollbackRequestError(f"Bad operator version not found: {req.bad_version_id}")
            previous_status = bad_spec.status

            def _revoke_bad() -> dict[str, Any]:
                current = self._router.get_version(req.bad_version_id)
                if current is None:
                    raise RollbackRequestError(f"Bad operator version vanished: {req.bad_version_id}")
                if current.status != "REVOKED":
                    current = self._router.revoke_version(req.bad_version_id)
                return {
                    "version_id": current.version_id,
                    "family": current.family,
                    "previous_status": previous_status,
                    "new_status": current.status,
                    "config_fingerprint": current.config_fingerprint,
                }

            run_step(
                LedgerStep.REVOKE_BAD_VERSION.value,
                "VERSION_REVOKED",
                _revoke_bad,
            )

            # Step 3: activate the replacement, cloning a known-good generation if requested.
            replacement_spec, restored_from = self._resolve_replacement(req, effective_ts)

            def _activate_replacement() -> dict[str, Any]:
                current = self._router.get_version(replacement_spec.version_id)
                if current is None:
                    raise RollbackRequestError(
                        f"Replacement version vanished: {replacement_spec.version_id}"
                    )
                if current.status != "ACTIVE":
                    current = self._router.set_version_status(current.version_id, "ACTIVE")
                return {
                    "replacement_version_id": current.version_id,
                    "config_fingerprint": current.config_fingerprint,
                    "status": current.status,
                    "effective_from": current.effective_from,
                    "effective_to": current.effective_to,
                    "restored_from_version_id": restored_from,
                }

            activate_payload = run_step(
                LedgerStep.ACTIVATE_REPLACEMENT.value,
                "REPLACEMENT_ACTIVATED",
                _activate_replacement,
            )
            if activate_payload.get("status") == "ACTIVE":
                replacement_spec = replace(replacement_spec, status="ACTIVE")

            # Step 4: evict every cache row bound to the revoked generation.
            cache_payload = run_step(
                LedgerStep.EVICT_OLD_CACHE.value,
                "CACHE_EVICTED",
                lambda: {"evicted_cache_rows": self._router.evict_version_cache(req.bad_version_id)},
            )
            cache_evicted = int(cache_payload.get("evicted_cache_rows", 0))

            # Step 5: determine the batch boundary and classify every batch in the family.
            boundary_payload = run_step(
                LedgerStep.MARK_BOUNDARY.value,
                "BATCH_BOUNDARY_MARKED",
                lambda: self._classify_boundary(req, replacement_spec, effective_ts),
            )

            # Step 6: freeze review holds on dispatched bad-version batches and verify artifacts.
            preserve_payload = run_step(
                LedgerStep.PRESERVE_REVIEW_HOLDS.value,
                "PRESERVE_REVIEW_HOLDS",
                lambda: self._preserve_evidence(req),
            )

            receipt = self._build_receipt(
                req=req,
                status=RollbackStatus.APPLIED,
                attempt_count=attempt_count,
                effective_ts=effective_ts,
                bad_spec=bad_spec,
                replacement_spec=replacement_spec,
                restored_from=restored_from,
                cache_evicted=cache_evicted,
                completed_steps=completed_steps,
                boundary=boundary_payload,
                preserve=preserve_payload,
                applied_at=self._store.now_ts(),
            )
            self._persist_order(
                req,
                RollbackStatus.APPLIED,
                attempt_count=attempt_count,
                effective_ts=effective_ts,
                receipt=receipt,
                switch_ts=effective_ts,
                effective_from_batch_id=receipt.effective_from_batch_id,
                effective_from_batch_seq=receipt.effective_from_batch_seq,
                created_at=created_at,
            )
            return receipt
        except Exception as exc:  # noqa: BLE001 - saga must persist failure and stay retryable
            last_error = f"{type(exc).__name__}: {exc}"
            failed_receipt = self._build_failed_receipt(
                req=req,
                attempt_count=attempt_count,
                effective_ts=effective_ts,
                completed_steps=completed_steps,
                last_error=last_error,
            )
            self._persist_order(
                req,
                RollbackStatus.FAILED,
                attempt_count=attempt_count,
                effective_ts=effective_ts,
                receipt=failed_receipt,
                last_error=last_error,
                switch_ts=effective_ts,
                created_at=created_at,
            )
            if raise_on_failure:
                raise
            return failed_receipt

    def retry_rollback(self, rollback_id: str, *, raise_on_failure: bool = False) -> RollbackReceipt:
        """Load the original request stored on the order and resume the saga."""

        row = self._load_order_row(rollback_id)
        if row is None:
            raise KeyError(f"Rollback order not found: {rollback_id}")
        request = RollbackRequest.from_dict(json.loads(str(row["request_json"])))
        return self.issue_rollback(request, raise_on_failure=raise_on_failure)

    @staticmethod
    def _mark_replay(receipt: RollbackReceipt) -> RollbackReceipt:
        from dataclasses import replace

        return replace(receipt, idempotent_replay=True)

    # ------------------------------------------------------------- saga helpers

    def _resolve_replacement(
        self, req: RollbackRequest, effective_ts: float
    ) -> tuple[TransformVersionSpec, str | None]:
        if req.replacement_version_id:
            spec = self._router.get_version(req.replacement_version_id)
            if spec is None:
                raise RollbackRequestError(
                    f"Replacement version not found: {req.replacement_version_id}"
                )
            if spec.family != req.family:
                raise RollbackRequestError(
                    f"Replacement family {spec.family!r} does not match rollback family {req.family!r}"
                )
            # An explicitly named replacement is used as-is; no saga-side clone happened,
            # so the receipt must not claim a restore source.
            return spec, None

        source = self._router.get_version(req.restore_from_version_id or "")
        if source is None:
            raise RollbackRequestError(
                f"restore_from_version_id not found: {req.restore_from_version_id}"
            )
        restore_id = f"{source.version_id}-rb-restore-{req.rollback_id[-12:]}"
        restored = TransformVersionSpec(
            version_id=restore_id,
            family=source.family,
            code_version=f"{source.code_version}-rollback-restore",
            effective_from=effective_ts,
            effective_to=effective_ts + float(req.restore_ttl_sec),
            params=dict(source.params),
            upstream_nodes=tuple(source.upstream_nodes),
            status="ACTIVE",
        )
        outcome = self._router.register_version(restored, reject_overlap=True)
        if not outcome.accepted:
            raise RollbackRequestError(
                f"Cannot register restore generation {restore_id}: {outcome.reason}"
            )
        return outcome.version, source.version_id

    def _classify_boundary(
        self,
        req: RollbackRequest,
        replacement: TransformVersionSpec,
        effective_ts: float,
    ) -> dict[str, Any]:
        batches = self.list_batches(family=req.family)
        frozen_old: list[str] = []
        in_flight_old: list[str] = []
        pinned_other: list[str] = []
        pending_unpinned: list[DispatchBatchRecord] = []

        for batch in batches:
            if batch.pinned_version_id == req.bad_version_id:
                if batch.state in (BatchState.DISPATCHED.value, BatchState.COMPLETED.value):
                    frozen_old.append(batch.batch_id)
                elif batch.state == BatchState.COMPUTING.value:
                    in_flight_old.append(batch.batch_id)
                else:
                    # PENDING but already pinned to the bad generation: pin immutability
                    # wins; it completes under the old version and is preserved.
                    frozen_old.append(batch.batch_id)
            elif batch.pinned_version_id is not None:
                pinned_other.append(batch.batch_id)
            elif batch.state == BatchState.PENDING.value:
                pending_unpinned.append(batch)

        pending_unpinned.sort(key=lambda b: (b.batch_seq, b.batch_id))
        boundary = pending_unpinned[0] if pending_unpinned else None
        boundary_rule = (
            "FIRST_UNPINNED_PENDING_BATCH_AT_OR_AFTER_SWITCH"
            if boundary is not None
            else "NEXT_BATCH_CLAIM_AFTER_SWITCH"
        )
        return {
            "effective_ts": effective_ts,
            "replacement_version_id": replacement.version_id,
            "effective_from_batch_id": boundary.batch_id if boundary is not None else None,
            "effective_from_batch_seq": boundary.batch_seq if boundary is not None else None,
            "next_batch_seq_when_empty": (
                max((b.batch_seq for b in batches), default=0) + 1
            ),
            "boundary_rule": boundary_rule,
            "dispatched_frozen_batch_ids": frozen_old,
            "in_flight_honored_old_batch_ids": in_flight_old,
            "rerouted_pending_batch_ids": [b.batch_id for b in pending_unpinned],
            "pinned_other_batch_ids": pinned_other,
        }

    def _preserve_evidence(self, req: RollbackRequest) -> dict[str, Any]:
        """Verify and place review holds on every dispatched batch pinned to the bad version."""

        artifacts: list[dict[str, Any]] = []
        holds_applied = 0
        for batch_id in self._boundary_ids(req, "dispatched_frozen_batch_ids"):
            snapshot = self.get_snapshot(batch_id)
            if snapshot is None:
                raise RollbackStepFailure(
                    LedgerStep.PRESERVE_REVIEW_HOLDS.value,
                    f"Dispatched batch {batch_id} has no frozen result snapshot; refusing to continue "
                    "because original evidence is missing.",
                )
            if snapshot.version_id != req.bad_version_id:
                raise RollbackStepFailure(
                    LedgerStep.PRESERVE_REVIEW_HOLDS.value,
                    f"Snapshot {batch_id} is bound to {snapshot.version_id}, expected bad "
                    f"{req.bad_version_id}; evidence provenance mismatch.",
                )
            if not snapshot.batch_checksum:
                raise RollbackStepFailure(
                    LedgerStep.PRESERVE_REVIEW_HOLDS.value,
                    f"Snapshot {batch_id} missing batch checksum.",
                )
            if not snapshot.review_hold or snapshot.review_status == ReviewStatus.NONE.value:
                self.hold_batch_for_review(
                    batch_id,
                    reason=f"rollback {req.rollback_id} revoked {req.bad_version_id}",
                    requested_by=req.requested_by,
                )
                holds_applied += 1
            reservations = self.list_reservations(batch_id)
            artifacts.append(
                {
                    "batch_id": batch_id,
                    "version_id": snapshot.version_id,
                    "config_fingerprint": snapshot.config_fingerprint,
                    "batch_checksum": snapshot.batch_checksum,
                    "request_count": len(snapshot.request_ids),
                    "review_status": ReviewStatus.UNDER_REVIEW.value,
                    "capacity_reservation_count": len(reservations),
                    "capacity_units_by_zone": self._units_by_zone(reservations),
                }
            )
        return {
            "preserved_artifacts": artifacts,
            "review_holds_applied": holds_applied,
            "preserved_batch_count": len(artifacts),
        }

    def _boundary_ids(self, req: RollbackRequest, key: str) -> list[str]:
        journal = self._load_ledger_steps(req.rollback_id)
        boundary = journal.get(LedgerStep.MARK_BOUNDARY.value, {})
        return list(boundary.get(key, ()))

    @staticmethod
    def _units_by_zone(reservations: Sequence[CapacityReservationRecord]) -> dict[str, float]:
        totals: dict[str, float] = {}
        for r in reservations:
            if r.direction in ("RESERVE", "DEDUCT"):
                totals[r.zone_id] = round(totals.get(r.zone_id, 0.0) + r.units, 6)
        return dict(sorted(totals.items()))

    def _capacity_summary(self, artifact_payload: Mapping[str, Any]) -> dict[str, Any]:
        by_zone: dict[str, float] = {}
        reservation_count = 0
        for artifact in artifact_payload.get("preserved_artifacts", ()):
            reservation_count += int(artifact.get("capacity_reservation_count", 0))
            for zone, units in dict(artifact.get("capacity_units_by_zone", {})).items():
                by_zone[zone] = round(by_zone.get(zone, 0.0) + float(units), 6)
        return {
            "preserved_batch_reservation_count": reservation_count,
            "preserved_batches_capacity_units_by_zone": dict(sorted(by_zone.items())),
            "all_zone_balances": self.capacity_balances(),
        }

    def _build_receipt(
        self,
        *,
        req: RollbackRequest,
        status: RollbackStatus,
        attempt_count: int,
        effective_ts: float,
        bad_spec: TransformVersionSpec,
        replacement_spec: TransformVersionSpec,
        restored_from: str | None,
        cache_evicted: int,
        completed_steps: Sequence[Mapping[str, Any]],
        boundary: Mapping[str, Any],
        preserve: Mapping[str, Any],
        applied_at: float,
    ) -> RollbackReceipt:
        capacity = self._capacity_summary(preserve)
        statement = self._boundary_statement(req, boundary, replacement_spec.version_id)
        receipt = RollbackReceipt(
            rollback_id=req.rollback_id,
            status=status.value,
            family=req.family,
            bad_version_id=req.bad_version_id,
            bad_config_fingerprint=bad_spec.config_fingerprint,
            replacement_version_id=replacement_spec.version_id,
            replacement_config_fingerprint=replacement_spec.config_fingerprint,
            restored_from_version_id=restored_from,
            reason=req.reason,
            requested_by=req.requested_by,
            requested_at=self._store.now_ts(),
            effective_ts=effective_ts,
            switch_ts=effective_ts,
            effective_from_batch_id=boundary.get("effective_from_batch_id"),
            effective_from_batch_seq=(
                int(boundary["effective_from_batch_seq"])
                if boundary.get("effective_from_batch_seq") is not None
                else None
            ),
            boundary_rule=str(boundary.get("boundary_rule", "")),
            boundary_statement=statement,
            attempt_count=attempt_count,
            cache_evicted_rows=cache_evicted,
            ledger_step_count=len(SAGA_STEPS),
            steps=tuple(dict(s) for s in completed_steps),
            dispatched_frozen_batch_ids=tuple(boundary.get("dispatched_frozen_batch_ids", ())),
            in_flight_honored_old_batch_ids=tuple(boundary.get("in_flight_honored_old_batch_ids", ())),
            rerouted_pending_batch_ids=tuple(boundary.get("rerouted_pending_batch_ids", ())),
            preserved_artifacts=tuple(dict(a) for a in preserve.get("preserved_artifacts", ())),
            capacity=capacity,
            applied_at=applied_at,
        )
        digest_payload = {
            "rollback_id": receipt.rollback_id,
            "family": receipt.family,
            "bad_version_id": receipt.bad_version_id,
            "bad_fingerprint": receipt.bad_config_fingerprint,
            "replacement_version_id": receipt.replacement_version_id,
            "replacement_fingerprint": receipt.replacement_config_fingerprint,
            "effective_ts": receipt.effective_ts,
            "effective_from_batch_id": receipt.effective_from_batch_id,
            "effective_from_batch_seq": receipt.effective_from_batch_seq,
            "boundary_rule": receipt.boundary_rule,
            "boundary_statement": receipt.boundary_statement,
            "dispatched_frozen_batch_ids": list(receipt.dispatched_frozen_batch_ids),
            "rerouted_pending_batch_ids": list(receipt.rerouted_pending_batch_ids),
            "ledger_steps": [s.get("step") for s in receipt.steps],
            "cache_evicted_rows": receipt.cache_evicted_rows,
        }
        return self._with_digest(receipt, canonical_digest(digest_payload))

    @staticmethod
    def _boundary_statement(req: RollbackRequest, boundary: Mapping[str, Any], replacement_id: str) -> str:
        """Human-readable receipt sentence answering 'from which batch does the withdrawal start'."""

        frozen = list(boundary.get("dispatched_frozen_batch_ids", ()))
        rerouted = list(boundary.get("rerouted_pending_batch_ids", ()))
        boundary_id = boundary.get("effective_from_batch_id")
        seq = boundary.get("effective_from_batch_seq")
        if boundary_id:
            head = (
                f"紧急撤回 {req.rollback_id} 自批次 {boundary_id}（{req.family} 第 {seq} 批）起生效："
                f"算子 {req.bad_version_id} 已停用，该批次及其后所有待出派批次统一改由 {replacement_id} 计算。"
            )
        else:
            next_seq = boundary.get("next_batch_seq_when_empty", seq)
            head = (
                f"紧急撤回 {req.rollback_id} 即时生效：算子 {req.bad_version_id} 已停用，"
                f"此后 {req.family} 第 {next_seq} 批（下一个被认领的批次）起统一由 {replacement_id} 计算；"
                "当前没有尚未钉版本的待出派批次。"
            )
        evidence = (
            f"已出派批次 {', '.join(frozen)} 仍按 {req.bad_version_id} 原版结果冻结保留供复核，"
            "撤回不改写其台账与结果；"
            if frozen
            else "当前无已出派批次受影响；"
        )
        pending = f"待出派批次 {', '.join(rerouted)} 将全部按新版本算完。" if rerouted else ""
        return head + evidence + pending

    @staticmethod
    def _with_digest(receipt: RollbackReceipt, digest: str) -> RollbackReceipt:
        from dataclasses import replace

        return replace(receipt, receipt_digest=digest)

    def _build_failed_receipt(
        self,
        *,
        req: RollbackRequest,
        attempt_count: int,
        effective_ts: float,
        completed_steps: Sequence[Mapping[str, Any]],
        last_error: str,
    ) -> RollbackReceipt:
        bad_spec = self._router.get_version(req.bad_version_id)
        replacement_id = req.replacement_version_id or req.restore_from_version_id or ""
        replacement_spec = (
            self._router.get_version(req.replacement_version_id)
            if req.replacement_version_id
            else None
        )
        boundary = self._load_ledger_steps(req.rollback_id).get(LedgerStep.MARK_BOUNDARY.value, {})
        preserve = self._load_ledger_steps(req.rollback_id).get(
            LedgerStep.PRESERVE_REVIEW_HOLDS.value, {}
        )
        receipt = RollbackReceipt(
            rollback_id=req.rollback_id,
            status=RollbackStatus.FAILED.value,
            family=req.family,
            bad_version_id=req.bad_version_id,
            bad_config_fingerprint=(bad_spec.config_fingerprint if bad_spec else ""),
            replacement_version_id=replacement_id,
            replacement_config_fingerprint=(
                replacement_spec.config_fingerprint if replacement_spec else ""
            ),
            restored_from_version_id=req.restore_from_version_id,
            reason=req.reason,
            requested_by=req.requested_by,
            requested_at=self._store.now_ts(),
            effective_ts=effective_ts,
            effective_from_batch_id=boundary.get("effective_from_batch_id"),
            effective_from_batch_seq=(
                int(boundary["effective_from_batch_seq"])
                if boundary.get("effective_from_batch_seq") is not None
                else None
            ),
            boundary_rule=str(boundary.get("boundary_rule", "STEP_FAILED_BEFORE_BOUNDARY")),
            boundary_statement=(
                f"紧急撤回 {req.rollback_id} 执行失败：{last_error}。订单已持久化为 FAILED，"
                "可凭同一 rollback_id 重试；已完成的台账步骤不会重复改写，已出派批次的原版结果保持冻结。"
            ),
            attempt_count=attempt_count,
            ledger_step_count=len(SAGA_STEPS),
            steps=tuple(dict(s) for s in completed_steps),
            dispatched_frozen_batch_ids=tuple(boundary.get("dispatched_frozen_batch_ids", ())),
            in_flight_honored_old_batch_ids=tuple(boundary.get("in_flight_honored_old_batch_ids", ())),
            rerouted_pending_batch_ids=tuple(boundary.get("rerouted_pending_batch_ids", ())),
            preserved_artifacts=tuple(
                dict(a) for a in preserve.get("preserved_artifacts", ())
            ),
            last_error=last_error,
        )
        return self._with_digest(
            receipt,
            canonical_digest({"rollback_id": req.rollback_id, "status": "FAILED", "last_error": last_error}),
        )

    # ------------------------------------------------------------- retention GC

    def retention_ruling(self) -> dict[str, Any]:
        return self._retention.ruling()

    def enforce_retention(
        self,
        now_ts: float | None = None,
        *,
        dry_run: bool = False,
        policy: RetentionPolicy | None = None,
    ) -> RetentionReport:
        """Adjudicate and enforce retention for snapshots, cache, and audit records."""

        pol = policy or self._retention
        now = self._store.now_ts() if now_ts is None else float(now_ts)
        generated_at = self._store.now_ts()
        deleted = {
            "batch_result_snapshots": 0,
            "feature_cache_meta": 0,
            "rollback_orders": 0,
            "rollback_ledger_entries": 0,
        }
        kept = {"batch_result_snapshots": 0, "feature_cache_meta": 0, "rollback_orders": 0}
        details: list[dict[str, Any]] = []
        protected_holds = 0

        # 1) Batch result snapshots: holds / review decisions / version tier.
        snapshots = self.list_snapshots()
        with self._store.connection() as conn:
            revoked_rows = conn.execute(
                "SELECT version_id FROM transform_versions WHERE status = 'REVOKED'"
            ).fetchall()
        revoked_versions = {str(r["version_id"]) for r in revoked_rows}
        expired_snapshot_ids: list[str] = []
        for snap in snapshots:
            age_days = max(0.0, (now - snap.dispatched_at) / DAY_SECONDS)
            # Review closed with RELEASE: the evidence hold is lifted -> GC eligible now.
            if snap.review_status == ReviewStatus.REVIEWED_RELEASED.value:
                expired_snapshot_ids.append(snap.batch_id)
                details.append(
                    {
                        "category": "batch_result_snapshots",
                        "batch_id": snap.batch_id,
                        "decision": "DELETE_REVIEW_RELEASED",
                        "version_id": snap.version_id,
                        "age_days": round(age_days, 3),
                        "reason": "REVIEW_RELEASED",
                    }
                )
                continue
            # Active review hold or a KEEP decision: evidence retained indefinitely.
            if snap.review_status == ReviewStatus.UNDER_REVIEW.value or snap.review_hold or (
                snap.review_status == ReviewStatus.REVIEWED_KEEP.value
            ):
                protected_holds += 1
                kept["batch_result_snapshots"] += 1
                details.append(
                    {
                        "category": "batch_result_snapshots",
                        "batch_id": snap.batch_id,
                        "decision": "KEEP_REVIEW_HOLD",
                        "review_status": snap.review_status,
                        "age_days": round(age_days, 3),
                    }
                )
                continue
            horizon_days = (
                pol.revoked_batch_retention_days
                if snap.version_id in revoked_versions
                else pol.normal_batch_retention_days
            )
            if age_days > horizon_days:
                expired_snapshot_ids.append(snap.batch_id)
                details.append(
                    {
                        "category": "batch_result_snapshots",
                        "batch_id": snap.batch_id,
                        "decision": "DELETE_EXPIRED",
                        "version_id": snap.version_id,
                        "age_days": round(age_days, 3),
                        "horizon_days": horizon_days,
                        "reason": "RETENTION_HORIZON_EXCEEDED",
                    }
                )
            else:
                kept["batch_result_snapshots"] += 1
                details.append(
                    {
                        "category": "batch_result_snapshots",
                        "batch_id": snap.batch_id,
                        "decision": "KEEP_WITHIN_RETENTION",
                        "age_days": round(age_days, 3),
                        "horizon_days": horizon_days,
                    }
                )

        # 2) Feature cache: sweep revoked generations immediately; age-expire the rest.
        with self._store.connection() as conn:
            cache_rows = conn.execute(
                "SELECT cache_key, version_id, updated_at FROM feature_cache_meta"
            ).fetchall()
        expired_cache_keys: list[str] = []
        for row in cache_rows:
            age_days = max(0.0, (now - float(row["updated_at"])) / DAY_SECONDS)
            if str(row["version_id"]) in revoked_versions or age_days > pol.cache_retention_days:
                expired_cache_keys.append(str(row["cache_key"]))
                details.append(
                    {
                        "category": "feature_cache_meta",
                        "cache_key": str(row["cache_key"]),
                        "decision": "DELETE_CACHE",
                        "version_id": str(row["version_id"]),
                        "age_days": round(age_days, 3),
                        "reason": (
                            "REVOKED_VERSION"
                            if str(row["version_id"]) in revoked_versions
                            else "CACHE_RETENTION_EXCEEDED"
                        ),
                    }
                )
            else:
                kept["feature_cache_meta"] += 1

        # 3) Audit records: only APPLIED rollback orders older than audit horizon.
        with self._store.connection() as conn:
            order_rows = conn.execute(
                "SELECT rollback_id, status, applied_at, created_at FROM rollback_orders"
            ).fetchall()
        expired_order_ids: list[str] = []
        for row in order_rows:
            ref_ts = float(row["applied_at"] or row["created_at"])
            age_days = max(0.0, (now - ref_ts) / DAY_SECONDS)
            if str(row["status"]) == RollbackStatus.APPLIED.value and age_days > pol.audit_retention_days:
                expired_order_ids.append(str(row["rollback_id"]))
                details.append(
                    {
                        "category": "rollback_orders",
                        "rollback_id": str(row["rollback_id"]),
                        "decision": "DELETE_AUDIT_EXPIRED",
                        "age_days": round(age_days, 3),
                        "horizon_days": pol.audit_retention_days,
                    }
                )
            else:
                kept["rollback_orders"] += 1

        if not dry_run:
            with self._store.connection() as conn:
                if expired_snapshot_ids:
                    placeholders = ",".join("?" for _ in expired_snapshot_ids)
                    cur = conn.execute(
                        f"DELETE FROM batch_result_snapshots WHERE batch_id IN ({placeholders})",
                        expired_snapshot_ids,
                    )
                    deleted["batch_result_snapshots"] = int(cur.rowcount)
                if expired_cache_keys:
                    placeholders = ",".join("?" for _ in expired_cache_keys)
                    cur = conn.execute(
                        f"DELETE FROM feature_cache_meta WHERE cache_key IN ({placeholders})",
                        expired_cache_keys,
                    )
                    deleted["feature_cache_meta"] = int(cur.rowcount)
                if expired_order_ids:
                    placeholders = ",".join("?" for _ in expired_order_ids)
                    cur = conn.execute(
                        f"DELETE FROM rollback_ledger_entries WHERE rollback_id IN ({placeholders})",
                        expired_order_ids,
                    )
                    deleted["rollback_ledger_entries"] = int(cur.rowcount)
                    cur = conn.execute(
                        f"DELETE FROM rollback_orders WHERE rollback_id IN ({placeholders})",
                        expired_order_ids,
                    )
                    deleted["rollback_orders"] = int(cur.rowcount)
            # Capacity reservations/balances are permanent audit records by ruling.

        return RetentionReport(
            generated_at=generated_at,
            now_ts=now,
            dry_run=dry_run,
            policy=pol.to_dict(),
            deleted=deleted,
            kept=kept,
            protected_holds=protected_holds,
            details=tuple(details),
        )
