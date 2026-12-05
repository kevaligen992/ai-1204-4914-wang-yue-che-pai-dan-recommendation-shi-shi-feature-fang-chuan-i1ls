"""Deterministic incident scenario: evening-peak markup ETA bias urgent rollback drill.

Loads ``sample_data/rollback_incident.json`` and drives the real service stack
(version catalog -> pinned dispatched batches -> faulted first rollback attempt ->
idempotent retry -> boundary batch under the restored operator -> retention ruling).
Used by the ``rollback-demo`` CLI and the regression tests.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from ride_eta_features.core.watermark_wal_db import WatermarkWalStore, atomic_write_json, project_root_dir
from ride_eta_features.operator_rollback.service import OperatorRollbackService
from ride_eta_features.transform_ver_router.contracts import TransformVersionSpec


def incident_sample_path() -> Path:
    return project_root_dir() / "sample_data" / "rollback_incident.json"


def load_incident_doc(path: str | Path | None = None) -> dict[str, Any]:
    target = Path(path) if path is not None else incident_sample_path()
    if not target.is_file():
        raise FileNotFoundError(f"Rollback incident sample not found: {target}")
    doc = json.loads(target.read_text(encoding="utf-8"))
    if not isinstance(doc, dict):
        raise ValueError(f"Expected JSON object in {target}")
    return doc


def _batch_brief(outcome: Any) -> dict[str, Any]:
    snap = outcome.snapshot
    result = snap.result
    lines = result.get("lines", [])
    return {
        "batch_id": snap.batch_id,
        "state": outcome.batch.state,
        "pinned_version_id": snap.version_id,
        "config_fingerprint": snap.config_fingerprint,
        "batch_checksum": snap.batch_checksum,
        "request_count": len(lines),
        "all_lines_single_version": len({line.get("version_id") for line in lines}) == 1,
        "evening_peak": result.get("evening_peak"),
        "eta_examples": [
            {
                "request_id": line.get("request_id"),
                "base_pickup_eta_sec": line.get("base_pickup_eta_sec"),
                "peak_bias_sec": line.get("peak_bias_sec"),
                "adjusted_pickup_eta_sec": line.get("adjusted_pickup_eta_sec"),
            }
            for line in lines[:3]
        ],
        "capacity_reservations": [r.to_dict() for r in outcome.reservations],
        "commit_replayed": outcome.replayed,
        "provenance_verified": outcome.provenance_verified,
        "review_status": snap.review_status,
    }


def run_incident_demo(
    store: WatermarkWalStore,
    export_dir: str | Path | None = None,
    *,
    inject_failure: bool = True,
    doc: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Run the complete rollback incident drill against ``store`` and return a report."""

    incident_doc = doc if doc is not None else load_incident_doc()
    family = str(incident_doc["family"])
    incident = dict(incident_doc["incident"])
    peak_window = incident_doc.get("peak_window")
    svc = OperatorRollbackService(store=store)

    # 1) Publish the two operator generations (adjacent half-open windows).
    version_outcomes = []
    for raw_version in incident_doc.get("versions", []):
        spec = TransformVersionSpec.from_dict(raw_version)
        outcome = svc.router.register_version(spec)
        version_outcomes.append(
            {
                "version_id": spec.version_id,
                "accepted": outcome.accepted,
                "status": outcome.status,
                "config_fingerprint": outcome.version.config_fingerprint,
                "reason": outcome.reason,
            }
        )

    bad_id = str(incident["bad_version_id"])
    bad_spec = svc.router.get_version(bad_id)
    if bad_spec is None:
        raise RuntimeError(f"Bad version {bad_id} was not registered by the scenario.")

    # Seed fingerprint-bound cache rows for the faulty generation to prove rollback eviction.
    with store.connection() as conn:
        conn.execute(
            """
            INSERT INTO feature_cache_meta (
                cache_key, zone_id, version_id, config_fingerprint,
                window_start, window_end, valid_event_count, stats_json, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            ("zone_cbd_01:1733306100:1733306400", "zone_cbd_01", bad_id,
             bad_spec.config_fingerprint, 1733306100.0, 1733306400.0, 5, "{}", 1733306400.0),
        )
        conn.execute(
            """
            INSERT INTO feature_cache_meta (
                cache_key, zone_id, version_id, config_fingerprint,
                window_start, window_end, valid_event_count, stats_json, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            ("zone_techpark_n3:1733306100:1733306400", "zone_techpark_n3", bad_id,
             bad_spec.config_fingerprint, 1733306100.0, 1733306400.0, 4, "{}", 1733306400.0),
        )
    cache_before = store.table_counts()["feature_cache_meta"]

    # 2) Already-dispatched evening-peak batches computed entirely under the bad operator.
    pre_briefs: list[dict[str, Any]] = []
    for batch in incident_doc.get("pre_rollback_batches", []):
        outcome = svc.run_markup_batch(
            str(batch["batch_id"]),
            list(batch["requests"]),
            float(batch["at_ts"]),
            family=family,
            peak_windows=[peak_window] if peak_window else None,
            computed_at=float(batch["at_ts"]),
        )
        pre_briefs.append(_batch_brief(outcome))

    # 3) Not-yet-dispatched batches are registered PENDING (no pin yet).
    pending_ids: list[str] = []
    for batch in incident_doc.get("pending_batches", []):
        svc.register_pending_batch(
            str(batch["batch_id"]),
            list(batch["requests"]),
            family=family,
            registered_at=float(batch.get("registered_at", incident["effective_ts"])),
        )
        pending_ids.append(str(batch["batch_id"]))

    capacity_before_rollback = svc.capacity_balances()

    # 4) First rollback attempt with an injected mid-saga failure.
    fault_step = incident.get("fault_step") if inject_failure else None
    if fault_step:
        svc.inject_fault(str(fault_step), int(incident.get("fault_times", 1)))
    request_payload = {k: v for k, v in incident.items() if k not in ("fault_step", "fault_times")}
    first_receipt = svc.issue_rollback(request_payload)

    # Evidence must survive the failed attempt untouched.
    evidence_after_failure = {
        brief["batch_id"]: {
            "version_id": brief["pinned_version_id"],
            "batch_checksum": brief["batch_checksum"],
            "review_status": svc.engine.get_snapshot(brief["batch_id"]).review_status,  # type: ignore[union-attr]
        }
        for brief in pre_briefs
    }
    capacity_after_failure = svc.capacity_balances()

    # 5) Retry with the same rollback id: journaled steps are skipped, saga completes.
    retry_receipt = svc.retry_rollback(str(incident["rollback_id"]))

    # 6) A third call is a pure idempotent replay returning the original receipt.
    replay_receipt = svc.issue_rollback(request_payload)

    ledger_entries = store.table_counts()["rollback_ledger_entries"]
    order_count = store.table_counts()["rollback_orders"]
    reservation_count = store.table_counts()["zone_capacity_reservations"]

    # 7) The boundary pending batches are now computed under the restored operator;
    #    re-running the same batch commit replays without extra capacity deduction.
    post_briefs: list[dict[str, Any]] = []
    duplicate_commit_replayed: dict[str, bool] = {}
    for batch in incident_doc.get("pending_batches", []):
        bid = str(batch["batch_id"])
        compute_ts = float(batch["compute_at_ts"])
        outcome = svc.run_markup_batch(
            bid,
            list(batch["requests"]),
            compute_ts,
            family=family,
            peak_windows=[peak_window] if peak_window else None,
            computed_at=compute_ts,
        )
        brief = _batch_brief(outcome)
        post_briefs.append(brief)
        duplicate = svc.run_markup_batch(
            bid,
            list(batch["requests"]),
            compute_ts,
            family=family,
            peak_windows=[peak_window] if peak_window else None,
            computed_at=compute_ts,
        )
        duplicate_commit_replayed[bid] = bool(duplicate.replayed)

    capacity_final = svc.capacity_balances()

    # 8) Retention ruling + enforcement drill at a simulated far-future clock.
    ruling = svc.retention_ruling()
    now_after_incident = float(incident["effective_ts"]) + 3600.0
    report_near = svc.enforce_retention(now_after_incident)
    future_now = float(incident_doc.get("retention_demo", {}).get(
        "future_now_ts", float(incident["effective_ts"]) + 400.0 * 86400.0
    ))
    dry_future = svc.enforce_retention(future_now, dry_run=True)

    release_batch = incident_doc.get("retention_demo", {}).get("release_batch_id")
    review_closed = None
    if release_batch:
        review_closed = svc.close_batch_review(str(release_batch), "RELEASE")
    enforce_future = svc.enforce_retention(future_now)
    preserved_after_gc = {
        bid: (svc.engine.get_snapshot(bid) is not None)
        for bid in [b["batch_id"] for b in pre_briefs] + pending_ids
    }

    exported_receipt = None
    if export_dir is not None:
        target = atomic_write_json(
            Path(export_dir) / f"rollback_receipt_{incident['rollback_id']}.json",
            retry_receipt.to_dict(),
        )
        exported_receipt = str(target)

    return {
        "command": "rollback-demo",
        "status": "ok",
        "family": family,
        "scenario_id": incident_doc.get("scenario_id"),
        "version_registration": version_outcomes,
        "cache_rows_before_rollback": cache_before,
        "pre_rollback_dispatched_batches": pre_briefs,
        "pending_batch_ids": pending_ids,
        "first_attempt_receipt": first_receipt.to_dict(),
        "evidence_after_failed_attempt": evidence_after_failure,
        "capacity_before_rollback": capacity_before_rollback,
        "capacity_after_failed_attempt": capacity_after_failure,
        "retry_receipt": retry_receipt.to_dict(),
        "replay_receipt_status": replay_receipt.status,
        "replay_receipt_idempotent": replay_receipt.idempotent_replay,
        "ledger_entry_count": ledger_entries,
        "rollback_order_count": order_count,
        "capacity_reservation_count": reservation_count,
        "post_rollback_batches": post_briefs,
        "duplicate_commit_replayed": duplicate_commit_replayed,
        "capacity_final": capacity_final,
        "retention_ruling": ruling,
        "retention_enforcement_near": report_near.to_dict(),
        "retention_dry_run_future": dry_future.to_dict(),
        "review_closed_release": {
            "batch_id": release_batch,
            "review_status": review_closed["review_status"] if review_closed else None,
        },
        "retention_enforcement_future": enforce_future.to_dict(),
        "snapshots_present_after_future_gc": preserved_after_gc,
        "exported_receipt": exported_receipt,
    }
