"""Command-line interface for ride_eta_features supporting demo, degraded, watermark, pack, and lineage."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any, Sequence

from ride_eta_features.core.watermark_wal_db import (
    WatermarkWalStore,
    load_policy,
    project_root_dir,
)
from ride_eta_features.operator_rollback.scenario import run_incident_demo
from ride_eta_features.ride_feature_lineage.service import RideFeatureLineageService


def _sample_dir() -> Path:
    return project_root_dir() / "sample_data"


def _load_json(path: str | Path) -> dict[str, Any]:
    target = Path(path)
    if not target.is_file():
        raise FileNotFoundError(f"JSON input file not found: {target}")
    data = json.loads(target.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"Expected JSON object in {target}")
    return data


def _build_service(db_path: str | None) -> tuple[WatermarkWalStore, RideFeatureLineageService]:
    resolved_db = db_path or os.environ.get("RIDE_FEATURES_DB") or ":memory:"
    store = WatermarkWalStore(resolved_db)
    policy = load_policy()
    return store, RideFeatureLineageService(store=store, policy=policy)


def run_demo_command(
    db_path: str | None = None,
    export_dir: str | None = None,
) -> dict[str, Any]:
    """Execute end-to-end normal ride dispatch feature pipeline using sample_data."""
    samples = _sample_dir()
    stream = _load_json(samples / "trip_stream_normal.json")
    priors = _load_json(samples / "zone_historical_priors.json")
    versions = _load_json(samples / "transform_versions.json")
    requests_doc = _load_json(samples / "dispatch_requests.json")

    store, service = _build_service(db_path)
    try:
        result = service.execute_pipeline(
            stream_payload=stream,
            priors_payload=priors,
            versions_payload=versions,
            requests_payload=requests_doc["requests"],
            batch_id=str(requests_doc.get("request_batch_id", "demo_batch")),
            export_dir=export_dir,
        )
        return {
            "command": "demo",
            "status": "ok",
            "journal_mode": store.journal_mode(),
            "manifest": result.manifest.to_dict(),
            "invariance_audit": result.invariance_audit,
            "backfill_calibration": result.backfill_summary["calibration"],
            "packed_batch_summary": {
                "batch_id": result.packed_batch["batch_id"],
                "batch_size": result.packed_batch["batch_size"],
                "padded_seq_len": result.packed_batch["padded_seq_len"],
                "feature_dim": result.packed_batch["feature_dim"],
                "batch_checksum": result.packed_batch["batch_checksum"],
            },
        }
    finally:
        store.close()


def run_degraded_command(
    db_path: str | None = None,
    export_dir: str | None = None,
) -> dict[str, Any]:
    """Execute degraded stress pipeline covering late pings, future leaks, Welford offset, OOD, and version conflict."""
    samples = _sample_dir()
    stream = _load_json(samples / "trip_stream_degraded.json")
    priors = _load_json(samples / "zone_historical_priors.json")
    versions = _load_json(samples / "transform_versions.json")
    requests_doc = _load_json(samples / "dispatch_requests.json")

    degraded_requests = list(requests_doc["requests"])
    degraded_requests.append(
        {
            "request_id": "disp_ood_007",
            "driver_id": "drv_8201",
            "zone_id": "zone_ood_tunnel",
            "target_zone_id": "zone_cbd_01",
            "route_detour_km": 2.2,
            "trajectory_steps": [
                [9.8, 840.0, 5400.0, -2.4, 265.0],
                [10.2, 880.0, 5600.0, -2.55, 272.0],
            ],
        }
    )

    store, service = _build_service(db_path)
    try:
        result = service.execute_pipeline(
            stream_payload=stream,
            priors_payload=priors,
            versions_payload=versions,
            requests_payload=degraded_requests,
            batch_id="degraded_stress_batch",
            export_dir=export_dir,
        )
        conflict_candidate = versions.get("conflict_candidate")
        conflict_outcome = (
            service.version_router.register_version(conflict_candidate, reject_overlap=True).to_dict()
            if conflict_candidate is not None
            else None
        )
        return {
            "command": "degraded",
            "status": "ok",
            "journal_mode": store.journal_mode(),
            "manifest": result.manifest.to_dict(),
            "version_overlap_guard": conflict_outcome,
            "quarantine_reasons": result.isolator_summary["reason_counts"],
            "empty_positive_buckets": result.isolator_summary["empty_positive_bucket_count"],
            "welford_const_zone": result.encoding_summary["snapshots"].get("zone_surge_const"),
            "ood_zone_resolution": result.backfill_summary["resolved_zones"].get("zone_ood_tunnel"),
            "timed_out_zone_resolution": result.backfill_summary["resolved_zones"].get("zone_empty_dock"),
            "invariance_audit": result.invariance_audit,
        }
    finally:
        store.close()


def run_watermark_command(
    stream_path: str | None,
    db_path: str | None = None,
) -> dict[str, Any]:
    """Run watermark gate against a telemetry stream JSON and report zone watermark states."""
    target = Path(stream_path) if stream_path else (_sample_dir() / "trip_stream_normal.json")
    stream = _load_json(target)
    store, service = _build_service(db_path)
    try:
        gate_res = service.watermark_gate.gate_stream(
            events=stream.get("events", []),
            request_cutoff_ts=float(stream["request_cutoff_ts"]),
            window_sec=float(stream.get("window_sec", 300.0)),
            allowed_lateness_sec=float(stream.get("allowed_lateness_sec", 45.0)),
            initial_watermarks=stream.get("initial_watermarks"),
            persist_watermark=True,
        )
        isolator_res = service.isolator.quarantine_from_gate(gate_res)
        return {
            "command": "watermark",
            "status": "ok",
            "gate_summary": gate_res.summary_dict(),
            "quarantine_summary": {
                "quarantined_count": len(isolator_res.quarantined_records),
                "reason_counts": isolator_res.reason_counts,
                "empty_positive_bucket_count": isolator_res.empty_positive_bucket_count,
            },
            "persisted_watermarks": service.watermark_gate.get_watermarks(),
        }
    finally:
        store.close()


def run_pack_command(
    stream_path: str | None,
    requests_path: str | None,
    db_path: str | None = None,
) -> dict[str, Any]:
    """Run encoding, prior backfill, dispatch batch packing, and batch invariance audit."""
    samples = _sample_dir()
    stream = _load_json(stream_path or (samples / "trip_stream_normal.json"))
    priors = _load_json(samples / "zone_historical_priors.json")
    versions = _load_json(samples / "transform_versions.json")
    req_doc = _load_json(requests_path or (samples / "dispatch_requests.json"))

    store, service = _build_service(db_path)
    try:
        result = service.execute_pipeline(
            stream_payload=stream,
            priors_payload=priors,
            versions_payload=versions,
            requests_payload=req_doc["requests"],
            batch_id=str(req_doc.get("request_batch_id", "cli_pack_batch")),
        )
        return {
            "command": "pack",
            "status": "ok",
            "packed_batch": result.packed_batch,
            "invariance_audit": result.invariance_audit,
        }
    finally:
        store.close()


def run_lineage_command(
    db_path: str | None = None,
    run_id: str | None = None,
    export_path: str | None = None,
    limit: int = 20,
) -> dict[str, Any]:
    """Inspect persisted lineage runs or atomically export a specific run manifest."""
    store, service = _build_service(db_path)
    try:
        if run_id is not None:
            record = service.get_run(run_id)
            if record is None:
                return {"command": "lineage", "status": "not_found", "run_id": run_id}
            exported = str(service.export_run(run_id, export_path)) if export_path else None
            return {
                "command": "lineage",
                "status": "ok",
                "run": record,
                "exported_to": exported,
            }
        runs = service.list_runs(limit=limit)
        return {
            "command": "lineage",
            "status": "ok",
            "run_count": len(runs),
            "runs": runs,
            "table_counts": store.table_counts(),
        }
    finally:
        store.close()


def run_rollback_demo_command(
    db_path: str | None = None,
    export_dir: str | None = None,
    inject_failure: bool = True,
) -> dict[str, Any]:
    """Run the evening-peak markup ETA urgent rollback incident drill end-to-end."""

    resolved_db = db_path or os.environ.get("RIDE_FEATURES_DB") or ":memory:"
    store = WatermarkWalStore(resolved_db)
    try:
        report = run_incident_demo(
            store,
            export_dir=export_dir,
            inject_failure=inject_failure,
        )
        report["journal_mode"] = store.journal_mode()
        report["table_counts"] = store.table_counts()
        return report
    finally:
        store.close()


def run_rollback_retention_command(
    db_path: str | None = None,
    *,
    enforce: bool = False,
    dry_run: bool = False,
    now_ts: float | None = None,
) -> dict[str, Any]:
    """Print the retention ruling and optionally enforce GC over batches/cache/audit."""

    store, service = _build_service(db_path)
    try:
        ruling = service.rollback.retention_ruling()
        if enforce or dry_run:
            report = service.rollback.enforce_retention(now_ts=now_ts, dry_run=dry_run or not enforce)
            return {
                "command": "rollback-retention",
                "status": "ok",
                "mode": "dry_run" if (dry_run or not enforce) else "enforce",
                "ruling": ruling,
                "report": report.to_dict(),
                "table_counts": store.table_counts(),
            }
        return {
            "command": "rollback-retention",
            "status": "ok",
            "mode": "ruling-only",
            "ruling": ruling,
            "table_counts": store.table_counts(),
        }
    finally:
        store.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ride_eta_features",
        description="Real-time ride dispatch recommendation feature pipeline CLI.",
    )
    parser.add_argument("--db", default=None, help="SQLite WAL database path (defaults to :memory:).")
    sub = parser.add_subparsers(dest="command", required=True)

    p_demo = sub.add_parser("demo", help="Run normal dispatch feature pipeline on sample_data.")
    p_demo.add_argument("--export-dir", default=None, help="Directory for atomic lineage JSON export.")

    p_deg = sub.add_parser("degraded", help="Run degraded stress pipeline with leaks, OOD, and conflicts.")
    p_deg.add_argument("--export-dir", default=None, help="Directory for atomic lineage JSON export.")

    p_wm = sub.add_parser("watermark", help="Run watermark gate and quarantine audit on a stream JSON.")
    p_wm.add_argument("--stream", default=None, help="Path to telemetry stream JSON.")

    p_pack = sub.add_parser("pack", help="Pack dispatch feature batch and audit batch invariance.")
    p_pack.add_argument("--stream", default=None, help="Path to telemetry stream JSON.")
    p_pack.add_argument("--requests", default=None, help="Path to dispatch requests JSON.")

    p_lin = sub.add_parser("lineage", help="Inspect or atomically export persisted lineage runs.")
    p_lin.add_argument("--run-id", default=None, help="Specific run_id to inspect or export.")
    p_lin.add_argument("--export-path", default=None, help="Output JSON path for atomic run export.")
    p_lin.add_argument("--limit", type=int, default=20, help="Max runs to list.")

    p_rb = sub.add_parser(
        "rollback-demo",
        help="Run the evening-peak markup ETA urgent rollback drill with faulted retry and retention.",
    )
    p_rb.add_argument("--export-dir", default=None, help="Directory for atomic rollback receipt JSON export.")
    p_rb.add_argument(
        "--no-fault",
        action="store_true",
        help="Do not inject a mid-saga failure; run the rollback straight to APPLIED.",
    )

    p_rr = sub.add_parser(
        "rollback-retention",
        help="Show the retention ruling; optionally dry-run or enforce batch/cache/audit GC.",
    )
    p_rr.add_argument("--enforce", action="store_true", help="Actually delete expired records.")
    p_rr.add_argument("--dry-run", action="store_true", help="Report what would be deleted without deleting.")
    p_rr.add_argument("--now-ts", type=float, default=None, help="Simulated current epoch seconds for GC.")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "demo":
        payload = run_demo_command(db_path=args.db, export_dir=args.export_dir)
    elif args.command == "degraded":
        payload = run_degraded_command(db_path=args.db, export_dir=args.export_dir)
    elif args.command == "watermark":
        payload = run_watermark_command(stream_path=args.stream, db_path=args.db)
    elif args.command == "pack":
        payload = run_pack_command(stream_path=args.stream, requests_path=args.requests, db_path=args.db)
    elif args.command == "lineage":
        payload = run_lineage_command(
            db_path=args.db,
            run_id=args.run_id,
            export_path=args.export_path,
            limit=args.limit,
        )
    elif args.command == "rollback-demo":
        payload = run_rollback_demo_command(
            db_path=args.db,
            export_dir=args.export_dir,
            inject_failure=not args.no_fault,
        )
    elif args.command == "rollback-retention":
        payload = run_rollback_retention_command(
            db_path=args.db,
            enforce=args.enforce,
            dry_run=args.dry_run,
            now_ts=args.now_ts,
        )
    else:
        parser.error(f"Unknown command: {args.command}")
        return 2
    sys.stdout.write(json.dumps(payload, indent=2, sort_keys=True, ensure_ascii=False) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
