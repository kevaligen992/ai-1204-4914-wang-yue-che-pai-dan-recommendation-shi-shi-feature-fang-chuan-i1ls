"""Tests for M8 operator urgent rollback: batch version pinning, receipt boundary,
idempotent failure-retry saga, exactly-once zone capacity, frozen evidence, cache
provenance, and the system-adjudicated retention policy."""

from __future__ import annotations

import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from ride_eta_features.api import ApiContext, dispatch
from ride_eta_features.cli import main as cli_main
from ride_eta_features.core.watermark_wal_db import WatermarkWalStore
from ride_eta_features.operator_rollback.contracts import (
    BatchPinConflictError,
    BatchProvenanceError,
    ReviewStatus,
    RollbackStatus,
)
from ride_eta_features.operator_rollback.scenario import run_incident_demo
from ride_eta_features.operator_rollback.service import OperatorRollbackService
from ride_eta_features.transform_ver_router.contracts import TransformVersionSpec
from ride_eta_features.transform_ver_router.rollback import (
    OperatorRollbackService as ShippedRollbackAlias,
)


def make_request(
    request_id: str,
    zone_id: str = "zone_cbd_01",
    eta: float = 200.0,
    surge: float = 1.3,
    driver_id: str | None = None,
) -> dict:
    return {
        "request_id": request_id,
        "driver_id": driver_id or f"drv_{request_id}",
        "zone_id": zone_id,
        "target_zone_id": "zone_techpark_n3",
        "route_detour_km": 1.0,
        "trajectory_steps": [[surge, 50.0, eta, -0.2, 24.0]],
    }


class RollbackTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = str(Path(self.tmpdir.name) / "rollback.sqlite3")
        self.export_dir = str(Path(self.tmpdir.name) / "exports")
        self.store = WatermarkWalStore(self.db_path)
        self.rb = OperatorRollbackService(store=self.store)
        self.router = self.rb.router

    def tearDown(self) -> None:
        self.store.close()
        self.tmpdir.cleanup()

    def register_version(
        self,
        version_id: str,
        *,
        family: str = "rb_family",
        start: float = 0.0,
        end: float = 10_000_000.0,
        bias: float = 0.0,
        status: str = "ACTIVE",
        reject_overlap: bool = True,
    ) -> TransformVersionSpec:
        spec = TransformVersionSpec(
            version_id=version_id,
            family=family,
            code_version=f"code-{version_id}",
            effective_from=start,
            effective_to=end,
            params={"evening_peak_eta_bias_sec": bias, "eta_markup_multiplier": 1.0},
            status=status,
        )
        outcome = self.router.register_version(spec, reject_overlap=reject_overlap)
        self.assertTrue(outcome.accepted, outcome.reason)
        return outcome.version


class TestBatchVersionPinning(RollbackTestBase):
    def test_pin_is_immutable_and_batch_uses_one_version(self) -> None:
        """A batch pins one generation once; repinning to another raises; all lines share it."""
        self.register_version("mk-good", start=0.0, end=2_000.0, bias=0.0)
        self.register_version("mk-bad", start=2_000.0, end=4_000.0, bias=210.0)

        pin1 = self.rb.pin_batch("batch_pin_1", at_ts=2500.0, family="rb_family")
        self.assertEqual(pin1.pinned_version_id, "mk-bad")
        pin2 = self.rb.pin_batch("batch_pin_1", at_ts=2500.0, family="rb_family")
        self.assertEqual(pin2.pinned_version_id, "mk-bad")

        with self.assertRaises(BatchPinConflictError):
            self.rb.pin_batch("batch_pin_1", version_id="mk-good", family="rb_family")

        # The high-level batch path computes every request under the resolved pin.
        outcome = self.rb.run_markup_batch(
            "batch_markup_1",
            [make_request("r1", eta=196.0), make_request("r2", zone_id="zone_x", eta=265.0)],
            at_ts=3000.0,
            family="rb_family",
            peak_windows=[[2_000.0, 4_000.0]],
        )
        self.assertEqual(outcome.batch.pinned_version_id, "mk-bad")
        self.assertTrue(outcome.provenance_verified)
        result = outcome.snapshot.result
        version_ids = {line["version_id"] for line in result["lines"]}
        fps = {line["config_fingerprint"] for line in result["lines"]}
        self.assertEqual(version_ids, {"mk-bad"})
        self.assertEqual(len(fps), 1)
        # Bad evening-peak bias is actually applied to every line.
        self.assertTrue(all(line["peak_bias_sec"] == 210.0 for line in result["lines"]))
        self.assertAlmostEqual(result["lines"][0]["adjusted_pickup_eta_sec"], 196.0 + 210.0)

        # Re-running the same batch is a replay: same frozen checksum, no new reservations.
        again = self.rb.run_markup_batch(
            "batch_markup_1",
            [make_request("r1", eta=196.0), make_request("r2", zone_id="zone_x", eta=265.0)],
            at_ts=3000.0,
            family="rb_family",
            peak_windows=[[2_000.0, 4_000.0]],
        )
        self.assertTrue(again.replayed)
        self.assertEqual(again.snapshot.batch_checksum, outcome.snapshot.batch_checksum)
        self.assertEqual(len(self.rb.engine.list_reservations("batch_markup_1")), 2)

    def test_markup_bad_vs_restored_eta_differs(self) -> None:
        """The faulty generation adds the peak bias; the restored stable generation does not."""
        self.register_version("good", start=0.0, end=10_000.0, bias=0.0)
        self.register_version("bad", start=0.0, end=10_000.0, bias=210.0, reject_overlap=False)

        bad_out = self.rb.run_markup_batch(
            "b_bad", [make_request("q1", eta=200.0)], at_ts=500.0,
            family="rb_family", version_id="bad", peak_windows=[[0.0, 10_000.0]],
        )
        good_out = self.rb.run_markup_batch(
            "b_good", [make_request("q2", eta=200.0)], at_ts=500.0,
            family="rb_family", version_id="good", peak_windows=[[0.0, 10_000.0]],
        )
        bad_eta = bad_out.snapshot.result["lines"][0]["adjusted_pickup_eta_sec"]
        good_eta = good_out.snapshot.result["lines"][0]["adjusted_pickup_eta_sec"]
        self.assertAlmostEqual(bad_eta - good_eta, 210.0)

    def test_result_provenance_mismatch_rejected(self) -> None:
        """A result branded with another version/fingerprint cannot freeze onto a batch pin."""
        spec = self.register_version("pin-v", start=0.0, end=10_000.0)
        self.rb.engine.register_batch("b_forge", family="rb_family", request_count=1)
        self.rb.engine.pin_batch_version("b_forge", version_id="pin-v")
        forged = {
            "version_id": "some-old-cache-version",
            "config_fingerprint": "deadbeef" * 8,
            "batch_checksum": "x",
            "lines": [],
        }
        with self.assertRaises(BatchProvenanceError):
            self.rb.commit_batch("b_forge", forged, capacity_plan=[])
        self.assertIsNone(self.rb.engine.get_snapshot("b_forge"))


class TestRollbackSagaAndReceipt(RollbackTestBase):
    FAMILY = "rb_saga"
    T0 = 10_000.0
    RB_TS = 10_600.0

    def _build_incident(self) -> dict:
        self.register_version(
            "good-old", family=self.FAMILY, start=self.T0 - 10_000.0, end=self.T0, bias=0.0
        )
        self.register_version(
            "bad-op", family=self.FAMILY, start=self.T0, end=self.T0 + 10_000.0, bias=210.0
        )
        peak = [self.T0, self.T0 + 3_600.0]

        pre1 = self.rb.run_markup_batch(
            "b_dispatched_1",
            [make_request("d1", zone_id="zone_a", eta=205.0),
             make_request("d2", zone_id="zone_b", eta=292.0)],
            at_ts=self.T0 + 60.0, family=self.FAMILY, peak_windows=[peak],
        )
        pre2 = self.rb.run_markup_batch(
            "b_dispatched_2",
            [make_request("d3", zone_id="zone_a", eta=265.0)],
            at_ts=self.T0 + 360.0, family=self.FAMILY, peak_windows=[peak],
        )
        self.rb.register_pending_batch(
            "b_pending_1", [make_request("p1", zone_id="zone_c")],
            family=self.FAMILY, registered_at=self.T0 + 500.0,
        )
        self.rb.register_pending_batch(
            "b_pending_2", [make_request("p2", zone_id="zone_d")],
            family=self.FAMILY, registered_at=self.T0 + 550.0,
        )
        return {"pre1": pre1, "pre2": pre2, "peak": peak}

    def _request(self, rollback_id="rb_saga_1", **overrides) -> dict:
        payload = {
            "rollback_id": rollback_id,
            "family": self.FAMILY,
            "bad_version_id": "bad-op",
            "restore_from_version_id": "good-old",
            "reason": "evening peak ETA bias",
            "requested_by": "ops_test",
            "effective_ts": self.RB_TS,
            "restore_ttl_sec": 3_600.0,
        }
        payload.update(overrides)
        return payload

    def test_failed_then_retried_rollback_is_idempotent_and_names_boundary(self) -> None:
        incident = self._build_incident()
        pre1_checksum = incident["pre1"].snapshot.batch_checksum
        pre1_fp = incident["pre1"].snapshot.config_fingerprint
        capacity_before = self.rb.capacity_balances()
        self.assertEqual(capacity_before["zone_a"]["committed_units"], 2.0)
        self.assertEqual(capacity_before["zone_b"]["committed_units"], 1.0)

        # First attempt fails at the boundary step after the first four journaled steps.
        self.rb.inject_fault("MARK_BOUNDARY", times=1)
        first = self.rb.issue_rollback(self._request())
        self.assertEqual(first.status, RollbackStatus.FAILED.value)
        self.assertIn("MARK_BOUNDARY", first.last_error or "")
        self.assertEqual([s["step"] for s in first.steps], [
            "ROLLBACK_REQUESTED", "REVOKE_BAD_VERSION", "ACTIVATE_REPLACEMENT", "EVICT_OLD_CACHE"
        ])

        # Original dispatched results are untouched and still bound to the bad generation.
        snap1 = self.rb.engine.get_snapshot("b_dispatched_1")
        assert snap1 is not None
        self.assertEqual(snap1.batch_checksum, pre1_checksum)
        self.assertEqual(snap1.config_fingerprint, pre1_fp)
        self.assertEqual(snap1.version_id, "bad-op")
        self.assertEqual(
            snap1.result["lines"][0]["adjusted_pickup_eta_sec"], 205.0 + 210.0
        )
        # Rollback failure must not have moved capacity.
        self.assertEqual(self.rb.capacity_balances(), capacity_before)
        # The kill-switch revocation already took effect (routing safety), but evidence is intact.
        self.assertEqual(self.router.get_version("bad-op").status, "REVOKED")

        # Retry with the same rollback id resumes and completes.
        retry = self.rb.retry_rollback("rb_saga_1")
        self.assertEqual(retry.status, RollbackStatus.APPLIED.value)
        self.assertEqual(retry.attempt_count, 2)
        # Headline receipt answer: rollback takes effect from the first unpinned pending batch.
        self.assertEqual(retry.effective_from_batch_id, "b_pending_1")
        self.assertEqual(retry.effective_from_batch_seq, 3)
        self.assertIn("FIRST_UNPINNED_PENDING", retry.boundary_rule)
        self.assertEqual(retry.dispatched_frozen_batch_ids, ("b_dispatched_1", "b_dispatched_2"))
        self.assertEqual(retry.rerouted_pending_batch_ids, ("b_pending_1", "b_pending_2"))
        self.assertEqual(len(retry.preserved_artifacts), 2)
        self.assertTrue(all(a["batch_checksum"] for a in retry.preserved_artifacts))
        self.assertEqual(retry.ledger_step_count, 6)

        # Exactly one ledger row per saga step; retried steps are flagged as journal replays.
        with self.store.connection() as conn:
            ledger_count = conn.execute(
                "SELECT COUNT(*) AS c FROM rollback_ledger_entries WHERE rollback_id = ?",
                ("rb_saga_1",),
            ).fetchone()["c"]
            order_count = conn.execute(
                "SELECT COUNT(*) AS c FROM rollback_orders"
            ).fetchone()["c"]
        self.assertEqual(ledger_count, 6)
        self.assertEqual(order_count, 1)
        replay_flags = {s["step"]: s.get("replayed_from_ledger") for s in retry.steps}
        self.assertTrue(replay_flags["ROLLBACK_REQUESTED"])
        self.assertTrue(replay_flags["REVOKE_BAD_VERSION"])
        self.assertFalse(replay_flags["MARK_BOUNDARY"])
        self.assertFalse(replay_flags["PRESERVE_REVIEW_HOLDS"])

        # The restored generation is a fresh ACTIVE clone of the stable params.
        restore_id = retry.replacement_version_id
        restore = self.router.get_version(restore_id)
        self.assertIsNotNone(restore)
        self.assertEqual(restore.status, "ACTIVE")
        self.assertEqual(restore.params["evening_peak_eta_bias_sec"], 0.0)
        self.assertEqual(restore.effective_from, self.RB_TS)
        self.assertEqual(retry.restored_from_version_id, "good-old")
        self.assertTrue(retry.receipt_digest)

        # A third call is a pure idempotent replay with the same receipt digest.
        again = self.rb.issue_rollback(self._request())
        self.assertTrue(again.idempotent_replay)
        self.assertEqual(again.status, "APPLIED")
        self.assertEqual(again.receipt_digest, retry.receipt_digest)
        with self.store.connection() as conn:
            self.assertEqual(
                conn.execute("SELECT COUNT(*) AS c FROM rollback_ledger_entries").fetchone()["c"], 6
            )
            self.assertEqual(
                conn.execute("SELECT COUNT(*) AS c FROM rollback_orders").fetchone()["c"], 1
            )

        # Pending boundary batch now computes under the restore with corrected ETA;
        # its commit and the repeated replay deduct capacity exactly once per zone.
        post = self.rb.run_markup_batch(
            "b_pending_1",
            [make_request("p1", zone_id="zone_c", eta=208.0)],
            at_ts=self.RB_TS + 60.0, family=self.FAMILY, peak_windows=[incident["peak"]],
        )
        self.assertEqual(post.batch.pinned_version_id, restore_id)
        self.assertEqual(post.snapshot.result["lines"][0]["adjusted_pickup_eta_sec"], 208.0)
        post_replay = self.rb.run_markup_batch(
            "b_pending_1",
            [make_request("p1", zone_id="zone_c", eta=208.0)],
            at_ts=self.RB_TS + 60.0, family=self.FAMILY, peak_windows=[incident["peak"]],
        )
        self.assertTrue(post_replay.replayed)
        balances = self.rb.capacity_balances()
        self.assertEqual(balances["zone_c"]["committed_units"], 1.0)
        self.assertEqual(balances["zone_a"]["committed_units"], 2.0)
        self.assertEqual(balances["zone_b"]["committed_units"], 1.0)
        self.assertEqual(len(self.rb.engine.list_reservations("b_pending_1")), 1)

        # Preserved bad batches are now under review hold and still carry original bytes.
        snap1_after = self.rb.engine.get_snapshot("b_dispatched_1")
        self.assertEqual(snap1_after.review_status, ReviewStatus.UNDER_REVIEW.value)
        self.assertTrue(snap1_after.review_hold)
        self.assertEqual(snap1_after.batch_checksum, pre1_checksum)

    def test_rollback_with_existing_replacement_version(self) -> None:
        """A rollback may name an already-ACTIVE replacement covering the switch time."""
        self._build_incident()
        self.register_version(
            "hotfix-good", family=self.FAMILY, start=self.RB_TS - 1.0, end=self.RB_TS + 9_999.0,
            bias=0.0, reject_overlap=False,
        )
        receipt = self.rb.issue_rollback(self._request(replacement_version_id="hotfix-good"))
        self.assertEqual(receipt.status, "APPLIED")
        self.assertEqual(receipt.replacement_version_id, "hotfix-good")
        self.assertIsNone(receipt.restored_from_version_id)

    def test_missing_replacement_is_rejected(self) -> None:
        self.register_version("bad-op", family=self.FAMILY)
        with self.assertRaises(Exception):
            self.rb.issue_rollback(
                {
                    "rollback_id": "rb_bad_req",
                    "family": self.FAMILY,
                    "bad_version_id": "bad-op",
                }
            )


class TestCapacityExactlyOnce(RollbackTestBase):
    def test_reserve_capacity_idempotent_key_deducts_once(self) -> None:
        r1, created1 = self.rb.engine.reserve_capacity(
            batch_id="b_cap", zone_id="zone_z", units=3.0, idempotency_key="cap-key-1"
        )
        r2, created2 = self.rb.engine.reserve_capacity(
            batch_id="b_cap", zone_id="zone_z", units=3.0, idempotency_key="cap-key-1"
        )
        self.assertTrue(created1)
        self.assertFalse(created2)
        self.assertEqual(r1.reservation_id, r2.reservation_id)
        balances = self.rb.capacity_balances("zone_z")
        self.assertEqual(balances["zone_z"]["committed_units"], 3.0)
        self.assertEqual(balances["zone_z"]["reservation_count"], 1)
        self.assertEqual(len(self.rb.engine.list_reservations("b_cap")), 1)

    def test_commit_retry_does_not_double_deduct(self) -> None:
        spec = self.register_version("cap-v")
        self.rb.engine.register_batch("b_commit", family="rb_family", request_count=2)
        self.rb.engine.pin_batch_version("b_commit", version_id=spec.version_id)
        payload = {
            "version_id": spec.version_id,
            "config_fingerprint": spec.config_fingerprint,
            "batch_checksum": "chk-cap-1",
            "lines": [
                {"request_id": "c1", "version_id": spec.version_id},
                {"request_id": "c2", "version_id": spec.version_id},
            ],
        }
        plan = [{"zone_id": "zone_a", "units": 2.0}, {"zone_id": "zone_b", "units": 1.0}]
        out1 = self.rb.commit_batch("b_commit", payload, capacity_plan=plan, idempotency_key="commit-token")
        out2 = self.rb.commit_batch("b_commit", payload, capacity_plan=plan, idempotency_key="commit-token")
        self.assertFalse(out1.replayed)
        self.assertTrue(out2.replayed)
        balances = self.rb.capacity_balances()
        self.assertEqual(balances["zone_a"]["committed_units"], 2.0)
        self.assertEqual(balances["zone_b"]["committed_units"], 1.0)
        self.assertEqual(
            len([r for r in self.rb.engine.list_reservations("b_commit")]), 2
        )


class TestCacheProvenance(RollbackTestBase):
    def test_rollback_evicts_only_revoked_generation_cache(self) -> None:
        bad = self.register_version("cache-bad", bias=210)
        good = self.register_version(
            "cache-good", bias=0, start=0.0, end=10_000_000.0, reject_overlap=False
        )
        with self.store.connection() as conn:
            for key, vid, fp in (
                ("k_bad_1", bad.version_id, bad.config_fingerprint),
                ("k_bad_2", bad.version_id, bad.config_fingerprint),
                ("k_good_1", good.version_id, good.config_fingerprint),
            ):
                conn.execute(
                    """
                    INSERT INTO feature_cache_meta (
                        cache_key, zone_id, version_id, config_fingerprint,
                        window_start, window_end, valid_event_count, stats_json, updated_at
                    ) VALUES (?, 'zone_x', ?, ?, 0, 100, 1, '{}', 1.0)
                    """,
                    (key, vid, fp),
                )
        evicted = self.router.evict_version_cache("cache-bad")
        self.assertEqual(evicted, 2)
        with self.store.connection() as conn:
            remaining = [r["cache_key"] for r in conn.execute(
                "SELECT cache_key FROM feature_cache_meta ORDER BY cache_key"
            ).fetchall()]
        self.assertEqual(remaining, ["k_good_1"])


class TestRetentionPolicy(RollbackTestBase):
    NOW = 2_000_000_000.0
    DAY = 86_400.0

    def _commit_snapshot(self, batch_id: str, version_id: str, fp: str, dispatched_at: float,
                         family: str = "ret", hold: bool = False) -> None:
        self.rb.engine.register_batch(batch_id, family=family, request_count=1)
        self.rb.engine.pin_batch_version(batch_id, version_id=version_id)
        self.rb.engine.commit_batch_dispatch(
            batch_id,
            {
                "version_id": version_id,
                "config_fingerprint": fp,
                "batch_checksum": f"chk-{batch_id}",
                "lines": [{"request_id": f"r-{batch_id}"}],
            },
            capacity_plan=[],
            dispatched_at=dispatched_at,
            review_hold=hold,
        )

    def test_retention_tiers_holds_cache_and_audit(self) -> None:
        bad = self.register_version("ret-bad", family="ret", status="ACTIVE")
        self.router.revoke_version("ret-bad")
        good = self.register_version("ret-good", family="ret")

        self._commit_snapshot("snap_held_review", "ret-bad", bad.config_fingerprint,
                              self.NOW - 10 * self.DAY)
        self.rb.engine.hold_batch_for_review("snap_held_review", "incident evidence")
        self._commit_snapshot("snap_expired_bad", "ret-bad", bad.config_fingerprint,
                             self.NOW - 400 * self.DAY)
        self._commit_snapshot("snap_released_bad", "ret-bad", bad.config_fingerprint,
                              self.NOW - 400 * self.DAY)
        self.rb.engine.close_batch_review("snap_released_bad", "RELEASE")
        self._commit_snapshot("snap_expired_good", "ret-good", good.config_fingerprint,
                              self.NOW - 100 * self.DAY)
        self._commit_snapshot("snap_fresh_good", "ret-good", good.config_fingerprint,
                              self.NOW - 1 * self.DAY)
        self._commit_snapshot("snap_keep_decision", "ret-good", good.config_fingerprint,
                              self.NOW - 500 * self.DAY)
        self.rb.engine.close_batch_review("snap_keep_decision", "KEEP")

        # Cache rows: revoked-gen recent row swept; active old row age-expired; fresh kept.
        with self.store.connection() as conn:
            conn.execute(
                "INSERT INTO feature_cache_meta (cache_key, zone_id, version_id, config_fingerprint,"
                " window_start, window_end, valid_event_count, stats_json, updated_at)"
                " VALUES ('c_revoked', 'z', 'ret-bad', ?, 0, 1, 1, '{}', ?)",
                (bad.config_fingerprint, self.NOW - 1 * self.DAY),
            )
            conn.execute(
                "INSERT INTO feature_cache_meta (cache_key, zone_id, version_id, config_fingerprint,"
                " window_start, window_end, valid_event_count, stats_json, updated_at)"
                " VALUES ('c_old_active', 'z', 'ret-good', ?, 0, 1, 1, '{}', ?)",
                (good.config_fingerprint, self.NOW - 10 * self.DAY),
            )
            conn.execute(
                "INSERT INTO feature_cache_meta (cache_key, zone_id, version_id, config_fingerprint,"
                " window_start, window_end, valid_event_count, stats_json, updated_at)"
                " VALUES ('c_fresh', 'z', 'ret-good', ?, 0, 1, 1, '{}', ?)",
                (good.config_fingerprint, self.NOW - 0.5 * self.DAY),
            )
            # Audit records: one old APPLIED order with a ledger entry; one old FAILED order.
            conn.execute(
                "INSERT INTO rollback_orders (rollback_id, idempotency_key, family, bad_version_id,"
                " reason, requested_by, status, attempt_count, effective_ts, request_json,"
                " created_at, updated_at, applied_at)"
                " VALUES ('rb_old_applied', 'idem_old', 'ret', 'ret-bad', 'old drill', 'tester',"
                " 'APPLIED', 1, ?, '{}', ?, ?, ?)",
                (self.NOW - 800 * self.DAY, self.NOW - 800 * self.DAY,
                 self.NOW - 800 * self.DAY, self.NOW - 800 * self.DAY),
            )
            conn.execute(
                "INSERT INTO rollback_ledger_entries (entry_id, idempotency_key, rollback_id, step,"
                " entry_type, payload_json, created_at) VALUES ('le_old', 'rb:rb_old_applied:X',"
                " 'rb_old_applied', 'X', 'STEP', '{}', ?)",
                (self.NOW - 800 * self.DAY,),
            )
            conn.execute(
                "INSERT INTO rollback_orders (rollback_id, idempotency_key, family, bad_version_id,"
                " reason, requested_by, status, attempt_count, effective_ts, request_json,"
                " created_at, updated_at)"
                " VALUES ('rb_old_failed', 'idem_failed', 'ret', 'ret-bad', 'unresolved', 'tester',"
                " 'FAILED', 2, ?, '{}', ?, ?)",
                (self.NOW - 800 * self.DAY, self.NOW - 800 * self.DAY, self.NOW - 800 * self.DAY),
            )

        # Dry run deletes nothing and reports the adjudication.
        dry = self.rb.enforce_retention(self.NOW, dry_run=True)
        self.assertTrue(dry.dry_run)
        self.assertEqual(sum(dry.deleted.values()), 0)
        self.assertIsNotNone(self.rb.engine.get_snapshot("snap_expired_bad"))

        report = self.rb.enforce_retention(self.NOW, dry_run=False)
        self.assertEqual(report.deleted["batch_result_snapshots"], 3)
        self.assertEqual(report.deleted["feature_cache_meta"], 2)
        self.assertEqual(report.deleted["rollback_orders"], 1)
        self.assertEqual(report.deleted["rollback_ledger_entries"], 1)
        self.assertEqual(report.protected_holds, 2)  # held review + KEEP decision

        # Evidence / protected / fresh records survive.
        for bid in ("snap_held_review", "snap_fresh_good", "snap_keep_decision"):
            self.assertIsNotNone(self.rb.engine.get_snapshot(bid), f"{bid} should be retained")
        for bid in ("snap_expired_bad", "snap_released_bad", "snap_expired_good"):
            self.assertIsNone(self.rb.engine.get_snapshot(bid), f"{bid} should be purged")
        with self.store.connection() as conn:
            cache_keys = {r["cache_key"] for r in conn.execute(
                "SELECT cache_key FROM feature_cache_meta").fetchall()}
            order_ids = {r["rollback_id"] for r in conn.execute(
                "SELECT rollback_id FROM rollback_orders").fetchall()}
        self.assertEqual(cache_keys, {"c_fresh"})
        self.assertEqual(order_ids, {"rb_old_failed"})  # FAILED orders stay until resolved

        ruling = self.rb.retention_ruling()
        self.assertIn("rules", ruling)
        self.assertTrue(any("365" in str(v) for v in ruling["horizons_sec"].values()) or
                        ruling["policy"]["revoked_batch_retention_days"] == 365.0)


class TestIncidentScenarioAndInterfaces(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = str(Path(self.tmpdir.name) / "scenario.sqlite3")
        self.export_dir = str(Path(self.tmpdir.name) / "exports")
        self.store = WatermarkWalStore(self.db_path)

    def tearDown(self) -> None:
        self.store.close()
        self.tmpdir.cleanup()

    def test_scenario_drill_full_narrative(self) -> None:
        report = run_incident_demo(self.store, export_dir=self.export_dir, inject_failure=True)
        self.assertEqual(report["status"], "ok")
        first = report["first_attempt_receipt"]
        retry = report["retry_receipt"]
        self.assertEqual(first["status"], "FAILED")
        self.assertEqual(retry["status"], "APPLIED")
        self.assertEqual(retry["effective_from_batch_id"], "rb_batch_1812")
        self.assertEqual(retry["effective_from_batch_seq"], 3)
        self.assertIn("rb_batch_1812", retry["boundary_statement"])
        self.assertIn("rb_batch_1801", retry["boundary_statement"])
        self.assertIn("原版结果冻结保留", retry["boundary_statement"])
        self.assertEqual(retry["dispatched_frozen_batch_ids"], ["rb_batch_1801", "rb_batch_1806"])
        self.assertEqual(retry["rerouted_pending_batch_ids"], ["rb_batch_1812", "rb_batch_1817"])
        self.assertEqual(report["ledger_entry_count"], 6)
        self.assertEqual(report["rollback_order_count"], 1)
        self.assertTrue(report["replay_receipt_idempotent"])
        # Bad batches show +210s bias; boundary/new batches use the restore with 0 bias.
        pre0 = report["pre_rollback_dispatched_batches"][0]
        self.assertEqual(pre0["pinned_version_id"], "mk-v2.0.0-peak-bad")
        self.assertEqual(pre0["eta_examples"][0]["peak_bias_sec"], 210.0)
        post0 = report["post_rollback_batches"][0]
        self.assertTrue(post0["all_lines_single_version"])
        self.assertIn("rb-restore", post0["pinned_version_id"])
        self.assertEqual(post0["eta_examples"][0]["peak_bias_sec"], 0.0)
        self.assertTrue(all(report["duplicate_commit_replayed"].values()))
        # Receipt was atomically exported.
        receipt_file = Path(self.export_dir) / "rollback_receipt_rb_20241204_1820_eta_bias.json"
        self.assertTrue(receipt_file.is_file())
        exported = json.loads(receipt_file.read_text(encoding="utf-8"))
        self.assertEqual(exported["effective_from_batch_id"], "rb_batch_1812")
        # Retention adjudication ran and the review-held bad batch survives future GC.
        self.assertGreaterEqual(
            report["retention_enforcement_future"]["deleted"]["batch_result_snapshots"], 1
        )
        self.assertTrue(report["snapshots_present_after_future_gc"]["rb_batch_1801"])
        self.assertFalse(report["snapshots_present_after_future_gc"]["rb_batch_1806"])

    def test_cli_rollback_demo_and_retention_commands(self) -> None:
        buf = __import__("io").StringIO()
        with redirect_stdout(buf):
            code = cli_main(["--db", self.db_path, "rollback-demo"])
        self.assertEqual(code, 0)
        out = json.loads(buf.getvalue())
        self.assertEqual(out["retry_receipt"]["status"], "APPLIED")
        self.assertEqual(out["retry_receipt"]["effective_from_batch_id"], "rb_batch_1812")

        buf2 = __import__("io").StringIO()
        with redirect_stdout(buf2):
            code2 = cli_main(["--db", self.db_path, "rollback-retention"])
        self.assertEqual(code2, 0)
        ruling_out = json.loads(buf2.getvalue())
        self.assertEqual(ruling_out["command"], "rollback-retention")
        self.assertIn("rules", ruling_out["ruling"])

    def test_http_api_rollback_endpoints(self) -> None:
        ctx = ApiContext(db_path=self.db_path, export_dir=self.export_dir)
        try:
            code, body = dispatch("POST", "/api/rollback/demo", payload={"inject_failure": True},
                                  context=ctx)
            self.assertEqual(code, 200, body)
            self.assertEqual(body["retry_receipt"]["effective_from_batch_id"], "rb_batch_1812")

            code, receipt_body = dispatch(
                "GET",
                "/api/rollback/receipt?rollback_id=rb_20241204_1820_eta_bias",
                context=ctx,
            )
            self.assertEqual(code, 200)
            self.assertEqual(receipt_body["receipt"]["status"], "APPLIED")

            code, batches_body = dispatch("GET", "/api/rollback/batches", context=ctx)
            self.assertEqual(code, 200)
            self.assertEqual(batches_body["count"], 4)
            pinned = {b["batch_id"]: b["pinned_version_id"] for b in batches_body["batches"]}
            self.assertEqual(pinned["rb_batch_1801"], "mk-v2.0.0-peak-bad")
            self.assertIn("rb-restore", pinned["rb_batch_1812"])

            code, policy_body = dispatch("GET", "/api/rollback/retention-policy", context=ctx)
            self.assertEqual(code, 200)
            self.assertIn("rules", policy_body)

            code, gc_body = dispatch(
                "POST", "/api/rollback/retention/enforce", payload={"dry_run": True}, context=ctx
            )
            self.assertEqual(code, 200)
            self.assertTrue(gc_body["dry_run"])

            # Missing required fields -> 400.
            code, err = dispatch("POST", "/api/rollback/issue", payload={"rollback_id": "x"},
                                 context=ctx)
            self.assertEqual(code, 400)
            self.assertIn("error", err)

            # Direct issue/retry over HTTP on a fresh mini-family set up via the service.
            rb = ctx.service.rollback
            rb.router.register_version(TransformVersionSpec(
                "http-bad", "http_family", "1", 1000.0, 2000.0,
                {"evening_peak_eta_bias_sec": 99.0},
            ))
            rb.router.register_version(TransformVersionSpec(
                "http-good", "http_family", "1", 0.0, 1000.0,
                {"evening_peak_eta_bias_sec": 0.0},
            ))
            rb.engine.register_batch("http_b1", family="http_family", request_count=1)
            rb.engine.pin_batch_version("http_b1", version_id="http-bad")
            rb.engine.commit_batch_dispatch(
                "http_b1",
                {"version_id": "http-bad", "config_fingerprint":
                 rb.router.get_version("http-bad").config_fingerprint,
                 "batch_checksum": "chk-http", "lines": [{"request_id": "h1"}]},
                capacity_plan=[{"zone_id": "zone_h", "units": 1.0}],
            )
            code, issue_body = dispatch(
                "POST",
                "/api/rollback/issue",
                payload={
                    "rollback_id": "rb_http_1",
                    "family": "http_family",
                    "bad_version_id": "http-bad",
                    "replacement_version_id": "http-good",
                    "effective_ts": 1500.0,
                    "inject_failure_step": "PRESERVE_REVIEW_HOLDS",
                    "inject_failure_times": 1,
                },
                context=ctx,
            )
            self.assertEqual(code, 200)
            self.assertEqual(issue_body["status"], "FAILED")
            code, retry_body = dispatch(
                "POST", "/api/rollback/retry", payload={"rollback_id": "rb_http_1"}, context=ctx
            )
            self.assertEqual(code, 200)
            self.assertEqual(retry_body["status"], "APPLIED")
            self.assertEqual(retry_body["effective_from_batch_id"], None)  # no pending batch
            code, not_found = dispatch(
                "GET", "/api/rollback/receipt?rollback_id=does_not_exist", context=ctx
            )
            self.assertEqual(code, 404)
        finally:
            ctx.close()

    def test_compatibility_shim_exports_same_service(self) -> None:
        self.assertIs(ShippedRollbackAlias, OperatorRollbackService)


if __name__ == "__main__":
    unittest.main()
