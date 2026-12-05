"""Compatibility entry point for the M8 operator urgent-rollback capability.

The rollback workflow lives in the physical ``operator_rollback`` subpackage (strict
subsystem DAG); this module re-exports its public API so the version-generation router
facade can be extended as ``transform_ver_router.rollback``.
"""

from __future__ import annotations

from ride_eta_features.operator_rollback.contracts import (
    BatchCommitOutcome,
    BatchPinConflictError,
    BatchProvenanceError,
    RollbackReceipt,
    RollbackRequest,
    RollbackRequestError,
    RollbackStepFailure,
    RollbackStatus,
    RetentionPolicy,
    RetentionReport,
)
from ride_eta_features.operator_rollback.rollback_engine import OperatorRollbackEngine
from ride_eta_features.operator_rollback.service import OperatorRollbackService

__all__ = [
    "BatchCommitOutcome",
    "BatchPinConflictError",
    "BatchProvenanceError",
    "OperatorRollbackEngine",
    "OperatorRollbackService",
    "RetentionPolicy",
    "RetentionReport",
    "RollbackReceipt",
    "RollbackRequest",
    "RollbackRequestError",
    "RollbackStepFailure",
    "RollbackStatus",
]
