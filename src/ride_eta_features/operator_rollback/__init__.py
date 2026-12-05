"""Operator urgent rollback subsystem (M8): batch version pinning, idempotent withdrawal saga,
frozen batch evidence, exactly-once zone capacity accounting, and retention adjudication.

Public entry point: :class:`OperatorRollbackService`.
"""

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
    OperatorRollbackError,
    RetentionPolicy,
    RetentionReport,
    ReviewStatus,
    RollbackReceipt,
    RollbackRequest,
    RollbackRequestError,
    RollbackStepFailure,
    RollbackStatus,
    SAGA_STEPS,
)
from ride_eta_features.operator_rollback.markup_operator import (
    BatchVersionMixingError,
    MarkupEtaBatchResult,
    MarkupEtaLine,
    MarkupEtaOperator,
)
from ride_eta_features.operator_rollback.rollback_engine import OperatorRollbackEngine
from ride_eta_features.operator_rollback.service import OperatorRollbackService

# Ergonomic aliases for callers that think in terms of "rollback service".
RollbackService = OperatorRollbackService
RollbackEngine = OperatorRollbackEngine

__all__ = [
    "BatchCommitOutcome",
    "BatchPinConflictError",
    "BatchProvenanceError",
    "BatchSnapshotRecord",
    "BatchState",
    "BatchVersionMixingError",
    "CapacityLine",
    "CapacityReservationRecord",
    "DispatchBatchRecord",
    "LedgerStep",
    "MarkupEtaBatchResult",
    "MarkupEtaLine",
    "MarkupEtaOperator",
    "OperatorRollbackEngine",
    "OperatorRollbackError",
    "OperatorRollbackService",
    "RetentionPolicy",
    "RetentionReport",
    "ReviewStatus",
    "RollbackEngine",
    "RollbackReceipt",
    "RollbackRequest",
    "RollbackRequestError",
    "RollbackService",
    "RollbackStepFailure",
    "RollbackStatus",
    "SAGA_STEPS",
]
