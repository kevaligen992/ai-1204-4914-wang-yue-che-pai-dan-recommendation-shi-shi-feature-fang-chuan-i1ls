"""Version-pinned surge markup / evening-peak ETA operator.

This is the incident operator: the previous generation (``v2.0.0`` with a large
``evening_peak_eta_bias_sec``) systematically over-estimated evening-peak pickup ETA.
Every batch is computed with exactly one ``TransformVersionSpec``; the resulting line
artifacts carry the version id + config fingerprint so frozen batch results can never
be confused with a newer generation or a cache hit.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Sequence

from ride_eta_features.core.watermark_wal_db import canonical_digest
from ride_eta_features.transform_ver_router.contracts import TransformVersionSpec


@dataclass(frozen=True)
class MarkupEtaLine:
    """Per-request markup ETA output under one pinned operator generation."""

    request_id: str
    driver_id: str
    zone_id: str
    base_pickup_eta_sec: float
    surge_ratio: float
    evening_peak: bool
    peak_bias_sec: float
    surge_term_sec: float
    multiplier: float
    markup_delta_sec: float
    adjusted_pickup_eta_sec: float
    version_id: str
    config_fingerprint: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "driver_id": self.driver_id,
            "zone_id": self.zone_id,
            "base_pickup_eta_sec": round(self.base_pickup_eta_sec, 6),
            "surge_ratio": round(self.surge_ratio, 6),
            "evening_peak": self.evening_peak,
            "peak_bias_sec": round(self.peak_bias_sec, 6),
            "surge_term_sec": round(self.surge_term_sec, 6),
            "multiplier": self.multiplier,
            "markup_delta_sec": round(self.markup_delta_sec, 6),
            "adjusted_pickup_eta_sec": round(self.adjusted_pickup_eta_sec, 6),
            "version_id": self.version_id,
            "config_fingerprint": self.config_fingerprint,
        }


@dataclass(frozen=True)
class MarkupEtaBatchResult:
    """Whole-batch markup result; one version/fingerprint for every line."""

    batch_id: str
    family: str
    version_id: str
    config_fingerprint: str
    computed_at: float
    at_ts: float
    evening_peak: bool
    peak_window: tuple[float, float] | None
    lines: tuple[MarkupEtaLine, ...] = field(default_factory=tuple)
    batch_checksum: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "result_kind": "MARKUP_ETA_BATCH",
            "batch_id": self.batch_id,
            "family": self.family,
            "version_id": self.version_id,
            "config_fingerprint": self.config_fingerprint,
            "computed_at": self.computed_at,
            "at_ts": self.at_ts,
            "evening_peak": self.evening_peak,
            "peak_window": list(self.peak_window) if self.peak_window is not None else None,
            "lines": [line.to_dict() for line in self.lines],
            "batch_checksum": self.batch_checksum,
        }


class MarkupEtaOperator:
    """Pure, deterministic markup ETA calculator bound to an immutable version spec."""

    @staticmethod
    def extract_market_inputs(request: dict[str, Any]) -> tuple[str, str, str, float, float]:
        """Extract (request_id, driver_id, zone_id, base_eta_sec, surge_ratio).

        Accepts both the rich dispatch request shape (``trajectory_steps`` in the
        FEATURE_ORDER 5-tuple whose index 0 is surge_ratio and index 2 is ETA) and a
        flat shape with ``base_pickup_eta_sec`` / ``surge_ratio``.
        """

        request_id = str(request["request_id"])
        driver_id = str(request.get("driver_id", f"driver_{request_id}"))
        zone_id = str(request.get("zone_id", request.get("origin_zone_id", "zone_unknown")))

        steps = request.get("trajectory_steps")
        if steps:
            last = steps[-1]
            surge_ratio = float(last[0])
            base_eta = float(last[2])
        else:
            base_eta = float(
                request.get(
                    "base_pickup_eta_sec",
                    request.get("pickup_eta_sec", request.get("eta_sec", 0.0)),
                )
            )
            surge_ratio = float(request.get("surge_ratio", 1.0))
        return request_id, driver_id, zone_id, base_eta, surge_ratio

    @staticmethod
    def in_peak_window(at_ts: float, peak_window: Sequence[float] | None) -> bool:
        """Half-open peak window ``[start, end)`` (consistent with M1/M3 boundaries)."""

        if not peak_window or len(peak_window) != 2:
            return False
        start, end = float(peak_window[0]), float(peak_window[1])
        return start <= at_ts < end

    @classmethod
    def resolve_peak_window(
        cls,
        version: TransformVersionSpec,
        explicit_window: Sequence[float] | None = None,
    ) -> tuple[float, float] | None:
        if explicit_window is not None:
            return float(explicit_window[0]), float(explicit_window[1])
        configured = version.params.get("evening_peak_window")
        if isinstance(configured, (list, tuple)) and len(configured) == 2:
            return float(configured[0]), float(configured[1])
        return None

    @classmethod
    def apply_line(
        cls,
        request: dict[str, Any],
        version: TransformVersionSpec,
        at_ts: float,
        peak_window: Sequence[float] | None = None,
        computed_at: float | None = None,
    ) -> MarkupEtaLine:
        """Apply the pinned generation's markup parameters to one request."""

        request_id, driver_id, zone_id, base_eta, surge = cls.extract_market_inputs(request)
        window = cls.resolve_peak_window(version, peak_window)
        is_peak = cls.in_peak_window(at_ts, window)

        params = version.params
        multiplier = float(params.get("eta_markup_multiplier", 1.0))
        if is_peak:
            peak_bias = float(params.get("evening_peak_eta_bias_sec", 0.0))
        else:
            peak_bias = float(params.get("off_peak_eta_bias_sec", 0.0))
        surge_coef = float(params.get("eta_surge_sensitivity_sec", 0.0))
        surge_term = surge_coef * max(0.0, surge - 1.0)
        delta = peak_bias + surge_term + (multiplier - 1.0) * base_eta
        adjusted = base_eta * multiplier + peak_bias + surge_term

        return MarkupEtaLine(
            request_id=request_id,
            driver_id=driver_id,
            zone_id=zone_id,
            base_pickup_eta_sec=base_eta,
            surge_ratio=surge,
            evening_peak=is_peak,
            peak_bias_sec=peak_bias,
            surge_term_sec=surge_term,
            multiplier=multiplier,
            markup_delta_sec=delta,
            adjusted_pickup_eta_sec=adjusted,
            version_id=version.version_id,
            config_fingerprint=version.config_fingerprint,
        )

    @classmethod
    def compute_batch(
        cls,
        batch_id: str,
        requests: Sequence[dict[str, Any]],
        version: TransformVersionSpec,
        at_ts: float,
        peak_windows: Sequence[Sequence[float]] | None = None,
        computed_at: float | None = None,
    ) -> MarkupEtaBatchResult:
        """Compute the whole batch under the single pinned version and checksum it.

        ``peak_windows`` may be one window or a list of windows; the first matching
        half-open window decides evening-peak bias.
        """

        window = None
        if peak_windows:
            if len(peak_windows) == 2 and all(isinstance(x, (int, float)) for x in peak_windows):
                window = (float(peak_windows[0]), float(peak_windows[1]))  # type: ignore[arg-type]
            else:
                for candidate in peak_windows:
                    if cls.in_peak_window(at_ts, candidate):
                        window = (float(candidate[0]), float(candidate[1]))
                        break
        window = cls.resolve_peak_window(version, window)

        lines = tuple(
            cls.apply_line(
                req,
                version,
                at_ts=at_ts,
                peak_window=window,
                computed_at=computed_at,
            )
            for req in requests
        )
        # Hard guarantee: a batch never mixes operator generations.
        version_ids = {line.version_id for line in lines}
        fingerprints = {line.config_fingerprint for line in lines}
        if len(version_ids) != 1 or len(fingerprints) != 1:
            raise BatchVersionMixingError(
                f"Batch {batch_id} produced mixed operator versions: {sorted(version_ids)}"
            )

        checksum = canonical_digest(
            {
                "batch_id": batch_id,
                "version_id": version.version_id,
                "config_fingerprint": version.config_fingerprint,
                "at_ts": at_ts,
                "lines": [line.to_dict() for line in lines],
            }
        )
        return MarkupEtaBatchResult(
            batch_id=batch_id,
            family=version.family,
            version_id=version.version_id,
            config_fingerprint=version.config_fingerprint,
            computed_at=float(computed_at if computed_at is not None else at_ts),
            at_ts=float(at_ts),
            evening_peak=any(line.evening_peak for line in lines),
            peak_window=window,
            lines=lines,
            batch_checksum=checksum,
        )


class BatchVersionMixingError(RuntimeError):
    """Raised if a single batch's lines ever resolve to more than one version."""
