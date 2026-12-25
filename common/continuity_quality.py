"""Contrato aditivo de continuidade/qualidade de dados.

Módulo puro (sem I/O): define o único objeto lógico ``continuity`` consumido
por janelas, sinais, paper, ledger, features e datasets.

Regras normativas (design/01_CONTRATO.md):
* A qualidade nasce no fechamento da janela e viaja imutável.
* Ausência/inconsistência/versão desconhecida falha fechada para ``UNKNOWN``.
* ``coverage_ratio`` nunca é fabricado como 0.0/1.0.
* ``decision_eligible`` é sempre derivado pelo predicado central.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, replace
from typing import Any, Dict, Iterable, Mapping, Optional, Sequence, Tuple

SCHEMA_VERSION = 1

STATUS_FULL = "FULL"
STATUS_WARMUP = "WARMUP"
STATUS_PARTIAL = "PARTIAL"
STATUS_UNKNOWN = "UNKNOWN"
VALID_STATUSES = frozenset(
    {STATUS_FULL, STATUS_WARMUP, STATUS_PARTIAL, STATUS_UNKNOWN}
)

# Precedência: UNKNOWN > PARTIAL > WARMUP > FULL
_STATUS_RANK = {
    STATUS_FULL: 0,
    STATUS_WARMUP: 1,
    STATUS_PARTIAL: 2,
    STATUS_UNKNOWN: 3,
}

REASON_QUALITY_UNKNOWN = "QUALITY_UNKNOWN"
REASON_WARMUP_INICIAL = "WARMUP_INICIAL"
REASON_WARMUP_RECONNECT = "WARMUP_RECONNECT"
REASON_PARTIAL_RECONNECT = "PARTIAL_RECONNECT"
REASON_PARTIAL_STARTUP = "PARTIAL_STARTUP"
REASON_SHUTDOWN_PARTIAL = "SHUTDOWN_PARTIAL"
REASON_STREAM_GAP = "STREAM_GAP"
REASON_QUEUE_DROP = "QUEUE_DROP"
REASON_FLOW_INTEGRITY_PARTIAL = "FLOW_INTEGRITY_PARTIAL"
REASON_CVD_RESET = "CVD_RESET"
REASON_MISSING_TRADE_ID = "MISSING_TRADE_ID"
REASON_INVALID_TRADE_ID = "INVALID_TRADE_ID"
REASON_OUT_OF_ORDER_CLAMP = "OUT_OF_ORDER_CLAMP"
REASON_INCIDENT_UNRESOLVED = "INCIDENT_UNRESOLVED"

REASON_ORDER: Tuple[str, ...] = (
    REASON_QUALITY_UNKNOWN,
    REASON_WARMUP_INICIAL,
    REASON_WARMUP_RECONNECT,
    REASON_PARTIAL_RECONNECT,
    REASON_PARTIAL_STARTUP,
    REASON_SHUTDOWN_PARTIAL,
    REASON_STREAM_GAP,
    REASON_QUEUE_DROP,
    REASON_FLOW_INTEGRITY_PARTIAL,
    REASON_CVD_RESET,
    REASON_MISSING_TRADE_ID,
    REASON_INVALID_TRADE_ID,
    REASON_OUT_OF_ORDER_CLAMP,
    REASON_INCIDENT_UNRESOLVED,
)
_REASON_INDEX = {reason: idx for idx, reason in enumerate(REASON_ORDER)}
KNOWN_REASONS = frozenset(REASON_ORDER)

# contamination_class: 8 classes normativas (01_CONTRATO.md §3.9)
_CONTAMINATION_FROM_REASON = {
    REASON_WARMUP_INICIAL: "WARMUP",
    REASON_WARMUP_RECONNECT: "WARMUP",
    REASON_PARTIAL_RECONNECT: "PARTIAL_RECONNECT",
    REASON_PARTIAL_STARTUP: "PARTIAL_STARTUP",
    REASON_SHUTDOWN_PARTIAL: "SHUTDOWN_PARTIAL",
    REASON_STREAM_GAP: "STREAM_GAP",
    REASON_FLOW_INTEGRITY_PARTIAL: "FLOW_INTEGRITY_PARTIAL",
    REASON_CVD_RESET: "CVD_RESET",
    REASON_QUALITY_UNKNOWN: "QUALITY_UNKNOWN",
    REASON_INCIDENT_UNRESOLVED: "STREAM_GAP",
    REASON_QUEUE_DROP: "QUALITY_UNKNOWN",
    REASON_MISSING_TRADE_ID: "QUALITY_UNKNOWN",
    REASON_INVALID_TRADE_ID: "QUALITY_UNKNOWN",
    REASON_OUT_OF_ORDER_CLAMP: "QUALITY_UNKNOWN",
}

CONTAMINATION_CLASS_ORDER: Tuple[str, ...] = (
    "WARMUP",
    "PARTIAL_RECONNECT",
    "PARTIAL_STARTUP",
    "SHUTDOWN_PARTIAL",
    "STREAM_GAP",
    "QUALITY_UNKNOWN",
    "FLOW_INTEGRITY_PARTIAL",
    "CVD_RESET",
)
CONTAMINATION_CLASSES = frozenset(CONTAMINATION_CLASS_ORDER)

COHORT_CLEAN = "CLEAN"
COHORT_CONTAMINATED = "CONTAMINATED"
VALID_COHORTS = frozenset({COHORT_CLEAN, COHORT_CONTAMINATED})

CRITICAL_FLOW_WINDOWS: Tuple[str, ...] = ("1m", "5m", "15m")

# Motivos que não podem coexistir com status FULL (coerência conservadora).
_UNKNOWN_REASONS = frozenset(
    {
        REASON_QUALITY_UNKNOWN,
        REASON_QUEUE_DROP,
        REASON_MISSING_TRADE_ID,
        REASON_INVALID_TRADE_ID,
        REASON_INCIDENT_UNRESOLVED,
    }
)
_PARTIAL_REASONS = frozenset(
    {
        REASON_WARMUP_INICIAL,
        REASON_WARMUP_RECONNECT,
        REASON_PARTIAL_RECONNECT,
        REASON_PARTIAL_STARTUP,
        REASON_SHUTDOWN_PARTIAL,
        REASON_STREAM_GAP,
        REASON_FLOW_INTEGRITY_PARTIAL,
    }
)
# Motivos informativos que podem coexistir com FULL (mas tornam inelegível).
_INFORMATIONAL_FULL_REASONS = frozenset({REASON_CVD_RESET, REASON_OUT_OF_ORDER_CLAMP})


def canonical_reasons(reasons: Iterable[Any]) -> Tuple[str, ...]:
    """Ordena motivos na ordem canônica, removendo duplicatas e None."""
    unique = {str(r) for r in reasons if isinstance(r, str) and r}
    return tuple(
        sorted(unique, key=lambda r: (_REASON_INDEX.get(r, len(REASON_ORDER)), r))
    )


# Alias explícito do desenho.
canonical_sort_reasons = canonical_reasons


def max_status(statuses: Iterable[str]) -> str:
    """Retorna o status mais restritivo (UNKNOWN > PARTIAL > WARMUP > FULL)."""
    best = STATUS_FULL
    for status in statuses:
        if status not in VALID_STATUSES:
            status = STATUS_UNKNOWN
        if _STATUS_RANK[status] > _STATUS_RANK[best]:
            best = status
    return best


def contamination_class_for(reasons: Iterable[str]) -> Tuple[str, ...]:
    classes = {
        _CONTAMINATION_FROM_REASON.get(str(reason), "QUALITY_UNKNOWN")
        for reason in reasons
        if reason
    }
    return tuple(
        sorted(
            classes,
            key=lambda c: (
                CONTAMINATION_CLASS_ORDER.index(c)
                if c in CONTAMINATION_CLASS_ORDER
                else len(CONTAMINATION_CLASS_ORDER),
                c,
            ),
        )
    )


def derive_quality_cohort(
    *,
    status: str,
    quality_known: bool,
    decision_eligible: bool,
    reasons: Sequence[str],
    contamination_class: Sequence[str],
) -> str:
    if (
        quality_known
        and decision_eligible
        and status == STATUS_FULL
        and not reasons
        and not contamination_class
    ):
        return COHORT_CLEAN
    return COHORT_CONTAMINATED


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _as_optional_int(value: Any) -> Optional[int]:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    return None


def _as_dict(value: Any) -> Optional[Dict[str, Any]]:
    return dict(value) if isinstance(value, Mapping) else None


def _freeze_nested(value: Any) -> Any:
    """Cópia defensiva JSON-safe sem compartilhar referências mutáveis."""
    if isinstance(value, Mapping):
        return {str(k): _freeze_nested(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_freeze_nested(v) for v in value]
    return value


def _normalize_coverage(payload: Any) -> Dict[str, Any]:
    raw = _as_dict(payload) or {}
    coverage: Dict[str, Any] = {}
    for key in (
        "observed_trade_count",
        "observed_agg_id_count",
        "expected_trade_count",
    ):
        coverage[key] = _as_optional_int(raw.get(key))
    for key in ("first_trade_id", "last_trade_id", "first_trade_ts", "last_trade_ts"):
        value = raw.get(key)
        if _is_int(value):
            coverage[key] = value
        elif isinstance(value, str) and value.isdigit():
            coverage[key] = int(value)
        else:
            coverage[key] = None
    ratio = raw.get("coverage_ratio")
    if isinstance(ratio, (int, float)) and not isinstance(ratio, bool):
        coverage["coverage_ratio"] = float(ratio)
    else:
        coverage["coverage_ratio"] = None
    basis = raw.get("coverage_basis")
    coverage["coverage_basis"] = (
        basis if basis in ("unknown", "ids", "exchange_snapshot") else "unknown"
    )
    if "coverage_ratio_is_estimate" in raw:
        coverage["coverage_ratio_is_estimate"] = bool(
            raw.get("coverage_ratio_is_estimate")
        )
    obs_vol = raw.get("observed_volume")
    if isinstance(obs_vol, (int, float)) and not isinstance(obs_vol, bool):
        coverage["observed_volume"] = float(obs_vol)
    return coverage


def _segment_epoch(segment_id: Optional[str]) -> Optional[int]:
    if not isinstance(segment_id, str) or not segment_id:
        return None
    parts = segment_id.split(":")
    if len(parts) < 4:
        return None
    epoch_part = parts[-2]
    start_part = parts[-1]
    if not epoch_part.startswith("e") or len(epoch_part) != 7:
        return None
    if not epoch_part[1:].isdigit() or not start_part.isdigit():
        return None
    return int(epoch_part[1:])


def flow_integrity_all_full(
    checkpoint: Optional[Mapping[str, Any]],
    critical_flow_windows: Sequence[str] = CRITICAL_FLOW_WINDOWS,
) -> bool:
    if not isinstance(checkpoint, Mapping):
        return False
    integrity = checkpoint.get("flow_window_integrity")
    if not isinstance(integrity, Mapping):
        return False
    for window in critical_flow_windows:
        node = integrity.get(window)
        if not isinstance(node, Mapping) or node.get("status") != STATUS_FULL:
            return False
    return True


def compute_decision_eligible(
    *,
    quality_known: bool,
    status: str,
    quality_reasons: Sequence[str],
    gap: Optional[Mapping[str, Any]],
    warmup: Optional[Mapping[str, Any]],
    partial: Optional[Mapping[str, Any]],
    connection_epoch: Optional[int],
    segment_id: Optional[str],
    window_uid: Optional[str],
    window_start_ms: Optional[int],
    window_end_ms: Optional[int],
    closed_at_ms: Optional[int],
    flow_checkpoint: Optional[Mapping[str, Any]],
    open_incident_ids: Sequence[str] = (),
    critical_flow_windows: Sequence[str] = CRITICAL_FLOW_WINDOWS,
    no_gap: bool = False,
    require_continuous_total_cvd: bool = False,
) -> bool:
    """Predicado único de elegibilidade para decisão (01_CONTRATO §4)."""
    if quality_known is not True:
        return False
    if status != STATUS_FULL:
        return False
    if tuple(quality_reasons):
        return False
    if gap is not None or warmup is not None or partial is not None:
        return False
    if connection_epoch is None or not _is_int(connection_epoch) or connection_epoch < 0:
        return False
    if not isinstance(segment_id, str) or not segment_id:
        return False
    if _segment_epoch(segment_id) != connection_epoch:
        return False
    if not isinstance(window_uid, str) or not window_uid:
        return False
    if window_start_ms is None or window_end_ms is None or closed_at_ms is None:
        return False
    if not (
        _is_int(window_start_ms)
        and _is_int(window_end_ms)
        and _is_int(closed_at_ms)
    ):
        return False
    if window_end_ms <= window_start_ms:
        return False
    if window_uid != f"{segment_id}:w{window_end_ms}":
        return False
    if closed_at_ms != window_end_ms:
        return False
    if not isinstance(flow_checkpoint, Mapping):
        return False
    if _as_optional_int(flow_checkpoint.get("checkpoint_ms")) != window_end_ms:
        return False
    if flow_checkpoint.get("cvd_segment_crosses_gap") is not False:
        return False
    if require_continuous_total_cvd and (
        flow_checkpoint.get("cvd_total_crosses_gap") is not False
    ):
        return False
    if flow_checkpoint.get("cvd_reset_in_segment") is not False:
        return False
    integrity = flow_checkpoint.get("flow_window_integrity")
    if not isinstance(integrity, Mapping):
        return False
    for window in critical_flow_windows:
        node = integrity.get(window)
        if not isinstance(node, Mapping) or node.get("status") != STATUS_FULL:
            return False
    if tuple(open_incident_ids):
        return False
    return True


def is_decision_eligible(
    quality: Any,
    critical_flow_windows: Sequence[str] = CRITICAL_FLOW_WINDOWS,
    *,
    require_continuous_total_cvd: bool = False,
) -> bool:
    """Implementação pública única do predicado de elegibilidade.

    Aceita ``ContinuityQuality`` ou mapping serializado; fail-closed para
    qualquer outro tipo. O predicado é sempre recalculado com
    ``critical_flow_windows``; nunca confia em ``decision_eligible`` declarado
    no mapping.
    """
    if isinstance(quality, ContinuityQuality):
        return bool(quality.decision_eligible) and compute_decision_eligible(
            quality_known=quality.quality_known,
            status=quality.status,
            quality_reasons=quality.quality_reasons,
            gap=quality.gap,
            warmup=quality.warmup,
            partial=quality.partial,
            connection_epoch=quality.connection_epoch,
            segment_id=quality.segment_id,
            window_uid=quality.window_uid,
            window_start_ms=quality.window_start_ms,
            window_end_ms=quality.window_end_ms,
            closed_at_ms=quality.closed_at_ms,
            flow_checkpoint=quality.flow_checkpoint,
            open_incident_ids=quality.open_incident_ids,
            critical_flow_windows=critical_flow_windows,
            no_gap=quality.no_gap,
            require_continuous_total_cvd=require_continuous_total_cvd,
        )
    if isinstance(quality, Mapping):
        try:
            built = ContinuityQuality.from_dict(
                quality,
                critical_flow_windows=critical_flow_windows,
            )
        except Exception:
            return False
        if not built.decision_eligible:
            return False
        return compute_decision_eligible(
            quality_known=built.quality_known,
            status=built.status,
            quality_reasons=built.quality_reasons,
            gap=built.gap,
            warmup=built.warmup,
            partial=built.partial,
            connection_epoch=built.connection_epoch,
            segment_id=built.segment_id,
            window_uid=built.window_uid,
            window_start_ms=built.window_start_ms,
            window_end_ms=built.window_end_ms,
            closed_at_ms=built.closed_at_ms,
            flow_checkpoint=built.flow_checkpoint,
            open_incident_ids=built.open_incident_ids,
            critical_flow_windows=critical_flow_windows,
            no_gap=built.no_gap,
            require_continuous_total_cvd=require_continuous_total_cvd,
        )
    return False


@dataclass(frozen=True)
class ContinuityQuality:
    """Carimbo imutável de continuidade/qualidade de uma janela."""

    schema_version: int
    connection_epoch: int
    segment_id: Optional[str]
    window_uid: Optional[str]
    window_start_ms: Optional[int]
    window_end_ms: Optional[int]
    closed_at_ms: Optional[int]
    status: str
    quality_known: bool
    quality_reasons: Tuple[str, ...]
    decision_eligible: bool
    warmup: Optional[Dict[str, Any]]
    partial: Optional[Dict[str, Any]]
    gap: Optional[Dict[str, Any]]
    coverage: Dict[str, Any]
    flow_checkpoint: Optional[Dict[str, Any]]
    quality_cohort: str
    contamination_class: Tuple[str, ...]
    source: str = "fut_agg"
    raw_continuity_json: Optional[Any] = None
    no_gap: bool = False
    open_incident_ids: Tuple[str, ...] = ()
    quality_unknown_reason: Optional[str] = None
    raw_reasons: Optional[Tuple[str, ...]] = None

    # ------------------------------------------------------------------
    # Serialização
    # ------------------------------------------------------------------
    def to_dict(self) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "schema_version": int(self.schema_version),
            "connection_epoch": int(self.connection_epoch),
            "segment_id": self.segment_id,
            "window_uid": self.window_uid,
            "window_start_ms": self.window_start_ms,
            "window_end_ms": self.window_end_ms,
            "closed_at_ms": self.closed_at_ms,
            "status": self.status,
            "quality_known": bool(self.quality_known),
            "quality_reasons": list(self.quality_reasons),
            "decision_eligible": bool(self.decision_eligible),
            "warmup": _freeze_nested(self.warmup),
            "partial": _freeze_nested(self.partial),
            "gap": _freeze_nested(self.gap),
            "coverage": _freeze_nested(self.coverage),
            "flow_checkpoint": _freeze_nested(self.flow_checkpoint),
            "quality_cohort": self.quality_cohort,
            "contamination_class": list(self.contamination_class),
            "source": self.source,
            "no_gap": bool(self.no_gap),
            "open_incident_ids": list(self.open_incident_ids),
        }
        # Compatibilidade legada: nunca é a fonte de verdade.
        if not self.quality_known:
            payload["flow_data_quality"] = None
        else:
            payload["flow_data_quality"] = (
                "complete" if self.decision_eligible else "incomplete"
            )
        if self.quality_unknown_reason:
            payload["quality_unknown_reason"] = self.quality_unknown_reason
        if self.raw_reasons is not None:
            payload["raw_reasons"] = list(self.raw_reasons)
        if self.raw_continuity_json is not None:
            payload["raw_continuity_json"] = self.raw_continuity_json
        return payload

    def to_json_safe(self) -> Dict[str, Any]:
        from common.json_safe import sanitize_json_safe

        return sanitize_json_safe(self.to_dict())

    # ------------------------------------------------------------------
    # Construtores
    # ------------------------------------------------------------------
    @classmethod
    def build(
        cls,
        *,
        connection_epoch: int,
        segment_id: Optional[str],
        window_uid: Optional[str],
        window_start_ms: Optional[int],
        window_end_ms: Optional[int],
        closed_at_ms: Optional[int],
        status: str,
        quality_known: bool,
        quality_reasons: Iterable[str],
        warmup: Optional[Mapping[str, Any]] = None,
        partial: Optional[Mapping[str, Any]] = None,
        gap: Optional[Mapping[str, Any]] = None,
        coverage: Optional[Mapping[str, Any]] = None,
        flow_checkpoint: Optional[Mapping[str, Any]] = None,
        source: str = "fut_agg",
        raw_continuity_json: Any = None,
        no_gap: bool = False,
        open_incident_ids: Iterable[str] = (),
        critical_flow_windows: Sequence[str] = CRITICAL_FLOW_WINDOWS,
        raw_reasons: Optional[Sequence[str]] = None,
        quality_unknown_reason: Optional[str] = None,
    ) -> "ContinuityQuality":
        raw_input = list(quality_reasons) if quality_reasons is not None else []
        reasons = canonical_reasons(raw_input)
        unknown_reason: Optional[str] = quality_unknown_reason or None
        raw_list: Optional[Tuple[str, ...]] = (
            tuple(str(r) for r in raw_reasons) if raw_reasons is not None else None
        )
        if any(r not in KNOWN_REASONS for r in reasons):
            unknown_reason = "unknown_reason"
            if raw_list is None:
                raw_list = tuple(str(r) for r in raw_input)
            reasons = (REASON_QUALITY_UNKNOWN,)
            status = STATUS_UNKNOWN
            quality_known = False
        if status not in VALID_STATUSES:
            unknown_reason = unknown_reason or "unknown_status"
            reasons = (REASON_QUALITY_UNKNOWN,)
            status = STATUS_UNKNOWN
            quality_known = False

        if status == STATUS_UNKNOWN:
            quality_known = False
            reasons = canonical_reasons((*reasons, REASON_QUALITY_UNKNOWN))
        elif quality_known is not True:
            status = STATUS_UNKNOWN
            quality_known = False
            reasons = canonical_reasons((*reasons, REASON_QUALITY_UNKNOWN))
            unknown_reason = unknown_reason or "quality_unknown"

        gap_norm = _freeze_nested(_as_dict(gap))
        warmup_norm = _freeze_nested(_as_dict(warmup))
        partial_norm = _freeze_nested(_as_dict(partial))
        checkpoint_norm = _freeze_nested(_as_dict(flow_checkpoint))
        coverage_norm = _normalize_coverage(coverage)

        # Coerência conservadora: status FULL não pode coexistir com motivos
        # estruturais (falha fechada conforme 01_CONTRATO §2/§3.2/§5).
        if status == STATUS_FULL and reasons:
            if any(r in _UNKNOWN_REASONS for r in reasons):
                status = STATUS_UNKNOWN
                quality_known = False
                unknown_reason = unknown_reason or "quality_unknown_reason"
                reasons = canonical_reasons((*reasons, REASON_QUALITY_UNKNOWN))
            elif any(r in _PARTIAL_REASONS for r in reasons):
                status = STATUS_PARTIAL

        if status == STATUS_FULL and (
            gap_norm is not None or warmup_norm is not None or partial_norm is not None
        ):
            status = max_status(
                [
                    STATUS_WARMUP if warmup_norm is not None else STATUS_FULL,
                    STATUS_PARTIAL
                    if (partial_norm is not None or gap_norm is not None)
                    else STATUS_FULL,
                ]
            )
            if gap_norm is not None:
                reasons = canonical_reasons((*reasons, REASON_STREAM_GAP))
        if status == STATUS_WARMUP and warmup_norm is None:
            status = STATUS_UNKNOWN
            quality_known = False
            unknown_reason = unknown_reason or "warmup_missing"
            reasons = canonical_reasons((*reasons, REASON_QUALITY_UNKNOWN))
        if (
            status == STATUS_PARTIAL
            and partial_norm is None
            and gap_norm is None
            and REASON_FLOW_INTEGRITY_PARTIAL not in reasons
        ):
            status = STATUS_UNKNOWN
            quality_known = False
            unknown_reason = unknown_reason or "partial_missing"
            reasons = canonical_reasons((*reasons, REASON_QUALITY_UNKNOWN))
        if not quality_known and status != STATUS_UNKNOWN:
            status = STATUS_UNKNOWN
            reasons = canonical_reasons((*reasons, REASON_QUALITY_UNKNOWN))
        if status == STATUS_UNKNOWN and not reasons:
            reasons = (REASON_QUALITY_UNKNOWN,)

        incidents = tuple(sorted({str(i) for i in open_incident_ids if i}))
        epoch_valid = _is_int(connection_epoch) and connection_epoch >= 0
        try:
            epoch_int = int(connection_epoch) if epoch_valid else 0
        except (TypeError, ValueError):
            epoch_int = 0

        eligible = compute_decision_eligible(
            quality_known=quality_known,
            status=status,
            quality_reasons=reasons,
            gap=gap_norm,
            warmup=warmup_norm,
            partial=partial_norm,
            connection_epoch=connection_epoch,
            segment_id=segment_id,
            window_uid=window_uid,
            window_start_ms=window_start_ms,
            window_end_ms=window_end_ms,
            closed_at_ms=closed_at_ms,
            flow_checkpoint=checkpoint_norm,
            open_incident_ids=incidents,
            critical_flow_windows=critical_flow_windows,
            no_gap=no_gap,
        )
        contamination = contamination_class_for(reasons)
        cohort = derive_quality_cohort(
            status=status,
            quality_known=quality_known,
            decision_eligible=eligible,
            reasons=reasons,
            contamination_class=contamination,
        )
        return cls(
            schema_version=SCHEMA_VERSION,
            connection_epoch=epoch_int,
            segment_id=segment_id,
            window_uid=window_uid,
            window_start_ms=window_start_ms,
            window_end_ms=window_end_ms,
            closed_at_ms=closed_at_ms,
            status=status,
            quality_known=bool(quality_known),
            quality_reasons=reasons,
            decision_eligible=eligible,
            warmup=warmup_norm,
            partial=partial_norm,
            gap=gap_norm,
            coverage=coverage_norm,
            flow_checkpoint=checkpoint_norm,
            quality_cohort=cohort,
            contamination_class=contamination,
            source=str(source or "fut_agg"),
            raw_continuity_json=raw_continuity_json,
            no_gap=bool(no_gap),
            open_incident_ids=incidents,
            quality_unknown_reason=unknown_reason,
            raw_reasons=raw_list,
        )

    @classmethod
    def unknown(
        cls,
        *,
        context: Any = "",
        reason: Optional[str] = None,
        payload: Any = None,
        connection_epoch: int = 0,
        source: str = "fut_agg",
        raw_reasons: Optional[Sequence[Any]] = None,
    ) -> "ContinuityQuality":
        """Objeto UNKNOWN fail-closed; preserva payload bruto se fornecido."""
        raw: Any = None
        if payload is not None:
            if isinstance(payload, Mapping):
                raw = _freeze_nested(dict(payload))
            elif isinstance(payload, (list, tuple)):
                raw = _freeze_nested(list(payload))
            elif isinstance(payload, str):
                raw = payload
            else:
                try:
                    raw = json.dumps(payload, default=str, sort_keys=True)
                except Exception:
                    raw = str(payload)
        elif isinstance(context, Mapping):
            raw = _freeze_nested(dict(context))
        elif context is not None and not isinstance(context, str):
            raw = str(context)
        try:
            epoch = int(connection_epoch or 0)
        except (TypeError, ValueError):
            epoch = 0
        raw_reason_tuple: Optional[Tuple[str, ...]] = None
        if raw_reasons is not None:
            raw_reason_tuple = tuple(str(r) for r in raw_reasons)
        return cls(
            schema_version=SCHEMA_VERSION,
            connection_epoch=epoch,
            segment_id=None,
            window_uid=None,
            window_start_ms=None,
            window_end_ms=None,
            closed_at_ms=None,
            status=STATUS_UNKNOWN,
            quality_known=False,
            quality_reasons=(REASON_QUALITY_UNKNOWN,),
            decision_eligible=False,
            warmup=None,
            partial=None,
            gap=None,
            coverage=_normalize_coverage(None),
            flow_checkpoint=None,
            quality_cohort=COHORT_CONTAMINATED,
            contamination_class=("QUALITY_UNKNOWN",),
            source=str(source or "fut_agg"),
            raw_continuity_json=raw,
            no_gap=False,
            open_incident_ids=(),
            quality_unknown_reason=reason or "QUALITY_UNKNOWN",
            raw_reasons=raw_reason_tuple,
        )

    # ------------------------------------------------------------------
    # Desserialização fail-closed
    # ------------------------------------------------------------------
    @classmethod
    def from_dict(
        cls,
        payload: Any,
        *,
        context: Any = "",
        source: str = "fut_agg",
        critical_flow_windows: Sequence[str] = CRITICAL_FLOW_WINDOWS,
    ) -> "ContinuityQuality":
        """Reconstrói o contrato sem confiar em defaults otimistas.

        Nunca levanta exceção: qualquer falha retorna ``UNKNOWN`` com o
        payload original preservado em ``raw_continuity_json``.
        """
        try:
            if not isinstance(payload, Mapping) or not payload:
                return cls.unknown(
                    reason="missing_payload", payload=payload, source=source
                )
            schema_version = payload.get("schema_version")
            if not _is_int(schema_version) or schema_version != SCHEMA_VERSION:
                return cls.unknown(
                    reason="schema_version", payload=payload, source=source
                )

            status = payload.get("status")
            if status not in VALID_STATUSES:
                return cls.unknown(reason="status", payload=payload, source=source)

            if "quality_reasons" not in payload:
                return cls.unknown(
                    reason="quality_reasons_missing", payload=payload, source=source
                )
            raw_reasons = payload.get("quality_reasons")
            if not isinstance(raw_reasons, (list, tuple)):
                return cls.unknown(
                    reason="quality_reasons_type", payload=payload, source=source
                )
            if any(not isinstance(r, str) for r in raw_reasons):
                return cls.unknown(
                    reason="unknown_reason",
                    payload=payload,
                    source=source,
                    raw_reasons=[str(r) for r in raw_reasons],
                )
            if any(r not in KNOWN_REASONS for r in raw_reasons):
                return cls.unknown(
                    reason="unknown_reason",
                    payload=payload,
                    source=source,
                    raw_reasons=raw_reasons,
                )
            reasons = canonical_reasons(raw_reasons)

            quality_known = payload.get("quality_known")
            if not isinstance(quality_known, bool):
                return cls.unknown(
                    reason="quality_known_type", payload=payload, source=source
                )
            if status != STATUS_UNKNOWN and quality_known is not True:
                return cls.unknown(
                    reason="quality_known", payload=payload, source=source
                )

            if "decision_eligible" not in payload:
                return cls.unknown(
                    reason="decision_eligible_missing",
                    payload=payload,
                    source=source,
                )
            declared_eligible = payload.get("decision_eligible")
            if not isinstance(declared_eligible, bool):
                return cls.unknown(
                    reason="decision_eligible_type",
                    payload=payload,
                    source=source,
                )

            epoch = payload.get("connection_epoch")
            if epoch is not None and (not _is_int(epoch) or epoch < 0):
                return cls.unknown(
                    reason="connection_epoch", payload=payload, source=source
                )
            if status != STATUS_UNKNOWN and epoch is None:
                return cls.unknown(
                    reason="connection_epoch_missing", payload=payload, source=source
                )
            if epoch is None:
                epoch = 0

            segment_id = payload.get("segment_id")
            window_uid = payload.get("window_uid")
            start_ms = _as_optional_int(payload.get("window_start_ms"))
            end_ms = _as_optional_int(payload.get("window_end_ms"))
            closed_ms = _as_optional_int(payload.get("closed_at_ms"))

            if status != STATUS_UNKNOWN:
                if not isinstance(segment_id, str) or not segment_id:
                    return cls.unknown(
                        reason="segment_id", payload=payload, source=source
                    )
                if not isinstance(window_uid, str) or not window_uid:
                    return cls.unknown(
                        reason="window_uid", payload=payload, source=source
                    )
                if _segment_epoch(segment_id) != epoch:
                    return cls.unknown(
                        reason="epoch_mismatch", payload=payload, source=source
                    )
                if not window_uid.startswith(f"{segment_id}:"):
                    return cls.unknown(
                        reason="window_uid_mismatch", payload=payload, source=source
                    )
                if (
                    start_ms is None
                    or end_ms is None
                    or closed_ms is None
                    or end_ms <= start_ms
                ):
                    return cls.unknown(
                        reason="window_time", payload=payload, source=source
                    )
                if window_uid != f"{segment_id}:w{end_ms}":
                    return cls.unknown(
                        reason="window_uid_formula", payload=payload, source=source
                    )
            else:
                # UNKNOWN tolera metadados ausentes/inválidos, mas nunca
                # promove elegibilidade.
                if isinstance(segment_id, str) and _segment_epoch(segment_id) is not None:
                    if _segment_epoch(segment_id) != epoch:
                        return cls.unknown(
                            reason="epoch_mismatch",
                            payload=payload,
                            source=source,
                        )
                segment_id = segment_id if isinstance(segment_id, str) else None
                window_uid = window_uid if isinstance(window_uid, str) else None

            gap_present = "gap" in payload
            gap = _as_dict(payload.get("gap"))
            warmup = _as_dict(payload.get("warmup"))
            partial = _as_dict(payload.get("partial"))
            no_gap = payload.get("no_gap") is True

            # Regra 7: ausência de gap não prova ausência de lacuna.
            if status in (STATUS_PARTIAL, STATUS_UNKNOWN) and not gap_present:
                return cls.unknown(
                    reason="gap_missing", payload=payload, source=source
                )
            if status == STATUS_FULL:
                if gap is not None:
                    return cls.unknown(
                        reason="full_with_gap", payload=payload, source=source
                    )
                if not gap_present and not no_gap:
                    return cls.unknown(
                        reason="gap_missing", payload=payload, source=source
                    )
                if warmup is not None or partial is not None:
                    return cls.unknown(
                        reason="full_with_degradation",
                        payload=payload,
                        source=source,
                    )
            if status == STATUS_WARMUP and gap is not None:
                return cls.unknown(
                    reason="warmup_with_gap", payload=payload, source=source
                )

            checkpoint = _as_dict(payload.get("flow_checkpoint"))
            decision_window = status == STATUS_FULL or declared_eligible
            if decision_window:
                if checkpoint is None:
                    return cls.unknown(
                        reason="flow_checkpoint", payload=payload, source=source
                    )
                if _as_optional_int(checkpoint.get("checkpoint_ms")) != end_ms:
                    return cls.unknown(
                        reason="flow_checkpoint_ms",
                        payload=payload,
                        source=source,
                    )
                if checkpoint.get("cvd_segment_crosses_gap") is not False:
                    return cls.unknown(
                        reason="cvd_segment_crosses_gap",
                        payload=payload,
                        source=source,
                    )
                if checkpoint.get("cvd_reset_in_segment") is not False:
                    return cls.unknown(
                        reason="cvd_reset_in_segment",
                        payload=payload,
                        source=source,
                    )
                if not flow_integrity_all_full(checkpoint, critical_flow_windows):
                    return cls.unknown(
                        reason="flow_integrity", payload=payload, source=source
                    )

            if status == STATUS_WARMUP and warmup is None:
                return cls.unknown(
                    reason="warmup_missing", payload=payload, source=source
                )
            if (
                status == STATUS_PARTIAL
                and partial is None
                and gap is None
                and REASON_FLOW_INTEGRITY_PARTIAL not in reasons
            ):
                return cls.unknown(
                    reason="partial_missing", payload=payload, source=source
                )

            coverage = _normalize_coverage(payload.get("coverage"))
            incidents = payload.get("open_incident_ids") or ()
            if not isinstance(incidents, (list, tuple)):
                return cls.unknown(
                    reason="open_incident_ids", payload=payload, source=source
                )
            incidents = tuple(str(i) for i in incidents if i)
            raw_unknown_reason = payload.get("quality_unknown_reason")
            unknown_reason_payload = (
                raw_unknown_reason
                if isinstance(raw_unknown_reason, str) and raw_unknown_reason
                else None
            )

            built = cls.build(
                connection_epoch=epoch,
                segment_id=segment_id,
                window_uid=window_uid,
                window_start_ms=start_ms,
                window_end_ms=end_ms,
                closed_at_ms=closed_ms,
                status=status,
                quality_known=quality_known,
                quality_reasons=reasons,
                warmup=warmup,
                partial=partial,
                gap=gap,
                coverage=coverage,
                flow_checkpoint=checkpoint,
                source=str(payload.get("source") or source),
                raw_continuity_json=None,
                no_gap=no_gap,
                open_incident_ids=incidents,
                critical_flow_windows=critical_flow_windows,
                quality_unknown_reason=unknown_reason_payload,
            )
            if declared_eligible and not built.decision_eligible:
                return cls.unknown(
                    reason="eligibility_inconsistent",
                    payload=payload,
                    source=source,
                )
            if not declared_eligible and built.decision_eligible:
                contamination = contamination_class_for(
                    (*built.quality_reasons, REASON_QUALITY_UNKNOWN)
                )
                built = replace(
                    built,
                    decision_eligible=False,
                    quality_cohort=COHORT_CONTAMINATED,
                    contamination_class=contamination,
                )
            if built.status == STATUS_UNKNOWN and built.raw_continuity_json is None:
                if status == STATUS_UNKNOWN:
                    built = replace(
                        built, raw_continuity_json=_freeze_nested(dict(payload))
                    )
            return built
        except Exception:
            return cls.unknown(
                reason="parse_exception", payload=payload, source=source
            )

    # ------------------------------------------------------------------
    # Conveniências
    # ------------------------------------------------------------------
    @property
    def is_clean(self) -> bool:
        return self.quality_cohort == COHORT_CLEAN and self.decision_eligible

    def with_quality_cohort(self, cohort: str) -> "ContinuityQuality":
        if cohort not in VALID_COHORTS:
            cohort = COHORT_CONTAMINATED
        return replace(self, quality_cohort=cohort)

    def gate_payload(self) -> Dict[str, Any]:
        """Subconjunto estável usado em sinais/paper/ledger."""
        return {
            "schema_version": self.schema_version,
            "connection_epoch": self.connection_epoch,
            "segment_id": self.segment_id,
            "window_uid": self.window_uid,
            "status": self.status,
            "quality_known": self.quality_known,
            "quality_reasons": list(self.quality_reasons),
            "decision_eligible": self.decision_eligible,
            "quality_cohort": self.quality_cohort,
            "contamination_class": list(self.contamination_class),
        }


def stamp_window_quality(
    *,
    connection_epoch: int,
    segment_id: Optional[str],
    window_uid: Optional[str],
    window_start_ms: Optional[int],
    window_end_ms: Optional[int],
    closed_at_ms: Optional[int],
    status: str,
    quality_known: bool,
    quality_reasons: Iterable[str],
    warmup: Optional[Mapping[str, Any]] = None,
    partial: Optional[Mapping[str, Any]] = None,
    gap: Optional[Mapping[str, Any]] = None,
    coverage: Optional[Mapping[str, Any]] = None,
    flow_checkpoint: Optional[Mapping[str, Any]] = None,
    source: str = "fut_agg",
    no_gap: bool = False,
    open_incident_ids: Iterable[str] = (),
    critical_flow_windows: Sequence[str] = CRITICAL_FLOW_WINDOWS,
    quality_unknown_reason: Optional[str] = None,
    raw_reasons: Optional[Sequence[str]] = None,
) -> ContinuityQuality:
    """Função pura de carimbo usada pelo tracker e por testes."""
    return ContinuityQuality.build(
        connection_epoch=connection_epoch,
        segment_id=segment_id,
        window_uid=window_uid,
        window_start_ms=window_start_ms,
        window_end_ms=window_end_ms,
        closed_at_ms=closed_at_ms,
        status=status,
        quality_known=quality_known,
        quality_reasons=quality_reasons,
        warmup=warmup,
        partial=partial,
        gap=gap,
        coverage=coverage,
        flow_checkpoint=flow_checkpoint,
        source=source,
        no_gap=no_gap,
        open_incident_ids=open_incident_ids,
        critical_flow_windows=critical_flow_windows,
        quality_unknown_reason=quality_unknown_reason,
        raw_reasons=raw_reasons,
    )


def legacy_unknown(window_id: Any, reason: str = "QUALITY_UNKNOWN") -> ContinuityQuality:
    """Carimbo fail-closed para dados antigos sem metadado de qualidade."""
    quality = ContinuityQuality.unknown(
        context=f"legacy_window:{window_id}",
        reason=reason or "QUALITY_UNKNOWN",
    )
    return replace(
        quality,
        raw_continuity_json={
            "legacy_window_id": window_id,
            "reason": reason or "QUALITY_UNKNOWN",
        },
    )
