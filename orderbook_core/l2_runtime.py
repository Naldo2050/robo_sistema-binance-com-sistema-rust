# orderbook_core/l2_runtime.py
# -*- coding: utf-8 -*-
"""
Fachada integrada de runtime L2: OrderBook + SyncManager + OFI/Microprice + Stream WS.

Fornece um ponto único de conexão para o pipeline principal e para o construtor
de payloads da IA, garantindo que:
- Nenhum indicador consuma dados de livro dessincronizado, obsoleto ou com
  profundidade não garantida.
- Valores ausentes ou inválidos sejam retornados como ``None`` (nunca ``0.0``
  artificial) acompanhados de motivo explícito de indisponibilidade.
- Static book imbalance, OFI L2 e Trade Flow Imbalance permaneçam claramente
  distintos.
"""

from __future__ import annotations

import copy
import logging
import math
import os
import time
import uuid
from collections import deque
from dataclasses import dataclass
from typing import Any, Deque, Dict, Optional, Sequence, Tuple

from .l2_contract import (
    annotate_l2_payload,
    is_l2_decision_eligible,
    segregate_l2_diagnostic,
)
from .l2_stream import BinanceFuturesL2Stream
from .l2_sync import (
    OrderBookSyncManager,
    ParsedDepthEvent,
    SyncState,
    resolve_exchange_timestamp,
)
from .microstructure import (
    DEFAULT_OFI_DEPTHS,
    DEFAULT_OFI_WINDOWS_SEC,
    L2MicrostructureTracker,
)
from .orderbook import OrderBook

logger = logging.getLogger(__name__)

L2_REPLAY_MODE_LIVE = "LIVE"
L2_REPLAY_MODE_FAITHFUL = "LIVE_REPLAY_FAITHFUL"
L2_REPLAY_MODE_RESEARCH_FINAL = "RESEARCH_FINAL"
# Orçamento experimental padrão (justificado pelo máximo de 2476 ms no soak de 2 h;
# não validado para produção).
DEFAULT_L2_MAX_DECISION_DELAY_MS = 3000
# A1: domínio de processo em runtime (impede aceitar monotonic_ns de outro processo/restart).
PROCESS_MONOTONIC_CLOCK_DOMAIN = f"{os.getpid()}:{uuid.uuid4().hex}"


def get_process_monotonic_clock_domain() -> str:
    """Retorna o domínio de relógio monotônico do processo corrente."""
    return PROCESS_MONOTONIC_CLOCK_DOMAIN


def _validate_decision_clock(
    window_detected_mono_ns: Any,
    window_detected_clock_domain: Any,
    mono_now: int,
) -> Tuple[Optional[int], Optional[str]]:
    """A1: valida relógio decisório monotônico e domínio de processo (fail-closed)."""
    if window_detected_mono_ns is None:
        return None, "L2_DECISION_CLOCK_REQUIRED"
    if (
        isinstance(window_detected_mono_ns, bool)
        or not isinstance(window_detected_mono_ns, int)
        or window_detected_mono_ns <= 0
    ):
        return None, "L2_DECISION_CLOCK_INVALID"
    if (
        not isinstance(window_detected_clock_domain, str)
        or not window_detected_clock_domain
        or window_detected_clock_domain != PROCESS_MONOTONIC_CLOCK_DOMAIN
    ):
        return None, "L2_DECISION_CLOCK_DOMAIN_MISMATCH"
    if window_detected_mono_ns > mono_now:
        return None, "L2_DECISION_CLOCK_FUTURE"
    return (mono_now - window_detected_mono_ns) // 1_000_000, None


def _default_max_decision_delay_ms() -> int:
    try:
        import config as _cfg

        return max(0, int(getattr(_cfg, "L2_MAX_DECISION_DELAY_MS", DEFAULT_L2_MAX_DECISION_DELAY_MS)))
    except Exception:
        return DEFAULT_L2_MAX_DECISION_DELAY_MS


def build_window_invalidated_l2_payload(
    symbol: str,
    *,
    close_ms: Optional[int] = None,
    window_uid: Optional[str] = None,
    sync_epoch: Optional[int] = None,
    invalidation_rev: Optional[int] = None,
    decision_delay_ms: Optional[int] = None,
    reason: str = "L2_WINDOW_INVALIDATED",
    replay_mode: str = L2_REPLAY_MODE_LIVE,
) -> Dict[str, Any]:
    """Envelope fail-closed para janela L2 invalidada antes da promoção/publicação (F-7)."""
    payload = build_unavailable_l2_payload(
        symbol,
        now_ms=close_ms,
        reason=reason,
        enabled=True,
        sync_state="RESYNCING",
    )
    payload.update(
        {
            "window_uid": window_uid,
            "close_ms": int(close_ms) if close_ms is not None else None,
            "sync_epoch": sync_epoch,
            "invalidation_rev": invalidation_rev,
            "decision_delay_ms": decision_delay_ms,
            "consumption_delay_ms": decision_delay_ms,
            "replay_mode": replay_mode,
            "research_only": replay_mode == L2_REPLAY_MODE_RESEARCH_FINAL,
            "faithful_live_replay": False,
        }
    )
    return annotate_l2_payload(payload) or payload


def scrub_l2_from_window_containers(
    *,
    signal: Optional[Dict[str, Any]] = None,
    signals: Optional[Sequence[Dict[str, Any]]] = None,
    institutional_event: Optional[Dict[str, Any]] = None,
    flow_metrics: Optional[Dict[str, Any]] = None,
    macro_context: Optional[Dict[str, Any]] = None,
    features: Optional[Dict[str, Any]] = None,
    final_features: Optional[Dict[str, Any]] = None,
    enriched_features: Optional[Dict[str, Any]] = None,
    features_meta: Optional[Dict[str, Any]] = None,
    invalidated_payload: Optional[Dict[str, Any]] = None,
) -> None:
    """Remove qualquer métrica L2 elegível previamente propagada em todos os destinos da janela (F-7 / A2)."""
    inv_diag = (
        segregate_l2_diagnostic(invalidated_payload)
        if isinstance(invalidated_payload, dict)
        else None
    )
    reason = (
        str(invalidated_payload.get("unavailable_reason") or "L2_WINDOW_INVALIDATED")
        if isinstance(invalidated_payload, dict)
        else "L2_WINDOW_INVALIDATED"
    )
    if isinstance(flow_metrics, dict):
        flow_metrics.pop("l2_microstructure", None)
        if "l2_ofi_normalized" in flow_metrics:
            flow_metrics["l2_ofi_normalized"] = None
        abs_blk = flow_metrics.get("absorption_analysis")
        if isinstance(abs_blk, dict):
            cur_abs = abs_blk.get("current_absorption")
            if isinstance(cur_abs, dict):
                cur_abs.pop("l2_defense_score", None)
                if cur_abs.get("l2_evidence_used") is True:
                    cur_abs["l2_evidence_used"] = False
                    cur_abs["l2_evidence_status"] = reason
    if isinstance(macro_context, dict):
        macro_context.pop("l2_microstructure", None)
    for feat_dict in (features, final_features, enriched_features):
        if isinstance(feat_dict, dict):
            feat_dict.pop("l2_microstructure", None)
    if isinstance(features_meta, dict):
        features_meta.update(
            {
                "l2_fresh_for_decision": False,
                "l2_decision_eligible": False,
                "l2_unavailable_reason": reason,
                "l2_eligibility_reason": reason,
                "l2_classification": (
                    inv_diag.get("classification") if isinstance(inv_diag, dict) else "EXPERIMENTAL_NON_ELIGIBLE"
                ),
            }
        )
        if isinstance(invalidated_payload, dict):
            if invalidated_payload.get("sync_epoch") is not None:
                features_meta["l2_sync_epoch"] = invalidated_payload.get("sync_epoch")
            if invalidated_payload.get("invalidation_rev") is not None:
                features_meta["l2_invalidation_rev"] = invalidated_payload.get("invalidation_rev")
            if invalidated_payload.get("decision_delay_ms") is not None:
                features_meta["l2_decision_delay_ms"] = invalidated_payload.get("decision_delay_ms")
    sig_targets = []
    if isinstance(signal, dict):
        sig_targets.append(signal)
    if signals is not None:
        for _s in signals:
            if isinstance(_s, dict) and _s is not signal:
                sig_targets.append(_s)
    if isinstance(institutional_event, dict) and institutional_event is not signal:
        sig_targets.append(institutional_event)
    for sig_obj in sig_targets:
        sig_obj.pop("l2_microstructure", None)
        sig_obj["l2_decision_eligible"] = False
        if isinstance(inv_diag, dict):
            sig_obj["l2_experimental"] = copy.deepcopy(inv_diag)
        ia_blk = sig_obj.get("institutional_analytics")
        if isinstance(ia_blk, dict):
            ia_blk.pop("microprice_dynamics", None)
        fluxo = sig_obj.get("fluxo_continuo")
        if isinstance(fluxo, dict):
            fluxo.pop("l2_microstructure", None)
            if "l2_ofi_normalized" in fluxo:
                fluxo["l2_ofi_normalized"] = None
            abs_s = fluxo.get("absorption_analysis")
            if isinstance(abs_s, dict):
                cur_abs_s = abs_s.get("current_absorption")
                if isinstance(cur_abs_s, dict):
                    cur_abs_s.pop("l2_defense_score", None)
                    if cur_abs_s.get("l2_evidence_used") is True:
                        cur_abs_s["l2_evidence_used"] = False
                        cur_abs_s["l2_evidence_status"] = reason


_FAITHFUL_REQUIRED_PROVENANCE_KEYS = (
    "source",
    "symbol",
    "sync_epoch",
    "invalidation_rev",
    "last_update_id",
    "timestamp_ms",
    "timestamp_source",
    "replay_mode",
    "decision_eligible",
    "research_only",
    "is_provisional",
    "is_finalized",
    "capability_continuous_l2",
)


def _reject_faithful_replay(
    reason: str,
    saved_event: Optional[Dict[str, Any]] = None,
    *,
    recorded_field: Optional[str] = None,
    recorded_payload: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    evt = saved_event if isinstance(saved_event, dict) else {}
    rec_copy = copy.deepcopy(recorded_payload) if isinstance(recorded_payload, dict) else None
    rec_elig = (
        bool(rec_copy.get("decision_eligible") is True)
        if isinstance(rec_copy, dict)
        else False
    )
    return {
        "replay_mode": L2_REPLAY_MODE_FAITHFUL,
        "replay_status": "REJECTED",
        "rejection_reason": reason,
        "event_id": evt.get("event_id"),
        "window_uid": evt.get("window_uid"),
        "symbol": evt.get("symbol") or (rec_copy.get("symbol") if isinstance(rec_copy, dict) else None),
        "epoch_ms": evt.get("epoch_ms"),
        "recorded_field": recorded_field,
        "recorded_decision_eligible": rec_elig,
        "live_decision_eligible": False,
        "decision_eligible": False,
        "recorded_payload": rec_copy,
    }


def replay_l2_decision_faithful(saved_event: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """F-10 / A3: replay offline fiel de um evento realmente persistido.

    Regras:
    - Preserva ``recorded_payload`` exatamente como foi persistido (nunca força
      ``research_only=False``, ``faithful_live_replay=True`` ou
      ``capability_continuous_l2=True``).
    - Rejeita ``RESEARCH_FINAL``, ``research_only=True``, modo diferente de
      ``LIVE``, proveniência obrigatória ausente ou contrato inválido.
    - Separa ``recorded_decision_eligible`` (fato histórico preservado) de
      ``live_decision_eligible`` (sempre ``False`` no replay offline).
    """
    if not isinstance(saved_event, dict):
        return _reject_faithful_replay("L2_LIVE_EVENT_INVALID")

    if isinstance(saved_event.get("l2_microstructure"), dict):
        recorded_field = "l2_microstructure"
        live_payload = saved_event["l2_microstructure"]
    elif isinstance(saved_event.get("l2_experimental"), dict):
        recorded_field = "l2_experimental"
        live_payload = saved_event["l2_experimental"]
    else:
        return _reject_faithful_replay("L2_LIVE_PAYLOAD_MISSING", saved_event)

    # Rejeita RESEARCH_FINAL / research_only antes de qualquer validação adicional
    if (
        live_payload.get("research_only") is True
        or live_payload.get("replay_mode") == L2_REPLAY_MODE_RESEARCH_FINAL
        or live_payload.get("classification") == L2_REPLAY_MODE_RESEARCH_FINAL
    ):
        return _reject_faithful_replay(
            "L2_REPLAY_REJECTED_RESEARCH_FINAL",
            saved_event,
            recorded_field=recorded_field,
            recorded_payload=live_payload,
        )

    # Exige modo LIVE registrado no evento persistido
    if live_payload.get("replay_mode") != L2_REPLAY_MODE_LIVE:
        return _reject_faithful_replay(
            "L2_REPLAY_REJECTED_NON_LIVE_MODE",
            saved_event,
            recorded_field=recorded_field,
            recorded_payload=live_payload,
        )

    # Exige chaves obrigatórias de proveniência
    for req_key in _FAITHFUL_REQUIRED_PROVENANCE_KEYS:
        if req_key not in live_payload:
            return _reject_faithful_replay(
                "L2_REPLAY_REJECTED_MISSING_PROVENANCE",
                saved_event,
                recorded_field=recorded_field,
                recorded_payload=live_payload,
            )

    if live_payload.get("source") != "binance_futures_l2_ws":
        return _reject_faithful_replay(
            "L2_REPLAY_REJECTED_MISSING_PROVENANCE",
            saved_event,
            recorded_field=recorded_field,
            recorded_payload=live_payload,
        )
    if not isinstance(live_payload.get("symbol"), str) or not live_payload.get("symbol"):
        return _reject_faithful_replay(
            "L2_REPLAY_REJECTED_MISSING_PROVENANCE",
            saved_event,
            recorded_field=recorded_field,
            recorded_payload=live_payload,
        )

    # Valida tipos estritos de contrato
    for bool_key in (
        "decision_eligible",
        "research_only",
        "is_provisional",
        "is_finalized",
        "capability_continuous_l2",
    ):
        if not isinstance(live_payload.get(bool_key), bool):
            return _reject_faithful_replay(
                "L2_REPLAY_REJECTED_INVALID_CONTRACT",
                saved_event,
                recorded_field=recorded_field,
                recorded_payload=live_payload,
            )

    recorded_eligible = live_payload["decision_eligible"] is True
    if recorded_eligible:
        if live_payload.get("unavailable_reason") is not None:
            return _reject_faithful_replay(
                "L2_REPLAY_REJECTED_INVALID_CONTRACT",
                saved_event,
                recorded_field=recorded_field,
                recorded_payload=live_payload,
            )
        if live_payload.get("capability_continuous_l2") is not True:
            return _reject_faithful_replay(
                "L2_REPLAY_REJECTED_INVALID_CONTRACT",
                saved_event,
                recorded_field=recorded_field,
                recorded_payload=live_payload,
            )
        for int_key in ("sync_epoch", "invalidation_rev", "last_update_id", "timestamp_ms"):
            val = live_payload.get(int_key)
            if isinstance(val, bool) or not isinstance(val, int) or val < 0:
                return _reject_faithful_replay(
                    "L2_REPLAY_REJECTED_INVALID_CONTRACT",
                    saved_event,
                    recorded_field=recorded_field,
                    recorded_payload=live_payload,
                )
        if live_payload.get("timestamp_source") not in ("exchange_tx_time", "exchange_event_time"):
            return _reject_faithful_replay(
                "L2_REPLAY_REJECTED_INVALID_CONTRACT",
                saved_event,
                recorded_field=recorded_field,
                recorded_payload=live_payload,
            )
        dd_val = live_payload.get("decision_delay_ms")
        if isinstance(dd_val, bool) or not isinstance(dd_val, int) or dd_val < 0:
            return _reject_faithful_replay(
                "L2_REPLAY_REJECTED_INVALID_CONTRACT",
                saved_event,
                recorded_field=recorded_field,
                recorded_payload=live_payload,
            )
        if recorded_field != "l2_microstructure":
            return _reject_faithful_replay(
                "L2_REPLAY_REJECTED_INVALID_CONTRACT",
                saved_event,
                recorded_field=recorded_field,
                recorded_payload=live_payload,
            )

    recorded_copy = copy.deepcopy(live_payload)
    return {
        "replay_mode": L2_REPLAY_MODE_FAITHFUL,
        "replay_status": "OK",
        "rejection_reason": None,
        "event_id": saved_event.get("event_id"),
        "window_uid": saved_event.get("window_uid"),
        "symbol": saved_event.get("symbol") or recorded_copy.get("symbol"),
        "epoch_ms": saved_event.get("epoch_ms"),
        "recorded_field": recorded_field,
        "recorded_decision_eligible": recorded_eligible,
        "live_decision_eligible": False,
        "decision_eligible": False,
        "recorded_payload": recorded_copy,
    }

_DepthStateTuple = Tuple[int, bool, Optional[str]]
_WindowStateTuple = Tuple[int, float, bool, Optional[str], int, float, float, Optional[float], Optional[float]]


@dataclass(frozen=True, slots=True)
class L2StateSnapshot:
    """Estado compacto e imutável capturado a cada update L2 no relógio da exchange.

    Usa exclusivamente escalares e tuplas planas (zero dicts/MappingProxyType no
    caminho quente), minimizando CPU e memória. Os dicionários ``ofi_l2`` e
    ``depth_validity`` são reconstruídos apenas na leitura em
    ``get_metrics_payload()``.
    """

    exchange_ts_ms: int
    timestamp_source: str
    event_time_ms: Optional[int]
    transaction_time_ms: Optional[int]
    received_at_ms: int
    sync_epoch: int
    last_update_id: int
    top1_guaranteed: bool
    microprice: Optional[float]
    microprice_dev_usd: Optional[float]
    microprice_dev_bps: Optional[float]
    mid_price: Optional[float]
    microprice_unavailable_reason: Optional[str]
    static_book_imbalance: Optional[float]
    static_book_imbalance_levels: int
    static_book_imbalance_unavailable_reason: Optional[str]
    ofi_depth_states: Tuple[_DepthStateTuple, ...]
    ofi_win_states: Tuple[_WindowStateTuple, ...]
    guaranteed_bid_levels: int
    guaranteed_ask_levels: int
    visible_bid_levels: int
    visible_ask_levels: int
    bid_truncated: bool
    ask_truncated: bool


def _rebuild_ofi_l2_dict(state: L2StateSnapshot) -> Optional[Dict[str, Any]]:
    """Reconstrói ``ofi_l2`` compatível a partir das tuplas imutáveis de ``L2StateSnapshot``."""
    if not state.top1_guaranteed:
        return None
    ofi_by_depth: Dict[str, Dict[str, Any]] = {}
    depth_meta = {d: (ok, reason) for d, ok, reason in state.ofi_depth_states}
    for d, w, is_valid, reason, count, raw_s, w_s, norm_v, wnorm_v in state.ofi_win_states:
        d_key = f"top_{d}"
        node = ofi_by_depth.get(d_key)
        if node is None:
            d_ok, d_reason = depth_meta.get(d, (False, "NO_DATA"))
            node = {
                "levels": d,
                "is_depth_valid": d_ok,
                "unavailable_reason": d_reason,
                "windows": {},
                "window_status": {},
            }
            ofi_by_depth[d_key] = node
        w_key = f"{int(w)}s" if float(w).is_integer() else f"{w}s"
        if is_valid:
            node["windows"][w_key] = {
                "levels": d,
                "is_valid": True,
                "window_sec": w,
                "sample_count": count,
                "ofi_raw": raw_s,
                "ofi_weighted": w_s,
                "ofi_normalized": norm_v,
                "ofi_weighted_normalized": wnorm_v,
                "semantics": "rank_based_l2_queue_ofi",
                "attribution_note": "depth_queue_change_only_not_execution_confirmed",
            }
        else:
            node["windows"][w_key] = None
        node["window_status"][w_key] = {
            "is_valid": is_valid,
            "unavailable_reason": reason,
            "window_sec": w,
        }
    return ofi_by_depth or None


def _rebuild_depth_validity_dict(state: L2StateSnapshot) -> Dict[str, Any]:
    """Reconstrói resumo de ``depth_validity`` a partir dos escalares do estado histórico."""
    return {
        "guaranteed_bid_levels": state.guaranteed_bid_levels,
        "guaranteed_ask_levels": state.guaranteed_ask_levels,
        "guaranteed_min_levels": min(state.guaranteed_bid_levels, state.guaranteed_ask_levels),
        "visible_bid_levels": state.visible_bid_levels,
        "visible_ask_levels": state.visible_ask_levels,
        "sides": {
            "bid": {
                "guaranteed_levels": state.guaranteed_bid_levels,
                "visible_levels": state.visible_bid_levels,
                "truncated": state.bid_truncated,
            },
            "ask": {
                "guaranteed_levels": state.guaranteed_ask_levels,
                "visible_levels": state.visible_ask_levels,
                "truncated": state.ask_truncated,
            },
        },
        "source": "immutable_state_snapshot",
    }


def build_unavailable_l2_payload(
    symbol: str,
    *,
    now_ms: Optional[int] = None,
    reason: str = "L2_SNAPSHOT_ERROR",
    enabled: bool = True,
    sync_state: str = "ERROR",
) -> Dict[str, Any]:
    """Constrói payload explícito fail-closed para falha operacional (distinto de serviço desativado).

    Nota (N6): ``sync_state`` em envelope de runtime pode assumir ``"DISABLED"``
    (serviço desligado por configuração) ou ``"ERROR"`` (falha operacional ao
    obter snapshot), além dos estados de protocolo em ``SyncState``
    (``UNSYNCED``, ``BUFFERING``, ``SYNCING``, ``SYNCHRONIZED``, ``RESYNCING``,
    ``DISCONNECTED``). O enum de protocolo permanece inalterado por compatibilidade.
    """
    ref_ms = int(now_ms) if now_ms is not None else int(time.time() * 1000)
    sym = str(symbol or "UNKNOWN").upper()
    payload = {
        "symbol": sym,
        "source": "binance_futures_l2_ws",
        "enabled": bool(enabled),
        "l2_sync": {
            "state": str(sync_state),
            "symbol": sym,
            "is_synchronized": False,
            "is_book_valid": False,
            "age_ms": None,
            "last_error": reason,
        },
        "depth_validity": None,
        "is_synchronized": False,
        "fresh_for_decision": False,
        "unavailable_reason": reason,
        "microprice": None,
        "microprice_dev_usd": None,
        "microprice_dev_bps": None,
        "microprice_unavailable_reason": reason,
        "microprice_series": None,
        "microprice_series_unit": "usd_and_bps",
        "mid_price": None,
        "static_book_imbalance": None,
        "static_book_imbalance_levels": 10,
        "static_book_imbalance_unavailable_reason": reason,
        "ofi_l2": None,
        "timestamp_ms": None,
        "consumed_at_ms": ref_ms,
        "age_ms": None,
        "metric_type": "continuous_l2_microstructure",
    }
    return annotate_l2_payload(payload) or payload


def build_disabled_l2_payload(
    symbol: str,
    *,
    now_ms: Optional[int] = None,
    reason: str = "L2_SERVICE_DISABLED",
) -> Dict[str, Any]:
    """Constrói payload explícito fail-closed quando o serviço L2 está desabilitado."""
    return build_unavailable_l2_payload(
        symbol,
        now_ms=now_ms,
        reason=reason,
        enabled=False,
        sync_state="DISABLED",
    )


def extract_validated_l2_ofi(
    l2_payload: Optional[Dict[str, Any]],
    *,
    depth: int = 10,
    window: str = "5s",
    allow_experimental: bool = False,
) -> Optional[float]:
    """Extrai OFI L2 ponderado e normalizado de uma janela temporal explícita.

    Por padrão exige que o payload seja decisoriamente elegível pelo contrato
    L2 (capability ``CONTINUOUS_L2=True`` + sincronizado + fresco + sem motivo
    de indisponibilidade). Nunca substitui janela ausente/inválida por
    ``last_delta``.

    ``allow_experimental=True`` é reservado para diagnóstico explícito de
    coleta experimental e nunca deve ser usado em consumidores decisórios.
    """
    if not isinstance(l2_payload, dict):
        return None
    if allow_experimental:
        if l2_payload.get("enabled") is not True:
            return None
        if (
            l2_payload.get("is_synchronized") is not True
            or l2_payload.get("fresh_for_decision") is not True
            or l2_payload.get("unavailable_reason")
        ):
            return None
    elif not is_l2_decision_eligible(l2_payload):
        return None
    ofi_l2 = l2_payload.get("ofi_l2")
    if not isinstance(ofi_l2, dict):
        return None
    node = ofi_l2.get(f"top_{int(depth)}")
    if not isinstance(node, dict) or node.get("is_depth_valid") is False:
        return None
    wins = node.get("windows")
    if not isinstance(wins, dict):
        return None
    w_node = wins.get(window)
    if not isinstance(w_node, dict) or w_node.get("is_valid") is False:
        return None
    val = w_node.get("ofi_weighted_normalized")
    if val is None or isinstance(val, bool):
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


class L2MicrostructureService:
    """Serviço unificado de Order Book L2 contínuo e microestrutura."""

    def __init__(
        self,
        symbol: str = "BTCUSDT",
        *,
        max_depth: int = 1000,
        snapshot_limit: Optional[int] = None,
        update_speed: str = "100ms",
        ofi_depths: Sequence[int] = DEFAULT_OFI_DEPTHS,
        ofi_windows_sec: Sequence[float] = DEFAULT_OFI_WINDOWS_SEC,
        distance_weight_alpha: float = 0.5,
        max_staleness_ms: int = 5000,
        max_causal_age_ms: Optional[int] = None,
        max_decision_delay_ms: Optional[int] = None,
        max_state_history: int = 2000,
        min_depth_resync_cooldown_ms: int = 10_000,
        require_pu: bool = True,
    ) -> None:
        self.symbol = symbol.upper()
        self.ofi_depths: Tuple[int, ...] = tuple(sorted({max(1, int(d)) for d in ofi_depths}))
        self._requested_depths: Tuple[int, ...] = tuple(sorted({1, 10, *self.ofi_depths}))
        self.max_staleness_ms: int = max(100, int(max_staleness_ms))
        self.max_causal_age_ms: int = (
            max(100, int(max_causal_age_ms))
            if max_causal_age_ms is not None
            else self.max_staleness_ms
        )
        self.max_decision_delay_ms: int = (
            max(0, int(max_decision_delay_ms))
            if max_decision_delay_ms is not None
            else _default_max_decision_delay_ms()
        )
        self.max_state_history: int = max(1, int(max_state_history))
        eff_snap_limit = (
            int(snapshot_limit)
            if (snapshot_limit is not None and snapshot_limit > 0)
            else min(1000, max(100, int(max_depth)))
        )
        self.snapshot_limit = eff_snap_limit
        max_req_depth = max(self.ofi_depths) if self.ofi_depths else 20

        self._state_history: Deque[L2StateSnapshot] = deque(maxlen=self.max_state_history)
        self._state_history_epoch: Optional[int] = None
        # F-7: revisão monotônica incrementada em qualquer limpeza/invalidação do estado causal
        self._invalidation_rev: int = 0
        self._causal_state_invalid_reason: Optional[str] = None
        self._cache_invalidators: list = []

        self.orderbook = OrderBook(symbol=self.symbol, max_depth=max_depth)
        self.tracker = L2MicrostructureTracker(
            depths=self.ofi_depths,
            windows_sec=ofi_windows_sec,
            distance_weight_alpha=distance_weight_alpha,
        )
        self.sync_manager = OrderBookSyncManager(
            self.orderbook,
            require_pu=require_pu,
            max_staleness_ms=self.max_staleness_ms,
            callback_depth=max_req_depth,
            snapshot_limit=eff_snap_limit,
            target_guaranteed_depth=max_req_depth,
            min_depth_resync_cooldown_ms=min_depth_resync_cooldown_ms,
            on_synchronized_update=self._on_sync_update,
            on_resync_required=self._on_resync_required,
        )
        self.stream = BinanceFuturesL2Stream(
            symbol=self.symbol,
            orderbook=self.orderbook,
            sync_manager=self.sync_manager,
            update_speed=update_speed,
            snapshot_limit=eff_snap_limit,
        )

    @property
    def invalidation_rev(self) -> int:
        with self.sync_manager._lock:
            return self._invalidation_rev

    def get_guard_token(self) -> Tuple[int, int, bool]:
        """Retorna ``(sync_epoch, invalidation_rev, is_synchronized)`` sob lock (F-7)."""
        with self.sync_manager._lock:
            return (
                self.sync_manager._sync_epoch,
                self._invalidation_rev,
                self.sync_manager.is_synchronized,
            )

    def register_cache_invalidator(self, callback: Any) -> None:
        """Registra callback idempotente chamado sempre que o estado causal é limpo/invalidado."""
        if callable(callback) and callback not in self._cache_invalidators:
            self._cache_invalidators.append(callback)

    def _notify_cache_invalidators(self) -> None:
        for cb in list(self._cache_invalidators):
            try:
                cb()
            except Exception as exc:
                logger.debug("L2Service [%s] falha ao invalidar cache de janela: %s", self.symbol, exc)

    def _clear_state_history_locked(self, new_epoch: Optional[int] = None) -> None:
        self._state_history.clear()
        self._state_history_epoch = new_epoch
        self._invalidation_rev += 1
        self._causal_state_invalid_reason = None
        self._notify_cache_invalidators()

    def _invalidate_causal_state_locked(self, reason: str, current_epoch: int) -> None:
        """Invalida todo o estado causal retido e exige resync antes de nova elegibilidade (F-7 / F-8)."""
        self._state_history.clear()
        self._state_history_epoch = current_epoch
        self._invalidation_rev += 1
        self._causal_state_invalid_reason = reason
        self.tracker.mark_unsynchronized()
        self._notify_cache_invalidators()

    def _on_sync_update(
        self,
        prev_bids,
        prev_asks,
        curr_bids,
        curr_asks,
        event: ParsedDepthEvent,
    ) -> None:
        ex_ts, ts_source = resolve_exchange_timestamp(event)
        with self.sync_manager._lock:
            current_epoch = self.sync_manager._sync_epoch
            if self.sync_manager._state != SyncState.SYNCHRONIZED:
                return
            if event.sync_epoch is not None and event.sync_epoch != current_epoch:
                return
            if self._state_history_epoch is not None and self._state_history_epoch != current_epoch:
                self._clear_state_history_locked(current_epoch)
            elif self._state_history_epoch is None:
                self._state_history_epoch = current_epoch

            # F-8: validação primária ocorre em OrderBookSyncManager._apply_event_locked
            # antes de alterar o OrderBook. Se algum caller direto invocar _on_sync_update
            # sem timestamp válido, falha fechado e exige resync (não reabilita sozinho).
            if ex_ts is None or ts_source is None:
                self.sync_manager._invalid_timestamp_events_count += 1
                self._invalidate_causal_state_locked("L2_INVALID_EVENT_TIMESTAMP", current_epoch)
                self.sync_manager.trigger_resync("L2_INVALID_EVENT_TIMESTAMP")
                logger.warning(
                    "L2Service [%s] update u=%s sem T/E válido; exigindo resync",
                    self.symbol,
                    event.final_update_id,
                )
                return

            if self._causal_state_invalid_reason is not None:
                return

            with self.tracker._lock:
                upd_res = self.tracker.on_book_update(
                    prev_bids,
                    prev_asks,
                    curr_bids,
                    curr_asks,
                    event=event,
                    timestamp_ms=ex_ts,
                    is_synchronized=True,
                )
                ofi_depth_states, ofi_win_states = self.tracker.get_compact_ofi_state_locked(ex_ts)

            # Reaproveita guaranteed counts já computados por _apply_event_locked
            # (evita chamadas redundantes a is_valid() e get_guaranteed_depth_counts()).
            if event.curr_guaranteed_bid is not None and event.curr_guaranteed_ask is not None:
                g_bid = event.curr_guaranteed_bid
                g_ask = event.curr_guaranteed_ask
            else:
                g_bid, g_ask = self.orderbook.get_guaranteed_depth_counts()
            vis_bid = len(self.orderbook.bids)
            vis_ask = len(self.orderbook.asks)
            bid_trunc = bool(getattr(self.orderbook, "_bid_depth_truncated", False))
            ask_trunc = bool(getattr(self.orderbook, "_ask_depth_truncated", False))
            top1_ok = bool(self.orderbook.bids and self.orderbook.asks and g_bid >= 1 and g_ask >= 1)
            if top1_ok and g_bid >= 10 and g_ask >= 10:
                top10_ok, top10_reason = True, None
            else:
                top10_ok, top10_reason = self.orderbook.is_depth_guaranteed(10)
            static_imb = self.orderbook.get_imbalance(levels=10) if top10_ok else None

            mp = upd_res.get("microprice") if isinstance(upd_res, dict) else None
            mp_reason = upd_res.get("microprice_unavailable_reason") if isinstance(upd_res, dict) else None
            if not top1_ok:
                mp_val = None
                mp_dev_usd = None
                mp_dev_bps = None
                mid_val = None
                mp_reason = "TOP1_GUARANTEED_DEPTH_INSUFFICIENT"
                ofi_d_tuple: Tuple[_DepthStateTuple, ...] = ()
                ofi_w_tuple: Tuple[_WindowStateTuple, ...] = ()
            else:
                mp_val = mp.get("microprice") if isinstance(mp, dict) else None
                mp_dev_usd = mp.get("deviation_usd") if isinstance(mp, dict) else None
                mp_dev_bps = mp.get("deviation_bps") if isinstance(mp, dict) else None
                mid_val = mp.get("mid_price") if isinstance(mp, dict) else self.orderbook.get_mid_price()
                ofi_d_tuple = ofi_depth_states
                ofi_w_tuple = ofi_win_states

            state = L2StateSnapshot(
                exchange_ts_ms=ex_ts,
                timestamp_source=ts_source,
                event_time_ms=event.event_time_ms,
                transaction_time_ms=event.transaction_time_ms,
                received_at_ms=event.received_at_ms,
                sync_epoch=current_epoch,
                last_update_id=event.final_update_id,
                top1_guaranteed=top1_ok,
                microprice=mp_val,
                microprice_dev_usd=mp_dev_usd,
                microprice_dev_bps=mp_dev_bps,
                mid_price=mid_val,
                microprice_unavailable_reason=mp_reason,
                static_book_imbalance=static_imb if top1_ok else None,
                static_book_imbalance_levels=10,
                static_book_imbalance_unavailable_reason=(
                    None if (top1_ok and top10_ok) else (top10_reason if top1_ok else "TOP1_GUARANTEED_DEPTH_INSUFFICIENT")
                ),
                ofi_depth_states=ofi_d_tuple,
                ofi_win_states=ofi_w_tuple,
                guaranteed_bid_levels=g_bid,
                guaranteed_ask_levels=g_ask,
                visible_bid_levels=vis_bid,
                visible_ask_levels=vis_ask,
                bid_truncated=bid_trunc,
                ask_truncated=ask_trunc,
            )
            self._state_history.append(state)

    def _on_resync_required(self, reason: str) -> None:
        with self.sync_manager._lock:
            self._clear_state_history_locked(self.sync_manager._sync_epoch)
            self.tracker.mark_unsynchronized()
        logger.debug("L2Service [%s] microestrutura invalidada por resync: %s", self.symbol, reason)

    def apply_snapshot(
        self,
        snapshot: Dict[str, Any],
        *,
        snapshot_limit: Optional[int] = None,
    ) -> bool:
        with self.sync_manager._lock:
            prev_epoch = self.sync_manager._sync_epoch
            ok = self.sync_manager.apply_snapshot(
                snapshot,
                snapshot_limit=snapshot_limit if snapshot_limit is not None else self.snapshot_limit,
            )
            curr_epoch = self.sync_manager._sync_epoch
            if not ok or curr_epoch != prev_epoch or self._state_history_epoch != curr_epoch:
                self._clear_state_history_locked(curr_epoch)
            if not ok:
                self.tracker.mark_unsynchronized()
            return ok

    def on_depth_update(self, raw_event: Any, received_at_ms: Optional[int] = None) -> bool:
        with self.sync_manager._lock:
            accepted = self.sync_manager.on_depth_update(raw_event, received_at_ms=received_at_ms)
            if not self.sync_manager.is_synchronized:
                self._clear_state_history_locked(self.sync_manager._sync_epoch)
                self.tracker.mark_unsynchronized()
            return accepted

    def on_disconnect(self, reason: str = "disconnected") -> None:
        with self.sync_manager._lock:
            self.sync_manager.on_disconnect(reason)
            self._clear_state_history_locked(self.sync_manager._sync_epoch)
            self.tracker.mark_unsynchronized()

    def on_reconnect(self) -> None:
        with self.sync_manager._lock:
            self.sync_manager.on_reconnect()
            self._clear_state_history_locked(self.sync_manager._sync_epoch)
            self.tracker.mark_unsynchronized()

    def _build_fail_closed_payload(
        self,
        *,
        health: Any,
        depth_validity: Any,
        is_sync: bool,
        unavail_reason: str,
        ref_close_ms: Optional[int],
        wall_ms: int,
        current_epoch: int,
        timestamp_ms: Optional[int] = None,
        timestamp_source: Optional[str] = None,
        age_ms: Optional[int] = None,
        exchange_age_ms: Optional[int] = None,
        last_update_id: Optional[int] = None,
        series_status: str = "NO_CAUSAL_DATA",
        stale_reason: Optional[str] = None,
        local_stream_stale: bool = False,
        is_finalized: bool = False,
        is_provisional: bool = False,
        finalized_by_exchange_ts_ms: Optional[int] = None,
        decision_delay_ms: Optional[int] = None,
        max_decision_delay_ms: Optional[int] = None,
        decision_clock_domain: Optional[str] = None,
        replay_mode: str = L2_REPLAY_MODE_LIVE,
    ) -> Dict[str, Any]:
        payload = {
            "symbol": self.symbol,
            "source": "binance_futures_l2_ws",
            "enabled": True,
            "l2_sync": health.to_dict(),
            "depth_validity": depth_validity,
            "is_synchronized": is_sync,
            "fresh_for_decision": False,
            "unavailable_reason": unavail_reason,
            "stale_reason": stale_reason,
            "local_stream_stale": local_stream_stale,
            "is_finalized": is_finalized,
            "is_provisional": is_provisional,
            "finalized_by_exchange_ts_ms": finalized_by_exchange_ts_ms,
            "microprice": None,
            "microprice_dev_usd": None,
            "microprice_dev_bps": None,
            "microprice_unavailable_reason": unavail_reason,
            "microprice_series": None,
            "microprice_series_available": False,
            "microprice_series_status": series_status,
            "microprice_series_unit": "usd_and_bps",
            "mid_price": None,
            "static_book_imbalance": None,
            "static_book_imbalance_levels": 10,
            "static_book_imbalance_unavailable_reason": unavail_reason,
            "ofi_l2": None,
            "timestamp_ms": timestamp_ms,
            "timestamp_source": timestamp_source,
            "consumed_at_ms": ref_close_ms if ref_close_ms is not None else wall_ms,
            "decision_delay_ms": decision_delay_ms,
            "max_decision_delay_ms": max_decision_delay_ms,
            "decision_clock_domain": decision_clock_domain,
            "consumption_delay_ms": decision_delay_ms,
            "age_ms": age_ms,
            "exchange_age_ms": exchange_age_ms,
            "local_stream_age_ms": health.age_ms,
            "sync_epoch": current_epoch,
            "invalidation_rev": self._invalidation_rev,
            "last_update_id": last_update_id,
            "replay_mode": replay_mode,
            "research_only": replay_mode == L2_REPLAY_MODE_RESEARCH_FINAL,
            "faithful_live_replay": replay_mode == L2_REPLAY_MODE_FAITHFUL,
            "non_monotonic_t_count": self.sync_manager.non_monotonic_t_count,
            "non_monotonic_e_count": self.sync_manager.non_monotonic_e_count,
            "invalid_timestamp_events_count": self.sync_manager.invalid_timestamp_events_count,
            "metric_type": "continuous_l2_microstructure",
        }
        return annotate_l2_payload(payload) or payload

    def get_metrics_payload(
        self,
        now_ms: Optional[int] = None,
        *,
        local_now_ms: Optional[int] = None,
        local_now_mono_ns: Optional[int] = None,
        require_finalized: bool = False,
        window_detected_mono_ns: Optional[int] = None,
        window_detected_clock_domain: Optional[str] = None,
        max_decision_delay_ms: Optional[int] = None,
        replay_mode: str = L2_REPLAY_MODE_LIVE,
    ) -> Dict[str, Any]:
        """Snapshot consistente e causal para pipeline quantitativo e IA.

        Separação estrita de relógios (F-3 / F-9 / A1):
        - **Stream parado** (quando ``local_now_ms`` não é injetado): avaliado
          exclusivamente via ``time.monotonic_ns()`` (imune a saltos de wall clock).
        - **Causalidade e obsolescência da janela** (quando ``now_ms=close_ms`` é
          informado): avaliadas exclusivamente no relógio da exchange
          (``exchange_ts_ms <= close_ms`` e ``close_ms - exchange_ts_ms <= max_causal_age_ms``).
        - **Atraso de decisão** (F-9 / A1): em modo ``LIVE`` causal, exige
          ``window_detected_mono_ns`` e ``window_detected_clock_domain`` válidos
          do processo atual (nunca usa ``wall_ms - close_ms`` nem ``max(0, ...)``
          para timestamp futuro).
        - **Replay** (F-10): ``RESEARCH_FINAL`` é explicitamente marcado com
          ``research_only=True`` e ``faithful_live_replay=False``.
        """
        causal_mode = now_ms is not None
        ref_close_ms = int(now_ms) if causal_mode else None
        use_mono_for_stream = local_now_ms is None
        mono_now = int(local_now_mono_ns) if local_now_mono_ns is not None else time.monotonic_ns()
        wall_ms = int(local_now_ms) if local_now_ms is not None else int(time.time() * 1000)
        eff_max_delay_ms = (
            max(0, int(max_decision_delay_ms))
            if max_decision_delay_ms is not None
            else self.max_decision_delay_ms
        )
        require_decision_clock = bool(causal_mode and replay_mode == L2_REPLAY_MODE_LIVE)
        clock_domain_val = (
            window_detected_clock_domain
            if isinstance(window_detected_clock_domain, str)
            else None
        )
        if require_decision_clock or window_detected_mono_ns is not None or window_detected_clock_domain is not None:
            decision_delay_ms, clock_err = _validate_decision_clock(
                window_detected_mono_ns,
                window_detected_clock_domain,
                mono_now,
            )
        else:
            decision_delay_ms, clock_err = None, None

        with self.sync_manager._lock:
            current_epoch = self.sync_manager._sync_epoch
            if use_mono_for_stream:
                health = self.sync_manager.get_health(now_ms=None, now_mono_ns=mono_now)
                stream_stale = self.sync_manager.is_stale(now_ms=None, now_mono_ns=mono_now)
            else:
                health = self.sync_manager.get_health(now_ms=wall_ms)
                stream_stale = self.sync_manager.is_stale(now_ms=wall_ms)
            live_depth_validity = self.orderbook.get_depth_validity(requested_depths=self._requested_depths)
            is_sync = self.sync_manager.is_synchronized

            if self._state_history_epoch != current_epoch:
                self._clear_state_history_locked(current_epoch)

            if not is_sync:
                return self._build_fail_closed_payload(
                    health=health,
                    depth_validity=live_depth_validity,
                    is_sync=False,
                    unavail_reason=health.last_error
                    if health.last_error in (
                        "L2_NON_MONOTONIC_TX_TIME",
                        "L2_NON_MONOTONIC_EVENT_TIME",
                        "L2_INVALID_EVENT_TIMESTAMP",
                    )
                    else f"L2_STATE_{health.state}",
                    ref_close_ms=ref_close_ms,
                    wall_ms=wall_ms,
                    current_epoch=current_epoch,
                    timestamp_ms=health.last_event_time_ms,
                    age_ms=health.age_ms,
                    decision_delay_ms=decision_delay_ms,
                    max_decision_delay_ms=eff_max_delay_ms,
                    replay_mode=replay_mode,
                )

            if self._causal_state_invalid_reason is not None:
                return self._build_fail_closed_payload(
                    health=health,
                    depth_validity=live_depth_validity,
                    is_sync=True,
                    unavail_reason=self._causal_state_invalid_reason,
                    ref_close_ms=ref_close_ms,
                    wall_ms=wall_ms,
                    current_epoch=current_epoch,
                    timestamp_ms=health.last_event_time_ms,
                    age_ms=health.age_ms,
                    series_status="INVALID_TIMESTAMP",
                    decision_delay_ms=decision_delay_ms,
                    max_decision_delay_ms=eff_max_delay_ms,
                    replay_mode=replay_mode,
                )

            if stream_stale:
                return self._build_fail_closed_payload(
                    health=health,
                    depth_validity=live_depth_validity,
                    is_sync=True,
                    unavail_reason="L2_BOOK_STALE",
                    ref_close_ms=ref_close_ms,
                    wall_ms=wall_ms,
                    current_epoch=current_epoch,
                    timestamp_ms=health.last_event_time_ms,
                    age_ms=health.age_ms,
                    series_status="STREAM_STALE",
                    stale_reason="LOCAL_STREAM_STALE",
                    local_stream_stale=True,
                    decision_delay_ms=decision_delay_ms,
                    max_decision_delay_ms=eff_max_delay_ms,
                    replay_mode=replay_mode,
                )

            # A1: em modo LIVE causal, relógio decisório monotônico válido e domínio do
            # processo são obrigatórios (nunca devolve elegível com decision_delay_ms=None).
            if require_decision_clock and (clock_err is not None or decision_delay_ms is None):
                _clk_reason = clock_err or "L2_DECISION_CLOCK_REQUIRED"
                return self._build_fail_closed_payload(
                    health=health,
                    depth_validity=live_depth_validity,
                    is_sync=True,
                    unavail_reason=_clk_reason,
                    ref_close_ms=ref_close_ms,
                    wall_ms=wall_ms,
                    current_epoch=current_epoch,
                    timestamp_ms=health.last_event_time_ms,
                    age_ms=health.age_ms,
                    series_status=_clk_reason,
                    stale_reason=_clk_reason,
                    decision_delay_ms=None,
                    max_decision_delay_ms=eff_max_delay_ms,
                    decision_clock_domain=clock_domain_val,
                    replay_mode=replay_mode,
                )

            # F-9: leitura acima do orçamento monotônico de atraso decisório fica inelegível
            if (
                causal_mode
                and replay_mode == L2_REPLAY_MODE_LIVE
                and decision_delay_ms is not None
                and decision_delay_ms > eff_max_delay_ms
            ):
                return self._build_fail_closed_payload(
                    health=health,
                    depth_validity=live_depth_validity,
                    is_sync=True,
                    unavail_reason="L2_DECISION_DELAY_EXCEEDED",
                    ref_close_ms=ref_close_ms,
                    wall_ms=wall_ms,
                    current_epoch=current_epoch,
                    timestamp_ms=health.last_event_time_ms,
                    age_ms=health.age_ms,
                    series_status="DECISION_DELAY_EXCEEDED",
                    stale_reason="DECISION_DELAY_EXCEEDED",
                    decision_delay_ms=decision_delay_ms,
                    max_decision_delay_ms=eff_max_delay_ms,
                    decision_clock_domain=clock_domain_val,
                    replay_mode=replay_mode,
                )

            # Seleção do estado imutável no histórico da época corrente
            selected: Optional[L2StateSnapshot] = None
            finalized_by_ts: Optional[int] = None
            series_rev = []
            if causal_mode and ref_close_ms is not None:
                for st in reversed(self._state_history):
                    if st.sync_epoch != current_epoch:
                        continue
                    if st.exchange_ts_ms > ref_close_ms:
                        finalized_by_ts = st.exchange_ts_ms
                        continue
                    if selected is None:
                        selected = st
                    if (
                        st.microprice is not None
                        and st.mid_price is not None
                        and st.microprice_dev_bps is not None
                        and math.isfinite(st.microprice)
                        and math.isfinite(st.mid_price)
                        and math.isfinite(st.microprice_dev_bps)
                        and st.microprice > 0.0
                        and st.mid_price > 0.0
                    ):
                        series_rev.append({
                            "ts_ms": st.exchange_ts_ms,
                            "microprice": st.microprice,
                            "mid_price": st.mid_price,
                            "dev_bps": st.microprice_dev_bps,
                        })
                        if len(series_rev) >= 10:
                            break
                series_rev.reverse()
            else:
                for st in reversed(self._state_history):
                    if st.sync_epoch != current_epoch:
                        continue
                    if selected is None:
                        selected = st
                    if (
                        st.microprice is not None
                        and st.mid_price is not None
                        and st.microprice_dev_bps is not None
                        and math.isfinite(st.microprice)
                        and math.isfinite(st.mid_price)
                        and math.isfinite(st.microprice_dev_bps)
                        and st.microprice > 0.0
                        and st.mid_price > 0.0
                    ):
                        series_rev.append({
                            "ts_ms": st.exchange_ts_ms,
                            "microprice": st.microprice,
                            "mid_price": st.mid_price,
                            "dev_bps": st.microprice_dev_bps,
                        })
                        if len(series_rev) >= 10:
                            break
                series_rev.reverse()

            if selected is None:
                maxlen = self._state_history.maxlen
                truncated = bool(
                    causal_mode
                    and ref_close_ms is not None
                    and maxlen is not None
                    and len(self._state_history) >= maxlen
                    and self._state_history[0].exchange_ts_ms > ref_close_ms
                )
                reason = "L2_CAUSAL_HISTORY_TRUNCATED" if truncated else "L2_NO_CAUSAL_STATE"
                return self._build_fail_closed_payload(
                    health=health,
                    depth_validity=live_depth_validity,
                    is_sync=True,
                    unavail_reason=reason,
                    ref_close_ms=ref_close_ms,
                    wall_ms=wall_ms,
                    current_epoch=current_epoch,
                    series_status="TRUNCATED" if truncated else "NO_CAUSAL_DATA",
                    decision_delay_ms=decision_delay_ms,
                    max_decision_delay_ms=eff_max_delay_ms,
                    replay_mode=replay_mode,
                )

            exchange_age_ms = (
                ref_close_ms - selected.exchange_ts_ms
                if (causal_mode and ref_close_ms is not None)
                else None
            )
            if exchange_age_ms is not None and exchange_age_ms > self.max_causal_age_ms:
                return self._build_fail_closed_payload(
                    health=health,
                    depth_validity=_rebuild_depth_validity_dict(selected),
                    is_sync=True,
                    unavail_reason="L2_BOOK_STALE",
                    ref_close_ms=ref_close_ms,
                    wall_ms=wall_ms,
                    current_epoch=current_epoch,
                    timestamp_ms=selected.exchange_ts_ms,
                    timestamp_source=selected.timestamp_source,
                    age_ms=exchange_age_ms,
                    exchange_age_ms=exchange_age_ms,
                    last_update_id=selected.last_update_id,
                    series_status="EXPIRED",
                    stale_reason="CAUSAL_STATE_EXPIRED",
                    decision_delay_ms=decision_delay_ms,
                    max_decision_delay_ms=eff_max_delay_ms,
                    replay_mode=replay_mode,
                )

            is_finalized = (finalized_by_ts is not None) if causal_mode else True
            is_provisional = bool(causal_mode and finalized_by_ts is None)
            if require_finalized and is_provisional:
                return self._build_fail_closed_payload(
                    health=health,
                    depth_validity=_rebuild_depth_validity_dict(selected),
                    is_sync=True,
                    unavail_reason="L2_WINDOW_PROVISIONAL",
                    ref_close_ms=ref_close_ms,
                    wall_ms=wall_ms,
                    current_epoch=current_epoch,
                    timestamp_ms=selected.exchange_ts_ms,
                    timestamp_source=selected.timestamp_source,
                    age_ms=exchange_age_ms,
                    exchange_age_ms=exchange_age_ms,
                    last_update_id=selected.last_update_id,
                    series_status="PROVISIONAL",
                    is_finalized=False,
                    is_provisional=True,
                    finalized_by_exchange_ts_ms=None,
                    decision_delay_ms=decision_delay_ms,
                    max_decision_delay_ms=eff_max_delay_ms,
                    replay_mode=replay_mode,
                )

            if not selected.top1_guaranteed:
                return self._build_fail_closed_payload(
                    health=health,
                    depth_validity=_rebuild_depth_validity_dict(selected),
                    is_sync=True,
                    unavail_reason="TOP1_GUARANTEED_DEPTH_INSUFFICIENT",
                    ref_close_ms=ref_close_ms,
                    wall_ms=wall_ms,
                    current_epoch=current_epoch,
                    timestamp_ms=selected.exchange_ts_ms,
                    timestamp_source=selected.timestamp_source,
                    age_ms=exchange_age_ms if exchange_age_ms is not None else health.age_ms,
                    exchange_age_ms=exchange_age_ms,
                    last_update_id=selected.last_update_id,
                    series_status="NO_CAUSAL_DATA",
                    is_finalized=is_finalized,
                    is_provisional=is_provisional,
                    finalized_by_exchange_ts_ms=finalized_by_ts,
                    decision_delay_ms=decision_delay_ms,
                    max_decision_delay_ms=eff_max_delay_ms,
                    replay_mode=replay_mode,
                )

            mp_series = series_rev or None
            mp_series_available = bool(mp_series)
            mp_series_status = "AVAILABLE" if mp_series_available else "NO_CAUSAL_DATA"

            payload = {
                "symbol": self.symbol,
                "source": "binance_futures_l2_ws",
                "enabled": True,
                "l2_sync": health.to_dict(),
                "depth_validity": _rebuild_depth_validity_dict(selected),
                "is_synchronized": True,
                "fresh_for_decision": True,
                "unavailable_reason": None,
                "stale_reason": None,
                "local_stream_stale": False,
                "is_finalized": is_finalized,
                "is_provisional": is_provisional,
                "finalized_by_exchange_ts_ms": finalized_by_ts,
                "microprice": selected.microprice,
                "microprice_dev_usd": selected.microprice_dev_usd,
                "microprice_dev_bps": selected.microprice_dev_bps,
                "microprice_unavailable_reason": selected.microprice_unavailable_reason,
                "microprice_series": mp_series,
                "microprice_series_available": mp_series_available,
                "microprice_series_status": mp_series_status,
                "microprice_series_unit": "usd_and_bps",
                "mid_price": selected.mid_price,
                "static_book_imbalance": selected.static_book_imbalance,
                "static_book_imbalance_levels": selected.static_book_imbalance_levels,
                "static_book_imbalance_unavailable_reason": selected.static_book_imbalance_unavailable_reason,
                "ofi_l2": _rebuild_ofi_l2_dict(selected),
                "timestamp_ms": selected.exchange_ts_ms,
                "timestamp_source": selected.timestamp_source,
                "consumed_at_ms": ref_close_ms if ref_close_ms is not None else wall_ms,
                "decision_delay_ms": decision_delay_ms,
                "max_decision_delay_ms": eff_max_delay_ms,
                "decision_clock_domain": clock_domain_val,
                "consumption_delay_ms": decision_delay_ms,
                "age_ms": exchange_age_ms if exchange_age_ms is not None else health.age_ms,
                "exchange_age_ms": exchange_age_ms,
                "local_stream_age_ms": health.age_ms,
                "sync_epoch": selected.sync_epoch,
                "invalidation_rev": self._invalidation_rev,
                "last_update_id": selected.last_update_id,
                "replay_mode": replay_mode,
                "research_only": replay_mode == L2_REPLAY_MODE_RESEARCH_FINAL,
                "faithful_live_replay": replay_mode == L2_REPLAY_MODE_FAITHFUL,
                "non_monotonic_t_count": self.sync_manager.non_monotonic_t_count,
                "non_monotonic_e_count": self.sync_manager.non_monotonic_e_count,
                "invalid_timestamp_events_count": self.sync_manager.invalid_timestamp_events_count,
                "metric_type": "continuous_l2_microstructure",
            }
            return annotate_l2_payload(payload) or payload
