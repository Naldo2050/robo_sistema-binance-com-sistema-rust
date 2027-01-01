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

import logging
import math
import time
from typing import Any, Dict, Optional, Sequence, Tuple

from .l2_contract import annotate_l2_payload, is_l2_decision_eligible
from .l2_stream import BinanceFuturesL2Stream
from .l2_sync import OrderBookSyncManager, ParsedDepthEvent
from .microstructure import (
    DEFAULT_OFI_DEPTHS,
    DEFAULT_OFI_WINDOWS_SEC,
    L2MicrostructureTracker,
)
from .orderbook import OrderBook

logger = logging.getLogger(__name__)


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
        min_depth_resync_cooldown_ms: int = 10_000,
        require_pu: bool = True,
    ) -> None:
        self.symbol = symbol.upper()
        self.ofi_depths: Tuple[int, ...] = tuple(sorted({max(1, int(d)) for d in ofi_depths}))
        eff_snap_limit = (
            int(snapshot_limit)
            if (snapshot_limit is not None and snapshot_limit > 0)
            else min(1000, max(100, int(max_depth)))
        )
        self.snapshot_limit = eff_snap_limit
        max_req_depth = max(self.ofi_depths) if self.ofi_depths else 20

        self.orderbook = OrderBook(symbol=self.symbol, max_depth=max_depth)
        self.tracker = L2MicrostructureTracker(
            depths=self.ofi_depths,
            windows_sec=ofi_windows_sec,
            distance_weight_alpha=distance_weight_alpha,
        )
        self.sync_manager = OrderBookSyncManager(
            self.orderbook,
            require_pu=require_pu,
            max_staleness_ms=max_staleness_ms,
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

    def _on_sync_update(
        self,
        prev_bids,
        prev_asks,
        curr_bids,
        curr_asks,
        event: ParsedDepthEvent,
    ) -> None:
        self.tracker.on_book_update(
            prev_bids,
            prev_asks,
            curr_bids,
            curr_asks,
            event=event,
            is_synchronized=True,
        )

    def _on_resync_required(self, reason: str) -> None:
        self.tracker.mark_unsynchronized()
        logger.debug("L2Service [%s] microestrutura invalidada por resync: %s", self.symbol, reason)

    def apply_snapshot(
        self,
        snapshot: Dict[str, Any],
        *,
        snapshot_limit: Optional[int] = None,
    ) -> bool:
        return self.sync_manager.apply_snapshot(
            snapshot,
            snapshot_limit=snapshot_limit if snapshot_limit is not None else self.snapshot_limit,
        )

    def on_depth_update(self, raw_event: Any, received_at_ms: Optional[int] = None) -> bool:
        with self.sync_manager._lock:
            accepted = self.sync_manager.on_depth_update(raw_event, received_at_ms=received_at_ms)
            if not self.sync_manager.is_synchronized:
                self.tracker.mark_unsynchronized()
            return accepted

    def on_disconnect(self, reason: str = "disconnected") -> None:
        with self.sync_manager._lock:
            self.sync_manager.on_disconnect(reason)
            self.tracker.mark_unsynchronized()

    def on_reconnect(self) -> None:
        with self.sync_manager._lock:
            self.sync_manager.on_reconnect()
            self.tracker.mark_unsynchronized()

    def get_metrics_payload(self, now_ms: Optional[int] = None) -> Dict[str, Any]:
        """Snapshot consistente e atômico de leitura para pipeline quantitativo e IA."""
        ref_ms = int(now_ms) if now_ms is not None else int(time.time() * 1000)
        requested_depths = tuple(sorted({1, 10, *self.ofi_depths}))

        # Leitura atômica sob o mesmo RLock do SyncManager para coerência entre book, health e tracker
        with self.sync_manager._lock:
            health = self.sync_manager.get_health(now_ms=ref_ms)
            depth_validity = self.orderbook.get_depth_validity(requested_depths=requested_depths)
            is_sync = self.sync_manager.is_synchronized
            stale = self.sync_manager.is_stale(now_ms=ref_ms)
            can_top1 = self.sync_manager.can_compute_metrics
            top10_ok, top10_reason = self.orderbook.is_depth_guaranteed(10)

            if not is_sync:
                unavail_reason = f"L2_STATE_{health.state}"
            elif stale:
                unavail_reason = "L2_BOOK_STALE"
            elif not can_top1:
                unavail_reason = "TOP1_GUARANTEED_DEPTH_INSUFFICIENT"
            else:
                unavail_reason = None

            if unavail_reason is not None:
                payload = {
                    "symbol": self.symbol,
                    "source": "binance_futures_l2_ws",
                    "enabled": True,
                    "l2_sync": health.to_dict(),
                    "depth_validity": depth_validity,
                    "is_synchronized": is_sync,
                    "fresh_for_decision": False,
                    "unavailable_reason": unavail_reason,
                    "microprice": None,
                    "microprice_dev_usd": None,
                    "microprice_dev_bps": None,
                    "microprice_unavailable_reason": unavail_reason,
                    "microprice_series": None,
                    "microprice_series_unit": "usd_and_bps",
                    "mid_price": None,
                    "static_book_imbalance": None,
                    "static_book_imbalance_levels": 10,
                    "static_book_imbalance_unavailable_reason": unavail_reason,
                    "ofi_l2": None,
                    "timestamp_ms": health.last_event_time_ms,
                    "consumed_at_ms": ref_ms,
                    "age_ms": health.age_ms,
                    "metric_type": "continuous_l2_microstructure",
                }
                return annotate_l2_payload(payload) or payload

            # H3: mesma aquisição de tracker._lock para snapshot e histórico causal
            # (ordem consistente: sync_manager._lock -> tracker._lock)
            with self.tracker._lock:
                snap = self.tracker.get_snapshot(now_ms=ref_ms)
                raw_mp_hist, causal_truncated = self.tracker.get_causal_microprice_history(ref_ms, limit=10)
            snap_ts = snap.get("timestamp_ms") if isinstance(snap, dict) else None
            raw_age_ms = (
                ref_ms - health.last_local_update_ms
                if health.last_local_update_ms is not None
                else None
            )

            # Sanitização estrita e causal (int epoch ms >= 1e12 e <= ref_ms)
            mp_series_items = []
            for pt in raw_mp_hist or ():
                if not isinstance(pt, dict):
                    continue
                ts_raw = pt.get("timestamp_ms")
                mp_raw = pt.get("microprice")
                mid_raw = pt.get("mid_price")
                dev_raw = pt.get("deviation_bps")
                if (
                    not isinstance(ts_raw, int)
                    or isinstance(ts_raw, bool)
                    or any(
                        v is None or isinstance(v, bool)
                        for v in (mp_raw, mid_raw, dev_raw)
                    )
                ):
                    continue
                try:
                    pt_mp_val = float(mp_raw)
                    pt_mid_val = float(mid_raw)
                    pt_dev_val = float(dev_raw)
                except (TypeError, ValueError):
                    continue
                if (
                    ts_raw < 1_000_000_000_000
                    or ts_raw > ref_ms
                    or pt_mp_val <= 0.0
                    or pt_mid_val <= 0.0
                    or not (
                        math.isfinite(pt_mp_val)
                        and math.isfinite(pt_mid_val)
                        and math.isfinite(pt_dev_val)
                    )
                ):
                    continue
                mp_series_items.append({
                    "ts_ms": ts_raw,
                    "microprice": pt_mp_val,
                    "mid_price": pt_mid_val,
                    "dev_bps": pt_dev_val,
                })
            mp_series = mp_series_items or None
            mp_series_available = bool(mp_series)
            mp_series_status = (
                "AVAILABLE"
                if mp_series_available
                else ("TRUNCATED" if causal_truncated else "NO_CAUSAL_DATA")
            )

            # Evento posterior a ref_ms (fechamento da janela):
            # - Não oculta age_ms negativa como zero.
            # - Não retrodata timestamp_ms do snapshot atual.
            # - Não expõe escalares/OFI/imbalance futuros; mantém envelope fail-closed,
            #   diferenciando disponibilidade da série causal da elegibilidade do envelope.
            has_future_snapshot = any(
                t is not None and t > ref_ms
                for t in (health.last_event_time_ms, health.last_local_update_ms, snap_ts)
            )
            if has_future_snapshot:
                future_reason = (
                    "L2_CAUSAL_HISTORY_TRUNCATED"
                    if (not mp_series_available and causal_truncated)
                    else "L2_EVENT_AFTER_CLOSE"
                )
                payload = {
                    "symbol": self.symbol,
                    "source": "binance_futures_l2_ws",
                    "enabled": True,
                    "l2_sync": health.to_dict(),
                    "depth_validity": depth_validity,
                    "is_synchronized": True,
                    "fresh_for_decision": False,
                    "unavailable_reason": future_reason,
                    "microprice": None,
                    "microprice_dev_usd": None,
                    "microprice_dev_bps": None,
                    "microprice_unavailable_reason": future_reason,
                    "microprice_series": mp_series,
                    "microprice_series_available": mp_series_available,
                    "microprice_series_status": mp_series_status,
                    "microprice_series_unit": "usd_and_bps",
                    "mid_price": None,
                    "static_book_imbalance": None,
                    "static_book_imbalance_levels": 10,
                    "static_book_imbalance_unavailable_reason": future_reason,
                    "ofi_l2": None,
                    "timestamp_ms": health.last_event_time_ms or snap_ts,
                    "consumed_at_ms": ref_ms,
                    "age_ms": raw_age_ms,
                    "metric_type": "continuous_l2_microstructure",
                }
                return annotate_l2_payload(payload) or payload

            mp = snap.get("microprice") if isinstance(snap, dict) else None
            mp_reason = snap.get("microprice_unavailable_reason") if isinstance(snap, dict) else None
            if isinstance(mp, dict) and mp.get("timestamp_ms") is not None and mp["timestamp_ms"] > ref_ms:
                mp = None
                mp_reason = "L2_EVENT_AFTER_CLOSE"
            static_imb = self.orderbook.get_imbalance(levels=10) if top10_ok else None
            mid_val = mp.get("mid_price") if mp else self.orderbook.get_mid_price()

            payload = {
                "symbol": self.symbol,
                "source": "binance_futures_l2_ws",
                "enabled": True,
                "l2_sync": health.to_dict(),
                "depth_validity": depth_validity,
                "is_synchronized": True,
                "fresh_for_decision": True,
                "unavailable_reason": None,
                "microprice": mp.get("microprice") if mp else None,
                "microprice_dev_usd": mp.get("deviation_usd") if mp else None,
                "microprice_dev_bps": mp.get("deviation_bps") if mp else None,
                "microprice_unavailable_reason": mp_reason,
                "microprice_series": mp_series,
                "microprice_series_available": mp_series_available,
                "microprice_series_status": mp_series_status,
                "microprice_series_unit": "usd_and_bps",
                "mid_price": mid_val,
                "static_book_imbalance": static_imb,
                "static_book_imbalance_levels": 10,
                "static_book_imbalance_unavailable_reason": None if top10_ok else top10_reason,
                "ofi_l2": snap.get("ofi_l2") if isinstance(snap, dict) else None,
                "timestamp_ms": health.last_event_time_ms or snap_ts,
                "consumed_at_ms": ref_ms,
                "age_ms": raw_age_ms,
                "metric_type": "continuous_l2_microstructure",
            }
            return annotate_l2_payload(payload) or payload
