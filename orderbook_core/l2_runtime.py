# orderbook_core/l2_runtime.py
# -*- coding: utf-8 -*-
"""
Fachada integrada de runtime L2: OrderBook + SyncManager + OFI/Microprice + Stream WS.

Fornece um ponto único de conexão para o pipeline principal e para o construtor
de payloads da IA, garantindo que:
- Nenhum indicador consuma dados de livro dessincronizado ou inválido.
- Valores ausentes sejam retornados como ``None`` (nunca ``0.0`` artificial).
- Static book imbalance, OFI L2 e Trade Flow Imbalance permaneçam claramente
  distintos.
"""

from __future__ import annotations

import logging
import time
from typing import Any, Dict, Optional, Sequence

from .l2_stream import BinanceFuturesL2Stream
from .l2_sync import OrderBookSyncManager, ParsedDepthEvent, SyncState
from .microstructure import (
    DEFAULT_OFI_DEPTHS,
    DEFAULT_OFI_WINDOWS_SEC,
    L2MicrostructureTracker,
)
from .orderbook import OrderBook

logger = logging.getLogger(__name__)


class L2MicrostructureService:
    """Serviço unificado de Order Book L2 contínuo e microestrutura."""

    def __init__(
        self,
        symbol: str = "BTCUSDT",
        *,
        max_depth: int = 1000,
        update_speed: str = "100ms",
        ofi_depths: Sequence[int] = DEFAULT_OFI_DEPTHS,
        ofi_windows_sec: Sequence[float] = DEFAULT_OFI_WINDOWS_SEC,
        distance_weight_alpha: float = 0.5,
        max_staleness_ms: int = 5000,
        require_pu: bool = True,
    ) -> None:
        self.symbol = symbol.upper()
        self.orderbook = OrderBook(symbol=self.symbol, max_depth=max_depth)
        self.tracker = L2MicrostructureTracker(
            depths=ofi_depths,
            windows_sec=ofi_windows_sec,
            distance_weight_alpha=distance_weight_alpha,
        )
        self.sync_manager = OrderBookSyncManager(
            self.orderbook,
            require_pu=require_pu,
            max_staleness_ms=max_staleness_ms,
            callback_depth=max(ofi_depths) if ofi_depths else 20,
            on_synchronized_update=self._on_sync_update,
            on_resync_required=self._on_resync_required,
        )
        self.stream = BinanceFuturesL2Stream(
            symbol=self.symbol,
            orderbook=self.orderbook,
            sync_manager=self.sync_manager,
            update_speed=update_speed,
            snapshot_limit=min(1000, max(100, max_depth)),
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

    def apply_snapshot(self, snapshot: Dict[str, Any]) -> bool:
        return self.sync_manager.apply_snapshot(snapshot)

    def on_depth_update(self, raw_event: Any, received_at_ms: Optional[int] = None) -> bool:
        accepted = self.sync_manager.on_depth_update(raw_event, received_at_ms=received_at_ms)
        if not self.sync_manager.is_synchronized:
            self.tracker.mark_unsynchronized()
        return accepted

    def on_disconnect(self, reason: str = "disconnected") -> None:
        self.sync_manager.on_disconnect(reason)
        self.tracker.mark_unsynchronized()

    def on_reconnect(self) -> None:
        self.sync_manager.on_reconnect()
        self.tracker.mark_unsynchronized()

    def get_metrics_payload(self, now_ms: Optional[int] = None) -> Dict[str, Any]:
        """Payload padronizado para pipeline quantitativo e IA."""
        ref_ms = int(now_ms) if now_ms is not None else int(time.time() * 1000)
        health = self.sync_manager.get_health(now_ms=ref_ms)
        can_use = self.sync_manager.can_compute_metrics and not self.sync_manager.is_stale(now_ms=ref_ms)

        if not can_use:
            return {
                "symbol": self.symbol,
                "l2_sync": health.to_dict(),
                "is_synchronized": False,
                "fresh_for_decision": False,
                "microprice": None,
                "microprice_dev_usd": None,
                "microprice_dev_bps": None,
                "mid_price": None,
                "static_book_imbalance": None,
                "ofi_l2": None,
                "timestamp_ms": health.last_event_time_ms,
            }

        snap = self.tracker.get_snapshot(now_ms=ref_ms)
        mp = snap.get("microprice") if isinstance(snap, dict) else None
        static_imb = self.orderbook.get_imbalance(levels=10)

        return {
            "symbol": self.symbol,
            "l2_sync": health.to_dict(),
            "is_synchronized": True,
            "fresh_for_decision": True,
            "microprice": mp.get("microprice") if mp else None,
            "microprice_dev_usd": mp.get("deviation_usd") if mp else None,
            "microprice_dev_bps": mp.get("deviation_bps") if mp else None,
            "mid_price": mp.get("mid_price") if mp else self.orderbook.get_mid_price(),
            "static_book_imbalance": static_imb,
            "ofi_l2": snap.get("ofi_l2") if isinstance(snap, dict) else None,
            "timestamp_ms": health.last_event_time_ms or snap.get("timestamp_ms"),
            "metric_type": "continuous_l2_microstructure",
        }
