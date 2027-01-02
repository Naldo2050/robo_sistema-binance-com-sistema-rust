# orderbook_core/l2_sync.py
# -*- coding: utf-8 -*-
"""
Máquina de estados de sincronização para Order Book L2 da Binance USD-M Futures.

Implementa o protocolo oficial de manutenção de livro local via Diff Depth Stream
(`<symbol>@depth` / `<symbol>@depth@100ms`) + snapshot REST (`/fapi/v1/depth`):

1. Abrir stream WebSocket e bufferizar eventos em estado BUFFERING.
2. Obter snapshot REST contendo ``lastUpdateId``.
3. Descartar eventos bufferizados com ``u < lastUpdateId``.
4. O primeiro evento processado deve satisfazer ``U <= lastUpdateId <= u``.
   (Se ``U > lastUpdateId``, há gap antes do snapshot -> RESYNCING.)
5. Cada evento subsequente deve satisfazer ``pu == prev_u`` (final update ID do
   evento imediatamente anterior).
6. Qualquer gap, livro cruzado ou payload inválido aciona transição segura para
   RESYNCING e bloqueia consumo de métricas até nova sincronização.

Referência oficial:
Binance USD-M Futures API - "How to manage a local order book correctly"
https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams/How-to-manage-a-local-order-book-correctly
"""

from __future__ import annotations

import logging
import math
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Deque, Dict, List, Optional, Tuple

from .orderbook import OrderBook, OrderBookUpdate

logger = logging.getLogger(__name__)


class SyncState(str, Enum):
    """Estados da máquina de sincronização L2."""

    UNSYNCED = "UNSYNCED"
    BUFFERING = "BUFFERING"
    SYNCING = "SYNCING"
    SYNCHRONIZED = "SYNCHRONIZED"
    RESYNCING = "RESYNCING"
    DISCONNECTED = "DISCONNECTED"


@dataclass
class ParsedDepthEvent:
    """Evento Diff Depth normalizado e validado."""

    symbol: str
    first_update_id: int       # U
    final_update_id: int       # u
    prev_final_update_id: Optional[int]  # pu (obrigatório em USD-M Futures)
    bids: List[Tuple[float, float]]
    asks: List[Tuple[float, float]]
    event_time_ms: Optional[int]
    transaction_time_ms: Optional[int]
    received_at_ms: int
    prev_guaranteed_bid: Optional[int] = None
    prev_guaranteed_ask: Optional[int] = None
    curr_guaranteed_bid: Optional[int] = None
    curr_guaranteed_ask: Optional[int] = None
    sync_epoch: Optional[int] = None


def resolve_exchange_timestamp(
    event: Optional[ParsedDepthEvent],
) -> Tuple[Optional[int], Optional[str]]:
    """Retorna ``(exchange_ts_ms, source)`` no relógio da exchange (``T`` preferencial, ``E`` fallback).

    Nunca retorna ``received_at_ms`` (relógio local), garantindo que causalidade
    contra ``close_ms`` (``T`` do ``aggTrade``) permaneça no domínio da exchange.
    """
    if event is None:
        return None, None
    t_ms = event.transaction_time_ms
    if isinstance(t_ms, int) and not isinstance(t_ms, bool) and t_ms >= 1_000_000_000_000:
        return t_ms, "exchange_tx_time"
    e_ms = event.event_time_ms
    if isinstance(e_ms, int) and not isinstance(e_ms, bool) and e_ms >= 1_000_000_000_000:
        return e_ms, "exchange_event_time"
    return None, None


@dataclass
class SyncHealth:
    """Métricas de saúde e estado do sincronizador L2."""

    state: str
    symbol: str
    is_synchronized: bool
    is_book_valid: bool
    last_update_id: int
    last_snapshot_id: int
    last_event_time_ms: Optional[int]
    last_local_update_ms: Optional[int]
    age_ms: Optional[int]
    buffered_events: int
    applied_events: int
    dropped_stale_events: int
    dropped_invalid_events: int
    gap_count: int
    resync_count: int
    reconnect_count: int
    bid_levels: int
    ask_levels: int
    last_error: Optional[str] = None
    guaranteed_bid_levels: int = 0
    guaranteed_ask_levels: int = 0
    bid_depth_truncated: bool = False
    ask_depth_truncated: bool = False
    needs_depth_refresh: bool = False
    depth_resync_count: int = 0

    def to_dict(self) -> Dict[str, Any]:
        return {
            "state": self.state,
            "symbol": self.symbol,
            "is_synchronized": self.is_synchronized,
            "is_book_valid": self.is_book_valid,
            "last_update_id": self.last_update_id,
            "last_snapshot_id": self.last_snapshot_id,
            "last_event_time_ms": self.last_event_time_ms,
            "last_local_update_ms": self.last_local_update_ms,
            "age_ms": self.age_ms,
            "buffered_events": self.buffered_events,
            "applied_events": self.applied_events,
            "dropped_stale_events": self.dropped_stale_events,
            "dropped_invalid_events": self.dropped_invalid_events,
            "gap_count": self.gap_count,
            "resync_count": self.resync_count,
            "reconnect_count": self.reconnect_count,
            "bid_levels": self.bid_levels,
            "ask_levels": self.ask_levels,
            "last_error": self.last_error,
            "guaranteed_bid_levels": self.guaranteed_bid_levels,
            "guaranteed_ask_levels": self.guaranteed_ask_levels,
            "bid_depth_truncated": self.bid_depth_truncated,
            "ask_depth_truncated": self.ask_depth_truncated,
            "needs_depth_refresh": self.needs_depth_refresh,
            "depth_resync_count": self.depth_resync_count,
        }


def _parse_int(value: Any) -> Optional[int]:
    if value is None or isinstance(value, bool):
        return None
    try:
        iv = int(value)
    except (TypeError, ValueError):
        return None
    return iv if iv >= 0 else None


def _parse_levels(raw: Any, *, allow_zero_qty: bool) -> Optional[List[Tuple[float, float]]]:
    if raw is None:
        return []
    if not isinstance(raw, list):
        return None
    parsed: List[Tuple[float, float]] = []
    for item in raw:
        if not isinstance(item, (list, tuple)) or len(item) < 2:
            return None
        try:
            price = float(item[0])
            qty = float(item[1])
        except (TypeError, ValueError, OverflowError):
            return None
        if not (math.isfinite(price) and math.isfinite(qty)):
            return None
        if price <= 0.0:
            return None
        if allow_zero_qty:
            if qty < 0.0:
                return None
        else:
            if qty <= 0.0:
                continue
        parsed.append((price, qty))
    return parsed


def parse_futures_depth_event(
    raw: Any,
    expected_symbol: Optional[str] = None,
    received_at_ms: Optional[int] = None,
) -> Optional[ParsedDepthEvent]:
    """Faz parse e validação estrutural de uma mensagem Diff Depth da Binance Futures."""
    if not isinstance(raw, dict):
        return None
    # Suporta combined stream wrapper {"stream": "...", "data": {...}}
    data = raw.get("data") if isinstance(raw.get("data"), dict) else raw
    if not isinstance(data, dict):
        return None

    # Se o campo 'e' estiver presente, deve ser estritamente depthUpdate
    evt_type = data.get("e")
    if evt_type is not None and str(evt_type) != "depthUpdate":
        return None

    symbol = str(data.get("s") or expected_symbol or "").upper()
    if expected_symbol and symbol and symbol != expected_symbol.upper():
        return None

    first_u = _parse_int(data.get("U"))
    final_u = _parse_int(data.get("u"))
    prev_u = _parse_int(data.get("pu"))

    if first_u is None or final_u is None or first_u > final_u:
        return None

    bids = _parse_levels(data.get("b"), allow_zero_qty=True)
    asks = _parse_levels(data.get("a"), allow_zero_qty=True)
    if bids is None or asks is None:
        return None

    e_time = _parse_int(data.get("E"))
    t_time = _parse_int(data.get("T"))
    recv_ms = received_at_ms if received_at_ms is not None else int(time.time() * 1000)

    return ParsedDepthEvent(
        symbol=symbol or "UNKNOWN",
        first_update_id=first_u,
        final_update_id=final_u,
        prev_final_update_id=prev_u,
        bids=bids,
        asks=asks,
        event_time_ms=e_time,
        transaction_time_ms=t_time,
        received_at_ms=recv_ms,
    )


# Assinatura do callback invocado após cada atualização válida quando SYNCHRONIZED:
# callback(prev_bids, prev_asks, new_bids, new_asks, event)
BookUpdateCallback = Callable[
    [
        List[Tuple[float, float]],
        List[Tuple[float, float]],
        List[Tuple[float, float]],
        List[Tuple[float, float]],
        ParsedDepthEvent,
    ],
    None,
]


class OrderBookSyncManager:
    """Gerencia sincronização, validação de sequência e integridade de um ``OrderBook``.

    Thread-safe via ``RLock``. Não realiza I/O de rede diretamente; pode ser
    conduzido por ``BinanceFuturesL2Stream`` ou por testes determinísticos.
    """

    def __init__(
        self,
        orderbook: OrderBook,
        *,
        max_buffer_size: int = 2000,
        require_pu: bool = True,
        max_staleness_ms: int = 5000,
        callback_depth: int = 20,
        snapshot_limit: Optional[int] = None,
        target_guaranteed_depth: int = 20,
        min_depth_resync_cooldown_ms: int = 10_000,
        on_synchronized_update: Optional[BookUpdateCallback] = None,
        on_resync_required: Optional[Callable[[str], None]] = None,
    ) -> None:
        self.orderbook = orderbook
        self.symbol = orderbook.symbol.upper()
        self.max_buffer_size = max(10, int(max_buffer_size))
        self.require_pu = bool(require_pu)
        self.max_staleness_ms = max(100, int(max_staleness_ms))
        self.callback_depth = max(1, int(callback_depth))
        self.snapshot_limit = int(snapshot_limit) if (snapshot_limit is not None and snapshot_limit > 0) else None
        self.target_guaranteed_depth = max(1, int(target_guaranteed_depth))
        self.min_depth_resync_cooldown_ms = max(500, int(min_depth_resync_cooldown_ms))
        self._on_synchronized_update = on_synchronized_update
        self._on_resync_required = on_resync_required

        self._lock = threading.RLock()
        self._state: SyncState = SyncState.UNSYNCED
        self._sync_epoch: int = 0
        self._buffer: Deque[ParsedDepthEvent] = deque(maxlen=self.max_buffer_size)

        self._last_snapshot_id: int = 0
        self._last_u: int = 0
        self._last_event_time_ms: Optional[int] = None
        self._last_local_update_ms: Optional[int] = None
        self._last_local_update_mono_ns: Optional[int] = None
        self._last_applied_t_ms: Optional[int] = None
        self._last_applied_e_ms: Optional[int] = None
        self._needs_resync: bool = False
        self._needs_depth_refresh: bool = False
        self._last_depth_resync_ms: int = 0
        self._depth_resync_count: int = 0
        self._initial_snapshot_min_levels: int = 0
        self._last_error: Optional[str] = None

        # Contadores
        self._applied_events: int = 0
        self._dropped_stale_events: int = 0
        self._dropped_invalid_events: int = 0
        self._dropped_stale_epoch_snapshots: int = 0
        self._gap_count: int = 0
        self._resync_count: int = 0
        self._reconnect_count: int = 0
        self._non_monotonic_t_count: int = 0
        self._non_monotonic_e_count: int = 0
        self._invalid_timestamp_events_count: int = 0

    # --- Propriedades ---

    @property
    def sync_epoch(self) -> int:
        with self._lock:
            return self._sync_epoch

    @property
    def state(self) -> SyncState:
        with self._lock:
            return self._state

    @property
    def is_synchronized(self) -> bool:
        with self._lock:
            return self._state == SyncState.SYNCHRONIZED and self.orderbook.is_valid()

    @property
    def needs_resync(self) -> bool:
        with self._lock:
            return self._needs_resync

    @property
    def needs_depth_refresh(self) -> bool:
        with self._lock:
            return self._needs_depth_refresh

    @property
    def can_compute_metrics(self) -> bool:
        """Retorna True somente se o livro está sincronizado, válido e com Top 1 garantido."""
        with self._lock:
            if self._state != SyncState.SYNCHRONIZED:
                return False
            if not self.orderbook.is_valid():
                return False
            if not self.orderbook.bids or not self.orderbook.asks:
                return False
            g_bid, g_ask = self.orderbook.get_guaranteed_depth_counts()
            if g_bid < 1 or g_ask < 1:
                return False
            return True

    @property
    def non_monotonic_t_count(self) -> int:
        with self._lock:
            return self._non_monotonic_t_count

    @property
    def non_monotonic_e_count(self) -> int:
        with self._lock:
            return self._non_monotonic_e_count

    @property
    def invalid_timestamp_events_count(self) -> int:
        with self._lock:
            return self._invalid_timestamp_events_count

    def get_stream_age_monotonic_ms(self, now_mono_ns: Optional[int] = None) -> Optional[int]:
        """Idade do stream no relógio monotônico (imune a saltos do relógio de parede)."""
        with self._lock:
            if self._last_local_update_mono_ns is None:
                return None
            ref = int(now_mono_ns) if now_mono_ns is not None else time.monotonic_ns()
            return max(0, (ref - self._last_local_update_mono_ns) // 1_000_000)

    def is_stale(
        self,
        now_ms: Optional[int] = None,
        *,
        now_mono_ns: Optional[int] = None,
    ) -> bool:
        with self._lock:
            if now_ms is None:
                if self._last_local_update_mono_ns is None:
                    return True
                ref_mono = int(now_mono_ns) if now_mono_ns is not None else time.monotonic_ns()
                return ((ref_mono - self._last_local_update_mono_ns) / 1_000_000.0) > self.max_staleness_ms
            if self._last_local_update_ms is None:
                return True
            return (now_ms - self._last_local_update_ms) > self.max_staleness_ms

    # --- Transições de ciclo de vida ---

    def start_buffering(self) -> int:
        """Inicia/reinicia o estado de buffer antes de buscar snapshot REST.

        Retorna a nova época de sincronização (``sync_epoch``).
        """
        with self._lock:
            self._sync_epoch += 1
            self._buffer.clear()
            self._last_applied_t_ms = None
            self._last_applied_e_ms = None
            self._state = SyncState.BUFFERING
            self._needs_resync = False
            self._last_error = None
            return self._sync_epoch

    def on_disconnect(self, reason: str = "disconnected") -> None:
        """Marca perda de conexão e invalida o estado sincronizado imediatamente."""
        with self._lock:
            self._sync_epoch += 1
            self._state = SyncState.DISCONNECTED
            self._buffer.clear()
            self._last_applied_t_ms = None
            self._last_applied_e_ms = None
            self._needs_resync = True
            self._last_error = reason
            logger.warning("L2Sync [%s] DISCONNECTED: %s", self.symbol, reason)

    def on_reconnect(self) -> int:
        """Prepara máquina de estados para nova sincronização após reconexão."""
        with self._lock:
            self._sync_epoch += 1
            self._reconnect_count += 1
            self._buffer.clear()
            self._last_applied_t_ms = None
            self._last_applied_e_ms = None
            self._state = SyncState.BUFFERING
            self._needs_resync = True
            self._last_error = None
            logger.info(
                "L2Sync [%s] RECONNECT #%d -> BUFFERING (epoch=%d)",
                self.symbol,
                self._reconnect_count,
                self._sync_epoch,
            )
            return self._sync_epoch

    def trigger_resync(self, reason: str) -> None:
        """Força transição para RESYNCING e notifica callback se configurado."""
        cb: Optional[Callable[[str], None]] = None
        with self._lock:
            self._sync_epoch += 1
            self._state = SyncState.RESYNCING
            self._buffer.clear()
            self._last_applied_t_ms = None
            self._last_applied_e_ms = None
            self._needs_resync = True
            self._resync_count += 1
            self._last_error = reason
            cb = self._on_resync_required
            logger.warning(
                "L2Sync [%s] RESYNCING (#%d, epoch=%d): %s",
                self.symbol,
                self._resync_count,
                self._sync_epoch,
                reason,
            )
        if cb is not None:
            try:
                cb(reason)
            except Exception as exc:
                logger.debug("L2Sync on_resync_required falhou: %s", exc)

    # --- Ingestão de Snapshot REST ---

    def apply_snapshot(
        self,
        snapshot: Dict[str, Any],
        *,
        expected_epoch: Optional[int] = None,
        snapshot_limit: Optional[int] = None,
    ) -> bool:
        """Aplica snapshot REST (`/fapi/v1/depth`) e tenta reconciliar eventos bufferizados.

        Se ``expected_epoch`` for informado e não corresponder à época corrente,
        o snapshot é descartado com segurança (resposta atrasada de sessão anterior).
        """
        if expected_epoch is not None:
            with self._lock:
                if expected_epoch != self._sync_epoch:
                    self._dropped_stale_epoch_snapshots += 1
                    logger.debug(
                        "L2Sync [%s] snapshot descartado (epoch=%d != current=%d)",
                        self.symbol,
                        expected_epoch,
                        self._sync_epoch,
                    )
                    return False
        if not isinstance(snapshot, dict):
            self.trigger_resync("invalid_snapshot_type")
            return False

        last_update_id = _parse_int(snapshot.get("lastUpdateId"))
        if last_update_id is None or last_update_id <= 0:
            self.trigger_resync("missing_snapshot_lastUpdateId")
            return False

        bids = _parse_levels(snapshot.get("bids"), allow_zero_qty=False)
        asks = _parse_levels(snapshot.get("asks"), allow_zero_qty=False)
        if bids is None or asks is None or not bids or not asks:
            self.trigger_resync("empty_or_invalid_snapshot_levels")
            return False

        # Verifica cruzamento no próprio snapshot
        best_bid = max(p for p, _ in bids)
        best_ask = min(p for p, _ in asks)
        if best_ask <= best_bid:
            self.trigger_resync("crossed_snapshot_book")
            return False

        cb_events: List[
            Tuple[
                List[Tuple[float, float]],
                List[Tuple[float, float]],
                List[Tuple[float, float]],
                List[Tuple[float, float]],
                ParsedDepthEvent,
            ]
        ] = []

        with self._lock:
            self._state = SyncState.SYNCING
            self.orderbook.reset()
            update = OrderBookUpdate(
                bids=bids,
                asks=asks,
                symbol=self.symbol,
                update_id=last_update_id,
                sequence=last_update_id,
                is_snapshot=True,
            )
            self.orderbook.update(update)
            eff_limit = snapshot_limit if snapshot_limit is not None else self.snapshot_limit
            self.orderbook.apply_snapshot_bounds(
                len(bids),
                len(asks),
                snapshot_limit=eff_limit,
            )
            g_b0, g_a0 = self.orderbook.get_guaranteed_depth_counts()
            self._initial_snapshot_min_levels = min(g_b0, g_a0)
            self._needs_depth_refresh = False

            self._last_snapshot_id = last_update_id
            self._last_u = last_update_id
            self._last_local_update_ms = int(time.time() * 1000)
            self._last_local_update_mono_ns = time.monotonic_ns()
            self._last_applied_t_ms = None
            self._last_applied_e_ms = None
            snap_e = _parse_int(snapshot.get("E"))
            if snap_e is not None:
                self._last_event_time_ms = snap_e

            # Filtra eventos bufferizados com u < lastUpdateId
            pending: List[ParsedDepthEvent] = []
            for ev in self._buffer:
                if ev.final_update_id < last_update_id:
                    self._dropped_stale_events += 1
                    continue
                pending.append(ev)
            self._buffer.clear()

            if not pending:
                # Sem eventos no buffer ainda: aceita snapshot e aguarda primeiro
                # evento bridge no regime SYNCING.
                self._needs_resync = False
                self._last_error = None
                logger.info(
                    "L2Sync [%s] snapshot aplicado (lastUpdateId=%d), aguardando evento bridge",
                    self.symbol,
                    last_update_id,
                )
                return True

            # Primeiro evento deve cobrir lastUpdateId: U <= lastUpdateId <= u
            first = pending[0]
            if first.first_update_id > last_update_id:
                self._gap_count += 1
                self._needs_resync = True
                self._state = SyncState.RESYNCING
                self._resync_count += 1
                self._last_error = (
                    f"snapshot_too_old: first_U={first.first_update_id} > snap={last_update_id}"
                )
                logger.warning("L2Sync [%s] %s", self.symbol, self._last_error)
                return False

            # Aplica primeiro evento bridge + subsequentes
            for i, ev in enumerate(pending):
                if i > 0:
                    ok, reason = self._check_sequence_locked(ev)
                    if not ok:
                        self._gap_count += 1
                        self._state = SyncState.RESYNCING
                        self._resync_count += 1
                        self._needs_resync = True
                        self._last_error = reason
                        return False
                applied_cb = self._apply_event_locked(ev, is_bridge=(i == 0))
                if applied_cb is None:
                    self._sync_epoch += 1
                    self._state = SyncState.RESYNCING
                    self._resync_count += 1
                    self._needs_resync = True
                    self._last_applied_t_ms = None
                    self._last_applied_e_ms = None
                    cb_err = self._on_resync_required
                    err_msg = self._last_error or "invalid_replay_event"
                    if cb_err is not None:
                        try:
                            cb_err(err_msg)
                        except Exception as exc:
                            logger.debug("L2Sync on_resync_required falhou: %s", exc)
                    return False
                cb_events.append(applied_cb)

            self._state = SyncState.SYNCHRONIZED
            self._needs_resync = False
            self._last_error = None
            logger.info(
                "L2Sync [%s] SYNCHRONIZED (snap=%d, last_u=%d, replayed=%d)",
                self.symbol,
                last_update_id,
                self._last_u,
                len(pending),
            )

        # Invoca callbacks fora do lock para evitar deadlocks / contenção
        if self._on_synchronized_update is not None:
            for prev_b, prev_a, new_b, new_a, ev in cb_events:
                try:
                    self._on_synchronized_update(prev_b, prev_a, new_b, new_a, ev)
                except Exception as exc:
                    logger.debug("L2Sync callback falhou: %s", exc)

        return True

    # --- Ingestão de Delta WebSocket ---

    def on_depth_update(self, raw_event: Any, received_at_ms: Optional[int] = None) -> bool:
        """Processa uma atualização Diff Depth da Binance Futures.

        Retorna True se o evento foi aceito (bufferizado ou aplicado),
        False se foi descartado ou disparou resync.
        """
        event = (
            raw_event
            if isinstance(raw_event, ParsedDepthEvent)
            else parse_futures_depth_event(
                raw_event,
                expected_symbol=self.symbol,
                received_at_ms=received_at_ms,
            )
        )
        if event is None:
            with self._lock:
                self._dropped_invalid_events += 1
            return False

        cb_payload = None
        resync_reason: Optional[str] = None

        with self._lock:
            if self._state in (SyncState.UNSYNCED, SyncState.BUFFERING, SyncState.RESYNCING, SyncState.DISCONNECTED):
                if self._state == SyncState.UNSYNCED:
                    self._state = SyncState.BUFFERING
                self._buffer.append(event)
                return True

            if self._state == SyncState.SYNCING:
                # Aguardando primeiro evento bridge após apply_snapshot sem buffer
                if event.final_update_id < self._last_snapshot_id:
                    self._dropped_stale_events += 1
                    return False
                if event.first_update_id <= self._last_snapshot_id <= event.final_update_id:
                    cb_payload = self._apply_event_locked(event, is_bridge=True)
                    if cb_payload is None:
                        resync_reason = self._last_error or "invalid_bridge_state"
                    else:
                        self._state = SyncState.SYNCHRONIZED
                        self._needs_resync = False
                        self._last_error = None
                else:
                    self._gap_count += 1
                    resync_reason = (
                        f"bridge_gap: U={event.first_update_id} > snap={self._last_snapshot_id}"
                    )

            elif self._state == SyncState.SYNCHRONIZED:
                # Duplicado ou atrasado
                if event.final_update_id <= self._last_u:
                    self._dropped_stale_events += 1
                    return False

                ok, reason = self._check_sequence_locked(event)
                if not ok:
                    self._gap_count += 1
                    resync_reason = reason
                else:
                    cb_payload = self._apply_event_locked(event, is_bridge=False)
                    if cb_payload is None:
                        resync_reason = self._last_error or "book_integrity_failure"

        if resync_reason is not None:
            self.trigger_resync(resync_reason)
            return False

        if cb_payload is not None and self._on_synchronized_update is not None:
            prev_b, prev_a, new_b, new_a, ev = cb_payload
            try:
                self._on_synchronized_update(prev_b, prev_a, new_b, new_a, ev)
            except Exception as exc:
                logger.debug("L2Sync callback falhou: %s", exc)

        return True

    def _check_sequence_locked(self, event: ParsedDepthEvent) -> Tuple[bool, str]:
        """Valida continuidade sequencial Binance USD-M Futures (pu == prev_u)."""
        if event.prev_final_update_id is not None:
            if event.prev_final_update_id != self._last_u:
                return (
                    False,
                    f"pu_mismatch: pu={event.prev_final_update_id} != last_u={self._last_u}",
                )
            return True, ""

        if self.require_pu:
            return False, "missing_pu_in_futures_depth_event"

        # Fallback apenas quando explicitamente configurado (ex.: stream Spot)
        if event.first_update_id > self._last_u + 1:
            return (
                False,
                f"sequence_gap: U={event.first_update_id} > last_u+1={self._last_u + 1}",
            )
        return True, ""

    def _validate_event_timestamps_locked(self, event: ParsedDepthEvent) -> Tuple[bool, Optional[str]]:
        """F-8: valida timestamp T/E e monotonicidade ANTES de mutar o OrderBook."""
        ex_ts, ts_source = resolve_exchange_timestamp(event)
        if ex_ts is None or ts_source is None:
            self._invalid_timestamp_events_count += 1
            return False, "L2_INVALID_EVENT_TIMESTAMP"

        t_raw = event.transaction_time_ms
        e_raw = event.event_time_ms
        t_valid = isinstance(t_raw, int) and not isinstance(t_raw, bool) and t_raw >= 1_000_000_000_000
        e_valid = isinstance(e_raw, int) and not isinstance(e_raw, bool) and e_raw >= 1_000_000_000_000

        if t_valid and self._last_applied_t_ms is not None and t_raw < self._last_applied_t_ms:
            self._non_monotonic_t_count += 1
            return False, "L2_NON_MONOTONIC_TX_TIME"
        if e_valid and self._last_applied_e_ms is not None and e_raw < self._last_applied_e_ms:
            self._non_monotonic_e_count += 1
            return False, "L2_NON_MONOTONIC_EVENT_TIME"
        return True, None

    def _apply_event_locked(
        self,
        event: ParsedDepthEvent,
        *,
        is_bridge: bool,
    ) -> Optional[
        Tuple[
            List[Tuple[float, float]],
            List[Tuple[float, float]],
            List[Tuple[float, float]],
            List[Tuple[float, float]],
            ParsedDepthEvent,
        ]
    ]:
        """Valida timestamps (F-8) e aplica delta ao OrderBook sob lock."""
        ts_ok, ts_err = self._validate_event_timestamps_locked(event)
        if not ts_ok:
            self._last_error = ts_err
            logger.warning(
                "L2Sync [%s] rejeitou u=%s antes de alterar OrderBook: %s",
                self.symbol,
                event.final_update_id,
                ts_err,
            )
            return None

        prev_g_bid, prev_g_ask = self.orderbook.get_guaranteed_depth_counts()
        prev_bids, prev_asks = self.orderbook.get_top_levels(self.callback_depth)
        new_bids_all, new_asks_all = self.orderbook.apply_validated_delta(
            bids_delta=event.bids,
            asks_delta=event.asks,
            final_update_id=event.final_update_id,
            event_time_ms=event.event_time_ms,
        )

        if not self.orderbook.is_valid():
            self._last_error = (
                f"crossed_or_invalid_book_after_{'bridge' if is_bridge else 'delta'}_u={event.final_update_id}"
            )
            return None

        curr_g_bid, curr_g_ask = self.orderbook.get_guaranteed_depth_counts()
        event.prev_guaranteed_bid = prev_g_bid
        event.prev_guaranteed_ask = prev_g_ask
        event.curr_guaranteed_bid = curr_g_bid
        event.curr_guaranteed_ask = curr_g_ask
        event.sync_epoch = self._sync_epoch

        self._last_u = event.final_update_id
        self._last_local_update_ms = event.received_at_ms
        self._last_local_update_mono_ns = time.monotonic_ns()
        if event.transaction_time_ms is not None and event.transaction_time_ms >= 1_000_000_000_000:
            self._last_applied_t_ms = event.transaction_time_ms
        if event.event_time_ms is not None and event.event_time_ms >= 1_000_000_000_000:
            self._last_applied_e_ms = event.event_time_ms
            self._last_event_time_ms = event.event_time_ms
        self._applied_events += 1

        # Avalia necessidade de refresh de snapshot por erosão da profundidade garantida
        # Anti-loop: só sinaliza refresh se o snapshot anterior tinha mais níveis do que restam agora
        # E o cooldown mínimo entre refreshes por profundidade já expirou.
        curr_min_g = min(curr_g_bid, curr_g_ask)
        recoverable_cap = max(
            self._initial_snapshot_min_levels,
            self.snapshot_limit or 0,
        )
        effective_target = min(self.target_guaranteed_depth, recoverable_cap) if recoverable_cap > 0 else 0
        if curr_min_g < effective_target:
            if (event.received_at_ms - self._last_depth_resync_ms) >= self.min_depth_resync_cooldown_ms:
                self._needs_depth_refresh = True
        else:
            self._needs_depth_refresh = False

        return (
            prev_bids,
            prev_asks,
            new_bids_all[: self.callback_depth],
            new_asks_all[: self.callback_depth],
            event,
        )

    def mark_depth_refresh_started(self, now_ms: Optional[int] = None) -> None:
        """Registra início de um refresh de snapshot motivado por erosão de profundidade."""
        with self._lock:
            self._last_depth_resync_ms = int(now_ms) if now_ms is not None else int(time.time() * 1000)
            self._depth_resync_count += 1
            self._needs_depth_refresh = False

    # --- Saúde / Diagnóstico ---

    def get_health(
        self,
        now_ms: Optional[int] = None,
        *,
        now_mono_ns: Optional[int] = None,
    ) -> SyncHealth:
        with self._lock:
            if now_ms is None:
                # F-3: relógio monotônico quando now_ms=None (imune a saltos de wall clock)
                age_ms = self.get_stream_age_monotonic_ms(now_mono_ns=now_mono_ns)
            else:
                age_ms = (
                    now_ms - self._last_local_update_ms
                    if self._last_local_update_ms is not None
                    else None
                )
            is_valid = self.orderbook.is_valid()
            g_bid, g_ask = self.orderbook.get_guaranteed_depth_counts()
            return SyncHealth(
                state=self._state.value,
                symbol=self.symbol,
                is_synchronized=(self._state == SyncState.SYNCHRONIZED and is_valid),
                is_book_valid=is_valid,
                last_update_id=self._last_u,
                last_snapshot_id=self._last_snapshot_id,
                last_event_time_ms=self._last_event_time_ms,
                last_local_update_ms=self._last_local_update_ms,
                age_ms=age_ms,
                buffered_events=len(self._buffer),
                applied_events=self._applied_events,
                dropped_stale_events=self._dropped_stale_events,
                dropped_invalid_events=self._dropped_invalid_events,
                gap_count=self._gap_count,
                resync_count=self._resync_count,
                reconnect_count=self._reconnect_count,
                bid_levels=len(self.orderbook.bids),
                ask_levels=len(self.orderbook.asks),
                last_error=self.last_error_for_health_locked(g_bid, g_ask),
                guaranteed_bid_levels=g_bid,
                guaranteed_ask_levels=g_ask,
                bid_depth_truncated=bool(getattr(self.orderbook, "_bid_depth_truncated", False)),
                ask_depth_truncated=bool(getattr(self.orderbook, "_ask_depth_truncated", False)),
                needs_depth_refresh=self._needs_depth_refresh,
                depth_resync_count=self._depth_resync_count,
            )

    def last_error_for_health_locked(self, g_bid: int, g_ask: int) -> Optional[str]:
        if self._last_error:
            return self._last_error
        if self._state == SyncState.SYNCHRONIZED and (g_bid < 1 or g_ask < 1):
            return f"top1_guaranteed_depth_exhausted:bid={g_bid},ask={g_ask}"
        return None
