"""Detecção de continuidade de stream e carimbo de qualidade por janela.

O ``ContinuityTracker`` mantém época/segmento, warmup, high-water de IDs
separado do ``TradeDeduplicator`` e lacunas por ``aggTrade``/sequência bruta.
Não lê ``FORENSIC_CAPTURE``, não usa relógio de processamento e não compartilha
estado mutável com o worker.
"""

from __future__ import annotations

import threading
from collections import deque
from dataclasses import dataclass, field, replace
from typing import Any, Deque, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple

from common.continuity_quality import (
    CRITICAL_FLOW_WINDOWS,
    REASON_CVD_RESET,
    REASON_FLOW_INTEGRITY_PARTIAL,
    REASON_INVALID_TRADE_ID,
    REASON_MISSING_TRADE_ID,
    REASON_OUT_OF_ORDER_CLAMP,
    REASON_PARTIAL_RECONNECT,
    REASON_PARTIAL_STARTUP,
    REASON_QUALITY_UNKNOWN,
    REASON_QUEUE_DROP,
    REASON_SHUTDOWN_PARTIAL,
    REASON_STREAM_GAP,
    REASON_WARMUP_INICIAL,
    REASON_WARMUP_RECONNECT,
    STATUS_FULL,
    STATUS_PARTIAL,
    STATUS_UNKNOWN,
    STATUS_WARMUP,
    ContinuityQuality,
    canonical_reasons,
    flow_integrity_all_full,
    max_status,
)

FLUSH_RECONNECT = "RECONNECT"
FLUSH_SHUTDOWN = "SHUTDOWN"
WARMUP_INITIAL = "INITIAL"
WARMUP_RECONNECT = "RECONNECT"

_DEFAULT_MAX_PENDING_IDS = 4096
_DEFAULT_MAX_INCIDENTS = 1024


@dataclass(frozen=True)
class WindowEnvelope:
    """Unidade imutável de trabalho do ``WindowProcessor``."""

    window_uid: Optional[str]
    symbol: str
    source: str
    connection_epoch: int
    segment_id: Optional[str]
    close_ms: int
    open_ms: int
    closed_at_ms: int
    trades: Tuple[Dict[str, Any], ...]
    quality: ContinuityQuality
    enqueue_seq: int
    flush_kind: Optional[str] = None
    orderbook_freshness: Optional[Dict[str, Any]] = None
    detected_at_mono_ns: Optional[int] = None
    detected_at_clock_domain: Optional[str] = None

    @property
    def trade_count(self) -> int:
        return len(self.trades)

    @property
    def effective_decision_eligible(self) -> bool:
        """Elegibilidade combinada (continuidade de trades + freshness do book quando consumido)."""
        if not bool(self.quality.decision_eligible):
            return False
        if self.orderbook_freshness is not None:
            return bool(self.orderbook_freshness.get("fresh_for_decision", False))
        return True

    def with_orderbook_freshness(
        self, freshness: Optional[Mapping[str, Any]]
    ) -> "WindowEnvelope":
        """Retorna cópia com metadados de freshness do orderbook sem rebaixar a continuidade dos trades."""
        frozen_freshness = dict(freshness) if isinstance(freshness, Mapping) else None
        return replace(self, orderbook_freshness=frozen_freshness)

    def __len__(self) -> int:
        return len(self.trades)

    def __iter__(self):
        return iter(self.trades)


@dataclass(frozen=True)
class TickContinuity:
    """Payload leve anexado ao ``norm``/tick de mercado."""

    connection_epoch: int
    segment_id: Optional[str]
    is_first_after_open: bool = False
    new_incident_ids: Tuple[str, ...] = ()
    active_incident_ids: Tuple[str, ...] = ()
    crossed_incident_ids: Tuple[str, ...] = ()
    gap_just_detected: bool = False
    quality_unknown_reason: Optional[str] = None
    stream_gap: bool = False
    gap: Optional[Dict[str, Any]] = None
    window_uid: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        payload = {
            "connection_epoch": self.connection_epoch,
            "segment_id": self.segment_id,
            "is_first_after_open": self.is_first_after_open,
            "new_incident_ids": list(self.new_incident_ids),
            "active_incident_ids": list(self.active_incident_ids),
            "crossed_incident_ids": list(self.crossed_incident_ids),
            "gap_just_detected": self.gap_just_detected,
            "quality_unknown_reason": self.quality_unknown_reason,
            "stream_gap": self.stream_gap,
            "gap": self.gap,
            "incident_ids": list(self.active_incident_ids or self.crossed_incident_ids),
            "window_uid": self.window_uid,
        }
        return payload


def _int_or_none(value: Any) -> Optional[int]:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    return None


def _strict_id(value: Any) -> Tuple[Optional[int], str]:
    """Retorna (id, status) com status em valid|missing|invalid."""
    if value is None:
        return None, "missing"
    if isinstance(value, bool):
        return None, "invalid"
    if isinstance(value, int):
        return (value, "valid") if value >= 0 else (None, "invalid")
    if isinstance(value, float) and value.is_integer():
        iv = int(value)
        return (iv, "valid") if iv >= 0 else (None, "invalid")
    if isinstance(value, str):
        s = value.strip()
        if not s:
            return None, "missing"
        if s.isdigit():
            return int(s), "valid"
        return None, "invalid"
    return None, "invalid"


@dataclass
class _PendingGap:
    """Lacuna ainda não confirmada (janela de reordenação)."""

    gap_start_ms: int
    first_observed_at_ms: int
    last_observed_at_ms: int
    deadline_ms: int
    detected_by: Set[str] = field(default_factory=set)
    missing_agg: Set[int] = field(default_factory=set)
    missing_seq: Set[int] = field(default_factory=set)
    first_missing_agg: Optional[int] = None
    last_missing_agg: Optional[int] = None
    agg_count: Optional[int] = None
    first_missing_seq: Optional[int] = None
    last_missing_seq: Optional[int] = None
    seq_count: Optional[int] = None
    agg_capped: bool = False
    seq_capped: bool = False
    contiguous_after: bool = False

    def add_agg_range(self, start: int, end: int, cap: int) -> None:
        count = max(0, end - start + 1)
        if count <= 0:
            return
        self.detected_by.add("agg_id")
        self.first_missing_agg = (
            start if self.first_missing_agg is None else min(self.first_missing_agg, start)
        )
        self.last_missing_agg = (
            end if self.last_missing_agg is None else max(self.last_missing_agg, end)
        )
        self.agg_count = count if self.agg_count is None else self.agg_count + count
        if count <= cap and not self.agg_capped and len(self.missing_agg) + count <= cap:
            self.missing_agg.update(range(start, end + 1))
        else:
            self.agg_capped = True
            self.missing_agg.clear()

    def add_seq_range(self, start: int, end: int, cap: int) -> None:
        count = max(0, end - start + 1)
        if count <= 0:
            return
        self.detected_by.add("trade_seq")
        self.first_missing_seq = (
            start
            if self.first_missing_seq is None
            else min(self.first_missing_seq, start)
        )
        self.last_missing_seq = (
            end if self.last_missing_seq is None else max(self.last_missing_seq, end)
        )
        self.seq_count = count if self.seq_count is None else self.seq_count + count
        if count <= cap and not self.seq_capped and len(self.missing_seq) + count <= cap:
            self.missing_seq.update(range(start, end + 1))
        else:
            self.seq_capped = True
            self.missing_seq.clear()

    def resolve_agg(self, value: int) -> None:
        if self.agg_count is None or self.agg_count <= 0:
            return
        if self.agg_capped:
            if (
                self.first_missing_agg is not None
                and self.last_missing_agg is not None
                and self.first_missing_agg <= value <= self.last_missing_agg
            ):
                self.agg_count = max(0, self.agg_count - 1)
            return
        if value in self.missing_agg:
            self.missing_agg.discard(value)
            self.agg_count = max(0, self.agg_count - 1)
            if self.missing_agg:
                self.first_missing_agg = min(self.missing_agg)
                self.last_missing_agg = max(self.missing_agg)
            else:
                self.first_missing_agg = None
                self.last_missing_agg = None

    def resolve_seq(self, value: int) -> None:
        if self.seq_count is None or self.seq_count <= 0:
            return
        if self.seq_capped:
            if (
                self.first_missing_seq is not None
                and self.last_missing_seq is not None
                and self.first_missing_seq <= value <= self.last_missing_seq
            ):
                self.seq_count = max(0, self.seq_count - 1)
            return
        if value in self.missing_seq:
            self.missing_seq.discard(value)
            self.seq_count = max(0, self.seq_count - 1)
            if self.missing_seq:
                self.first_missing_seq = min(self.missing_seq)
                self.last_missing_seq = max(self.missing_seq)
            else:
                self.first_missing_seq = None
                self.last_missing_seq = None

    @property
    def empty(self) -> bool:
        agg_empty = self.agg_count is None or self.agg_count <= 0
        seq_empty = self.seq_count is None or self.seq_count <= 0
        return agg_empty and seq_empty


class ContinuityTracker:
    """Estado de continuidade de um stream ``(symbol, source)``.

    O high-water é separado do ``TradeDeduplicator`` e nunca é resetado em
    reconexão. É thread-safe por RLock.
    """

    def __init__(
        self,
        *,
        symbol: str,
        source: str = "fut_agg",
        window_ms: int = 60_000,
        warmup_windows: Optional[int] = None,
        warmup_required: Optional[int] = None,
        warmup_initial_windows: Optional[int] = None,
        warmup_reconnect_windows: Optional[int] = None,
        gap_reorder_grace_ms: int = 5_000,
        max_pending_ids: int = _DEFAULT_MAX_PENDING_IDS,
        max_incidents: int = _DEFAULT_MAX_INCIDENTS,
        critical_flow_windows: Sequence[str] = CRITICAL_FLOW_WINDOWS,
        incident_registry: Optional[Any] = None,
    ) -> None:
        self.symbol = str(symbol)
        self.source = str(source)
        self.window_ms = int(window_ms)
        required = warmup_windows if warmup_windows is not None else warmup_required
        base_required = max(0, int(required if required is not None else 3))
        self.warmup_required = base_required
        self.warmup_initial_required = max(
            0,
            int(
                warmup_initial_windows
                if warmup_initial_windows is not None
                else base_required
            ),
        )
        self.warmup_reconnect_required = max(
            0,
            int(
                warmup_reconnect_windows
                if warmup_reconnect_windows is not None
                else base_required
            ),
        )
        self.gap_reorder_grace_ms = max(0, int(gap_reorder_grace_ms))
        self.max_pending_ids = max(1, int(max_pending_ids))
        self.max_incidents = max(1, int(max_incidents))
        self.critical_flow_windows = tuple(critical_flow_windows)
        self.incident_registry = incident_registry

        self._lock = threading.RLock()
        self.connection_epoch = 0
        self.segment_start_ms: Optional[int] = None
        self.segment_id: Optional[str] = None
        self._segment_open = False
        self._first_open_done = False
        self._reconnect_armed = False
        self._open_at_ms: Optional[int] = None
        self._close_at_ms: Optional[int] = None
        self._shutdown_at_ms: Optional[int] = None

        self._warmup_kind: Optional[str] = None
        self._warmup_remaining = 0
        self._warmup_index = 0
        self._warmup_started_at_ms: Optional[int] = None
        self._queue_drop_recovery_remaining = 0

        self._high_water_a: Optional[int] = None
        self._high_water_l: Optional[int] = None
        self.last_accepted_ts: Optional[int] = None
        self._pending: Optional[_PendingGap] = None
        self._incidents: List[Dict[str, Any]] = []
        self._last_incident_id: Optional[str] = None
        self._recent_incident_ids: Deque[str] = deque(maxlen=256)

        self._missing_id_total = 0
        self._invalid_id_total = 0
        self._out_of_order_total = 0
        self._window_flags: Set[str] = set()
        self._window_missing_id = 0
        self._window_invalid_id = 0
        self._window_seq_unknown = False
        self._window_out_of_order = False
        self._last_observe_new_gap = False
        self._last_observe_first_after_open = False
        self._last_observe_unknown_reason: Optional[str] = None

    # ------------------------------------------------------------------
    # Compatibilidade de nomes (desenho 03_PONTOS §0.2)
    # ------------------------------------------------------------------
    def arm_reconnect(self, *, at_ms: Optional[int] = None) -> None:
        self.on_reconnect_scheduled(at_ms=at_ms)

    def on_shutdown(self, *, at_ms: Optional[int] = None) -> None:
        with self._lock:
            self._shutdown_at_ms = at_ms
            self._segment_open = False

    def record_queue_drop(self) -> None:
        """Marca lacuna por descarte de janela na fila sem afetar o estado do CVD.

        Reutiliza a janela de recuperação padrão do tracker
        (``warmup_reconnect_required`` / ``WARMUP_WINDOWS``). Novos descartes
        renovam o prazo de recuperação.
        """
        with self._lock:
            self._queue_drop_recovery_remaining = max(
                self._queue_drop_recovery_remaining,
                self.warmup_reconnect_required,
            )

    # ------------------------------------------------------------------
    # Conexão / época / segmento
    # ------------------------------------------------------------------
    def on_open(
        self, *, at_ms: Optional[int] = None, first_open: Optional[bool] = None
    ) -> Dict[str, Any]:
        """Registra um ``on_open`` real: incrementa época e cria novo segmento."""
        with self._lock:
            first = (not self._first_open_done) if first_open is None else bool(first_open)
            was_armed = self._reconnect_armed
            self._first_open_done = True
            self.connection_epoch += 1
            self.segment_start_ms = None
            self.segment_id = None
            self._segment_open = True
            self._open_at_ms = at_ms
            self._close_at_ms = None
            self._last_observe_first_after_open = False

            if first:
                self._warmup_kind = WARMUP_INITIAL
                self._warmup_remaining = self.warmup_initial_required
                self._warmup_index = 0
                self._warmup_started_at_ms = at_ms if at_ms is not None else None
            elif was_armed or self.connection_epoch > 1:
                # Confirma o warmup de reconexão (não arma duas vezes).
                self._warmup_kind = WARMUP_RECONNECT
                self._warmup_remaining = self.warmup_reconnect_required
                self._warmup_index = 0
                self._warmup_started_at_ms = at_ms if at_ms is not None else None
            self._reconnect_armed = False
            return {
                "connection_epoch": self.connection_epoch,
                "warmup_kind": self._warmup_kind,
                "warmup_remaining": self._warmup_remaining,
                "segment_id": self.segment_id,
            }

    def on_reconnect_scheduled(self, *, at_ms: Optional[int] = None) -> None:
        """Arma warmup de reconexão. NÃO incrementa época nem limpa dados."""
        with self._lock:
            self._reconnect_armed = True
            self._warmup_kind = WARMUP_RECONNECT
            self._warmup_remaining = self.warmup_reconnect_required
            self._warmup_index = 0
            self._warmup_started_at_ms = at_ms if at_ms is not None else None

    def on_close(
        self, *, at_ms: Optional[int] = None, reason: str = "ws_close"
    ) -> None:
        """Marca o fim do segmento atual sem apagar high-water/lacunas."""
        with self._lock:
            self._segment_open = False
            self._close_at_ms = at_ms if at_ms is not None else self.last_accepted_ts

    def begin_segment(self, *, segment_start_ms: Optional[int] = None) -> None:
        """Inicia (ou confirma) o segmento atual; idempotente."""
        with self._lock:
            if segment_start_ms is None:
                return
            start = int(segment_start_ms)
            if self.segment_start_ms == start and self.segment_id:
                return
            self.segment_start_ms = start
            self.segment_id = (
                f"{self.symbol}:{self.source}:e{self.connection_epoch:06d}:{start}"
            )
            if self._warmup_started_at_ms is None:
                self._warmup_started_at_ms = start

    def _ensure_segment(self, T: int) -> bool:
        created = False
        if self.segment_start_ms is None:
            self.segment_start_ms = int(T)
            self.segment_id = (
                f"{self.symbol}:{self.source}:e{self.connection_epoch:06d}:"
                f"{self.segment_start_ms}"
            )
            created = True
            if self._warmup_started_at_ms is None:
                self._warmup_started_at_ms = int(T)
        return created

    # ------------------------------------------------------------------
    # Ingestão (somente trades aceitos pelo dedup)
    # ------------------------------------------------------------------
    def observe_trade(self, trade: Mapping[str, Any]) -> TickContinuity:
        """Observa um trade aceito em formato mapping. Nunca levanta exceção."""
        try:
            return self._observe_trade(trade)
        except Exception:
            with self._lock:
                self._window_flags.add(REASON_QUALITY_UNKNOWN)
                self._window_invalid_id += 1
                self._invalid_id_total += 1
                self._window_flags.add(REASON_INVALID_TRADE_ID)
                self._last_observe_unknown_reason = "observe_trade_exception"
                return self._tick_wrapper(first_after=False)

    def observe_accepted_trade(
        self,
        *,
        agg_id: Any = None,
        first_trade_id: Any = None,
        last_trade_id: Any = None,
        ts_ms: Any = None,
        dedup_outcome: Any = None,
        symbol: Optional[str] = None,
        source: Optional[str] = None,
        **extra: Any,
    ) -> TickContinuity:
        """Assinatura normativa do desenho; aceita aliases ``f``/``l``/``T``."""
        trade = {
            "a": agg_id,
            "f": first_trade_id if first_trade_id is not None else extra.get("f"),
            "l": last_trade_id if last_trade_id is not None else extra.get("l"),
            "T": ts_ms if ts_ms is not None else extra.get("T"),
            "dedup_outcome": dedup_outcome,
        }
        return self.observe_trade(trade)

    def _observe_trade(self, trade: Mapping[str, Any]) -> TickContinuity:
        with self._lock:
            self._last_observe_new_gap = False
            self._last_observe_first_after_open = False
            self._last_observe_unknown_reason = None

            dedup_outcome = trade.get("dedup_outcome")
            if dedup_outcome is not None:
                text = str(getattr(dedup_outcome, "value", dedup_outcome)).upper()
                if any(
                    token in text
                    for token in ("DUPLICATE", "REJECTED", "OUT_OF_WINDOW")
                ):
                    return self._tick_wrapper(first_after=False)

            T = _int_or_none(trade.get("T"))
            if T is None:
                T = _int_or_none(trade.get("T_raw"))
            if T is None:
                T = _int_or_none(trade.get("ts_ms"))
            if T is None:
                self._window_invalid_id += 1
                self._invalid_id_total += 1
                self._window_flags.add(REASON_INVALID_TRADE_ID)
                self._last_observe_unknown_reason = "invalid_trade_timestamp"
                return self._tick_wrapper(first_after=False)

            first_after_open = self._ensure_segment(T)

            # Extrai `a`: aceita `a`, `agg_id` ou `trade_id`.
            if "a" in trade:
                raw_a = trade.get("a")
            elif "agg_id" in trade:
                raw_a = trade.get("agg_id")
            else:
                raw_a = trade.get("trade_id")
            a, a_status = _strict_id(raw_a)
            if bool(trade.get("missing_id")):
                a, a_status = None, "missing"
            if bool(trade.get("invalid_id")):
                a, a_status = None, "invalid"

            if a_status == "invalid":
                self._window_invalid_id += 1
                self._invalid_id_total += 1
                self._window_flags.add(REASON_INVALID_TRADE_ID)
                self._last_observe_unknown_reason = "invalid_trade_id"
            elif a_status == "missing":
                self._window_missing_id += 1
                self._missing_id_total += 1
                self._window_flags.add(REASON_MISSING_TRADE_ID)
                self._last_observe_unknown_reason = "missing_trade_id"

            # Extrai f/l (sequência bruta). Ausência ⇒ não assumir 0.
            raw_f = trade.get("f", trade.get("first_trade_id"))
            raw_l = trade.get("l", trade.get("last_trade_id"))
            f, f_status = _strict_id(raw_f)
            last_seq, l_status = _strict_id(raw_l)
            seq_known = (
                f_status == "valid"
                and l_status == "valid"
                and f is not None
                and last_seq is not None
                and f <= last_seq
            )
            if not seq_known:
                if f_status == "invalid" or l_status == "invalid" or (
                    f_status == "valid" and l_status == "valid" and f is not None and last_seq is not None and f > last_seq
                ):
                    self._window_invalid_id += 1
                    self._invalid_id_total += 1
                    self._window_flags.add(REASON_INVALID_TRADE_ID)
                    self._last_observe_unknown_reason = (
                        self._last_observe_unknown_reason or "invalid_trade_seq"
                    )
                else:
                    # f/l ausentes: não fabricar missing_id/contagem. A
                    # janela fica UNKNOWN (qualidade desconhecida), mas o
                    # contador de IDs ausentes de `a` não é incrementado.
                    self._window_seq_unknown = True
                    self._last_observe_unknown_reason = (
                        self._last_observe_unknown_reason or "trade_seq_missing"
                    )

            prev_ts = self.last_accepted_ts
            prev_a = self._high_water_a
            prev_l = self._high_water_l

            if prev_ts is not None and T < prev_ts:
                self._out_of_order_total += 1
                self._window_out_of_order = True

            # Promove lacuna pendente cujo deadline expirou antes do trade atual.
            pending_existing = self._pending
            if (
                pending_existing is not None
                and not pending_existing.empty
                and T > pending_existing.deadline_ms
            ):
                self._promote_locked(
                    pending_existing,
                    status="OPEN" if not pending_existing.empty else "CLOSED",
                )
                pending_existing = None

            # Detecta trade contíguo após a revelação da lacuna (para fechar
            # incidente sem esperar novo hiato). Só marca, não promove antes do
            # grace/close.
            if (
                pending_existing is not None
                and not pending_existing.empty
                and prev_a is not None
                and a is not None
                and a == prev_a + 1
            ):
                pending_existing.contiguous_after = True
            if (
                pending_existing is not None
                and not pending_existing.empty
                and prev_l is not None
                and seq_known
                and f == prev_l + 1
            ):
                pending_existing.contiguous_after = True

            if prev_a is None:
                if a is not None:
                    self._high_water_a = a
            else:
                if a is not None:
                    if a > prev_a + 1:
                        self._merge_pending_agg(
                            prev_a + 1, a - 1, T, prev_ts, seq_known
                        )
                    elif a <= prev_a:
                        if self._pending is not None:
                            self._pending.resolve_agg(a)
                    self._high_water_a = max(prev_a, a)

            if seq_known and f is not None and last_seq is not None:
                if prev_l is None:
                    self._high_water_l = last_seq
                else:
                    if f > prev_l + 1:
                        seq_gap = f - prev_l - 1
                        a_is_contiguous = (
                            a is not None
                            and prev_a is not None
                            and a == prev_a + 1
                        )
                        # Lacuna unitária de sequência bruta com `a`
                        # contíguo é ID interno não-aggTrade do motor Binance
                        # (a captura A tem duas; a B tem quatro). Só é
                        # incidente se `a` não for contíguo, sequência >= 2,
                        # ou se já existe uma pendência material a agregar.
                        if seq_gap >= 2 or not a_is_contiguous or self._pending is not None:
                            self._merge_pending_seq(
                                prev_l + 1, f - 1, T, prev_ts, agg_known=a is not None
                            )
                    elif f <= prev_l:
                        if self._pending is not None:
                            for value in range(f, min(last_seq, prev_l) + 1):
                                self._pending.resolve_seq(value)
                    self._high_water_l = max(prev_l, last_seq)

            self.last_accepted_ts = (
                T if prev_ts is None else max(prev_ts, T)
            )

            if self._pending is not None and self._pending.empty:
                self._pending = None

            return self._tick_wrapper(first_after=first_after_open)

    def _merge_pending_agg(
        self,
        start: int,
        end: int,
        T: int,
        prev_ts: Optional[int],
        seq_known: bool,
    ) -> None:
        if self._pending is None:
            self._pending = _PendingGap(
                gap_start_ms=int(prev_ts if prev_ts is not None else T),
                first_observed_at_ms=int(T),
                last_observed_at_ms=int(T),
                deadline_ms=int(T) + self.gap_reorder_grace_ms,
            )
            self._last_observe_new_gap = True
        else:
            self._pending.last_observed_at_ms = max(
                self._pending.last_observed_at_ms, int(T)
            )
        self._pending.add_agg_range(int(start), int(end), self.max_pending_ids)
        if not seq_known:
            self._pending.seq_count = None

    def _merge_pending_seq(
        self,
        start: int,
        end: int,
        T: int,
        prev_ts: Optional[int],
        agg_known: bool,
    ) -> None:
        if self._pending is None:
            self._pending = _PendingGap(
                gap_start_ms=int(prev_ts if prev_ts is not None else T),
                first_observed_at_ms=int(T),
                last_observed_at_ms=int(T),
                deadline_ms=int(T) + self.gap_reorder_grace_ms,
            )
            self._last_observe_new_gap = True
        else:
            self._pending.last_observed_at_ms = max(
                self._pending.last_observed_at_ms, int(T)
            )
        pending = self._pending
        if pending.agg_count is None and pending.first_missing_agg is None:
            # Dimensão agg não observável neste trade; não fabricar 0.
            if not agg_known:
                pending.agg_count = None
            else:
                pending.agg_count = 0
                pending.detected_by.discard("agg_id")
        pending.add_seq_range(int(start), int(end), self.max_pending_ids)

    def _promote_locked(
        self, pending: _PendingGap, *, status: str
    ) -> Dict[str, Any]:
        incident = self._incident_payload(pending, status=status)
        self._pending = None
        self._last_incident_id = incident["incident_id"]
        self._incidents.append(incident)
        if len(self._incidents) > self.max_incidents:
            self._incidents = self._incidents[-self.max_incidents :]
        self._recent_incident_ids.append(incident["incident_id"])
        if self.incident_registry is not None:
            try:
                register = getattr(self.incident_registry, "record_incident", None)
                if callable(register):
                    register(dict(incident))
            except Exception:
                pass
        return dict(incident)

    # ------------------------------------------------------------------
    # Lacunas / incidentes
    # ------------------------------------------------------------------
    def _incident_payload(
        self,
        pending: _PendingGap,
        *,
        status: str = "OPEN",
        at_ms: Optional[int] = None,
    ) -> Dict[str, Any]:
        start_ms = int(pending.gap_start_ms)
        end_ms = int(pending.last_observed_at_ms)
        if end_ms < start_ms:
            end_ms = start_ms
        first_agg = pending.first_missing_agg
        last_agg = pending.last_missing_agg
        first_seq = pending.first_missing_seq
        last_seq = pending.last_missing_seq
        if first_agg is not None and last_agg is not None:
            incident_id = f"gap:{self.symbol}:{self.source}:{first_agg}:{last_agg}"
        elif first_seq is not None and last_seq is not None:
            incident_id = (
                f"gap:{self.symbol}:{self.source}:seq{first_seq}:{last_seq}"
            )
        else:
            incident_id = f"gap:{self.symbol}:{self.source}:{end_ms}"
        detected_by = sorted(pending.detected_by)
        return {
            "incident_id": incident_id,
            "status": status,
            "gap_start_ms": start_ms,
            "gap_end_ms": end_ms,
            "duration_ms": max(0, end_ms - start_ms),
            "agg_id_gap_count": pending.agg_count,
            "trade_seq_gap_count": pending.seq_count,
            "first_missing_agg_id": first_agg,
            "last_missing_agg_id": last_agg,
            "first_missing_trade_seq": first_seq,
            "last_missing_trade_seq": last_seq,
            "detected_by": detected_by,
        }

    def promote_pending(
        self, *, at_ms: Optional[int] = None, status: str = "OPEN"
    ) -> Optional[Dict[str, Any]]:
        """Promove a lacuna pendente a incidente (usado no close)."""
        with self._lock:
            pending = self._pending
            if pending is None or pending.empty:
                self._pending = None
                return None
            if status == "OPEN" and pending.contiguous_after:
                status = "CLOSED"
            return self._promote_locked(pending, status=status)

    def _overlapping_incidents(
        self, open_ms: int, close_ms: int
    ) -> List[Dict[str, Any]]:
        result: List[Dict[str, Any]] = []
        for incident in self._incidents:
            gap_start = incident.get("gap_start_ms")
            gap_end = incident.get("gap_end_ms")
            if gap_start is None or gap_end is None:
                continue
            if gap_start <= close_ms and gap_end >= open_ms:
                result.append(dict(incident))
        return result

    def _merge_gap_payload(
        self, incidents: Sequence[Mapping[str, Any]]
    ) -> Optional[Dict[str, Any]]:
        if not incidents:
            return None
        if len(incidents) == 1:
            return dict(incidents[0])
        starts = [int(i["gap_start_ms"]) for i in incidents]
        ends = [int(i["gap_end_ms"]) for i in incidents]
        agg_counts = [i.get("agg_id_gap_count") for i in incidents]
        seq_counts = [i.get("trade_seq_gap_count") for i in incidents]
        first_aggs = [
            i.get("first_missing_agg_id")
            for i in incidents
            if i.get("first_missing_agg_id") is not None
        ]
        last_aggs = [
            i.get("last_missing_agg_id")
            for i in incidents
            if i.get("last_missing_agg_id") is not None
        ]
        first_seqs = [
            i.get("first_missing_trade_seq")
            for i in incidents
            if i.get("first_missing_trade_seq") is not None
        ]
        last_seqs = [
            i.get("last_missing_trade_seq")
            for i in incidents
            if i.get("last_missing_trade_seq") is not None
        ]
        detected: Set[str] = set()
        for incident in incidents:
            detected.update(incident.get("detected_by") or ())
        return {
            "incident_id": str(incidents[0]["incident_id"]),
            "status": "OPEN"
            if any(i.get("status") == "OPEN" for i in incidents)
            else "CLOSED",
            "gap_start_ms": min(starts),
            "gap_end_ms": max(ends),
            "duration_ms": max(0, max(ends) - min(starts)),
            "agg_id_gap_count": (
                None
                if any(c is None for c in agg_counts)
                else sum(int(c) for c in agg_counts)
            ),
            "trade_seq_gap_count": (
                None
                if any(c is None for c in seq_counts)
                else sum(int(c) for c in seq_counts)
            ),
            "first_missing_agg_id": min(first_aggs) if first_aggs else None,
            "last_missing_agg_id": max(last_aggs) if last_aggs else None,
            "first_missing_trade_seq": min(first_seqs) if first_seqs else None,
            "last_missing_trade_seq": max(last_seqs) if last_seqs else None,
            "detected_by": sorted(detected),
        }

    def open_incident_ids(self, *, open_ms: int, close_ms: int) -> Tuple[str, ...]:
        with self._lock:
            return tuple(
                sorted(
                    {
                        str(i["incident_id"])
                        for i in self._overlapping_incidents(open_ms, close_ms)
                        if i.get("status") == "OPEN"
                    }
                )
            )

    def _tick_wrapper(self, *, first_after: bool) -> TickContinuity:
        with self._lock:
            gap: Optional[Dict[str, Any]] = None
            active_ids: List[str] = []
            new_ids: List[str] = []
            if self._pending is not None and not self._pending.empty:
                gap = self._incident_payload(
                    self._pending,
                    at_ms=self._pending.last_observed_at_ms,
                    status="OPEN",
                )
                active_ids.append(str(gap["incident_id"]))
                if self._last_observe_new_gap:
                    new_ids.append(str(gap["incident_id"]))
            else:
                # Incidente aberto mais recente permanece ativo até fechar.
                for incident in reversed(self._incidents):
                    if incident.get("status") == "OPEN":
                        if (
                            self.last_accepted_ts is None
                            or int(incident.get("gap_start_ms", 0))
                            <= int(self.last_accepted_ts)
                        ):
                            gap = dict(incident)
                            active_ids.append(str(incident["incident_id"]))
                            if self._last_observe_new_gap:
                                new_ids.append(str(incident["incident_id"]))
                            break
            unknown_reason = None
            if self._window_missing_id:
                unknown_reason = "missing_trade_id"
            elif self._window_invalid_id:
                unknown_reason = "invalid_trade_id"
            elif self._window_seq_unknown:
                unknown_reason = "trade_seq_missing"
            return TickContinuity(
                connection_epoch=self.connection_epoch,
                segment_id=self.segment_id,
                is_first_after_open=bool(first_after),
                new_incident_ids=tuple(sorted(set(new_ids))),
                active_incident_ids=tuple(sorted(set(active_ids))),
                crossed_incident_ids=tuple(sorted(set(active_ids))),
                gap_just_detected=bool(self._last_observe_new_gap),
                quality_unknown_reason=unknown_reason,
                stream_gap=gap is not None,
                gap=gap,
                window_uid=None,
            )

    def tick_continuity(self) -> Dict[str, Any]:
        """Payload dict de continuidade anexado ao ``norm`` do trade."""
        return self._tick_wrapper(first_after=False).to_dict()

    def flow_gap_flags(self, *, close_ms: int) -> Dict[str, bool]:
        """Flags de travessia de lacuna para o checkpoint de fluxo."""
        with self._lock:
            window_start = int(close_ms) - self.window_ms
            pending = self._pending
            pending_gap = None
            if pending is not None and not pending.empty:
                pending_gap = self._incident_payload(pending, status="OPEN")
            incidents = [dict(i) for i in self._incidents]
            total_crosses = bool(incidents) or pending_gap is not None
            seg_start = self.segment_start_ms
            segment_crosses = pending_gap is not None and (
                (
                    int(pending_gap["gap_end_ms"]) >= window_start
                    and int(pending_gap["gap_start_ms"]) <= close_ms
                )
                or (
                    seg_start is not None
                    and int(pending_gap["gap_start_ms"]) >= int(seg_start)
                )
            )
            if not segment_crosses:
                for incident in incidents:
                    g_start = int(incident.get("gap_start_ms", 0))
                    g_end = int(incident.get("gap_end_ms", 0))
                    if (g_start <= close_ms and g_end >= window_start) or (
                        seg_start is not None and g_start >= int(seg_start)
                    ):
                        segment_crosses = True
                        break
            return {
                "cvd_total_crosses_gap": bool(total_crosses),
                "cvd_segment_crosses_gap": bool(segment_crosses),
            }

    def close_incidents_through(self, close_ms: int) -> None:
        """Fecha incidentes já incorporados a uma janela fechada."""
        with self._lock:
            for incident in self._incidents:
                if (
                    incident.get("status") == "OPEN"
                    and int(incident.get("gap_end_ms", 0)) <= close_ms
                ):
                    incident["status"] = "CLOSED"

    # ------------------------------------------------------------------
    # Carimbo de fechamento
    # ------------------------------------------------------------------
    def stamp_close(
        self,
        *,
        close_ms: int,
        trades_summary: Any = None,
        open_ms: Optional[int] = None,
        trades: Optional[Sequence[Mapping[str, Any]]] = None,
        flow_checkpoint: Optional[Mapping[str, Any]] = None,
        flush_kind: Optional[str] = None,
        closed_at_ms: Optional[int] = None,
        extra_reasons: Iterable[str] = (),
    ) -> ContinuityQuality:
        """Carimba a janela no fechamento, antes de enfileirar."""
        with self._lock:
            source_trades = trades if trades is not None else trades_summary
            nominal_end = int(close_ms)
            window_start = nominal_end - self.window_ms

            observed: List[Mapping[str, Any]] = []
            observed_vol: Optional[float] = None
            if isinstance(source_trades, Mapping):
                summary = source_trades
                observed_count = _int_or_none(summary.get("observed_trade_count"))
                first_ts = _int_or_none(summary.get("first_trade_ts"))
                last_ts = _int_or_none(summary.get("last_trade_ts"))
                first_id = _int_or_none(summary.get("first_trade_id"))
                last_id = _int_or_none(summary.get("last_trade_id"))
                observed_agg = _int_or_none(summary.get("observed_agg_id_count"))
                raw_vol = summary.get("observed_volume")
                if isinstance(raw_vol, (int, float)) and not isinstance(raw_vol, bool):
                    observed_vol = round(float(raw_vol), 9)
                ids = [i for i in (first_id, last_id) if i is not None]
                if observed_count is None:
                    observed_count = 0
            else:
                observed = [
                    t
                    for t in (source_trades or [])
                    if isinstance(t, Mapping)
                ]
                observed_count = len(observed)
                vol_acc = 0.0
                vol_seen = False
                for t in observed:
                    if "q" in t and t.get("q") is not None:
                        try:
                            vol_acc += float(t["q"])
                            vol_seen = True
                        except (TypeError, ValueError):
                            pass
                if vol_seen:
                    observed_vol = round(vol_acc, 9)
                elif observed_count == 0:
                    observed_vol = 0.0
                ts_values = [
                    T
                    for T in (_int_or_none(t.get("T")) for t in observed)
                    if T is not None
                ]
                first_ts = min(ts_values) if ts_values else None
                last_ts = max(ts_values) if ts_values else None
                ids = [
                    a
                    for a in (
                        _int_or_none(t.get("a", t.get("trade_id")))
                        for t in observed
                    )
                    if a is not None and a >= 0
                ]
                observed_agg = len(ids)
                first_id = min(ids) if ids else None
                last_id = max(ids) if ids else None

            if closed_at_ms is not None:
                closed_at = _int_or_none(closed_at_ms) or nominal_end
            elif flush_kind in (FLUSH_RECONNECT, FLUSH_SHUTDOWN):
                closed_at = last_ts if last_ts is not None else nominal_end
            else:
                closed_at = nominal_end

            coverage: Dict[str, Any] = {
                "observed_trade_count": observed_count,
                "observed_agg_id_count": observed_agg,
                "first_trade_id": first_id,
                "last_trade_id": last_id,
                "first_trade_ts": first_ts,
                "last_trade_ts": last_ts,
                "expected_trade_count": None,
                "coverage_ratio": None,
                "coverage_basis": "unknown",
            }
            if observed_vol is not None:
                coverage["observed_volume"] = observed_vol

            reasons: List[str] = list(extra_reasons)
            unknown_reason: Optional[str] = None

            segment_id = self.segment_id
            segment_start = self.segment_start_ms
            window_uid = (
                f"{segment_id}:w{nominal_end}"
                if segment_id and segment_start is not None
                else None
            )

            warmup_payload: Optional[Dict[str, Any]] = None
            if self._warmup_remaining > 0 and self._warmup_kind is not None:
                self._warmup_index += 1
                _required = (
                    self.warmup_initial_required
                    if self._warmup_kind == WARMUP_INITIAL
                    else self.warmup_reconnect_required
                )
                warmup_payload = {
                    "kind": self._warmup_kind,
                    "index": self._warmup_index,
                    "required": _required,
                    "started_at_ms": (
                        self._warmup_started_at_ms
                        if self._warmup_started_at_ms is not None
                        else segment_start
                    ),
                }
                reasons.append(
                    REASON_WARMUP_INICIAL
                    if self._warmup_kind == WARMUP_INITIAL
                    else REASON_WARMUP_RECONNECT
                )

            partial_kinds: List[str] = []
            if flush_kind == FLUSH_RECONNECT:
                partial_kinds.append("RECONNECT")
                reasons.append(REASON_PARTIAL_RECONNECT)
            elif flush_kind == FLUSH_SHUTDOWN:
                partial_kinds.append("SHUTDOWN")
                reasons.append(REASON_SHUTDOWN_PARTIAL)

            if segment_start is not None and segment_start > window_start:
                if self._warmup_kind == WARMUP_RECONNECT or self.connection_epoch > 1:
                    partial_kinds.append("RECONNECT")
                    reasons.append(REASON_PARTIAL_RECONNECT)
                elif self._warmup_kind == WARMUP_INITIAL or self.connection_epoch <= 1:
                    partial_kinds.append("STARTUP")
                    reasons.append(REASON_PARTIAL_STARTUP)

            if self._window_missing_id:
                reasons.append(REASON_MISSING_TRADE_ID)
                unknown_reason = "missing_trade_id"
            if self._window_invalid_id:
                reasons.append(REASON_INVALID_TRADE_ID)
                unknown_reason = "invalid_trade_id"
            if self._window_seq_unknown:
                # f/l ausentes: UNKNOWN sem fabricar MISSING_TRADE_ID (que é
                # reservado a `a` ausente).
                unknown_reason = unknown_reason or "trade_seq_missing"
            if self._window_out_of_order or (
                REASON_OUT_OF_ORDER_CLAMP in self._window_flags
            ):
                reasons.append(REASON_OUT_OF_ORDER_CLAMP)

            queue_drop_active = self._queue_drop_recovery_remaining > 0
            if queue_drop_active:
                reasons.append(REASON_QUEUE_DROP)
                unknown_reason = unknown_reason or "queue_drop"

            # Promove pendente no fechamento; incidentes fechados ainda
            # contaminam janelas cujo intervalo intersecta.
            if self._pending is not None and not self._pending.empty:
                self.promote_pending(at_ms=nominal_end)
            overlapping = self._overlapping_incidents(window_start, nominal_end)
            gap_payload = self._merge_gap_payload(overlapping)
            if gap_payload is not None:
                reasons.append(REASON_STREAM_GAP)
                partial_kinds.append("STREAM_GAP")
                if self._window_seq_unknown:
                    gap_payload["trade_seq_gap_count"] = None

            flow_ok = isinstance(flow_checkpoint, Mapping)
            checkpoint_ms = (
                _int_or_none(flow_checkpoint.get("checkpoint_ms"))
                if flow_ok
                else None
            )
            integrity_ok = flow_ok and flow_integrity_all_full(
                flow_checkpoint, self.critical_flow_windows
            )
            if not flow_ok or checkpoint_ms != nominal_end:
                reasons.append(REASON_FLOW_INTEGRITY_PARTIAL)
                unknown_reason = unknown_reason or "flow_checkpoint"
            elif not integrity_ok and not (
                warmup_payload is not None
                or partial_kinds
                or gap_payload is not None
            ):
                # Janelas já inelegíveis por warmup/parcial/lacuna não
                # acumulam um motivo redundante de integridade: a decisão já
                # está bloqueada e o motivo primário é o que explica a perda.
                # Um candidato a FULL com integridade incompleta continua
                # recebendo FLOW_INTEGRITY_PARTIAL e vira PARTIAL (gate duro).
                reasons.append(REASON_FLOW_INTEGRITY_PARTIAL)
            if flow_ok and flow_checkpoint.get("cvd_reset_in_segment") is True:
                reasons.append(REASON_CVD_RESET)

            if (
                flow_ok
                and flow_checkpoint.get("connection_epoch") is not None
                and _int_or_none(flow_checkpoint.get("connection_epoch"))
                != self.connection_epoch
            ):
                unknown_reason = unknown_reason or "flow_epoch_mismatch"
            if (
                flow_ok
                and flow_checkpoint.get("segment_id") is not None
                and flow_checkpoint.get("segment_id") != segment_id
            ):
                unknown_reason = unknown_reason or "flow_segment_mismatch"

            partial_payload: Optional[Dict[str, Any]] = None
            if partial_kinds:
                kinds = sorted(set(partial_kinds))
                coverage_start = (
                    first_ts if first_ts is not None else window_start
                )
                coverage_end = last_ts if last_ts is not None else closed_at
                partial_payload = {
                    "kinds": kinds,
                    "coverage_start_ms": coverage_start,
                    "coverage_end_ms": coverage_end,
                    "expected_start_ms": window_start,
                    "expected_end_ms": nominal_end,
                }

            quality_known = (
                not self._window_missing_id
                and not self._window_invalid_id
                and not self._window_seq_unknown
                and flow_ok
                and checkpoint_ms == nominal_end
                and unknown_reason is None
            )
            if not segment_id or window_uid is None:
                quality_known = False
                unknown_reason = unknown_reason or "segment_missing"
            if flow_ok and checkpoint_ms != nominal_end:
                quality_known = False
            if flow_ok and (
                flow_checkpoint.get("connection_epoch") is not None
                and _int_or_none(flow_checkpoint.get("connection_epoch"))
                != self.connection_epoch
            ):
                quality_known = False
            if flow_ok and (
                flow_checkpoint.get("segment_id") is not None
                and flow_checkpoint.get("segment_id") != segment_id
            ):
                quality_known = False

            statuses: List[str] = [STATUS_FULL]
            if warmup_payload is not None:
                statuses.append(STATUS_WARMUP)
            if partial_payload is not None:
                statuses.append(STATUS_PARTIAL)
            if not quality_known:
                statuses.append(STATUS_UNKNOWN)
            status = max_status(statuses)
            reasons = list(canonical_reasons(reasons))
            if status == STATUS_UNKNOWN:
                reasons = list(
                    canonical_reasons((*reasons, REASON_QUALITY_UNKNOWN))
                )

            incidents_open = tuple(
                sorted(
                    {
                        str(i["incident_id"])
                        for i in overlapping
                        if i.get("status") == "OPEN"
                    }
                )
            )

            quality = ContinuityQuality.build(
                connection_epoch=self.connection_epoch,
                segment_id=segment_id,
                window_uid=window_uid,
                window_start_ms=window_start,
                window_end_ms=nominal_end,
                closed_at_ms=closed_at,
                status=status,
                quality_known=quality_known,
                quality_reasons=reasons,
                warmup=warmup_payload,
                partial=partial_payload,
                gap=gap_payload,
                coverage=coverage,
                flow_checkpoint=dict(flow_checkpoint) if flow_ok else None,
                source=self.source,
                no_gap=gap_payload is None,
                open_incident_ids=incidents_open,
                critical_flow_windows=self.critical_flow_windows,
                quality_unknown_reason=unknown_reason,
            )
            if quality.quality_unknown_reason:
                unknown_reason = unknown_reason or quality.quality_unknown_reason

            # Decremento do warmup acontece no close; a janela que zera o
            # contador ainda é warmup e inelegível.
            if warmup_payload is not None:
                self._warmup_remaining = max(0, self._warmup_remaining - 1)
                if self._warmup_remaining == 0:
                    self._warmup_kind = None
            if queue_drop_active:
                self._queue_drop_recovery_remaining = max(
                    0, self._queue_drop_recovery_remaining - 1
                )

            # Snapshot por janela: zera apenas contadores de janela.
            self._window_flags.clear()
            self._window_missing_id = 0
            self._window_invalid_id = 0
            self._window_seq_unknown = False
            self._window_out_of_order = False
            self._last_observe_new_gap = False

            self.close_incidents_through(nominal_end)
            return quality

    # ------------------------------------------------------------------
    # Inspeção
    # ------------------------------------------------------------------
    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "connection_epoch": self.connection_epoch,
                "segment_id": self.segment_id,
                "segment_start_ms": self.segment_start_ms,
                "open_at_ms": self._open_at_ms,
                "close_at_ms": self._close_at_ms,
                "warmup_kind": self._warmup_kind,
                "warmup_remaining": self._warmup_remaining,
                "warmup_windows_remaining": self._warmup_remaining,
                "warmup_index": self._warmup_index,
                "queue_drop_recovery_remaining": self._queue_drop_recovery_remaining,
                "high_water_a": self._high_water_a,
                "high_water_l": self._high_water_l,
                "last_accepted_ts": self.last_accepted_ts,
                "pending_gap": (
                    {
                        "agg_ids": self._pending.agg_count,
                        "trade_seqs": self._pending.seq_count,
                        "detected_by": sorted(self._pending.detected_by),
                        "gap_start_ms": self._pending.gap_start_ms,
                        "last_observed_at_ms": self._pending.last_observed_at_ms,
                    }
                    if self._pending is not None
                    else None
                ),
                "incidents": [dict(i) for i in self._incidents],
                "missing_id_total": self._missing_id_total,
                "invalid_id_total": self._invalid_id_total,
                "out_of_order_total": self._out_of_order_total,
            }

    def incidents_snapshot(self) -> List[Dict[str, Any]]:
        with self._lock:
            return [dict(i) for i in self._incidents]

    def max_seen_ids(self) -> Dict[str, Optional[int]]:
        with self._lock:
            return {
                "high_water_a": self._high_water_a,
                "high_water_l": self._high_water_l,
            }


def continuity_from_signal(
    event: Mapping[str, Any],
) -> Optional[ContinuityQuality]:
    """Extrai o contrato de um evento de sinal, fail-closed."""
    if not isinstance(event, Mapping):
        return None
    raw = event.get("continuity")
    if isinstance(raw, ContinuityQuality):
        return raw
    if isinstance(raw, Mapping):
        return ContinuityQuality.from_dict(raw)
    return None


def tick_continuity_payload(quality: ContinuityQuality) -> Dict[str, Any]:
    """Subconjunto de continuidade anexado a cada tick de mercado."""
    return {
        "schema_version": quality.schema_version,
        "connection_epoch": quality.connection_epoch,
        "segment_id": quality.segment_id,
        "window_uid": quality.window_uid,
        "status": quality.status,
        "quality_known": quality.quality_known,
        "quality_reasons": list(quality.quality_reasons),
        "decision_eligible": quality.decision_eligible,
        "quality_cohort": quality.quality_cohort,
        "contamination_class": list(quality.contamination_class),
        "gap": dict(quality.gap) if isinstance(quality.gap, Mapping) else None,
        "incident_ids": list(quality.open_incident_ids),
    }


def build_envelope(
    *,
    symbol: str,
    source: str,
    close_ms: int,
    open_ms: int,
    trades: Sequence[Mapping[str, Any]],
    quality: ContinuityQuality,
    enqueue_seq: int,
    closed_at_ms: Optional[int] = None,
    flush_kind: Optional[str] = None,
) -> WindowEnvelope:
    """Constrói um ``WindowEnvelope`` imutável com cópia defensiva dos trades."""
    copied_trades = tuple(dict(t) for t in trades if isinstance(t, Mapping))
    effective_closed_at = (
        int(closed_at_ms)
        if closed_at_ms is not None
        else (
            int(quality.closed_at_ms)
            if quality.closed_at_ms is not None
            else int(close_ms)
        )
    )
    return WindowEnvelope(
        window_uid=quality.window_uid,
        symbol=str(symbol),
        source=str(source),
        connection_epoch=int(quality.connection_epoch),
        segment_id=quality.segment_id,
        close_ms=int(close_ms),
        open_ms=int(open_ms),
        closed_at_ms=effective_closed_at,
        trades=copied_trades,
        quality=quality,
        enqueue_seq=int(enqueue_seq),
        flush_kind=flush_kind,
    )
