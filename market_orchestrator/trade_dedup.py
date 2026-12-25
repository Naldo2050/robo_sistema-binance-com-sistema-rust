# market_orchestrator/trade_dedup.py
# -*- coding: utf-8 -*-
"""Deduplicação analítica de trades por identidade de mercado.

Contrato
========
- Identidade: ``(symbol, source, trade_id)``. ``source`` distingue o
  namespace da fonte (``fut_agg`` para aggTrade USD-M, ``spot_trade`` para
  trade spot legado), pois os IDs não são globais entre mercados.
- ``trade_id`` NÃO é ``event_id`` nem ``identity_contract`` de persistência.
  É o ID incremental da Binance (``a`` em aggTrade, ``t`` em trade spot).
- A decisão acontece uma única vez, no ingresso, antes do fan-out para
  FlowAnalyzer/CVD/volume/heatmap/janelas/shadow runtime. Nenhum consumidor
  mantém cache próprio de deduplicação.
- Duplicado exato é aceito para auditoria bruta, mas não é processado
  analiticamente de novo.
- A janela é FIFO determinística por stream (símbolo+fonte), com limite
  explícito de IDs retidos. IDs ainda dentro da janela podem chegar fora de
  ordem e são aceitos; IDs abaixo do maior ID já evictado são rejeitados com
  métrica (não é possível provar unicidade sem retê-los).
- ``trade_id`` ausente ou inválido não é fabricado: o trade é aceito sem
  deduplicação e contabilizado em ``missing_id``/``invalid_id``.
- O estado é em memória e reinicia junto com o processo. Reconexão NÃO
  reinicia o estado: lotes sobrepostos após reconexão continuam deduplicados.
- Nenhum timestamp é alterado e a ordem do stream não é reordenada.
"""

from __future__ import annotations

import threading
from collections import OrderedDict
from dataclasses import dataclass
from enum import Enum
from typing import Any, Dict, Optional, Tuple

DEFAULT_MAX_IDS_PER_STREAM = 20_000


class TradeDedupOutcome(str, Enum):
    """Resultado de uma tentativa de admissão de trade."""

    ACCEPTED = "accepted"
    ACCEPTED_OUT_OF_ORDER = "accepted_out_of_order"
    ACCEPTED_WITHOUT_ID = "accepted_without_id"
    DUPLICATE = "duplicate"
    REJECTED_OUT_OF_WINDOW = "rejected_out_of_window"

    @property
    def is_accepted(self) -> bool:
        return self in (
            TradeDedupOutcome.ACCEPTED,
            TradeDedupOutcome.ACCEPTED_OUT_OF_ORDER,
            TradeDedupOutcome.ACCEPTED_WITHOUT_ID,
        )


@dataclass(frozen=True)
class TradeDedupDecision:
    """Decisão imutável; o chamador não acessa o estado interno do dedup."""

    outcome: TradeDedupOutcome
    key: Optional[Tuple[str, str, int]]
    reason: str = ""


class _StreamWindow:
    """Janela FIFO de IDs aceitos para um único (symbol, source)."""

    __slots__ = ("ids", "max_seen_id", "evicted_max_id")

    def __init__(self) -> None:
        # OrderedDict como conjunto com ordem de inserção (FIFO de evicção).
        self.ids: "OrderedDict[int, None]" = OrderedDict()
        self.max_seen_id: Optional[int] = None
        self.evicted_max_id: Optional[int] = None

    def evict_oldest(self) -> Optional[int]:
        if not self.ids:
            return None
        evicted_id, _ = self.ids.popitem(last=False)
        if self.evicted_max_id is None or evicted_id > self.evicted_max_id:
            self.evicted_max_id = evicted_id
        return evicted_id


class TradeDeduplicator:
    """Deduplicador thread-safe com memória limitada por símbolo+fonte."""

    def __init__(self, max_ids_per_stream: int = DEFAULT_MAX_IDS_PER_STREAM) -> None:
        if isinstance(max_ids_per_stream, bool) or not isinstance(
            max_ids_per_stream, int
        ):
            raise TypeError("max_ids_per_stream must be an int")
        if max_ids_per_stream <= 0:
            raise ValueError("max_ids_per_stream must be greater than 0")

        self._max_ids_per_stream = max_ids_per_stream
        self._lock = threading.Lock()
        self._streams: Dict[Tuple[str, str], _StreamWindow] = {}
        self._stats: Dict[str, int] = {
            "accepted": 0,
            "accepted_with_id": 0,
            "accepted_out_of_order": 0,
            "duplicates": 0,
            "rejected_out_of_window": 0,
            "missing_id": 0,
            "invalid_id": 0,
        }

    @property
    def max_ids_per_stream(self) -> int:
        return self._max_ids_per_stream

    @staticmethod
    def _normalize_trade_id(trade_id: Any) -> Tuple[Optional[int], str]:
        """Retorna (id_válido_ou_None, razão). Nunca fabrica um ID."""
        if trade_id is None:
            return None, "missing"
        if isinstance(trade_id, bool):
            return None, "invalid"
        if isinstance(trade_id, int):
            value = trade_id
        elif isinstance(trade_id, str):
            text = trade_id.strip()
            if not text:
                return None, "missing"
            try:
                value = int(text, 10)
            except (TypeError, ValueError):
                return None, "invalid"
        else:
            return None, "invalid"
        if value < 0:
            return None, "invalid"
        return value, ""

    def check_and_record(
        self,
        symbol: str,
        source: str,
        trade_id: Any,
    ) -> TradeDedupDecision:
        """Decide se o trade deve seguir para os consumidores analíticos.

        A chamada registra o ID quando aceito, de forma atômica. O chamador
        deve executar esta função exatamente uma vez por mensagem recebida.
        """
        if not isinstance(symbol, str) or not symbol:
            raise ValueError("symbol must be a non-empty string")
        if not isinstance(source, str) or not source:
            raise ValueError("source must be a non-empty string")

        normalized_id, invalid_reason = self._normalize_trade_id(trade_id)

        with self._lock:
            if normalized_id is None:
                if invalid_reason == "missing":
                    self._stats["missing_id"] += 1
                    reason = "missing_trade_id"
                else:
                    self._stats["invalid_id"] += 1
                    reason = "invalid_trade_id"
                self._stats["accepted"] += 1
                return TradeDedupDecision(
                    outcome=TradeDedupOutcome.ACCEPTED_WITHOUT_ID,
                    key=None,
                    reason=reason,
                )

            key = (symbol, source)
            stream = self._streams.get(key)
            if stream is None:
                stream = _StreamWindow()
                self._streams[key] = stream

            if normalized_id in stream.ids:
                self._stats["duplicates"] += 1
                return TradeDedupDecision(
                    outcome=TradeDedupOutcome.DUPLICATE,
                    key=(symbol, source, normalized_id),
                    reason="id_already_retained",
                )

            if (
                stream.evicted_max_id is not None
                and normalized_id <= stream.evicted_max_id
            ):
                self._stats["rejected_out_of_window"] += 1
                return TradeDedupDecision(
                    outcome=TradeDedupOutcome.REJECTED_OUT_OF_WINDOW,
                    key=(symbol, source, normalized_id),
                    reason="id_below_evicted_high_watermark",
                )

            out_of_order = (
                stream.max_seen_id is not None
                and normalized_id < stream.max_seen_id
            )

            stream.ids[normalized_id] = None
            if stream.max_seen_id is None or normalized_id > stream.max_seen_id:
                stream.max_seen_id = normalized_id

            while len(stream.ids) > self._max_ids_per_stream:
                stream.evict_oldest()

            self._stats["accepted"] += 1
            self._stats["accepted_with_id"] += 1
            if out_of_order:
                self._stats["accepted_out_of_order"] += 1

            return TradeDedupDecision(
                outcome=(
                    TradeDedupOutcome.ACCEPTED_OUT_OF_ORDER
                    if out_of_order
                    else TradeDedupOutcome.ACCEPTED
                ),
                key=(symbol, source, normalized_id),
                reason="unique_id_within_window",
            )

    def stats(self) -> Dict[str, int]:
        """Snapshot agregado (sem identificadores de trades)."""
        with self._lock:
            snapshot = dict(self._stats)
            snapshot["streams"] = len(self._streams)
            snapshot["retained_ids"] = sum(
                len(stream.ids) for stream in self._streams.values()
            )
            snapshot["max_ids_per_stream"] = self._max_ids_per_stream
        return snapshot

    def retained_ids(self, symbol: str, source: str) -> Tuple[int, ...]:
        """IDs atualmente retidos, em ordem de aceitação (diagnóstico/testes)."""
        with self._lock:
            stream = self._streams.get((symbol, source))
            if stream is None:
                return ()
            return tuple(stream.ids.keys())

    def evicted_max_id(self, symbol: str, source: str) -> Optional[int]:
        """Maior ID já evictado da janela (diagnóstico/testes)."""
        with self._lock:
            stream = self._streams.get((symbol, source))
            return None if stream is None else stream.evicted_max_id

    def max_seen_id(self, symbol: str, source: str) -> Optional[int]:
        """Maior ID já aceito para o stream (diagnóstico/testes)."""
        with self._lock:
            stream = self._streams.get((symbol, source))
            return None if stream is None else stream.max_seen_id

    def stream_snapshot(self, symbol: str, source: str) -> Dict[str, Any]:
        """Snapshot diagnóstico do estado de um stream específico."""
        with self._lock:
            stream = self._streams.get((symbol, source))
            if stream is None:
                return {
                    "symbol": symbol,
                    "source": source,
                    "max_seen_id": None,
                    "evicted_max_id": None,
                    "retained_count": 0,
                    "retained_ids": [],
                    "max_ids_per_stream": self._max_ids_per_stream,
                }
            return {
                "symbol": symbol,
                "source": source,
                "max_seen_id": stream.max_seen_id,
                "evicted_max_id": stream.evicted_max_id,
                "retained_count": len(stream.ids),
                "retained_ids": list(stream.ids.keys()),
                "max_ids_per_stream": self._max_ids_per_stream,
            }

    def reset(self) -> None:
        """Limpa todo o estado (equivale a um novo processo lógico)."""
        with self._lock:
            self._streams.clear()
            for key in self._stats:
                self._stats[key] = 0
