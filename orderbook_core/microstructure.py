# orderbook_core/microstructure.py
# -*- coding: utf-8 -*-
"""
Métricas quantitativas de microestrutura L2: Microprice e OFI Multinível.

Nota metodológica:
- OFI L2 (Cont, Kukanov & Stoikov, 2014) mede alterações temporais nas filas
  de bids e asks entre snapshots consecutivos do livro L2 sincronizado.
- Reduções de quantidade em mensagens Diff Depth da Binance Futures NÃO
  identificam a causa (cancelamento vs. execução). Nunca rotular toda redução
  de fila como execução agressiva.
- Diferente de:
  * Trade Flow Imbalance (agressão executada via aggTrade)
  * Static Book Imbalance ((bid_vol - ask_vol) / (bid_vol + ask_vol))
"""

from __future__ import annotations

import math
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Deque, Dict, List, Optional, Sequence, Tuple

Levels = Sequence[Tuple[float, float]]

DEFAULT_OFI_DEPTHS: Tuple[int, ...] = (5, 10, 20)
DEFAULT_OFI_WINDOWS_SEC: Tuple[float, ...] = (1.0, 5.0, 30.0)


@dataclass(frozen=True)
class MicropricePoint:
    """Ponto individual da série temporal de Microprice."""

    timestamp_ms: int
    bid_price: float
    bid_qty: float
    ask_price: float
    ask_qty: float
    mid_price: float
    microprice: float
    deviation_usd: float
    deviation_bps: float

    def to_dict(self) -> Dict[str, Any]:
        return {
            "timestamp_ms": self.timestamp_ms,
            "bid_price": self.bid_price,
            "bid_qty": self.bid_qty,
            "ask_price": self.ask_price,
            "ask_qty": self.ask_qty,
            "mid_price": self.mid_price,
            "microprice": self.microprice,
            "deviation_usd": self.deviation_usd,
            "deviation_bps": self.deviation_bps,
        }


def compute_microprice(
    bid_price: Any,
    bid_qty: Any,
    ask_price: Any,
    ask_qty: Any,
    *,
    is_synchronized: bool = True,
    timestamp_ms: Optional[int] = None,
) -> Optional[MicropricePoint]:
    """Calcula Microprice a partir do melhor bid e ask.

    Fórmula:
        Microprice = (BidPrice * AskQty + AskPrice * BidQty) / (BidQty + AskQty)

    Retorna None se livro dessincronizado, valores inválidos/não-finitos,
    livro cruzado ou denominador zero.
    """
    if not is_synchronized:
        return None
    try:
        bp = float(bid_price)
        bq = float(bid_qty)
        ap = float(ask_price)
        aq = float(ask_qty)
    except (TypeError, ValueError, OverflowError):
        return None

    if not all(math.isfinite(v) for v in (bp, bq, ap, aq)):
        return None
    if bp <= 0.0 or ap <= 0.0 or ap <= bp:
        return None
    if bq < 0.0 or aq < 0.0:
        return None

    denom = bq + aq
    if denom <= 0.0 or not math.isfinite(denom):
        return None

    mid = (bp + ap) / 2.0
    if mid <= 0.0 or not math.isfinite(mid):
        return None

    micro = (bp * aq + ap * bq) / denom
    if not math.isfinite(micro):
        return None

    dev_usd = micro - mid
    dev_bps = (dev_usd / mid) * 10000.0
    ts = timestamp_ms if timestamp_ms is not None else int(time.time() * 1000)

    return MicropricePoint(
        timestamp_ms=int(ts),
        bid_price=bp,
        bid_qty=bq,
        ask_price=ap,
        ask_qty=aq,
        mid_price=mid,
        microprice=micro,
        deviation_usd=dev_usd,
        deviation_bps=dev_bps,
    )


def compute_level_ofi_delta(
    prev_bids: Levels,
    prev_asks: Levels,
    curr_bids: Levels,
    curr_asks: Levels,
    *,
    levels: int = 10,
    distance_weight_alpha: float = 0.5,
    prev_guaranteed_bid: Optional[int] = None,
    prev_guaranteed_ask: Optional[int] = None,
    curr_guaranteed_bid: Optional[int] = None,
    curr_guaranteed_ask: Optional[int] = None,
    require_full_depth: bool = False,
) -> Dict[str, Any]:
    """Calcula o delta OFI multinível (rank-based) entre dois estados consecutivos L2.

    Semântica rank-based (Cont, Kukanov & Stoikov 2014 / Xu et al. 2019):
    Compara a fila na posição ordenada ``i in [0, levels - 1]`` entre ``t-1`` e ``t``:
    - Bid ``e^b_i``: ``+q_curr`` se ``p_curr > p_prev``; ``q_curr - q_prev`` se
      ``p_curr == p_prev``; ``-q_prev`` se ``p_curr < p_prev``.
    - Ask ``e^a_i``: ``+q_curr`` se ``p_curr < p_prev``; ``q_curr - q_prev`` se
      ``p_curr == p_prev``; ``-q_prev`` se ``p_curr > p_prev``.
    - ``OFI_i = e^b_i - e^a_i``, ponderado por ``w_i = 1 / (1 + alpha * i)``.

    Integridade de profundidade:
    ``is_valid`` só é ``True`` quando ambos os estados (``prev`` e ``curr``) e
    ambos os lados (``bid`` e ``ask``) possuem pelo menos ``levels`` níveis
    visíveis E dentro da fronteira matematicamente garantida do book. Quando
    ``require_full_depth=True`` e ``not is_valid``, os campos numéricos de OFI
    retornam ``None`` para impedir uso de resultado parcial/contaminado.
    """
    n_levels = max(1, int(levels))
    alpha = max(0.0, float(distance_weight_alpha))

    vis_prev_ok = (len(prev_bids) >= n_levels) and (len(prev_asks) >= n_levels)
    vis_curr_ok = (len(curr_bids) >= n_levels) and (len(curr_asks) >= n_levels)
    sufficient_depth = vis_prev_ok and vis_curr_ok

    p_gb = len(prev_bids) if prev_guaranteed_bid is None else int(prev_guaranteed_bid)
    p_ga = len(prev_asks) if prev_guaranteed_ask is None else int(prev_guaranteed_ask)
    c_gb = len(curr_bids) if curr_guaranteed_bid is None else int(curr_guaranteed_bid)
    c_ga = len(curr_asks) if curr_guaranteed_ask is None else int(curr_guaranteed_ask)

    bid_guaranteed_ok = (p_gb >= n_levels) and (c_gb >= n_levels)
    ask_guaranteed_ok = (p_ga >= n_levels) and (c_ga >= n_levels)
    depth_guaranteed = bid_guaranteed_ok and ask_guaranteed_ok
    is_valid = bool(sufficient_depth and depth_guaranteed)

    reasons: List[str] = []
    if not bid_guaranteed_ok:
        reasons.append(f"BID_GUARANTEED_DEPTH_INSUFFICIENT(prev={p_gb},curr={c_gb},req={n_levels})")
    elif len(prev_bids) < n_levels or len(curr_bids) < n_levels:
        reasons.append(f"BID_VISIBLE_DEPTH_INSUFFICIENT(prev={len(prev_bids)},curr={len(curr_bids)},req={n_levels})")
    if not ask_guaranteed_ok:
        reasons.append(f"ASK_GUARANTEED_DEPTH_INSUFFICIENT(prev={p_ga},curr={c_ga},req={n_levels})")
    elif len(prev_asks) < n_levels or len(curr_asks) < n_levels:
        reasons.append(f"ASK_VISIBLE_DEPTH_INSUFFICIENT(prev={len(prev_asks)},curr={len(curr_asks)},req={n_levels})")
    unavailable_reason = ";".join(reasons) if reasons else None

    if require_full_depth and not is_valid:
        return {
            "levels": n_levels,
            "is_valid": False,
            "sufficient_depth": sufficient_depth,
            "depth_guaranteed": depth_guaranteed,
            "bid_guaranteed_ok": bid_guaranteed_ok,
            "ask_guaranteed_ok": ask_guaranteed_ok,
            "unavailable_reason": unavailable_reason or "INSUFFICIENT_GUARANTEED_DEPTH",
            "available_bid_levels": len(curr_bids),
            "available_ask_levels": len(curr_asks),
            "guaranteed_bid_levels": c_gb,
            "guaranteed_ask_levels": c_ga,
            "ofi_raw": None,
            "ofi_weighted": None,
            "ofi_normalized": None,
            "ofi_weighted_normalized": None,
            "bid_queue_delta": None,
            "ask_queue_delta": None,
            "norm_depth": 0.0,
            "weighted_norm_depth": 0.0,
            "semantics": "rank_based_l2_queue_ofi",
        }

    raw_ofi = 0.0
    weighted_ofi = 0.0
    bid_flow_sum = 0.0
    ask_flow_sum = 0.0
    norm_depth = 0.0
    weighted_norm_depth = 0.0

    for i in range(n_levels):
        w = 1.0 / (1.0 + alpha * i)

        # --- Lado Bid ---
        e_bid = 0.0
        has_prev_b = i < len(prev_bids)
        has_curr_b = i < len(curr_bids)
        if has_prev_b and has_curr_b:
            pb, qb = float(prev_bids[i][0]), float(prev_bids[i][1])
            cb, cq = float(curr_bids[i][0]), float(curr_bids[i][1])
            if math.isfinite(pb) and math.isfinite(qb) and math.isfinite(cb) and math.isfinite(cq):
                if cb > pb:
                    e_bid = cq
                elif cb == pb:
                    e_bid = cq - qb
                else:
                    e_bid = -qb
                avg_q = 0.5 * (max(0.0, qb) + max(0.0, cq))
                norm_depth += avg_q
                weighted_norm_depth += w * avg_q
        elif has_curr_b and not has_prev_b:
            cq = float(curr_bids[i][1])
            if math.isfinite(cq) and cq > 0:
                e_bid = cq
                norm_depth += 0.5 * cq
                weighted_norm_depth += w * 0.5 * cq
        elif has_prev_b and not has_curr_b:
            qb = float(prev_bids[i][1])
            if math.isfinite(qb) and qb > 0:
                e_bid = -qb
                norm_depth += 0.5 * qb
                weighted_norm_depth += w * 0.5 * qb

        # --- Lado Ask ---
        e_ask = 0.0
        has_prev_a = i < len(prev_asks)
        has_curr_a = i < len(curr_asks)
        if has_prev_a and has_curr_a:
            pa, qa = float(prev_asks[i][0]), float(prev_asks[i][1])
            ca, caq = float(curr_asks[i][0]), float(curr_asks[i][1])
            if math.isfinite(pa) and math.isfinite(qa) and math.isfinite(ca) and math.isfinite(caq):
                if ca < pa:
                    e_ask = caq
                elif ca == pa:
                    e_ask = caq - qa
                else:
                    e_ask = -qa
                avg_q = 0.5 * (max(0.0, qa) + max(0.0, caq))
                norm_depth += avg_q
                weighted_norm_depth += w * avg_q
        elif has_curr_a and not has_prev_a:
            caq = float(curr_asks[i][1])
            if math.isfinite(caq) and caq > 0:
                e_ask = caq
                norm_depth += 0.5 * caq
                weighted_norm_depth += w * 0.5 * caq
        elif has_prev_a and not has_curr_a:
            qa = float(prev_asks[i][1])
            if math.isfinite(qa) and qa > 0:
                e_ask = -qa
                norm_depth += 0.5 * qa
                weighted_norm_depth += w * 0.5 * qa

        lvl_ofi = e_bid - e_ask
        bid_flow_sum += e_bid
        ask_flow_sum += e_ask
        raw_ofi += lvl_ofi
        weighted_ofi += w * lvl_ofi

    ofi_norm = (raw_ofi / norm_depth) if norm_depth > 0.0 else None
    weighted_norm = (
        (weighted_ofi / weighted_norm_depth) if weighted_norm_depth > 0.0 else None
    )

    return {
        "levels": n_levels,
        "is_valid": is_valid,
        "sufficient_depth": sufficient_depth,
        "depth_guaranteed": depth_guaranteed,
        "bid_guaranteed_ok": bid_guaranteed_ok,
        "ask_guaranteed_ok": ask_guaranteed_ok,
        "unavailable_reason": unavailable_reason,
        "available_bid_levels": len(curr_bids),
        "available_ask_levels": len(curr_asks),
        "guaranteed_bid_levels": c_gb,
        "guaranteed_ask_levels": c_ga,
        "ofi_raw": raw_ofi,
        "ofi_weighted": weighted_ofi,
        "ofi_normalized": max(-1.0, min(1.0, ofi_norm)) if ofi_norm is not None else None,
        "ofi_weighted_normalized": (
            max(-1.0, min(1.0, weighted_norm)) if weighted_norm is not None else None
        ),
        "bid_queue_delta": bid_flow_sum,
        "ask_queue_delta": ask_flow_sum,
        "norm_depth": norm_depth,
        "weighted_norm_depth": weighted_norm_depth,
        "semantics": "rank_based_l2_queue_ofi",
    }


@dataclass
class _OFISample:
    ts_ms: int
    ofi_raw: float
    ofi_weighted: float
    norm_depth: float
    weighted_norm_depth: float


class L2MicrostructureTracker:
    """Rastreador contínuo de OFI Multinível (Top 5/10/20) e Microprice.

    Deve ser alimentado pelo callback ``on_synchronized_update`` do
    ``OrderBookSyncManager``. Nunca aceita atualizações marcadas como
    dessincronizadas.
    """

    def __init__(
        self,
        *,
        depths: Sequence[int] = DEFAULT_OFI_DEPTHS,
        windows_sec: Sequence[float] = DEFAULT_OFI_WINDOWS_SEC,
        distance_weight_alpha: float = 0.5,
        max_microprice_history: int = 1000,
        max_ofi_samples: int = 5000,
    ) -> None:
        self.depths: Tuple[int, ...] = tuple(sorted({max(1, int(d)) for d in depths}))
        self.windows_sec: Tuple[float, ...] = tuple(sorted({max(0.1, float(w)) for w in windows_sec}))
        self.max_window_ms: int = int(max(self.windows_sec) * 1000) if self.windows_sec else 30_000
        self.distance_weight_alpha = max(0.0, float(distance_weight_alpha))

        self._lock = threading.RLock()
        self._ofi_samples: Dict[int, Deque[_OFISample]] = {
            d: deque(maxlen=max_ofi_samples) for d in self.depths
        }
        self._last_delta: Dict[int, Dict[str, Any]] = {}
        self._depth_currently_valid: Dict[int, bool] = {d: False for d in self.depths}
        self._last_invalid_depth_ts: Dict[int, Optional[int]] = {d: None for d in self.depths}
        self._last_invalid_reason: Dict[int, Optional[str]] = {d: "NO_UPDATES" for d in self.depths}
        self._microprice_history: Deque[MicropricePoint] = deque(maxlen=max_microprice_history)
        self._last_microprice: Optional[MicropricePoint] = None
        self._microprice_unavailable_reason: Optional[str] = "NO_UPDATES"
        self._last_update_ms: Optional[int] = None
        self._updates_count: int = 0
        self._is_synchronized: bool = False

    def mark_unsynchronized(self) -> None:
        """Invalida o estado corrente e descarta séries da época anterior ao perder sincronização."""
        with self._lock:
            self._is_synchronized = False
            for q in self._ofi_samples.values():
                q.clear()
            for d in self.depths:
                self._depth_currently_valid[d] = False
                self._last_invalid_depth_ts[d] = None
                self._last_invalid_reason[d] = "UNSYNCHRONIZED"
            self._last_delta.clear()
            self._microprice_history.clear()
            self._last_microprice = None
            self._microprice_unavailable_reason = "UNSYNCHRONIZED"

    def on_book_update(
        self,
        prev_bids: Levels,
        prev_asks: Levels,
        curr_bids: Levels,
        curr_asks: Levels,
        event: Any = None,
        *,
        timestamp_ms: Optional[int] = None,
        is_synchronized: bool = True,
        prev_guaranteed_bid: Optional[int] = None,
        prev_guaranteed_ask: Optional[int] = None,
        curr_guaranteed_bid: Optional[int] = None,
        curr_guaranteed_ask: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Processa atualização validada do Order Book L2 e atualiza OFI e Microprice."""
        if not is_synchronized:
            self.mark_unsynchronized()
            return {"status": "UNSYNCED", "microprice": None, "ofi": {}}

        if timestamp_ms is not None:
            ts_ms = int(timestamp_ms)
        elif event is not None and getattr(event, "transaction_time_ms", None):
            ts_ms = int(event.transaction_time_ms)
        elif event is not None and getattr(event, "event_time_ms", None):
            ts_ms = int(event.event_time_ms)
        elif event is not None and getattr(event, "received_at_ms", None):
            ts_ms = int(event.received_at_ms)
        else:
            ts_ms = int(time.time() * 1000)

        p_gb = prev_guaranteed_bid if prev_guaranteed_bid is not None else getattr(event, "prev_guaranteed_bid", None)
        p_ga = prev_guaranteed_ask if prev_guaranteed_ask is not None else getattr(event, "prev_guaranteed_ask", None)
        c_gb = curr_guaranteed_bid if curr_guaranteed_bid is not None else getattr(event, "curr_guaranteed_bid", None)
        c_ga = curr_guaranteed_ask if curr_guaranteed_ask is not None else getattr(event, "curr_guaranteed_ask", None)

        top1_guaranteed = (
            (c_gb is None or int(c_gb) >= 1)
            and (c_ga is None or int(c_ga) >= 1)
            and bool(curr_bids)
            and bool(curr_asks)
        )

        # Calcula Microprice somente se Top 1 é matematicamente garantido nos dois lados
        mp: Optional[MicropricePoint] = None
        mp_reason: Optional[str] = None
        if top1_guaranteed:
            mp = compute_microprice(
                curr_bids[0][0],
                curr_bids[0][1],
                curr_asks[0][0],
                curr_asks[0][1],
                is_synchronized=True,
                timestamp_ms=ts_ms,
            )
            if mp is None:
                mp_reason = "INVALID_TOP_OF_BOOK_VALUES"
        else:
            mp_reason = f"TOP1_GUARANTEED_DEPTH_INSUFFICIENT(bid={c_gb},ask={c_ga})"

        # Calcula OFI estrito por profundidade configurada
        deltas: Dict[int, Dict[str, Any]] = {}
        for d in self.depths:
            deltas[d] = compute_level_ofi_delta(
                prev_bids,
                prev_asks,
                curr_bids,
                curr_asks,
                levels=d,
                distance_weight_alpha=self.distance_weight_alpha,
                prev_guaranteed_bid=p_gb,
                prev_guaranteed_ask=p_ga,
                curr_guaranteed_bid=c_gb,
                curr_guaranteed_ask=c_ga,
                require_full_depth=True,
            )

        cutoff_ms = ts_ms - self.max_window_ms
        with self._lock:
            self._is_synchronized = True
            self._last_update_ms = ts_ms
            self._updates_count += 1

            if mp is not None:
                self._last_microprice = mp
                self._microprice_history.append(mp)
                self._microprice_unavailable_reason = None
            else:
                self._last_microprice = None
                self._microprice_unavailable_reason = mp_reason

            for d, info in deltas.items():
                self._last_delta[d] = info
                q = self._ofi_samples[d]
                while q and q[0].ts_ms < cutoff_ms:
                    q.popleft()
                if info.get("is_valid") is True:
                    self._depth_currently_valid[d] = True
                    q.append(
                        _OFISample(
                            ts_ms=ts_ms,
                            ofi_raw=float(info["ofi_raw"]),
                            ofi_weighted=float(info["ofi_weighted"]),
                            norm_depth=float(info["norm_depth"]),
                            weighted_norm_depth=float(info["weighted_norm_depth"]),
                        )
                    )
                else:
                    self._depth_currently_valid[d] = False
                    self._last_invalid_depth_ts[d] = ts_ms
                    self._last_invalid_reason[d] = str(info.get("unavailable_reason") or "INSUFFICIENT_GUARANTEED_DEPTH")

        return {
            "status": "VALID",
            "timestamp_ms": ts_ms,
            "microprice": mp.to_dict() if mp is not None else None,
            "microprice_unavailable_reason": mp_reason,
            "ofi": {f"top_{d}": deltas[d] for d in self.depths},
        }

    def explain_ofi_window_status(
        self,
        *,
        levels: int = 10,
        window_sec: float = 5.0,
        now_ms: Optional[int] = None,
    ) -> Tuple[bool, Optional[str]]:
        """Explica por que uma janela OFI está válida ou indisponível."""
        with self._lock:
            if not self._is_synchronized:
                return False, "UNSYNCHRONIZED"
            if levels not in self._ofi_samples:
                return False, "UNCONFIGURED_DEPTH"
            if not self._depth_currently_valid.get(levels, False):
                return False, self._last_invalid_reason.get(levels) or "INSUFFICIENT_GUARANTEED_DEPTH"
            ref = int(now_ms) if now_ms is not None else (self._last_update_ms or int(time.time() * 1000))
            cutoff = ref - int(window_sec * 1000)
            last_bad = self._last_invalid_depth_ts.get(levels)
            if last_bad is not None and last_bad >= cutoff:
                return False, f"DEPTH_BREACHED_IN_WINDOW:{self._last_invalid_reason.get(levels)}"
            samples = self._ofi_samples[levels]
            has_sample = any(s.ts_ms >= cutoff for s in reversed(samples))
            if not has_sample:
                return False, "NO_SAMPLES_IN_WINDOW"
            return True, None

    def get_ofi_window_metrics(
        self,
        *,
        levels: int = 10,
        window_sec: float = 5.0,
        now_ms: Optional[int] = None,
    ) -> Optional[Dict[str, Any]]:
        """Retorna OFI agregado na janela temporal somente se a profundidade foi garantida em toda a janela."""
        with self._lock:
            ok, _ = self.explain_ofi_window_status(levels=levels, window_sec=window_sec, now_ms=now_ms)
            if not ok:
                return None
            samples = self._ofi_samples[levels]
            ref = int(now_ms) if now_ms is not None else (self._last_update_ms or int(time.time() * 1000))
            cutoff = ref - int(window_sec * 1000)

            raw_sum = 0.0
            weighted_sum = 0.0
            depth_sum = 0.0
            w_depth_sum = 0.0
            count = 0
            for s in reversed(samples):
                if s.ts_ms < cutoff:
                    break
                raw_sum += s.ofi_raw
                weighted_sum += s.ofi_weighted
                depth_sum += s.norm_depth
                w_depth_sum += s.weighted_norm_depth
                count += 1

            if count == 0:
                return None

            avg_depth = depth_sum / count
            avg_w_depth = w_depth_sum / count
            ofi_norm = max(-1.0, min(1.0, raw_sum / (avg_depth * count))) if avg_depth > 0 else None
            w_norm = max(-1.0, min(1.0, weighted_sum / (avg_w_depth * count))) if avg_w_depth > 0 else None

            return {
                "levels": levels,
                "is_valid": True,
                "window_sec": window_sec,
                "sample_count": count,
                "ofi_raw": raw_sum,
                "ofi_weighted": weighted_sum,
                "ofi_normalized": ofi_norm,
                "ofi_weighted_normalized": w_norm,
                "semantics": "rank_based_l2_queue_ofi",
                "attribution_note": "depth_queue_change_only_not_execution_confirmed",
            }

    def get_compact_ofi_state_locked(
        self,
        now_ms: int,
    ) -> Tuple[
        Tuple[Tuple[int, bool, Optional[str]], ...],
        Tuple[Tuple[int, float, bool, Optional[str], int, float, float, Optional[float], Optional[float]], ...],
    ]:
        """Versão compacta e single-pass para captura imutável em alta frequência (sob ``self._lock``).

        Percorre ``_ofi_samples[d]`` apenas uma vez por profundidade, acumulando
        todas as janelas (``self.windows_sec`` já está ordenado em ordem crescente).
        """
        depth_states = []
        win_states = []
        # self.windows_sec já é crescente no __init__
        w_list = self.windows_sec
        cutoffs = [now_ms - int(w * 1000) for w in w_list]
        n_wins = len(w_list)

        for d in self.depths:
            d_valid = bool(self._depth_currently_valid.get(d, False))
            d_reason = None if d_valid else self._last_invalid_reason.get(d)
            depth_states.append((d, d_valid, d_reason))
            if not d_valid:
                for w in w_list:
                    win_states.append((d, w, False, d_reason, 0, 0.0, 0.0, None, None))
                continue

            last_bad = self._last_invalid_depth_ts.get(d)
            bad_reason = self._last_invalid_reason.get(d)
            samples = self._ofi_samples[d]

            # Único passe reverso: como cutoffs são decrescentes (1s > 5s > 30s),
            # ao cruzar cutoffs[wi] fechamos a janela wi com o acumulado atual.
            raw_sum = 0.0
            weighted_sum = 0.0
            depth_sum = 0.0
            w_depth_sum = 0.0
            count = 0
            wi = 0
            # Guarda snapshot acumulado por índice de janela
            win_acc = [None] * n_wins

            for s in reversed(samples):
                ts = s.ts_ms
                while wi < n_wins and ts < cutoffs[wi]:
                    win_acc[wi] = (count, raw_sum, weighted_sum, depth_sum, w_depth_sum)
                    wi += 1
                if wi >= n_wins:
                    break
                raw_sum += s.ofi_raw
                weighted_sum += s.ofi_weighted
                depth_sum += s.norm_depth
                w_depth_sum += s.weighted_norm_depth
                count += 1

            while wi < n_wins:
                win_acc[wi] = (count, raw_sum, weighted_sum, depth_sum, w_depth_sum)
                wi += 1

            for idx, w in enumerate(w_list):
                if last_bad is not None and last_bad >= cutoffs[idx]:
                    win_states.append(
                        (d, w, False, f"DEPTH_BREACHED_IN_WINDOW:{bad_reason}", 0, 0.0, 0.0, None, None)
                    )
                    continue
                cnt, r_s, wt_s, d_s, wd_s = win_acc[idx]  # type: ignore[misc]
                if cnt == 0:
                    win_states.append((d, w, False, "NO_SAMPLES_IN_WINDOW", 0, 0.0, 0.0, None, None))
                    continue
                avg_d = d_s / cnt
                avg_wd = wd_s / cnt
                ofi_norm = max(-1.0, min(1.0, r_s / (avg_d * cnt))) if avg_d > 0 else None
                w_norm = max(-1.0, min(1.0, wt_s / (avg_wd * cnt))) if avg_wd > 0 else None
                win_states.append((d, w, True, None, cnt, r_s, wt_s, ofi_norm, w_norm))
        return tuple(depth_states), tuple(win_states)

    def get_snapshot(self, now_ms: Optional[int] = None) -> Dict[str, Any]:
        """Retorna snapshot estruturado para o payload quantitativo e IA."""
        with self._lock:
            if not self._is_synchronized:
                return {
                    "status": "UNSYNCED",
                    "is_synchronized": False,
                    "timestamp_ms": self._last_update_ms,
                    "microprice": None,
                    "microprice_unavailable_reason": "UNSYNCHRONIZED",
                    "ofi_l2": None,
                    "updates_count": self._updates_count,
                }

            mp = self._last_microprice.to_dict() if self._last_microprice is not None else None
            ofi_by_depth: Dict[str, Dict[str, Any]] = {}
            for d in self.depths:
                win_map: Dict[str, Any] = {}
                win_status: Dict[str, Any] = {}
                for w in self.windows_sec:
                    key = f"{int(w)}s" if float(w).is_integer() else f"{w}s"
                    metrics_w = self.get_ofi_window_metrics(levels=d, window_sec=w, now_ms=now_ms)
                    ok_w, reason_w = self.explain_ofi_window_status(levels=d, window_sec=w, now_ms=now_ms)
                    win_map[key] = metrics_w
                    win_status[key] = {
                        "is_valid": ok_w,
                        "unavailable_reason": reason_w,
                        "window_sec": w,
                    }
                ofi_by_depth[f"top_{d}"] = {
                    "levels": d,
                    "is_depth_valid": bool(self._depth_currently_valid.get(d, False)),
                    "unavailable_reason": (
                        None
                        if self._depth_currently_valid.get(d, False)
                        else self._last_invalid_reason.get(d)
                    ),
                    "last_delta": self._last_delta.get(d),
                    "windows": win_map,
                    "window_status": win_status,
                }

            return {
                "status": "SYNCHRONIZED",
                "is_synchronized": True,
                "timestamp_ms": self._last_update_ms,
                "updates_count": self._updates_count,
                "microprice": mp,
                "microprice_unavailable_reason": self._microprice_unavailable_reason,
                "ofi_l2": ofi_by_depth,
                "metric_type": "l2_queue_ofi",
                "semantics": "rank_based_l2_queue_ofi",
                "attribution_note": "Diff depth changes do not isolate cancellations from executions.",
            }

    def get_microprice_history(self, limit: int = 100) -> List[Dict[str, Any]]:
        with self._lock:
            n = max(1, int(limit))
            return [p.to_dict() for p in list(self._microprice_history)[-n:]]

    def get_causal_microprice_history(
        self,
        max_ts_ms: int,
        limit: int = 10,
    ) -> Tuple[List[Dict[str, Any]], bool]:
        """Recupera até ``limit`` pontos causais (``<= max_ts_ms``) antes de limitar a série.

        Respeita o limite real de retenção (``maxlen``) do deque. Retorna
        ``(items_em_ordem_crescente, causal_history_truncated)``, onde
        ``causal_history_truncated`` indica que o deque atingiu capacidade e o
        ponto mais antigo retido já é posterior a ``max_ts_ms`` (evicção causal
        provável).
        """
        with self._lock:
            n = max(1, int(limit))
            if not self._microprice_history:
                return [], False
            selected: List[Dict[str, Any]] = []
            for p in reversed(self._microprice_history):
                ts = p.timestamp_ms
                if isinstance(ts, int) and not isinstance(ts, bool) and 1_000_000_000_000 <= ts <= max_ts_ms:
                    selected.append(p.to_dict())
                    if len(selected) >= n:
                        break
            selected.reverse()
            maxlen = self._microprice_history.maxlen
            oldest_ts = self._microprice_history[0].timestamp_ms
            truncated = bool(
                maxlen is not None
                and len(self._microprice_history) >= maxlen
                and isinstance(oldest_ts, int)
                and not isinstance(oldest_ts, bool)
                and oldest_ts > max_ts_ms
            )
            return selected, truncated

    def reset(self) -> None:
        with self._lock:
            for q in self._ofi_samples.values():
                q.clear()
            for d in self.depths:
                self._depth_currently_valid[d] = False
                self._last_invalid_depth_ts[d] = None
                self._last_invalid_reason[d] = "NO_UPDATES"
            self._last_delta.clear()
            self._microprice_history.clear()
            self._last_microprice = None
            self._microprice_unavailable_reason = "NO_UPDATES"
            self._last_update_ms = None
            self._updates_count = 0
            self._is_synchronized = False
