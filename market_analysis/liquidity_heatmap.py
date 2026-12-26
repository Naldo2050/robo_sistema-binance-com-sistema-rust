# liquidity_heatmap.py v2.1.0 - CORREÇÃO DE TIMESTAMPS

from __future__ import annotations

import logging
import math
import time
from collections import deque
from typing import Any, Dict, List, Optional, Tuple

import numpy as np

try:
    from robo_sistema_binance_native import liquidity_heatmap_groups as _rust_heatmap_groups
except ImportError:
    _rust_heatmap_groups = None

_rust_fallback_logged = False


def _log_rust_fallback_once() -> None:
    """Fallback por indisponibilidade observável, sem log por trade."""
    global _rust_fallback_logged
    if not _rust_fallback_logged:
        _rust_fallback_logged = True
        logging.warning(
            "LiquidityHeatmap: extensão nativa indisponível; usando fallback "
            "Python com o mesmo contrato de validação."
        )


def _now_ms() -> int:
    return int(time.time() * 1000)


def _norm_side(side: Any) -> str:
    """
    Normaliza o lado do trade para 'buy' ou 'sell'.
    Aceita bool, números e strings diversas.
    """
    if isinstance(side, bool):
        # sua convenção upstream: m=True -> taker SELL
        return "sell" if side else "buy"
    if isinstance(side, (int, float)):
        return "sell" if int(side) != 0 else "buy"
    if isinstance(side, str):
        s = side.strip().lower()
        if s in {"sell", "ask", "s", "venda", "vender"}:
            return "sell"
        if s in {"buy", "bid", "b", "compra", "comprar"}:
            return "buy"
    # fallback neutro (trataremos como buy para não "sumir" volume)
    return "buy"


class LiquidityHeatmap:
    def __init__(
        self,
        window_size: int = 1000,
        cluster_threshold_pct: float = 0.005,
        min_trades_per_cluster: int = 3,
        update_interval_ms: int = 200,
    ):
        """
        Heatmap de Liquidez em Tempo Real — identifica clusters dinâmicos de liquidez.

        🔹 CORREÇÕES v2.1.0:
          ✅ Validação de timestamps (first_seen <= last_seen)
          ✅ Cálculo correto de age_ms
          ✅ Proteção contra timestamps invertidos
          ✅ Contadores de validação

        Parâmetros:
        - window_size: número máximo de trades para manter na janela de análise
        - cluster_threshold_pct: threshold de agrupamento (0.005 = 0.5% do preço)
        - min_trades_per_cluster: número mínimo de trades para formar um cluster
        - update_interval_ms: intervalo mínimo entre atualizações (ms)
        """
        self.window_size = int(window_size)
        self.cluster_threshold_pct = float(cluster_threshold_pct)
        self.min_trades_per_cluster = int(min_trades_per_cluster)
        self.update_interval_ms = int(update_interval_ms)

        # Armazenamento de trades
        self.price_levels: deque[float] = deque(maxlen=self.window_size)
        self.volume_levels: deque[float] = deque(maxlen=self.window_size)
        self.side_levels: deque[str] = deque(maxlen=self.window_size)
        self.timestamp_levels: deque[int] = deque(maxlen=self.window_size)

        # Clusters ativos (lista de dicts "finalizados")
        self.clusters: List[Dict[str, Any]] = []
        self.last_update_time: int = 0

        # Candidato staged por add_trade: _update_clusters só commita no sucesso.
        self._pending_levels: Optional[
            Tuple[List[float], List[float], List[str], List[int]]
        ] = None

        # 🆕 Contadores de validação
        self._timestamp_corrections = 0
        self._invalid_timestamps = 0

        logging.info(
            "✅ Liquidity Heatmap v2.1.0 inicializado | Janela: %d trades | Threshold: %.3f%%",
            self.window_size,
            self.cluster_threshold_pct * 100.0,
        )

    # ------------------------------------------------------------------ #
    # Ingestão
    # ------------------------------------------------------------------ #
    @staticmethod
    def _window_with_new(dq: deque, value: Any) -> List[Any]:
        """Simula o append do deque (incluindo maxlen) sem mutar o original."""
        items = list(dq)
        maxlen = dq.maxlen
        if maxlen is not None:
            if maxlen <= 0:
                return []
            keep = maxlen - 1
            items = items[-keep:] if keep > 0 else []
        items.append(value)
        return items

    def _replace_levels(
        self,
        prices: List[float],
        volumes: List[float],
        sides: List[str],
        timestamps: List[int],
    ) -> None:
        for dq, values in (
            (self.price_levels, prices),
            (self.volume_levels, volumes),
            (self.side_levels, sides),
            (self.timestamp_levels, timestamps),
        ):
            dq.clear()
            dq.extend(values)

    def _compute_clusters(
        self,
        prices: List[float],
        volumes: List[float],
        sides: List[str],
        timestamps: List[int],
        *,
        _already_normalized: bool = False,
    ) -> List[Dict[str, Any]]:
        """Calcula clusters sem mutar o estado da instância."""
        if len(prices) < self.min_trades_per_cluster:
            return []
        if not prices:
            return []

        clusters = self._cluster_trades(
            prices,
            volumes,
            sides,
            timestamps,
            _already_normalized=_already_normalized,
        )
        clusters.sort(
            key=lambda c: (c["total_volume"], c["last_seen_ms"]),
            reverse=True,
        )
        return clusters

    def add_trade(self, price: float, volume: float, side: Any, timestamp_ms: int):
        """Adiciona um trade ao heatmap de forma atômica.

        Entrada inválida (NaN/±inf, não positiva ou com overflow) é rejeitada
        antes de qualquer mutação. Se o agrupamento falhar, o estado anterior
        (deques, clusters e last_update_time) permanece intacto.
        """
        try:
            p = float(price)
            v = float(volume)
            t = int(timestamp_ms)
        except (TypeError, ValueError, OverflowError):
            return

        if not (
            math.isfinite(p)
            and math.isfinite(v)
            and p > 0
            and v > 0
            and t > 0
        ):
            return
        if not math.isfinite(p * v):
            return

        s = _norm_side(side)

        prices = self._window_with_new(self.price_levels, p)
        volumes = self._window_with_new(self.volume_levels, v)
        sides = self._window_with_new(self.side_levels, s)
        timestamps = self._window_with_new(self.timestamp_levels, t)

        should_update = (
            t - self.last_update_time >= self.update_interval_ms
            or len(self.clusters) == 0
        )

        if should_update:
            # Staging atômico: _update_clusters calcula e só então commita o
            # candidato. Exceção não deixa deques/clusters/last_update parciais.
            self._pending_levels = (prices, volumes, sides, timestamps)
            try:
                self._update_clusters()
            finally:
                self._pending_levels = None
            self.last_update_time = t
        else:
            self._replace_levels(prices, volumes, sides, timestamps)

    # ------------------------------------------------------------------ #
    # Clusterização
    # ------------------------------------------------------------------ #
    def _update_clusters(self):
        """Atualiza clusters de liquidez baseado nos trades recentes.

        Quando chamado por `add_trade`, usa o candidato staged em
        `_pending_levels` e só substitui as deques após o cálculo bem-sucedido.
        """
        pending = self._pending_levels
        if pending is None:
            prices = list(self.price_levels)
            volumes = list(self.volume_levels)
            sides = list(self.side_levels)
            timestamps = list(self.timestamp_levels)
        else:
            prices, volumes, sides, timestamps = pending

        prev_ts_corrections = self._timestamp_corrections
        prev_invalid_ts = self._invalid_timestamps
        try:
            clusters = self._compute_clusters(
                prices,
                volumes,
                sides,
                timestamps,
                _already_normalized=(pending is not None),
            )
        except Exception:
            self._timestamp_corrections = prev_ts_corrections
            self._invalid_timestamps = prev_invalid_ts
            raise

        if pending is not None:
            self._replace_levels(prices, volumes, sides, timestamps)
        self.clusters = clusters

    def _cluster_trades(
        self,
        prices: List[float],
        volumes: List[float],
        sides: List[str],
        timestamps: List[int],
        *,
        _already_normalized: bool = False,
    ) -> List[Dict[str, Any]]:
        if not math.isfinite(self.cluster_threshold_pct) or self.cluster_threshold_pct < 0:
            raise ValueError("cluster_threshold_pct inválido (não finito/negativo)")

        if _rust_heatmap_groups is not None:
            # Normaliza antes do backend nativo para manter contrato único
            # sem `except TypeError:` que possa mascarar erro de programação.
            # No caminho vindo de add_trade (_already_normalized=True), os 4
            # buffers já foram validados e normalizados na ingestão.
            if _already_normalized:
                normalized_prices = prices
                normalized_volumes = volumes
                normalized_sides = sides
                normalized_timestamps = timestamps
            else:
                normalized_prices = [float(p) for p in prices]
                normalized_volumes = [float(v) for v in volumes]
                normalized_sides = [_norm_side(s) for s in sides]
                normalized_timestamps = [int(t) for t in timestamps]
            groups = _rust_heatmap_groups(
                normalized_prices,
                normalized_volumes,
                normalized_sides,
                normalized_timestamps,
                float(self.cluster_threshold_pct),
                max(1, self.min_trades_per_cluster),
            )
            return [
                self._finalize_cluster(
                    {
                        "prices": group_prices,
                        "volumes": group_volumes,
                        "timestamps": group_timestamps,
                        "buy_volume": buy_volume,
                        "sell_volume": sell_volume,
                    }
                )
                for group_prices, group_volumes, group_timestamps, buy_volume, sell_volume in groups
            ]
        _log_rust_fallback_once()

        # Validação fail-closed também no caminho Python (paridade com Rust).
        for p, v in zip(prices, volumes, strict=False):
            fp = float(p)
            fv = float(v)
            if not (math.isfinite(fp) and math.isfinite(fv)):
                raise ValueError("trade não finito no agrupamento")
            if fp <= 0 or fv <= 0:
                raise ValueError("trade não positivo no agrupamento")
            if not math.isfinite(fp * fv):
                raise ValueError("overflow no notional do trade")

        # Ordena trades por preço
        idx = sorted(range(len(prices)), key=lambda i: prices[i])
        sorted_prices = [prices[i] for i in idx]
        sorted_volumes = [volumes[i] for i in idx]
        sorted_sides = [sides[i] for i in idx]
        sorted_timestamps = [timestamps[i] for i in idx]

        clusters: List[Dict[str, Any]] = []
        current: Optional[Dict[str, Any]] = None

        for i in range(len(sorted_prices)):
            price = float(sorted_prices[i])
            volume = float(sorted_volumes[i])
            side = _norm_side(sorted_sides[i])
            ts = int(sorted_timestamps[i])

            if current is None:
                # Inicia novo cluster
                # H3: price_sum/price_count sustentam o centro em O(1);
                # `prices` mantida para low/high/finalização (semântica intacta).
                current = {
                    "prices": [price],
                    "volumes": [volume],
                    "sides": [side],
                    "timestamps": [ts],
                    "buy_volume": volume if side == "buy" else 0.0,
                    "sell_volume": volume if side == "sell" else 0.0,
                    "first_seen_ms": ts,
                    "last_seen_ms": ts,
                    "price_sum": float(price),
                    "price_count": 1,
                }
            else:
                # Verifica se o preço atual está dentro do threshold do cluster (baseado no centro corrente)
                # H3: centro incremental O(1); equivale a mean(prices) a menos de
                # erro de arredondamento (~1e-12 relativo << threshold ~1e2 USD).
                center = current["price_sum"] / current["price_count"]
                price_threshold = max(0.01, center * self.cluster_threshold_pct)
                if not (math.isfinite(center) and math.isfinite(price_threshold)):
                    raise ValueError(
                        "overflow de center/threshold no agrupamento do heatmap"
                    )
                if abs(price - center) <= price_threshold:
                    # Agrega no cluster atual
                    current["prices"].append(price)
                    current["volumes"].append(volume)
                    current["sides"].append(side)
                    current["timestamps"].append(ts)
                    current["price_sum"] += float(price)
                    current["price_count"] += 1
                    if side == "buy":
                        current["buy_volume"] += volume
                    else:
                        current["sell_volume"] += volume
                    if not (
                        math.isfinite(current["price_sum"])
                        and math.isfinite(current["buy_volume"])
                        and math.isfinite(current["sell_volume"])
                    ):
                        raise ValueError("overflow nos acumuladores do cluster")

                    # 🆕 CORREÇÃO CRÍTICA: Atualizar first_seen e last_seen corretamente
                    # Como os trades estão ordenados por PREÇO (não timestamp),
                    # precisamos verificar min/max
                    current["first_seen_ms"] = min(current["first_seen_ms"], ts)
                    current["last_seen_ms"] = max(current["last_seen_ms"], ts)

                else:
                    # Finaliza cluster atual se tiver trades suficientes
                    if len(current["prices"]) >= self.min_trades_per_cluster:
                        clusters.append(self._finalize_cluster(current))
                    # Inicia novo cluster
                    current = {
                        "prices": [price],
                        "volumes": [volume],
                        "sides": [side],
                        "timestamps": [ts],
                        "buy_volume": volume if side == "buy" else 0.0,
                        "sell_volume": volume if side == "sell" else 0.0,
                        "first_seen_ms": ts,
                        "last_seen_ms": ts,
                        "price_sum": float(price),
                        "price_count": 1,
                    }

        # Finaliza último cluster
        if current and len(current["prices"]) >= self.min_trades_per_cluster:
            clusters.append(self._finalize_cluster(current))
        return clusters

    def _finalize_cluster(self, raw: Dict[str, Any]) -> Dict[str, Any]:
        """
        Finaliza e formata um cluster — versão robusta com fallbacks e aliases.
        
        🆕 CORREÇÕES v2.1.0:
          - Sempre recalcula first_seen e last_seen dos timestamps reais
          - Valida que first_seen <= last_seen
          - Calcula age_ms corretamente
        """
        prices = np.asarray(raw.get("prices", []), dtype=float)
        volumes = np.asarray(raw.get("volumes", []), dtype=float)
        timestamps = np.asarray(raw.get("timestamps", []), dtype=np.int64)

        if not np.all(np.isfinite(prices)) or not np.all(np.isfinite(volumes)):
            raise ValueError("cluster contém preço/volume não finito")
        if np.any(prices <= 0) or np.any(volumes <= 0):
            raise ValueError("cluster contém preço/volume não positivo")

        now_ms = _now_ms()

        center = float(np.mean(prices)) if prices.size else 0.0
        low = float(np.min(prices)) if prices.size else 0.0
        high = float(np.max(prices)) if prices.size else 0.0
        width = max(0.0, high - low) if prices.size > 1 else 0.0

        total_volume = float(np.sum(volumes)) if volumes.size else 0.0
        buy_volume = float(raw.get("buy_volume", 0.0) or 0.0)
        sell_volume = float(raw.get("sell_volume", 0.0) or 0.0)
        for label, value in (
            ("center", center),
            ("low", low),
            ("high", high),
            ("width", width),
            ("total_volume", total_volume),
            ("buy_volume", buy_volume),
            ("sell_volume", sell_volume),
        ):
            if not math.isfinite(value):
                raise ValueError(f"cluster com {label} não finito (overflow)")
        # Fallback de total_volume se vier inconsistente
        if total_volume <= 0 and (buy_volume > 0 or sell_volume > 0):
            total_volume = buy_volume + sell_volume
            if not math.isfinite(total_volume):
                raise ValueError("overflow no total_volume do cluster")

        imbalance = float(buy_volume - sell_volume)
        if not math.isfinite(imbalance):
            raise ValueError("overflow no imbalance do cluster")
        imb_ratio = (imbalance / total_volume) if total_volume > 0 else 0.0
        # Clamp em [-1, 1]
        imb_ratio = max(-1.0, min(1.0, imb_ratio))

        trades_count = int(prices.size)
        avg_trade_size = float(np.mean(volumes)) if volumes.size else 0.0

        # 🆕 CORREÇÃO CRÍTICA: Sempre recalcular first_seen e last_seen dos timestamps REAIS
        # Não confiar nos valores de raw, pois podem estar invertidos
        if timestamps.size > 0:
            first_seen_ms = int(timestamps.min())
            last_seen_ms = int(timestamps.max())
        else:
            # Fallback se não houver timestamps
            first_seen_ms = int(raw.get("first_seen_ms", now_ms))
            last_seen_ms = int(raw.get("last_seen_ms", now_ms))
        
        # 🆕 VALIDAÇÃO: Garantir que first_seen <= last_seen
        if first_seen_ms > last_seen_ms:
            logging.warning(
                f"⚠️ TIMESTAMP INVERTIDO no cluster (center={center:.2f}): "
                f"first_seen ({first_seen_ms}) > last_seen ({last_seen_ms}). "
                f"Corrigindo..."
            )
            self._timestamp_corrections += 1
            # Trocar os valores
            first_seen_ms, last_seen_ms = last_seen_ms, first_seen_ms
        
        # Validar que timestamps são positivos
        if first_seen_ms <= 0 or last_seen_ms <= 0:
            logging.warning(
                f"⚠️ Timestamps inválidos no cluster (center={center:.2f}): "
                f"first={first_seen_ms}, last={last_seen_ms}. Usando now_ms."
            )
            self._invalid_timestamps += 1
            first_seen_ms = now_ms
            last_seen_ms = now_ms
        
        recent_timestamp = last_seen_ms  # alias primário
        
        # 🆕 CORREÇÃO: age_ms calculado corretamente
        # age_ms = tempo desde a última visualização do cluster
        age_ms = max(0, now_ms - last_seen_ms)
        
        # 🆕 VALIDAÇÃO ADICIONAL: Verificar consistência
        cluster_duration_ms = last_seen_ms - first_seen_ms
        if cluster_duration_ms < 0:
            logging.error(
                f"🔴 ERRO: cluster_duration_ms negativo! "
                f"first={first_seen_ms}, last={last_seen_ms}, duration={cluster_duration_ms}"
            )
            # Forçar correção
            first_seen_ms = last_seen_ms
            cluster_duration_ms = 0

        price_std = float(np.std(prices)) if prices.size > 1 else 0.0
        volume_std = float(np.std(volumes)) if volumes.size > 1 else 0.0
        for label, value in (
            ("avg_trade_size", avg_trade_size),
            ("price_std", price_std),
            ("volume_std", volume_std),
            ("imbalance_ratio", imb_ratio),
        ):
            if not math.isfinite(value):
                raise ValueError(f"cluster com {label} não finito (overflow)")

        # Tamanho do "bin" equivalente ao threshold atual (útil para debug)
        bin_threshold_usd = max(0.01, center * self.cluster_threshold_pct)
        if not math.isfinite(bin_threshold_usd):
            raise ValueError("overflow no bin_threshold_usd do cluster")

        cluster_data: Dict[str, Any] = {
            "center": center,
            "low": low,
            "high": high,
            "width": width,
            "total_volume": total_volume,
            "buy_volume": buy_volume,
            "sell_volume": sell_volume,
            "imbalance": imbalance,
            "imbalance_ratio": imb_ratio,
            "trades_count": trades_count,
            "avg_trade_size": avg_trade_size,
            # recência / idade + aliases para o normalizador do FlowAnalyzer
            "recent_timestamp": recent_timestamp,
            "recent_ts_ms": recent_timestamp,
            "last_seen_ms": last_seen_ms,      # 🆕 Validado
            "first_seen_ms": first_seen_ms,    # 🆕 Validado
            "age_ms": age_ms,                  # 🆕 Correto
            "cluster_duration_ms": cluster_duration_ms,  # 🆕 Novo campo útil
            # dispersões
            "price_std": price_std,
            "volume_std": volume_std,
            # meta
            "bin_threshold_usd": bin_threshold_usd,
        }

        # Validação final: garante tipos numéricos
        for k in ("center", "low", "high", "width", "total_volume", "imbalance_ratio", "trades_count", "age_ms"):
            v = cluster_data.get(k)
            if k == "trades_count":
                try:
                    cluster_data[k] = int(v or 0)
                except Exception:
                    cluster_data[k] = 0
            else:
                try:
                    cluster_data[k] = float(v or 0)
                except Exception:
                    cluster_data[k] = 0.0

        return cluster_data

    # ------------------------------------------------------------------ #
    # API pública para consumo externo
    # ------------------------------------------------------------------ #
    def get_clusters(self, top_n: int = 10) -> List[Dict[str, Any]]:
        """Retorna top N clusters de liquidez (já finalizados)."""
        if not self.clusters:
            return []
        n = max(1, int(top_n))
        # retorna uma cópia rasa para evitar mutações externas
        return [dict(c) for c in self.clusters[:n]]

    def get_support_resistance(self) -> Tuple[List[float], List[float]]:
        """
        Identifica níveis de suporte (clusters com mais compras) e resistência (clusters com mais vendas).
        Critério simples: predominância > 20% e desequilíbrio na direção.
        """
        supports: List[float] = []
        resistances: List[float] = []

        for c in self.clusters:
            bv = float(c.get("buy_volume", 0.0))
            sv = float(c.get("sell_volume", 0.0))
            if bv <= 0 and sv <= 0:
                continue
            if bv > sv * 1.2:
                supports.append(float(c.get("center", 0.0)))
            elif sv > bv * 1.2:
                resistances.append(float(c.get("center", 0.0)))

        return supports, resistances

    def get_liquidity_zones(self) -> List[Dict[str, Any]]:
        """Retorna zonas de liquidez no formato compatível com LevelRegistry."""
        zones: List[Dict[str, Any]] = []

        for c in self.clusters:
            center = float(c.get("center", 0.0))
            total_vol = float(c.get("total_volume", 0.0))
            imb = float(c.get("imbalance_ratio", 0.0))
            width = float(c.get("width", 0.0))

            # Zona principal (centro do cluster)
            zones.append({
                "kind": "LIQUIDITY_CLUSTER",
                "price": center,
                "width_pct": self.cluster_threshold_pct * 2,
                "score": total_vol * (1.0 + abs(imb)),
                "confluence": [
                    f"LIQ_{int(c.get('trades_count', 0))}trades",
                    f"IMB_{imb:.2f}"
                ],
            })

            # Zonas de borda (high/low do cluster)
            if width > 0:
                high = float(c.get("high", center))
                low = float(c.get("low", center))
                zones.append({
                    "kind": "LIQUIDITY_HIGH",
                    "price": high,
                    "width_pct": self.cluster_threshold_pct,
                    "score": total_vol * 0.8,
                    "confluence": ["LIQ_HIGH", f"VOL_{total_vol:.3f}"],
                })
                zones.append({
                    "kind": "LIQUIDITY_LOW",
                    "price": low,
                    "width_pct": self.cluster_threshold_pct,
                    "score": total_vol * 0.8,
                    "confluence": ["LIQ_LOW", f"VOL_{total_vol:.3f}"],
                })

        return zones

    def get_current_liquidity_profile(self, current_price: float) -> Dict[str, Any]:
        """Retorna perfil de liquidez ao redor do preço atual."""
        try:
            cp = float(current_price)
        except Exception:
            return {
                "status": "invalid_price",
                "current_price": current_price,
            }

        nearby: List[Dict[str, Any]] = []
        total_nearby_volume = 0.0

        for c in self.clusters:
            center = float(c.get("center", 0.0))
            if center <= 0:
                continue
            # janela de 3x o threshold
            if abs(center - cp) / center <= self.cluster_threshold_pct * 3.0:
                nearby.append(c)
                total_nearby_volume += float(c.get("total_volume", 0.0))

        if not nearby:
            return {
                "status": "no_liquidity_nearby",
                "current_price": cp,
                "liquidity_score": 0.0,
                "imbalance_ratio": 0.0,
                "clusters_count": 0,
            }

        total_buy = sum(float(c.get("buy_volume", 0.0)) for c in nearby)
        total_sell = sum(float(c.get("sell_volume", 0.0)) for c in nearby)
        denom = total_buy + total_sell

        return {
            "status": "liquidity_detected",
            "current_price": cp,
            "liquidity_score": total_nearby_volume,
            "imbalance_ratio": (total_buy - total_sell) / denom if denom > 0 else 0.0,
            "clusters_count": len(nearby),
            "avg_cluster_age_ms": int(np.mean([int(c.get("age_ms", 0)) for c in nearby] or [0])),
            "total_volume": total_nearby_volume,
            "buy_volume": total_buy,
            "sell_volume": total_sell,
        }

    def clear_old_data(self, max_age_ms: int = 300000):  # 5 minutos
        """Remove trades muito antigos para manter o heatmap atualizado."""
        if not self.timestamp_levels:
            return

        current_time = _now_ms()
        cutoff_time = current_time - int(max_age_ms)

        # Remove trades antigos (os mais antigos ficam no início das deques)
        while self.timestamp_levels and self.timestamp_levels[0] < cutoff_time:
            self.price_levels.popleft()
            self.volume_levels.popleft()
            self.side_levels.popleft()
            self.timestamp_levels.popleft()

        # Recalcula clusters
        self._update_clusters()

    def get_stats(self) -> Dict[str, Any]:
        """🆕 Retorna estatísticas de validação."""
        return {
            "clusters_count": len(self.clusters),
            "trades_in_buffer": len(self.timestamp_levels),
            "timestamp_corrections": self._timestamp_corrections,
            "invalid_timestamps": self._invalid_timestamps,
            "last_update_time": self.last_update_time,
        }
