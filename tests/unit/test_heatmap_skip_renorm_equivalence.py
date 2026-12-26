"""Testes de equivalência para o atalho _already_normalized em LiquidityHeatmap."""

from __future__ import annotations

import time
from typing import Any, Dict, List

import pytest

import market_analysis.liquidity_heatmap as lh


def _strip_volatile_age(clusters: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Remove apenas age_ms (depende de _now_ms()) para comparação determinística."""
    return [{k: v for k, v in c.items() if k != "age_ms"} for c in clusters]


def test_skip_renorm_matches_full_renorm_varied_sides_ties_eviction_and_clear():
    if lh._rust_heatmap_groups is None:
        pytest.skip("extensão nativa indisponível")

    now_ms = int(time.time() * 1000)
    hm_fast = lh.LiquidityHeatmap(
        window_size=6,
        cluster_threshold_pct=0.01,
        min_trades_per_cluster=2,
        update_interval_ms=0,
    )
    hm_ref = lh.LiquidityHeatmap(
        window_size=6,
        cluster_threshold_pct=0.01,
        min_trades_per_cluster=2,
        update_interval_ms=0,
    )

    trades = [
        # Lados variados, empates de preço e descarte acima de window_size=6
        (100.0, 1.0, "buy", now_ms - 10_000),
        (100.0, 2.0, "SELL", now_ms - 9_000),
        (100.0, 0.5, True, now_ms - 8_000),
        (100.0, 1.5, False, now_ms - 7_000),
        (100.2, 3.0, "compra", now_ms - 6_000),
        (200.0, 2.0, "ask", now_ms - 5_000),
        (200.0, 1.0, 1, now_ms - 4_000),
        (200.0, 0.8, 0, now_ms - 3_000),
        (100.0, 1.2, "vender", now_ms - 2_000),
        (200.0, 2.5, "bid", now_ms - 1_000),
    ]

    for p, v, s, t in trades:
        hm_fast.add_trade(p, v, s, t)
        # Referência: caminho direto _cluster_trades com _already_normalized=False
        ref_clusters = hm_ref._compute_clusters(
            hm_fast.price_levels and list(hm_fast.price_levels),
            list(hm_fast.volume_levels),
            list(hm_fast.side_levels),
            list(hm_fast.timestamp_levels),
            _already_normalized=False,
        )
        assert _strip_volatile_age(hm_fast.clusters) == _strip_volatile_age(ref_clusters)

    # clear_old_data mantém normalização e equivale ao cálculo direto
    hm_fast.clear_old_data(max_age_ms=5_500)
    expected_after_clear = hm_ref._compute_clusters(
        list(hm_fast.price_levels),
        list(hm_fast.volume_levels),
        list(hm_fast.side_levels),
        list(hm_fast.timestamp_levels),
        _already_normalized=False,
    )
    assert _strip_volatile_age(hm_fast.clusters) == _strip_volatile_age(expected_after_clear)


def test_direct_update_clusters_and_cluster_trades_still_normalize():
    if lh._rust_heatmap_groups is None:
        pytest.skip("extensão nativa indisponível")

    now_ms = int(time.time() * 1000)
    hm = lh.LiquidityHeatmap(window_size=10, cluster_threshold_pct=0.01, min_trades_per_cluster=2)
    # Inserção direta com tipos/lados não normalizados
    hm.price_levels.extend([100, 100, 100])
    hm.volume_levels.extend([1, 2, 3])
    hm.side_levels.extend(["BUY", True, "SELL"])
    hm.timestamp_levels.extend([now_ms - 300, now_ms - 200, now_ms - 100])

    hm._update_clusters()
    assert len(hm.clusters) == 1
    assert hm.clusters[0]["buy_volume"] == pytest.approx(1.0)
    assert hm.clusters[0]["sell_volume"] == pytest.approx(5.0)

    # Chamada direta a _cluster_trades também deve normalizar
    direct = hm._cluster_trades(
        [100, 100],
        [1, 2],
        ["compra", "venda"],
        [now_ms - 200, now_ms - 100],
    )
    assert len(direct) == 1
    assert direct[0]["buy_volume"] == pytest.approx(1.0)
    assert direct[0]["sell_volume"] == pytest.approx(2.0)
