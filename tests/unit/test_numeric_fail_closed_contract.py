# tests/unit/test_numeric_fail_closed_contract.py
# -*- coding: utf-8 -*-
"""Contrato numérico fail-closed para orderbook, microstructure e heatmap.

Cobre:
  a) NaN, +inf e -inf em preço/quantidade;
  b) snapshot inválido não é aceito;
  c) nenhuma métrica NaN/inf silenciosa;
  d) serialização estrita com allow_nan=False;
  e) all_qty_zero, primeiro preço zero e NaN sem round(None);
  f) trade inválido não altera o estado do heatmap;
  g) casos válidos equivalentes entre Python e Rust;
  h) produto de finitos extremos com overflow é rejeitado;
  i) rejeição do backend nativo não cai em fallback Python silencioso.
"""

from __future__ import annotations

import copy
import json
import math
from unittest.mock import MagicMock

import pytest

import market_analysis.liquidity_heatmap as hm_mod
from market_analysis.liquidity_heatmap import LiquidityHeatmap
from orderbook_analyzer import OrderBookAnalyzer, core
from tests.conftest import make_valid_snapshot

NOW_MS = 1_700_001_000_000
T0 = 1_700_000_000_000


def _backend(monkeypatch, native: bool):
    if not native:
        monkeypatch.setattr(core, "_rust_microstructure", None)
        return
    module = pytest.importorskip("robo_sistema_binance_native")
    monkeypatch.setattr(core, "_rust_microstructure", module.orderbook_microstructure)


def _hm_snapshot(hm: LiquidityHeatmap):
    return (
        list(hm.price_levels),
        list(hm.volume_levels),
        list(hm.side_levels),
        list(hm.timestamp_levels),
        copy.deepcopy(hm.clusters),
        hm.last_update_time,
    )


def _new_hm() -> LiquidityHeatmap:
    return LiquidityHeatmap(
        window_size=50,
        cluster_threshold_pct=0.01,
        min_trades_per_cluster=2,
        update_interval_ms=0,
    )


# ---------------------------------------------------------------------------
# a) NaN / +inf / -inf na ingestão
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("bad_price", [float("nan"), float("inf"), float("-inf")])
@pytest.mark.parametrize("bad_qty", [float("nan"), float("inf"), float("-inf")])
def test_to_float_list_rejects_non_finite(bad_price, bad_qty):
    assert core._to_float_list([[bad_price, 1.0], [100.0, bad_qty]]) == []


def test_level_data_error_rejects_non_finite_and_overflow():
    assert core._level_data_error([[float("nan"), 1.0]]) == "não finito"
    assert core._level_data_error([[100.0, float("inf")]]) == "não finito"
    assert core._level_data_error([[100.0, float("-inf")]]) == "não finito"
    assert core._level_data_error([[0.0, 1.0]]) == "não positivo"
    assert core._level_data_error([[1e308, 1e308]]) == "overflow de p*q"
    assert core._level_data_error([[100.0, 1.0]]) is None


# ---------------------------------------------------------------------------
# b) snapshot inválido não é aceito (mesmo com níveis válidos ao redor)
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    "mutation",
    [
        lambda s: s["bids"].__setitem__(0, [float("nan"), 1.0]),
        lambda s: s["bids"].__setitem__(0, [float("inf"), 1.0]),
        lambda s: s["bids"].__setitem__(0, [100.0, float("-inf")]),
        lambda s: s["asks"].__setitem__(0, [0.0, 1.0]),
        lambda s: s["asks"].__setitem__(0, [1e308, 1e308]),
    ],
)
def test_validate_snapshot_rejects_any_invalid_level(monkeypatch, tm, mutation):
    analyzer = OrderBookAnalyzer(symbol="BTCUSDT", time_manager=tm)
    snap = make_valid_snapshot(tm.now_ms())
    mutation(snap)

    valid, issues, _ = analyzer._validate_snapshot(snap)

    assert valid is False
    assert any("nível inválido" in issue for issue in issues)


def test_valid_snapshot_is_accepted(monkeypatch, tm):
    analyzer = OrderBookAnalyzer(symbol="BTCUSDT", time_manager=tm)
    snap = make_valid_snapshot(tm.now_ms())

    valid, issues, converted = analyzer._validate_snapshot(snap)

    assert valid is True, issues
    assert converted["bids"] and converted["asks"]


# ---------------------------------------------------------------------------
# c/d) métricas finitas e serialização estrita
# ---------------------------------------------------------------------------
def test_valid_microstructure_metrics_are_strict_json_serializable(monkeypatch, tm):
    analyzer = OrderBookAnalyzer(symbol="BTCUSDT", time_manager=tm)
    monkeypatch.setattr(core, "_rust_microstructure", None)

    metrics = analyzer._microstructure_metrics(
        [(99.0, 2.0), (98.0, 3.0)],
        [(101.0, 3.0), (102.0, 5.0)],
    )

    json.dumps(metrics, allow_nan=False)
    assert all(
        value is None or math.isfinite(value)
        for value in metrics.values()
        if isinstance(value, (int, float))
    )


# ---------------------------------------------------------------------------
# e) all_qty_zero / primeiro preço zero / NaN sem round(None)
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("native", [False, True])
def test_all_qty_zero_returns_none_distances(monkeypatch, tm, native):
    _backend(monkeypatch, native)
    analyzer = OrderBookAnalyzer(symbol="BTCUSDT", time_manager=tm)

    metrics = analyzer._microstructure_metrics([(99.0, 0.0)], [(101.0, 0.0)])

    assert metrics["vwap_bid_topn"] is None
    assert metrics["vwap_ask_topn"] is None
    assert metrics["bid_avg_distance_bps_topn"] is None
    assert metrics["ask_avg_distance_bps_topn"] is None


@pytest.mark.parametrize("native", [False, True])
def test_first_price_zero_returns_none_distance(monkeypatch, tm, native):
    _backend(monkeypatch, native)
    analyzer = OrderBookAnalyzer(symbol="BTCUSDT", time_manager=tm)

    metrics = analyzer._microstructure_metrics(
        [(0.0, 1.0), (99.0, 2.0)],
        [(101.0, 1.0)],
    )

    assert metrics["mid"] is None
    assert metrics["bid_avg_distance_bps_topn"] is None
    assert metrics["vwap_bid_topn"] == 99.0


@pytest.mark.parametrize("native", [False, True])
@pytest.mark.parametrize("bad", [float("nan"), float("inf"), float("-inf")])
def test_microstructure_rejects_non_finite_in_both_backends(monkeypatch, tm, native, bad):
    _backend(monkeypatch, native)
    analyzer = OrderBookAnalyzer(symbol="BTCUSDT", time_manager=tm)

    with pytest.raises(ValueError):
        analyzer._microstructure_metrics([(bad, 1.0)], [(101.0, 1.0)])


# ---------------------------------------------------------------------------
# h) overflow de produto com finitos extremos
# ---------------------------------------------------------------------------
def test_sum_depth_rejects_overflow_and_non_finite():
    with pytest.raises(ValueError):
        core._sum_depth_usd([(1e308, 1e308)], 1)
    with pytest.raises(ValueError):
        core._sum_depth_usd([(float("nan"), 1.0)], 1)
    with pytest.raises(ValueError):
        core._sum_depth_usd([(100.0, float("inf"))], 1)
    assert core._sum_depth_usd([(100.0, 1.0), (101.0, 2.0)], 2) == pytest.approx(302.0)


@pytest.mark.parametrize(
    "levels",
    [
        [(float("nan"), 1.0)],
        [(float("inf"), 1.0)],
        [(100.0, float("-inf"))],
        [(1e308, 1e308)],
    ],
)
def test_market_impact_rejects_invalid_levels(levels):
    with pytest.raises(ValueError):
        core._simulate_market_impact(levels, 100.0, "buy", 100.0)


def test_market_impact_rejects_non_finite_usd_and_mid():
    with pytest.raises(ValueError):
        core._simulate_market_impact([(100.0, 1.0)], float("inf"), "buy", 100.0)
    with pytest.raises(ValueError):
        core._simulate_market_impact([(100.0, 1.0)], 100.0, "buy", float("nan"))


def test_microstructure_overflow_rejected_in_python_fallback(monkeypatch, tm):
    _backend(monkeypatch, False)
    analyzer = OrderBookAnalyzer(symbol="BTCUSDT", time_manager=tm)

    with pytest.raises(ValueError):
        analyzer._microstructure_metrics([(1e308, 1e308)], [(101.0, 1.0)])


def test_microstructure_overflow_rejected_in_native(monkeypatch, tm):
    native = pytest.importorskip("robo_sistema_binance_native")
    monkeypatch.setattr(core, "_rust_microstructure", native.orderbook_microstructure)
    analyzer = OrderBookAnalyzer(symbol="BTCUSDT", time_manager=tm)

    with pytest.raises(ValueError):
        analyzer._microstructure_metrics([(1e308, 1e308)], [(101.0, 1.0)])


def test_native_heatmap_overflow_rejected():
    native = pytest.importorskip("robo_sistema_binance_native")
    with pytest.raises(ValueError):
        native.liquidity_heatmap_groups(
            [1e308, 1e308],
            [1.0, 1.0],
            ["buy", "buy"],
            [T0, T0 + 1],
            0.01,
            2,
        )


# ---------------------------------------------------------------------------
# i) rejeição do Rust não aciona fallback Python silencioso
# ---------------------------------------------------------------------------
def test_rust_value_error_does_not_fall_back_to_python(monkeypatch, tm):
    analyzer = OrderBookAnalyzer(symbol="BTCUSDT", time_manager=tm)
    monkeypatch.setattr(
        core,
        "_rust_microstructure",
        MagicMock(side_effect=ValueError("rejeição de dados")),
    )
    monkeypatch.setattr(
        analyzer,
        "_python_microstructure_side",
        MagicMock(side_effect=AssertionError("fallback Python não deveria rodar")),
    )

    with pytest.raises(ValueError):
        analyzer._microstructure_metrics([(99.0, 1.0)], [(101.0, 1.0)])


# ---------------------------------------------------------------------------
# f) heatmap: rejeição sem estado parcial
# ---------------------------------------------------------------------------
def test_heatmap_invalid_trade_does_not_change_state(monkeypatch):
    monkeypatch.setattr(hm_mod, "_now_ms", lambda: NOW_MS)
    hm = _new_hm()
    hm.add_trade(100.0, 1.0, "buy", T0)
    hm.add_trade(100.1, 1.0, "sell", T0 + 1)
    before = _hm_snapshot(hm)

    invalid_trades = [
        (float("nan"), 1.0, "buy", T0 + 2),
        (float("inf"), 1.0, "buy", T0 + 2),
        (float("-inf"), 1.0, "buy", T0 + 2),
        (100.0, float("nan"), "buy", T0 + 2),
        (100.0, float("inf"), "sell", T0 + 2),
        (100.0, 1.0, "buy", float("inf")),
        (0.0, 1.0, "buy", T0 + 2),
        (100.0, 0.0, "buy", T0 + 2),
        (1e308, 1e308, "buy", T0 + 2),
    ]
    for trade in invalid_trades:
        hm.add_trade(*trade)
        assert _hm_snapshot(hm) == before


def test_heatmap_cluster_failure_does_not_commit_candidate(monkeypatch):
    monkeypatch.setattr(hm_mod, "_now_ms", lambda: NOW_MS)
    hm = _new_hm()
    hm.add_trade(100.0, 1.0, "buy", T0)
    hm.add_trade(100.1, 1.0, "sell", T0 + 1)
    before = _hm_snapshot(hm)

    def boom(*_args, **_kwargs):
        raise ValueError("rejeição de dados")

    monkeypatch.setattr(hm, "_compute_clusters", boom)

    with pytest.raises(ValueError):
        hm.add_trade(101.0, 1.0, "buy", T0 + 2)

    assert _hm_snapshot(hm) == before


def test_heatmap_rust_value_error_does_not_fall_back(monkeypatch):
    monkeypatch.setattr(hm_mod, "_now_ms", lambda: NOW_MS)
    hm = _new_hm()
    for i in range(4):
        hm.add_trade(100.0 + i * 0.01, 1.0, "buy", T0 + i)

    monkeypatch.setattr(
        hm_mod,
        "_rust_heatmap_groups",
        MagicMock(side_effect=ValueError("rejeição de dados")),
    )

    with pytest.raises(ValueError):
        hm._update_clusters()


def test_heatmap_overflow_in_direct_deques_raises(monkeypatch):
    monkeypatch.setattr(hm_mod, "_now_ms", lambda: NOW_MS)
    hm = _new_hm()
    hm.price_levels.extend([1e308, 1e308])
    hm.volume_levels.extend([1.0, 1.0])
    hm.side_levels.extend(["buy", "buy"])
    hm.timestamp_levels.extend([T0, T0 + 1])

    with pytest.raises(ValueError):
        hm._update_clusters()


# ---------------------------------------------------------------------------
# g) equivalência dos casos válidos Python vs Rust
# ---------------------------------------------------------------------------
def test_valid_microstructure_matches_native_and_python(monkeypatch, tm):
    native = pytest.importorskip("robo_sistema_binance_native")
    analyzer = OrderBookAnalyzer(symbol="BTCUSDT", time_manager=tm)
    bids = [(60_000.0 - i * 0.1, 0.2 + (i % 5) * 0.01) for i in range(30)]
    asks = [(60_000.1 + i * 0.1, 0.3 + (i % 7) * 0.01) for i in range(30)]

    monkeypatch.setattr(core, "_rust_microstructure", native.orderbook_microstructure)
    rust_metrics = analyzer._microstructure_metrics(bids, asks, top_n=20)

    monkeypatch.setattr(core, "_rust_microstructure", None)
    py_metrics = analyzer._microstructure_metrics(bids, asks, top_n=20)

    assert rust_metrics == py_metrics


def test_valid_heatmap_matches_native_and_python(monkeypatch):
    native = pytest.importorskip("robo_sistema_binance_native")
    groups = getattr(native, "liquidity_heatmap_groups", None)
    if groups is None:
        pytest.skip("extensão nativa sem liquidity_heatmap_groups")
    monkeypatch.setattr(hm_mod, "_now_ms", lambda: NOW_MS)
    trades = [
        (100.0, 1.0, "buy", T0),
        (100.05, 2.0, "sell", T0 + 1),
        (100.1, 0.5, "buy", T0 + 2),
        (101.0, 3.0, "sell", T0 + 3),
        (101.02, 1.0, "buy", T0 + 4),
    ]

    def build():
        hm = _new_hm()
        for trade in trades:
            hm.add_trade(*trade)
        return hm.get_clusters()

    monkeypatch.setattr(hm_mod, "_rust_heatmap_groups", groups)
    rust_clusters = build()

    monkeypatch.setattr(hm_mod, "_rust_heatmap_groups", None)
    py_clusters = build()

    assert rust_clusters == py_clusters


# ---------------------------------------------------------------------------
# j) Regressões da revisão: quarentena no analyze, atomicidade intermediária,
#    paridade heatmap e TypeError de erro de programação não mascarado
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_analyze_quarantines_post_validation_overflow_without_crashing(monkeypatch, tm):
    monkeypatch.setattr(core, "_rust_microstructure", None)
    analyzer = OrderBookAnalyzer(symbol="BTCUSDT", time_manager=tm)
    ts = tm.now_ms()
    snap = {
        "E": ts,
        "T": ts,
        "bids": [[1e306, 1.0], [9.5e305, 1.0]],
        "asks": [[1.001e306, 1.0]],
    }

    event = await analyzer.analyze(current_snapshot=snap, event_epoch_ms=ts)

    assert event["is_valid"] is False
    assert "numeric_validation_failed" in event["erro"]
    assert analyzer.prev_snapshot is None


def test_heatmap_add_trade_atomic_when_update_fails_after_intermediate_cluster(monkeypatch):
    monkeypatch.setattr(hm_mod, "_now_ms", lambda: NOW_MS)
    monkeypatch.setattr(hm_mod, "_rust_heatmap_groups", None)
    hm = _new_hm()
    hm.add_trade(100.0, 1.0, "buy", T0)
    hm.add_trade(100.05, 1.0, "sell", T0 + 1)
    # Cada notional individual é finito (1.0 * 1e308); a ingestão aceita.
    hm.add_trade(1.0, 1e308, "buy", T0 + 2)
    before_state = (_hm_snapshot(hm), hm.get_stats())

    # O 4º trade forma o cluster 1 [100.0, 100.05] normalmente e só falha no
    # acumulador de compra do cluster 2 [1.0, 1.0] após cálculos intermediários.
    with pytest.raises(ValueError, match="acumuladores"):
        hm.add_trade(1.0, 1e308, "buy", T0 + 3)

    assert (_hm_snapshot(hm), hm.get_stats()) == before_state


@pytest.mark.parametrize("native_enabled", [False, True])
def test_heatmap_notional_and_threshold_overflow_parity(monkeypatch, native_enabled):
    monkeypatch.setattr(hm_mod, "_now_ms", lambda: NOW_MS)
    if native_enabled:
        native = pytest.importorskip("robo_sistema_binance_native")
        monkeypatch.setattr(hm_mod, "_rust_heatmap_groups", native.liquidity_heatmap_groups)
    else:
        monkeypatch.setattr(hm_mod, "_rust_heatmap_groups", None)

    hm_single = LiquidityHeatmap(
        window_size=10,
        cluster_threshold_pct=0.01,
        min_trades_per_cluster=1,
        update_interval_ms=0,
    )
    hm_single.price_levels.append(1e308)
    hm_single.volume_levels.append(1e308)
    hm_single.side_levels.append("buy")
    hm_single.timestamp_levels.append(T0)
    with pytest.raises(ValueError):
        hm_single._update_clusters()

    hm_thresh = LiquidityHeatmap(
        window_size=10,
        cluster_threshold_pct=100.0,
        min_trades_per_cluster=3,
        update_interval_ms=0,
    )
    hm_thresh.price_levels.extend([1.0, 1.0, 1e307, 1e307])
    hm_thresh.volume_levels.extend([1.0, 1.0, 1.0, 1.0])
    hm_thresh.side_levels.extend(["buy", "buy", "buy", "buy"])
    hm_thresh.timestamp_levels.extend([T0, T0 + 1, T0 + 2, T0 + 3])
    with pytest.raises(ValueError):
        hm_thresh._update_clusters()


def test_programming_type_error_not_masked_by_fallback(monkeypatch, tm):
    analyzer = OrderBookAnalyzer(symbol="BTCUSDT", time_manager=tm)

    def broken_micro(bids_only):
        return bids_only

    monkeypatch.setattr(core, "_rust_microstructure", broken_micro)
    monkeypatch.setattr(
        analyzer,
        "_python_microstructure_side",
        MagicMock(side_effect=AssertionError("fallback Python não deveria rodar")),
    )
    with pytest.raises(TypeError):
        analyzer._microstructure_metrics([(99.0, 1.0)], [(101.0, 1.0)])

    hm = _new_hm()
    hm.price_levels.extend([100.0, 100.1])
    hm.volume_levels.extend([1.0, 1.0])
    hm.side_levels.extend(["buy", "sell"])
    hm.timestamp_levels.extend([T0, T0 + 1])

    def broken_heatmap(only_one):
        return only_one

    monkeypatch.setattr(hm_mod, "_rust_heatmap_groups", broken_heatmap)
    with pytest.raises(TypeError):
        hm._update_clusters()
