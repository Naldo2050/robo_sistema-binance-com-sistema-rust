"""Testes runtime comprovando que consumidores de derivativos aceitam None explícito."""

from __future__ import annotations

from types import SimpleNamespace

from common.ai_payload_compressor import PayloadCompressor
from common.ai_payload_optimizer import AIPayloadOptimizer
from flow_analyzer.whale_score import WhaleAccumulationCalculator
from institutional.enricher import _build_btc_funding
from institutional.positioning_contract import build_positioning_snapshot
from market_orchestrator.analysis.institutional_analytics import InstitutionalAnalyticsEngine
from market_orchestrator.windows.window_processor import _populate_window_state
from paper_trading.cost_model import CostModel, DEFAULT_PAPER_COST_CONFIG

ALL_NONE_DERIV = {
    "BTCUSDT": {
        "funding_rate_percent": None,
        "funding_rate": None,
        "open_interest": None,
        "open_interest_usd": None,
        "long_short_ratio": None,
        "longs_usd": None,
        "shorts_usd": None,
    },
    "ETHUSDT": {
        "funding_rate_percent": None,
        "funding_rate": None,
        "open_interest": None,
        "open_interest_usd": None,
        "long_short_ratio": None,
        "longs_usd": None,
        "shorts_usd": None,
    },
}


def test_ai_payload_compressor_accepts_explicit_none():
    comp = PayloadCompressor()
    res = comp._build_derivatives({"derivatives": ALL_NONE_DERIV})
    assert res == {}


def test_ai_payload_optimizer_accepts_explicit_none():
    opt = AIPayloadOptimizer()
    res = opt._build_deriv_deep({"derivatives": ALL_NONE_DERIV})
    assert res == {}


def test_enricher_funding_extractor_returns_none():
    assert _build_btc_funding({"derivatives": ALL_NONE_DERIV}) is None


def test_positioning_contract_accepts_explicit_none():
    snap = build_positioning_snapshot(
        symbol="BTCUSDT",
        positioning_data=None,
        derivatives_data=ALL_NONE_DERIV["BTCUSDT"],
        now_ms=1_798_300_000_000,
    )
    assert snap.funding_rate.value is None
    assert snap.open_interest_usd.value is None


def test_whale_score_accepts_explicit_none():
    calc = WhaleAccumulationCalculator()
    res = calc.calculate(
        derivatives_data=ALL_NONE_DERIV,
    )
    assert res is not None


def test_institutional_analytics_positioning_accepts_explicit_none():
    eng = InstitutionalAnalyticsEngine(symbol="BTCUSDT")
    res = eng._compute_positioning_analysis(positioning_data=None, derivatives_data=ALL_NONE_DERIV)
    assert isinstance(res, dict)


def test_window_state_populate_accepts_explicit_none():
    from core.window_state import WindowState

    ws = WindowState()
    _populate_window_state(
        ws=ws,
        enriched={"ohlc": {}},
        flow_metrics={},
        ob_event={},
        macro_context={"derivatives": ALL_NONE_DERIV},
        total_buy_volume=0.0,
        total_sell_volume=0.0,
    )
    assert ws.derivatives.btc_funding_rate is None
    assert ws.derivatives.btc_open_interest is None
    assert ws.derivatives.btc_long_short_ratio is None


def test_paper_cost_model_none_funding_is_incomplete_not_zero():
    cm = CostModel(DEFAULT_PAPER_COST_CONFIG)
    bd = cm.calculate_trade_pnl(
        side="LONG",
        raw_entry_price=50000.0,
        raw_exit_price=50100.0,
        quantity=0.002,
        notional_usdt=100.0,
        entry_fee_usdt=0.04,
        exit_fee_usdt=0.04,
        entry_slippage_usdt=0.0,
        exit_slippage_usdt=0.0,
        opened_ts_ms=1767225590000,
        closed_ts_ms=1767225610000,
        funding_rate=None,
    )
    assert bd.funding_usdt is None
    assert bd.funding_bps is None
    assert bd.costs_complete is False
    assert bd.net_pnl_usdt is None
