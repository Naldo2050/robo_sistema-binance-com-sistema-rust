# tests/integration/test_l2_ab_isolation.py
"""Teste comparativo A/B com mesmos trades e janelas:
- Bot A: L2 desligado (l2_service = None)
- Bot B: L2 experimental ligado e sincronizado, com CONTINUOUS_L2 = False

Comprova que os resultados decisórios (absorção, zonas, sweep, sinais,
features quantitativas e payload compacto/demais builders IA) são idênticos,
admitindo apenas campos diagnósticos explicitamente segregados.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any, Dict, List

import pytest

import config
from common.continuity_quality import ContinuityQuality, STATUS_FULL
from market_orchestrator import capabilities as cap
from market_orchestrator.ai.ai_payload_builder import build_ai_input
from market_orchestrator.ai.llm_payload_guardrail import guardrail_rewrap
from market_orchestrator.ai.payload_builder_compact import build_compact_payload
from market_orchestrator.ai.payload_compressor_v3 import compress_payload_v3
from market_orchestrator.ai.semantic_payload_builder_v3 import build_semantic_payload_v3
from market_orchestrator.continuity import WindowEnvelope
from market_orchestrator.market_orchestrator import EnhancedMarketBot
from market_orchestrator.windows.window_processor import process_window_snapshot
from orderbook_core.l2_runtime import L2MicrostructureService


def _make_snapshot(last_u: int, ts_ms: int, depth: int = 25) -> Dict[str, Any]:
    return {
        "lastUpdateId": last_u,
        "E": ts_ms,
        "T": ts_ms,
        "bids": [[f"{50000.0 - i:.1f}", "2.0"] for i in range(depth)],
        "asks": [[f"{50001.0 + i:.1f}", "2.0"] for i in range(depth)],
    }


def _make_trades(
    close_ms: int,
    *,
    open_p: float,
    high_p: float,
    low_p: float,
    close_p: float,
    buy_qty_each: float = 0.4,
    sell_qty_each: float = 0.9,
    n_trades: int = 30,
) -> List[Dict[str, Any]]:
    start_ms = close_ms - 59_000
    step = 58_000 // max(1, n_trades - 1)
    prices = [open_p, high_p, low_p] + [close_p] * max(1, n_trades - 3)
    out: List[Dict[str, Any]] = []
    for i in range(n_trades):
        t_ms = start_ms + i * step
        is_sell = (i % 2 == 0)
        qty = sell_qty_each if is_sell else buy_qty_each
        out.append({
            "p": prices[i],
            "q": qty,
            "T": t_ms,
            "m": is_sell,
            "price": prices[i],
            "qty": qty,
            "ts_ms": t_ms,
            "is_buyer_maker": is_sell,
        })
    return out


def _make_envelope(symbol: str, trades: List[Dict[str, Any]], close_ms: int, seq: int) -> WindowEnvelope:
    seg_id = f"{symbol}:fut_agg:e000001:{close_ms - 600_000}"
    win_uid = f"{seg_id}:w{close_ms}"
    full = {"status": "FULL", "effective_coverage_pct": 100.0, "is_temporal_coverage_valid": True}
    quality = ContinuityQuality.build(
        connection_epoch=1,
        segment_id=seg_id,
        window_uid=win_uid,
        window_start_ms=close_ms - 60_000,
        window_end_ms=close_ms,
        closed_at_ms=close_ms,
        status=STATUS_FULL,
        quality_known=True,
        quality_reasons=(),
        flow_checkpoint={
            "checkpoint_ms": close_ms,
            "cvd_segment_crosses_gap": False,
            "cvd_reset_in_segment": False,
            "flow_window_integrity": {"1m": full, "5m": full, "15m": full},
        },
    )
    from orderbook_core.l2_runtime import get_process_monotonic_clock_domain

    return WindowEnvelope(
        window_uid=win_uid,
        symbol=symbol,
        source="fut_agg",
        connection_epoch=1,
        segment_id=seg_id,
        close_ms=close_ms,
        open_ms=close_ms - 60_000,
        closed_at_ms=close_ms,
        trades=tuple(trades),
        quality=quality,
        enqueue_seq=seq,
        detected_at_mono_ns=time.monotonic_ns(),
        detected_at_clock_domain=get_process_monotonic_clock_domain(),
    )


def _setup_bot(monkeypatch, symbol: str, enable_l2: bool):
    monkeypatch.setattr(config, "ENABLE_CONTINUOUS_L2", enable_l2, raising=False)
    bot = EnhancedMarketBot(
        stream_url="ws://127.0.0.1:1/ws/btcusdt@aggTrade",
        symbol=symbol,
        window_size_minutes=1,
        vol_factor_exh=2.0,
        history_size=30,
        delta_std_dev_factor=2.0,
        context_sma_period=20,
        liquidity_flow_alert_percentage=0.4,
        wall_std_dev_factor=3.0,
    )
    signals: List[Dict[str, Any]] = []
    features: List[Dict[str, Any]] = []
    bot.event_bus.subscribe("signal", lambda evt: signals.append(evt))

    class _MemStore:
        def save_features(self, window_id, feat, metadata=None):
            features.append({"window_id": window_id, "features": dict(feat), "metadata": dict(metadata or {})})

        def close(self):
            pass

    bot.feature_store = _MemStore()
    bot.warming_up = False
    bot.warmup_windows_remaining = 0

    monkeypatch.setattr(bot.context_collector, "get_context", lambda: {
        "historical_vp": {"daily": {"poc": 50000.0, "vah": 50100.0, "val": 49900.0}},
        "mtf_trends": {"15m": {"tendencia": "Alta", "rsi_short": 55, "atr": 80, "mme_21": 49980}},
        "derivatives": {"BTCUSDT": {"funding_rate_percent": 0.01, "long_short_ratio": 1.1, "open_interest": 10000}},
        "market_context": {"trading_session": "NY"},
        "market_environment": {"volatility_regime": "NORMAL"},
    })
    monkeypatch.setattr(bot.event_saver, "save_event", lambda evt: None)
    return bot, signals, features


async def _wait_signal(events: List[Dict[str, Any]]) -> Dict[str, Any]:
    for _ in range(80):
        if events:
            return events[-1]
        await asyncio.sleep(0.02)
    raise AssertionError("Sinal não publicado no EventBus")


@pytest.mark.asyncio
async def test_ab_same_trades_l2_off_vs_experimental_identical_decisions(monkeypatch):
    assert cap.CONTINUOUS_L2 is False
    symbol = "BTCUSDT"
    base_close_ms = int(time.time() * 1000) - 2_000
    # Mesmo timestamp REST para ambos os bots
    fixed_ex_ms = base_close_ms + 500

    def _mock_rest_ob(_bot, c_ms, timeout_sec=None):
        return {
            "symbol": symbol,
            "is_valid": True,
            "source": "live_sync",
            "source_type": "live_sync",
            "timestamps": {"exchange_ms": fixed_ex_ms, "received_ms": fixed_ex_ms + 20},
            "data_quality": {"is_valid": True, "data_source": "live", "age_seconds": 0.1},
            "orderbook_data": {
                "is_valid": True,
                "bid_depth_usd": 500_000.0,
                "ask_depth_usd": 450_000.0,
                "mid": 50000.5,
                "spread": 1.0,
                "spread_percent": 0.002,
                "imbalance": 0.05,
                "timestamps": {"exchange_ms": fixed_ex_ms, "received_ms": fixed_ex_ms + 20},
            },
        }

    monkeypatch.setattr(
        "market_orchestrator.windows.window_processor.fetch_orderbook_with_retry",
        _mock_rest_ob,
    )

    bot_off, sigs_off, feats_off = _setup_bot(monkeypatch, symbol, enable_l2=False)
    monkeypatch.setattr(
        "orderbook_core.metrics.OrderBookMetrics.build_default",
        classmethod(lambda cls: bot_off.orderbook_analyzer.metrics),
    )
    bot_exp, sigs_exp, feats_exp = _setup_bot(monkeypatch, symbol, enable_l2=True)

    try:
        assert bot_off.l2_service is None
        assert isinstance(bot_exp.l2_service, L2MicrostructureService)

        # Sincroniza L2 experimental com forte desequilíbrio vendedor / OFI negativo
        svc = bot_exp.l2_service
        assert svc.apply_snapshot(_make_snapshot(1000, base_close_ms - 2_000, depth=25)) is True
        assert svc.on_depth_update({
            "e": "depthUpdate", "E": base_close_ms - 1_000, "T": base_close_ms - 1_000,
            "s": symbol, "U": 999, "u": 1001, "pu": 998,
            "b": [["50000.0", "1.0"], ["49999.0", "1.0"]],
            "a": [["50001.0", "12.0"], ["50002.0", "8.0"]],
        }, received_at_ms=base_close_ms - 500) is True
        assert svc.sync_manager.is_synchronized is True

        # Mesmo histórico de 6 candles + trades para ambos os bots
        swing_candles = [
            (base_close_ms - 360_000, 50010, 50020, 49990, 50005, 8.0),
            (base_close_ms - 300_000, 50005, 50040, 49995, 50030, 8.0),
            (base_close_ms - 240_000, 50030, 50100, 50010, 50045, 9.0),
            (base_close_ms - 180_000, 50045, 50060, 50000, 50020, 8.0),
            (base_close_ms - 120_000, 50020, 50050, 49995, 50015, 8.0),
            (base_close_ms - 60_000,  50015, 50045, 49998, 50010, 8.0),
        ]
        for b in (bot_off, bot_exp):
            b.pattern_ohlc_history.clear()
            for c_close, o_p, h_p, l_p, c_p, v_b in swing_candles:
                b.pattern_ohlc_history.append({
                    "timestamp": c_close - 60_000,
                    "open_time": c_close - 60_000,
                    "close_time": c_close,
                    "open": float(o_p), "high": float(h_p), "low": float(l_p), "close": float(c_p),
                    "volume": float(v_b), "timeframe": "1m", "is_closed": True,
                })
                for tr in _make_trades(c_close, open_p=o_p, high_p=h_p, low_p=l_p, close_p=c_p):
                    b.flow_analyzer.process_trade(tr)

        trades_now = _make_trades(
            base_close_ms, open_p=50010.0, high_p=50130.0, low_p=50000.0, close_p=50012.0
        )
        for b in (bot_off, bot_exp):
            for tr in trades_now:
                b.flow_analyzer.process_trade(tr)
            b.window_count = 7

        env = _make_envelope(symbol, trades_now, base_close_ms, 7)
        from data_processing.data_validator import validator as _global_validator
        _global_validator.seen_events.clear()
        process_window_snapshot(bot_off, env)
        s_off = await _wait_signal(sigs_off)

        _global_validator.seen_events.clear()
        process_window_snapshot(bot_exp, env)
        s_exp = await _wait_signal(sigs_exp)

        # 1) Absorção decisória idêntica e sem influência L2
        abs_off = s_off["fluxo_continuo"]["absorption_analysis"]["current_absorption"]
        abs_exp = s_exp["fluxo_continuo"]["absorption_analysis"]["current_absorption"]
        assert abs_off == abs_exp
        assert abs_exp["l2_defense_score"] is None

        # 2) Zonas de absorção idênticas
        z_off = s_off["institutional_analytics"]["flow_analysis"]["absorption_zones"]
        z_exp = s_exp["institutional_analytics"]["flow_analysis"]["absorption_zones"]
        assert z_off == z_exp

        # 3) Sweep decisório idêntico e sem confirmação por OFI experimental
        sw_off = s_off["institutional_analytics"]["market_structure"]["sweep"]
        sw_exp = s_exp["institutional_analytics"]["market_structure"]["sweep"]
        assert sw_off == sw_exp
        assert "l2_ofi_reversal_confirmed" not in sw_exp["confirmation_reasons"]

        # 4) Decisão/elegibilidade do sinal e features quantitativas (sem l2_microstructure)
        assert s_off["decision_eligible"] == s_exp["decision_eligible"]
        assert s_off["tipo_evento"] == s_exp["tipo_evento"]
        assert "l2_microstructure" not in feats_off[-1]["features"]
        assert "l2_microstructure" not in feats_exp[-1]["features"]
        assert feats_off[-1]["metadata"]["decision_eligible"] == feats_exp[-1]["metadata"]["decision_eligible"]

        # 5) Segregação explícita no diagnóstico experimental
        assert s_off["l2_experimental"]["classification"] == "DISABLED"
        assert s_exp["l2_experimental"]["classification"] == "EXPERIMENTAL_NON_ELIGIBLE"
        assert s_exp["l2_experimental"]["diagnostic_only"] is True
        assert s_exp["l2_experimental"]["microprice"] is not None

        # 6) Payload compacto IA: nenhuma métrica L2 experimental vaza
        c_off = build_compact_payload(s_off)
        c_exp = build_compact_payload(s_exp)
        for forbidden in ("microprice", "microprice_dev_bps", "static_imb_t10", "ofi_l2_t5", "ofi_l2_t10", "ofi_l2_t20"):
            assert forbidden not in c_off["ob"]
            assert forbidden not in c_exp["ob"]
        assert c_exp["ob"]["l2_eligible"] is False
        assert c_exp["ob"]["l2_unavail"] == "CAPABILITY_CONTINUOUS_L2_FALSE"

        # 7) Demais builders / guardrail não vazam l2_experimental
        ai_in = build_ai_input(
            symbol=symbol,
            signal=s_exp,
            enriched=s_exp.get("enriched_snapshot", {}) or {},
            flow_metrics=s_exp.get("fluxo_continuo", {}) or {},
            historical_profile={},
            macro_context={},
            market_environment={},
            orderbook_data=s_exp.get("orderbook_data", {}) or {},
            ml_features={},
        )
        comp_v3 = compress_payload_v3(s_exp)
        sem_v3 = build_semantic_payload_v3(s_exp, symbol=symbol)
        for out in (ai_in, comp_v3, sem_v3):
            txt = str(out)
            assert "l2_experimental" not in txt
            assert "experimental_ofi_t10_5s" not in txt
            assert "microprice" not in txt

        wrapped = guardrail_rewrap(c_exp)
        assert "l2_experimental" not in wrapped["ai_payload"]
    finally:
        await bot_off.shutdown()
        await bot_exp.shutdown()
