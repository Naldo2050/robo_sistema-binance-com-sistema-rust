# tests/unit/test_l2_contracts_round2.py
"""Testes de contrato (Rodada 2):
1) metadados explícitos do índice legado de absorção em create_absorption_event;
2) série temporal limitada de microprice (desligado, experimental, elegível + limpeza em gap/resync);
3) entrega ponta a ponta via process_window_snapshot até FeatureStore (quant) e builder IA,
   incluindo injeção real de exceção ao obter snapshot L2 no fechamento da janela.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any, Dict, List

import pytest

import config
from common.ai_payload_optimizer import AIPayloadOptimizer
from common.continuity_quality import ContinuityQuality, STATUS_FULL
from data_processing.data_handler import create_absorption_event
from data_processing.data_validator import validator as _global_validator
from market_orchestrator import capabilities as cap
from market_orchestrator.ai.ai_payload_builder import _inject_institutional_analytics
from market_orchestrator.ai.payload_builder_compact import build_compact_payload
from market_orchestrator.ai.payload_compressor_v3 import compress_payload_v3
from market_orchestrator.analysis.institutional_analytics import InstitutionalAnalyticsEngine
from market_orchestrator.continuity import WindowEnvelope
from market_orchestrator.market_orchestrator import EnhancedMarketBot
from market_orchestrator.windows.window_processor import process_window_snapshot
from orderbook_core.l2_contract import annotate_l2_payload, segregate_l2_diagnostic
from orderbook_core.l2_runtime import L2MicrostructureService, build_disabled_l2_payload


def _make_snapshot(last_u: int, ts_ms: int, base_bid: float = 50000.0, depth: int = 25) -> Dict[str, Any]:
    return {
        "lastUpdateId": last_u,
        "E": ts_ms,
        "T": ts_ms,
        "bids": [[f"{base_bid - i:.1f}", "3.0"] for i in range(depth)],
        "asks": [[f"{base_bid + 1.0 + i:.1f}", "2.0"] for i in range(depth)],
    }


def _make_update(
    U: int,
    u: int,
    pu: int,
    ts_ms: int,
    bid_q: str,
    ask_q: str,
    base_bid: float = 50000.0,
) -> Dict[str, Any]:
    return {
        "e": "depthUpdate",
        "s": "BTCUSDT",
        "U": U,
        "u": u,
        "pu": pu,
        "E": ts_ms,
        "T": ts_ms,
        "b": [[f"{base_bid:.1f}", bid_q]],
        "a": [[f"{base_bid + 1.0:.1f}", ask_q]],
    }


def _make_trades(close_ms: int, n_trades: int = 24) -> List[Dict[str, Any]]:
    start_ms = close_ms - 58_000
    step = 56_000 // max(1, n_trades - 1)
    out: List[Dict[str, Any]] = []
    for i in range(n_trades):
        t_ms = start_ms + i * step
        is_sell = (i % 2 == 0)
        qty = 0.8 if is_sell else 0.4
        p = 50000.5 + (i % 3) * 0.5
        out.append({
            "p": p,
            "q": qty,
            "T": t_ms,
            "m": is_sell,
            "price": p,
            "qty": qty,
            "ts_ms": t_ms,
            "is_buyer_maker": is_sell,
        })
    return out


def _make_envelope(symbol: str, trades: List[Dict[str, Any]], close_ms: int, seq: int = 3) -> WindowEnvelope:
    seg_id = f"{symbol}:fut_agg:e000001:{close_ms - 300_000}"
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
    )


async def _wait_signal(events: List[Dict[str, Any]]) -> Dict[str, Any]:
    for _ in range(80):
        if events:
            return events[-1]
        await asyncio.sleep(0.02)
    raise AssertionError("Sinal não publicado no EventBus")


def test_absorption_legacy_event_carries_explicit_unit_and_non_decisional_metadata():
    base_ms = 1_798_500_000_000
    trades = [
        {"p": 50000.0 + (i % 3), "q": 0.5, "T": base_ms + i * 100, "m": (i % 2 == 0)}
        for i in range(12)
    ]
    evt = create_absorption_event(trades, symbol="BTCUSDT", delta_threshold=0.1, event_epoch_ms=base_ms + 2000)
    assert "indice_absorcao" in evt
    assert evt["indice_absorcao_method"] == "legacy_btc_per_price_range"
    assert evt["indice_absorcao_unit"] == "btc_per_usdt_range"
    assert evt["indice_absorcao_usable_for_decision"] is False
    assert evt["canonical_absorption_source"] == "flow_analyzer.absorption.effort_response_v2"


def test_microprice_series_disabled_experimental_eligible_and_gap_resync_cleanup(monkeypatch):
    ts = int(time.time() * 1000) - 500

    # 1) Desligado
    disabled = build_disabled_l2_payload("BTCUSDT", now_ms=ts)
    assert disabled["microprice_series"] is None
    assert disabled["microprice_series_unit"] == "usd_and_bps"
    c_dis = build_compact_payload({"symbol": "BTCUSDT", "epoch_ms": ts, "l2_experimental": disabled})
    assert "mp_series" not in c_dis["ob"]
    assert c_dis["ob"]["l2_eligible"] is False

    # 2) Popula época 1 (~50000 USD) com 8 atualizações
    svc = L2MicrostructureService(symbol="BTCUSDT", snapshot_limit=25, max_depth=25)
    svc.sync_manager.start_buffering()
    assert svc.apply_snapshot(_make_snapshot(100, ts - 2000, base_bid=50000.0)) is True
    for i in range(8):
        assert svc.on_depth_update(
            _make_update(
                99 if i == 0 else 101 + i,
                101 + i,
                98 if i == 0 else 100 + i,
                ts - 1000 + i * 50,
                f"{3.0 + i * 0.2:.1f}",
                "2.0",
                base_bid=50000.0,
            ),
            received_at_ms=ts - 1000 + i * 50,
        ) is True

    # 2a) Experimental (CONTINUOUS_L2=False): série existe no diagnóstico, NÃO vaza à IA
    monkeypatch.setattr(cap, "CONTINUOUS_L2", False)
    exp_payload = svc.get_metrics_payload(now_ms=ts)
    assert exp_payload["decision_eligible"] is False
    assert isinstance(exp_payload["microprice_series"], list)
    assert len(exp_payload["microprice_series"]) == 8
    c_exp = build_compact_payload({"symbol": "BTCUSDT", "epoch_ms": ts, "l2_experimental": segregate_l2_diagnostic(exp_payload)})
    assert "mp_series" not in c_exp["ob"]
    assert "microprice" not in c_exp["ob"]
    assert c_exp["ob"]["l2_eligible"] is False
    assert c_exp["ob"]["l2_unavail"] == "CAPABILITY_CONTINUOUS_L2_FALSE"

    # 2b) Elegível simulado (CONTINUOUS_L2=True): série compactada limitada a 5 pontos
    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    elig_payload = annotate_l2_payload(svc.get_metrics_payload(now_ms=ts))
    assert elig_payload is not None and elig_payload["decision_eligible"] is True
    c_elig = build_compact_payload({"symbol": "BTCUSDT", "epoch_ms": ts, "l2_microstructure": elig_payload})
    assert c_elig["ob"]["l2_eligible"] is True
    assert c_elig["ob"]["mp_series_unit"] == "ts_ms,usd,bps"
    assert len(c_elig["ob"]["mp_series"]) == 5

    # 3) Gap/resync: pontos da época 1 (~50000) NÃO podem sobreviver na época 2 (~51000)
    assert svc.on_depth_update(_make_update(500, 505, 499, ts - 100, "2.0", "2.0"), received_at_ms=ts - 100) is False
    during_gap = svc.get_metrics_payload(now_ms=ts - 90)
    assert during_gap["is_synchronized"] is False
    assert during_gap["microprice_series"] is None

    assert svc.apply_snapshot(_make_snapshot(600, ts - 50, base_bid=51000.0)) is True
    assert svc.on_depth_update(
        _make_update(599, 601, 598, ts - 10, "4.0", "2.0", base_bid=51000.0),
        received_at_ms=ts - 10,
    ) is True
    after_resync = annotate_l2_payload(svc.get_metrics_payload(now_ms=ts))
    assert after_resync is not None and after_resync["is_synchronized"] is True
    series_epoch2 = after_resync["microprice_series"]
    assert isinstance(series_epoch2, list) and len(series_epoch2) == 1
    assert series_epoch2[0]["mid_price"] == pytest.approx(51000.5)
    assert all(pt["mid_price"] > 50500.0 for pt in series_epoch2)


@pytest.mark.asyncio
async def test_window_pipeline_delivers_microprice_series_to_quant_and_handles_injected_snapshot_exception(monkeypatch):
    symbol = "BTCUSDT"
    base_close_ms = int(time.time() * 1000) - 2_000
    fixed_ex_ms = base_close_ms + 300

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
    monkeypatch.setattr(config, "ENABLE_CONTINUOUS_L2", True, raising=False)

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
        def save_features(self, window_id, feat, metadata=None, continuity=None):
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

    try:
        assert bot.l2_service is not None
        bot.l2_service.sync_manager.start_buffering()
        assert bot.l2_service.apply_snapshot(_make_snapshot(1000, base_close_ms - 1500)) is True
        for i in range(3):
            assert bot.l2_service.on_depth_update(
                _make_update(
                    999 if i == 0 else 1001 + i,
                    1001 + i,
                    998 if i == 0 else 1000 + i,
                    base_close_ms - 1000 + i * 100,
                    f"{3.5 + i * 0.5:.1f}",
                    "2.0",
                ),
                received_at_ms=base_close_ms - 1000 + i * 100,
            ) is True

        # --- Parte 0: Experimental (CONTINUOUS_L2=False) -> microprice_dynamics NÃO existe ---
        monkeypatch.setattr(cap, "CONTINUOUS_L2", False)
        close0 = base_close_ms - 1_000
        trades0 = _make_trades(close0)
        for tr in trades0:
            bot.flow_analyzer.process_trade(tr)
        bot.window_count = 1
        _global_validator.seen_events.clear()
        process_window_snapshot(bot, _make_envelope(symbol, trades0, close0, seq=1))
        sig_exp = await _wait_signal(signals)

        assert sig_exp["l2_decision_eligible"] is False
        assert "l2_microstructure" not in sig_exp
        assert "l2_microstructure" not in features[-1]["features"]
        ia_exp = sig_exp.get("institutional_analytics")
        assert isinstance(ia_exp, dict)
        assert "microprice_dynamics" not in ia_exp
        compact_exp = build_compact_payload(sig_exp)
        assert compact_exp["ob"]["l2_eligible"] is False
        assert "mp_series" not in compact_exp["ob"]
        assert "mp_dyn" not in compact_exp["ob"]
        assert "microprice_dynamics" not in compact_exp
        injected_exp = _inject_institutional_analytics({"technical_indicators": {}, "orderbook_context": {}}, sig_exp)
        assert "microprice_dynamics" not in injected_exp["orderbook_context"]

        # --- Parte A: Caminho elegível simulado (série chega ao FeatureStore, IA e compute_all) ---
        signals.clear()
        monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
        trades1 = _make_trades(base_close_ms)
        for tr in trades1:
            bot.flow_analyzer.process_trade(tr)
        bot.window_count = 2
        _global_validator.seen_events.clear()
        process_window_snapshot(bot, _make_envelope(symbol, trades1, base_close_ms, seq=2))
        sig_elig = await _wait_signal(signals)

        assert sig_elig["l2_decision_eligible"] is True
        quant_l2 = features[-1]["features"]["l2_microstructure"]
        assert isinstance(quant_l2["microprice_series"], list)
        assert len(quant_l2["microprice_series"]) == 3
        assert quant_l2["microprice_series_unit"] == "usd_and_bps"

        # Destino real após compute_all: signal["institutional_analytics"]["microprice_dynamics"]
        ia_elig = sig_elig.get("institutional_analytics")
        assert isinstance(ia_elig, dict)
        mp_dyn = ia_elig.get("microprice_dynamics")
        assert isinstance(mp_dyn, dict)
        assert mp_dyn["decision_eligible"] is True
        assert mp_dyn["count"] == 3
        assert mp_dyn["unit"] == "usd_and_bps"
        assert mp_dyn["source"] == "binance_futures_l2_ws"

        # Integração downstream compatível com builders de IA (somente quando elegível)
        injected = _inject_institutional_analytics({"technical_indicators": {}, "orderbook_context": {}}, sig_elig)
        assert injected["orderbook_context"]["microprice_dynamics"]["count"] == 3
        assert injected["orderbook_context"]["microprice_dynamics"]["unit"] == "usd_and_bps"
        compact_elig = build_compact_payload(sig_elig)
        assert compact_elig["ob"]["l2_eligible"] is True
        assert len(compact_elig["ob"]["mp_series"]) == 3
        assert compact_elig["ob"]["mp_series_unit"] == "ts_ms,usd,bps"
        assert compact_elig["ob"]["mp_dyn"]["n"] == 3
        assert compact_elig["ob"]["mp_dyn"]["unit"] == "bps"

        # --- Parte B: Exceção injetada no fechamento da janela ---
        signals.clear()
        close2 = base_close_ms + 1_000
        trades2 = _make_trades(close2)
        for tr in trades2:
            bot.flow_analyzer.process_trade(tr)
        bot.window_count = 3

        def _boom(now_ms=None):
            raise RuntimeError("injected_l2_snapshot_exception")

        monkeypatch.setattr(bot, "get_l2_microstructure_payload", _boom)
        _global_validator.seen_events.clear()
        process_window_snapshot(bot, _make_envelope(symbol, trades2, close2, seq=3))
        sig_err = await _wait_signal(signals)

        assert sig_err["l2_decision_eligible"] is False
        assert "l2_microstructure" not in sig_err
        assert "l2_microstructure" not in features[-1]["features"]
        assert "microprice_dynamics" not in (sig_err.get("institutional_analytics") or {})
        assert sig_err["l2_experimental"]["unavailable_reason"] == "L2_SNAPSHOT_ERROR"
        assert sig_err["l2_experimental"]["microprice"] is None
        assert sig_err["l2_experimental"]["microprice_series"] is None

        compact_err = build_compact_payload(sig_err)
        assert compact_err["ob"]["l2_eligible"] is False
        assert compact_err["ob"]["l2_unavail"] == "L2_SNAPSHOT_ERROR"
        for forbidden in ("microprice", "microprice_dev_bps", "mp_series", "mp_dyn", "ofi_l2_t5", "ofi_l2_t10", "ofi_l2_t20"):
            assert forbidden not in compact_err["ob"]
        injected_err = _inject_institutional_analytics({"technical_indicators": {}, "orderbook_context": {}}, sig_err)
        assert "microprice_dynamics" not in injected_err["orderbook_context"]
    finally:
        await bot.shutdown()


def test_ai_payload_optimizer_abs_idx_preserves_zero_requires_eligibility_and_blocks_legacy_leak():
    # 1) index == 0.0 com usable_for_decision=True -> PRESERVA 0.0, não cai no legado nem envia legado à IA
    evt_zero = {
        "symbol": "BTCUSDT",
        "indice_absorcao": 14.5,
        "fluxo_continuo": {
            "absorption_analysis": {
                "current_absorption": {"index": 0.0, "usable_for_decision": True}
            }
        },
    }
    flow_zero = AIPayloadOptimizer._extract_flow_legacy(evt_zero, evt_zero)
    assert flow_zero["abs_idx"] == 0.0
    assert flow_zero["abs_idx_usable"] is True
    assert "abs_idx_legacy_btc_per_usdt" not in flow_zero
    opt_zero = AIPayloadOptimizer.optimize(evt_zero)
    assert opt_zero["flow"]["abs_idx"] == 0.0
    assert opt_zero["flow"]["abs_idx_usable"] is True
    assert "abs_idx_legacy_btc_per_usdt" not in opt_zero["flow"]
    assert evt_zero["indice_absorcao"] == 14.5  # evento bruto preservado

    # 2) index ausente, apenas valor legado presente -> abs_idx permanece None/ausente e legado NÃO chega à IA
    evt_legacy_only = {
        "symbol": "BTCUSDT",
        "indice_absorcao": 8.25,
        "fluxo_continuo": {"absorption_analysis": {"current_absorption": {}}},
    }
    flow_legacy = AIPayloadOptimizer._extract_flow_legacy(evt_legacy_only, evt_legacy_only)
    assert flow_legacy["abs_idx"] is None
    assert flow_legacy["abs_idx_usable"] is False
    assert "abs_idx_legacy_btc_per_usdt" not in flow_legacy
    opt_legacy = AIPayloadOptimizer.optimize(evt_legacy_only)
    assert "abs_idx" not in opt_legacy["flow"]
    assert opt_legacy["flow"]["abs_idx_usable"] is False
    assert "abs_idx_legacy_btc_per_usdt" not in opt_legacy["flow"]

    # 3) index presente porém usable_for_decision=False -> não vaza para abs_idx
    evt_unusable = {
        "symbol": "BTCUSDT",
        "indice_absorcao": 9.1,
        "fluxo_continuo": {
            "absorption_analysis": {
                "current_absorption": {"index": 0.65, "usable_for_decision": False}
            }
        },
    }
    flow_unusable = AIPayloadOptimizer._extract_flow_legacy(evt_unusable, evt_unusable)
    assert flow_unusable["abs_idx"] is None
    assert flow_unusable["abs_idx_usable"] is False
    assert "abs_idx_legacy_btc_per_usdt" not in flow_unusable

    # 4) index elegível válido coexistindo com legado -> escalas nunca se misturam e legado não entra em flow
    evt_valid = {
        "symbol": "BTCUSDT",
        "indice_absorcao": 12.5,
        "fluxo_continuo": {
            "absorption_analysis": {
                "current_absorption": {"index": 0.72, "usable_for_decision": True}
            }
        },
    }
    flow_valid = AIPayloadOptimizer._extract_flow_legacy(evt_valid, evt_valid)
    assert flow_valid["abs_idx"] == pytest.approx(0.72)
    assert flow_valid["abs_idx_usable"] is True
    assert "abs_idx_legacy_btc_per_usdt" not in flow_valid

    # 5) Valores inválidos (bool, NaN, inf, string) -> None e abs_idx_usable=False
    for bad in (True, False, float("nan"), float("inf"), "abc"):
        evt_bad = {
            "symbol": "BTCUSDT",
            "fluxo_continuo": {
                "absorption_analysis": {
                    "current_absorption": {"index": bad, "usable_for_decision": True}
                }
            },
        }
        fb = AIPayloadOptimizer._extract_flow_legacy(evt_bad, evt_bad)
        assert fb["abs_idx"] is None
        assert fb["abs_idx_usable"] is False


def test_payload_compressor_v3_abs_idx_respects_usable_for_decision():
    base_ts = 1_798_500_000_000

    def _build(current_abs: Dict[str, Any], legacy: Any = None) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "symbol": "BTCUSDT",
            "epoch_ms": base_ts,
            "fluxo_continuo": {
                "absorption_analysis": {
                    "current_absorption": current_abs,
                }
            },
        }
        if legacy is not None:
            payload["indice_absorcao"] = legacy
        return compress_payload_v3(payload)

    # 1) Elegível com 0.0 -> preserva 0.0 (não omite nem mistura legado)
    c_zero = _build({"index": 0.0, "usable_for_decision": True, "label": "Neutra"}, legacy=14.5)
    assert c_zero["flow"]["abs_idx"] == 0.0

    # 2) Elegível com valor positivo -> preserva valor arredondado (ratio=2 casas)
    c_ok = _build({"index": 0.724, "usable_for_decision": True, "label": "Compradora"}, legacy=12.5)
    assert c_ok["flow"]["abs_idx"] == pytest.approx(0.72)

    # 3) Inelegível (usable_for_decision=False ou ausente) -> omite abs_idx, nunca usa legado
    c_false = _build({"index": 0.65, "usable_for_decision": False, "label": "Neutra"}, legacy=9.1)
    assert "abs_idx" not in c_false["flow"]
    c_missing_flag = _build({"index": 0.65, "label": "Neutra"}, legacy=9.1)
    assert "abs_idx" not in c_missing_flag["flow"]

    # 4) Ausente (index None ou dict vazio) -> omite abs_idx (não vira 0.0)
    c_none = _build({"index": None, "usable_for_decision": True, "label": "Neutra"}, legacy=8.0)
    assert "abs_idx" not in c_none["flow"]
    c_empty = _build({}, legacy=8.0)
    assert "flow" not in c_empty or "abs_idx" not in c_empty["flow"]

    # 5) Inválido (bool, NaN, inf, -inf, string) -> omite abs_idx e cont_prob
    for bad in (True, False, float("nan"), float("inf"), float("-inf"), "abc"):
        c_bad = _build({"index": bad, "continuation_probability": bad, "usable_for_decision": True, "label": "Neutra"}, legacy=7.0)
        assert "abs_idx" not in c_bad["flow"]
        assert "cont_prob" not in c_bad["flow"]

    # 6) cont_prob também respeita usable_for_decision (não vaza fallback 10 bps / legado)
    c_cont_unusable = _build({"index": 0.7, "continuation_probability": 0.85, "usable_for_decision": False, "label": "Compradora"})
    assert "cont_prob" not in c_cont_unusable["flow"]
    c_cont_ok = _build({"index": 0.7, "continuation_probability": 0.0, "usable_for_decision": True, "label": "Neutra"})
    assert c_cont_ok["flow"]["cont_prob"] == 0.0


def test_microprice_sanitization_rejects_invalid_and_nonpositive_points(monkeypatch):
    ts = int(time.time() * 1000) - 500
    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)

    bad_series = [
        {"ts_ms": 0, "microprice": 50000.0, "mid_price": 50000.0, "dev_bps": 0.0},
        {"ts_ms": ts, "microprice": 0.0, "mid_price": 50000.0, "dev_bps": 0.0},
        {"ts_ms": ts, "microprice": 50000.0, "mid_price": -1.0, "dev_bps": 0.0},
        {"ts_ms": ts, "microprice": True, "mid_price": 50000.0, "dev_bps": 0.0},
        {"ts_ms": ts, "microprice": "abc", "mid_price": 50000.0, "dev_bps": 0.0},
        {"ts_ms": ts, "microprice": float("nan"), "mid_price": 50000.0, "dev_bps": 0.0},
        {"ts_ms": ts, "microprice": 50000.5, "mid_price": 50000.0, "dev_bps": float("inf")},
    ]
    l2_bad = {
        "symbol": "BTCUSDT",
        "source": "binance_futures_l2_ws",
        "enabled": True,
        "is_synchronized": True,
        "fresh_for_decision": True,
        "unavailable_reason": None,
        "microprice": float("nan"),
        "microprice_dev_bps": True,
        "microprice_series": bad_series,
    }
    engine = InstitutionalAnalyticsEngine(symbol="BTCUSDT")
    res_bad = engine.compute_all(current_price=50000.5, flow_metrics={"l2_microstructure": l2_bad})
    assert "microprice_dynamics" not in res_bad

    compact_bad = build_compact_payload({
        "symbol": "BTCUSDT",
        "epoch_ms": ts,
        "l2_microstructure": l2_bad,
        "institutional_analytics": {
            "microprice_dynamics": {
                "decision_eligible": True,
                "count": True,
                "timestamp_ms": ts,
                "span_ms": 0,
                "mean_dev_bps": float("nan"),
                "slope_dev_bps": 0.0,
                "max_abs_dev_bps": 0.0,
            }
        },
    })
    for forbidden in ("microprice", "microprice_dev_bps", "mp_series", "mp_dyn"):
        assert forbidden not in compact_bad["ob"]

    # Mesmo com mp_dyn válido no evento, se L2 estiver desligado/experimental nada chega à IA
    monkeypatch.setattr(cap, "CONTINUOUS_L2", False)
    valid_dyn = {
        "decision_eligible": True,
        "count": 2,
        "latest_microprice": 50000.6,
        "latest_dev_bps": 0.2,
        "mean_dev_bps": 0.15,
        "slope_dev_bps": 0.1,
        "max_abs_dev_bps": 0.2,
        "span_ms": 100,
        "timestamp_ms": ts,
        "unit": "usd_and_bps",
        "source": "binance_futures_l2_ws",
    }
    compact_off = build_compact_payload({
        "symbol": "BTCUSDT",
        "epoch_ms": ts,
        "l2_experimental": {**l2_bad, "microprice": 50000.6, "microprice_dev_bps": 0.2},
        "institutional_analytics": {"microprice_dynamics": valid_dyn},
    })
    assert "mp_dyn" not in compact_off["ob"]
    assert compact_off["ob"]["l2_eligible"] is False


def test_compact_payload_abs_cont_is_fail_closed_and_preserves_zero():
    ts = int(time.time() * 1000) - 500

    def _build(current_abs: Dict[str, Any]) -> Dict[str, Any]:
        return build_compact_payload({
            "symbol": "BTCUSDT",
            "epoch_ms": ts,
            "fluxo_continuo": {
                "order_flow": {"flow_imbalance": 0.2},
                "absorption_analysis": {"current_absorption": current_abs},
            },
        })["flow"]

    # 1) usable_for_decision ausente -> fail-closed (abs_cont omitido, não assume True)
    f_missing = _build({
        "buyer_strength": 6.0,
        "seller_exhaustion": 1.0,
        "continuation_probability": 0.75,
    })
    assert "abs_cont" not in f_missing

    # 2) usable_for_decision=False ou string "true" -> omitido
    f_false = _build({
        "buyer_strength": 6.0,
        "seller_exhaustion": 1.0,
        "continuation_probability": 0.75,
        "usable_for_decision": False,
    })
    assert "abs_cont" not in f_false
    f_str = _build({
        "buyer_strength": 6.0,
        "seller_exhaustion": 1.0,
        "continuation_probability": 0.75,
        "usable_for_decision": "true",
    })
    assert "abs_cont" not in f_str

    # 3) usable_for_decision=True com 0.0 -> PRESERVA 0.0
    f_zero = _build({
        "buyer_strength": 5.0,
        "seller_exhaustion": 0.0,
        "continuation_probability": 0.0,
        "usable_for_decision": True,
    })
    assert f_zero["abs_cont"] == 0.0

    # 4) usable_for_decision=True com valor válido positivo -> preserva valor arredondado
    f_ok = _build({
        "buyer_strength": 8.0,
        "seller_exhaustion": 1.0,
        "continuation_probability": 0.456,
        "usable_for_decision": True,
    })
    assert f_ok["abs_cont"] == pytest.approx(0.46)

    # 5) usable_for_decision=True com valor inválido / fora de [0, 1] -> omitido
    for bad in (None, True, False, float("nan"), float("inf"), -0.1, 1.5, "abc"):
        f_bad = _build({
            "buyer_strength": 8.0,
            "seller_exhaustion": 1.0,
            "continuation_probability": bad,
            "usable_for_decision": True,
        })
        assert "abs_cont" not in f_bad


def test_skill_bridge_abs_cont_distinguishes_missing_none_and_zero():
    from market_orchestrator.ai.payload_sections.skill_bridge import AbsorptionStrengthSkill

    skill = AbsorptionStrengthSkill()
    base_flow = {
        "pa": "buy_absorption",
        "abs_buy_str": 7.8,
        "abs_sell_exh": 0.9,
    }

    # 1) abs_cont ausente -> cont_prob é None (nunca 0.0 fabricado)
    r_missing = skill.execute({"trigger": "ABS", "regime": {"mode": "RB"}, "flow": dict(base_flow)})
    assert r_missing["cont_prob"] is None

    # 2) abs_cont None -> cont_prob é None (nunca 0.0 fabricado)
    r_none = skill.execute({"trigger": "ABS", "regime": {"mode": "RB"}, "flow": {**base_flow, "abs_cont": None}})
    assert r_none["cont_prob"] is None

    # 3) abs_cont 0.0 válido -> PRESERVA 0.0
    r_zero = skill.execute({"trigger": "ABS", "regime": {"mode": "RB"}, "flow": {**base_flow, "abs_cont": 0.0}})
    assert r_zero["cont_prob"] == 0.0

    # 4) abs_cont positivo válido -> preserva valor arredondado
    r_ok = skill.execute({"trigger": "ABS", "regime": {"mode": "RB"}, "flow": {**base_flow, "abs_cont": 0.456}})
    assert r_ok["cont_prob"] == pytest.approx(0.46)

    # 5) abs_cont inválido (bool, NaN, inf, string) -> None
    for bad in (True, False, float("nan"), float("inf"), "abc"):
        r_bad = skill.execute({"trigger": "ABS", "regime": {"mode": "RB"}, "flow": {**base_flow, "abs_cont": bad}})
        assert r_bad["cont_prob"] is None


def test_institutional_analytics_consumes_microprice_series_only_when_eligible(monkeypatch):
    engine = InstitutionalAnalyticsEngine(symbol="BTCUSDT")
    ts = int(time.time() * 1000) - 500
    series = [
        {"ts_ms": ts - 200, "microprice": 50000.6, "mid_price": 50000.5, "dev_bps": 0.2},
        {"ts_ms": ts - 100, "microprice": 50000.9, "mid_price": 50000.5, "dev_bps": 0.8},
        {"ts_ms": ts,       "microprice": 50000.4, "mid_price": 50000.5, "dev_bps": -0.2},
        {"ts_ms": ts + 10,  "microprice": float("nan"), "mid_price": 50000.5, "dev_bps": 0.0},
        {"ts_ms": ts + 20,  "microprice": True, "mid_price": 50000.5, "dev_bps": 0.0},
    ]
    base_l2 = {
        "symbol": "BTCUSDT",
        "source": "binance_futures_l2_ws",
        "enabled": True,
        "is_synchronized": True,
        "fresh_for_decision": True,
        "unavailable_reason": None,
        "microprice_series": series,
        "microprice_series_unit": "usd_and_bps",
    }

    # 1) Capability False (experimental) -> NÃO consome
    monkeypatch.setattr(cap, "CONTINUOUS_L2", False)
    res_off = engine.compute_all(
        current_price=50000.5,
        flow_metrics={"l2_microstructure": base_l2},
    )
    assert "microprice_dynamics" not in res_off

    # 2) Capability True, mas stale/erro -> NÃO consome
    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    res_stale = engine.compute_all(
        current_price=50000.5,
        flow_metrics={"l2_microstructure": {**base_l2, "fresh_for_decision": False, "unavailable_reason": "L2_BOOK_STALE"}},
    )
    assert "microprice_dynamics" not in res_stale

    res_err = engine.compute_all(
        current_price=50000.5,
        flow_metrics={"l2_microstructure": build_disabled_l2_payload("BTCUSDT", now_ms=ts, reason="L2_SNAPSHOT_ERROR")},
    )
    assert "microprice_dynamics" not in res_err

    # 3) Capability True e elegível -> consome os 3 pontos válidos (ignora NaN e bool)
    res_ok = engine.compute_all(
        current_price=50000.5,
        flow_metrics={"l2_microstructure": base_l2},
    )
    dyn = res_ok["microprice_dynamics"]
    assert dyn["decision_eligible"] is True
    assert dyn["count"] == 3
    assert dyn["latest_microprice"] == pytest.approx(50000.4)
    assert dyn["latest_mid_price"] == pytest.approx(50000.5)
    assert dyn["latest_dev_bps"] == pytest.approx(-0.2)
    assert dyn["mean_dev_bps"] == pytest.approx((0.2 + 0.8 - 0.2) / 3.0)
    assert dyn["slope_dev_bps"] == pytest.approx(-0.2 - 0.2)
    assert dyn["max_abs_dev_bps"] == pytest.approx(0.8)
    assert dyn["span_ms"] == 200
    assert dyn["timestamp_ms"] == ts
    assert dyn["unit"] == "usd_and_bps"
    assert dyn["source"] == "binance_futures_l2_ws"

    # 4) Série vazia / só inválidos -> ausente (nunca 0.0)
    res_empty = engine.compute_all(
        current_price=50000.5,
        flow_metrics={"l2_microstructure": {**base_l2, "microprice_series": [{"ts_ms": ts, "microprice": float("nan"), "mid_price": 50000.5, "dev_bps": 0.0}]}},
    )
    assert "microprice_dynamics" not in res_empty
