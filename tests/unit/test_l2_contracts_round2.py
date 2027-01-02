# tests/unit/test_l2_contracts_round2.py
"""Testes de contrato (Rodada 2):
1) metadados explícitos do índice legado de absorção em create_absorption_event;
2) série temporal limitada de microprice (desligado, experimental, elegível + limpeza em gap/resync);
3) entrega ponta a ponta via process_window_snapshot até FeatureStore (quant) e builder IA,
   incluindo injeção real de exceção ao obter snapshot L2 no fechamento da janela.
"""

from __future__ import annotations

import asyncio
import logging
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
# N4: importar market_orchestrator.market_orchestrator chama configure_dedup_logs() em module scope
# (linha 193), instalando _DedupFilter(window=1.0) no root logger e suprimindo logs idênticos de
# testes subsequentes como test_shutdown_is_idempotent. Captura e restaura filtros no nível de import.
_PRE_IMPORT_ROOT_FILTERS = list(logging.getLogger().filters)
from market_orchestrator.market_orchestrator import EnhancedMarketBot
logging.getLogger().filters[:] = _PRE_IMPORT_ROOT_FILTERS
from market_orchestrator.windows.window_processor import process_window_snapshot
from orderbook_core.l2_contract import annotate_l2_payload, segregate_l2_diagnostic
from orderbook_core.l2_runtime import (
    L2MicrostructureService,
    build_disabled_l2_payload,
    build_unavailable_l2_payload,
    get_process_monotonic_clock_domain,
)


def _live_clock_kwargs() -> Dict[str, Any]:
    return {
        "window_detected_mono_ns": time.monotonic_ns(),
        "window_detected_clock_domain": get_process_monotonic_clock_domain(),
    }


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
        detected_at_mono_ns=time.monotonic_ns(),
        detected_at_clock_domain=get_process_monotonic_clock_domain(),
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
    exp_payload = svc.get_metrics_payload(now_ms=ts, **_live_clock_kwargs())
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
    elig_payload = annotate_l2_payload(svc.get_metrics_payload(now_ms=ts, **_live_clock_kwargs()))
    assert elig_payload is not None and elig_payload["decision_eligible"] is True
    c_elig = build_compact_payload({"symbol": "BTCUSDT", "epoch_ms": ts, "l2_microstructure": elig_payload})
    assert c_elig["ob"]["l2_eligible"] is True
    assert c_elig["ob"]["mp_series_unit"] == "ts_ms,usd,bps"
    assert len(c_elig["ob"]["mp_series"]) == 5

    # 3) Gap/resync: pontos da época 1 (~50000) NÃO podem sobreviver na época 2 (~51000)
    assert svc.on_depth_update(_make_update(500, 505, 499, ts - 100, "2.0", "2.0"), received_at_ms=ts - 100) is False
    during_gap = svc.get_metrics_payload(now_ms=ts - 90, **_live_clock_kwargs())
    assert during_gap["is_synchronized"] is False
    assert during_gap["microprice_series"] is None

    assert svc.apply_snapshot(_make_snapshot(600, ts - 50, base_bid=51000.0)) is True
    assert svc.on_depth_update(
        _make_update(599, 601, 598, ts - 10, "4.0", "2.0", base_bid=51000.0),
        received_at_ms=ts - 10,
    ) is True
    after_resync = annotate_l2_payload(svc.get_metrics_payload(now_ms=ts, **_live_clock_kwargs()))
    assert after_resync is not None and after_resync["is_synchronized"] is True
    series_epoch2 = after_resync["microprice_series"]
    assert isinstance(series_epoch2, list) and len(series_epoch2) == 1
    assert series_epoch2[0]["mid_price"] == pytest.approx(51000.5)
    assert all(pt["mid_price"] > 50500.0 for pt in series_epoch2)


@pytest.mark.asyncio
async def _cleanup_bot_and_filters(
    bot: EnhancedMarketBot,
    orig_filters: List[logging.Filter],
    primary_exc: BaseException | None,
) -> None:
    """Executa shutdown e restaura filtros globais sem mascarar a exceção principal."""
    cleanup_errors: List[BaseException] = []
    try:
        await bot.shutdown()
    except BaseException as exc:
        cleanup_errors.append(exc)
    finally:
        try:
            logging.getLogger().filters[:] = orig_filters
        except BaseException as exc:
            cleanup_errors.append(exc)
        try:
            _global_validator.seen_events.clear()
        except BaseException as exc:
            cleanup_errors.append(exc)
    if cleanup_errors:
        if primary_exc is not None:
            for err in cleanup_errors:
                logging.warning("Falha de limpeza (não mascara erro principal): %s", err)
        else:
            raise cleanup_errors[0]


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
    # N4: EnhancedMarketBot registra _DedupFilter(window=1.0) no root logger via configure_dedup_logs();
    # restaura os filtros originais no finally para não suprimir logs de testes subsequentes (ex.: test_shutdown_is_idempotent).
    _orig_root_filters = list(logging.getLogger().filters)

    _primary_exc: BaseException | None = None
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
                received_at_ms=None,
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
        # F5: falha operacional distingue-se de serviço desabilitado (enabled=True, state=ERROR)
        assert sig_err["l2_experimental"]["enabled"] is True
        assert sig_err["l2_experimental"]["l2_sync"]["state"] == "ERROR"
        assert sig_err["l2_experimental"]["classification"] == "EXPERIMENTAL_NON_ELIGIBLE"
        assert sig_err["l2_experimental"]["unavailable_reason"] == "L2_SNAPSHOT_ERROR"
        assert sig_err["l2_experimental"]["is_synchronized"] is False
        assert sig_err["l2_experimental"]["fresh_for_decision"] is False
        assert sig_err["l2_experimental"]["microprice"] is None
        assert sig_err["l2_experimental"]["microprice_series"] is None
        assert sig_err["l2_experimental"]["ofi_l2"] is None

        compact_err = build_compact_payload(sig_err)
        assert compact_err["ob"]["l2_eligible"] is False
        assert compact_err["ob"]["l2_unavail"] == "L2_SNAPSHOT_ERROR"
        for forbidden in ("microprice", "microprice_dev_bps", "mp_series", "mp_dyn", "ofi_l2_t5", "ofi_l2_t10", "ofi_l2_t20"):
            assert forbidden not in compact_err["ob"]
        injected_err = _inject_institutional_analytics({"technical_indicators": {}, "orderbook_context": {}}, sig_err)
        assert "microprice_dynamics" not in injected_err["orderbook_context"]
    except BaseException as _exc:
        _primary_exc = _exc
        raise
    finally:
        await _cleanup_bot_and_filters(bot, _orig_root_filters, _primary_exc)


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


def test_f1_l2_runtime_mid_price_not_overwritten_by_history_and_missing_microprice(monkeypatch):
    ts = int(time.time() * 1000) - 500
    svc = L2MicrostructureService(symbol="BTCUSDT", snapshot_limit=100, max_depth=100)
    svc.sync_manager.start_buffering()
    assert svc.apply_snapshot(_make_snapshot(100, ts - 2000, base_bid=50000.0, depth=25)) is True
    # Atualiza no nível ~50000.5 (grava ponto histórico com mid_price=50000.5)
    assert svc.on_depth_update(
        _make_update(99, 101, 98, ts - 1000, "4.0", "2.0", base_bid=50000.0),
        received_at_ms=ts - 1000,
    ) is True
    # Move o book atual para ~50100.5 (como 25 < snapshot_limit=100, não há fronteira oculta)
    assert svc.on_depth_update(
        {
            "e": "depthUpdate",
            "s": "BTCUSDT",
            "U": 102,
            "u": 102,
            "pu": 101,
            "E": ts - 200,
            "T": ts - 200,
            "b": [[f"{50100.0:.1f}", "3.0"]],
            "a": [[f"{50001.0 + i:.1f}", "0"] for i in range(25)]
                 + [[f"{50101.0 + i:.1f}", "2.0"] for i in range(25)],
        },
        received_at_ms=ts - 200,
    ) is True
    assert svc.orderbook.get_mid_price() == pytest.approx(50100.5)

    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    payload_now = svc.get_metrics_payload(now_ms=ts, **_live_clock_kwargs())
    assert payload_now["mid_price"] == pytest.approx(50100.5)
    assert payload_now["microprice_series"][0]["mid_price"] == pytest.approx(50000.5)

    # Caso com microprice atual ausente (mp=None) gravado no próprio estado:
    # mid_price vem do orderbook daquele instante (50100.5), nunca do histórico (50000.5)
    monkeypatch.setattr(
        svc.tracker,
        "on_book_update",
        lambda *args, **kwargs: {
            "status": "VALID",
            "microprice": None,
            "microprice_unavailable_reason": "ZERO_QTY",
            "ofi": {},
        },
    )
    assert svc.on_depth_update(
        {
            "e": "depthUpdate",
            "s": "BTCUSDT",
            "U": 103,
            "u": 103,
            "pu": 102,
            "E": ts - 100,
            "T": ts - 100,
            "b": [[f"{50100.0:.1f}", "3.0"]],
            "a": [],
        },
        received_at_ms=ts - 100,
    ) is True
    payload_no_mp = svc.get_metrics_payload(now_ms=ts, **_live_clock_kwargs())
    assert payload_no_mp["microprice"] is None
    assert payload_no_mp["microprice_unavailable_reason"] == "ZERO_QTY"
    assert payload_no_mp["mid_price"] == pytest.approx(50100.5)
    assert payload_no_mp["microprice_series"][0]["mid_price"] == pytest.approx(50000.5)


def test_iter2_causality_12_future_updates_preserves_causal_series_and_negative_age(monkeypatch):
    close_ms = int(time.time() * 1000) - 5_000
    wall_ms = close_ms + 5_000
    svc = L2MicrostructureService(symbol="BTCUSDT", snapshot_limit=50, max_depth=50)
    svc.sync_manager.start_buffering()
    assert svc.apply_snapshot(_make_snapshot(100, close_ms - 1000, base_bid=50000.0, depth=25)) is True

    # 3 updates causais (incluindo fronteira exata ts == close_ms)
    causal_ts = [close_ms - 300, close_ms - 100, close_ms]
    for i, t in enumerate(causal_ts):
        assert svc.on_depth_update(
            _make_update(99 if i == 0 else 101 + i, 101 + i, 98 if i == 0 else 100 + i, t, f"{3.0 + i * 0.5:.1f}", "2.0"),
            received_at_ms=wall_ms - 200 + i * 20,
        ) is True

    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    # Captura o estado exato no fechamento ANTES de chegarem os 15 updates futuros
    at_close = svc.get_metrics_payload(now_ms=close_ms, local_now_ms=wall_ms, **_live_clock_kwargs())
    assert at_close["fresh_for_decision"] is True
    assert at_close["decision_eligible"] is True

    # 15 updates posteriores ao fechamento (incluindo close_ms + 1)
    future_ts = [close_ms + 1] + [close_ms + 100 * j for j in range(1, 15)]
    for j, t in enumerate(future_ts):
        u_id = 104 + j
        assert svc.on_depth_update(
            _make_update(u_id, u_id, u_id - 1, t, "9.0", "1.0"),
            received_at_ms=wall_ms - 50 + j,
        ) is True

    payload = svc.get_metrics_payload(now_ms=close_ms, local_now_ms=wall_ms, **_live_clock_kwargs())

    # Histórico imutável devolve o EXATO estado <= close_ms (sem nenhum vazamento dos 15 futuros)
    assert payload["fresh_for_decision"] is True
    assert payload["decision_eligible"] is True
    assert payload["unavailable_reason"] is None
    assert payload["timestamp_ms"] == close_ms
    assert payload["timestamp_source"] == "exchange_tx_time"
    assert payload["exchange_age_ms"] == 0
    assert payload["age_ms"] == 0
    assert payload["last_update_id"] == 103
    assert payload["microprice_series_available"] is True
    assert payload["microprice_series_status"] == "AVAILABLE"
    assert [p["ts_ms"] for p in payload["microprice_series"]] == causal_ts

    for key in (
        "microprice",
        "microprice_dev_usd",
        "microprice_dev_bps",
        "mid_price",
        "static_book_imbalance",
        "ofi_l2",
        "microprice_series",
        "last_update_id",
        "sync_epoch",
    ):
        assert payload[key] == at_close[key]

    # Confirma que o payload elegível flui corretamente até analytics e compact payload
    engine = InstitutionalAnalyticsEngine(symbol="BTCUSDT")
    ia = engine.compute_all(current_price=50000.5, flow_metrics={"l2_microstructure": payload})
    assert ia["microprice_dynamics"]["timestamp_ms"] == close_ms
    compact = build_compact_payload({"symbol": "BTCUSDT", "epoch_ms": close_ms, "l2_microstructure": payload})
    assert compact["ob"]["l2_eligible"] is True
    assert compact["ob"]["microprice"] == pytest.approx(at_close["microprice"])


def test_iter2_causal_history_truncated_when_updates_exceed_retention(monkeypatch):
    close_ms = int(time.time() * 1000) - 5_000
    wall_ms = close_ms + 5_000
    # Reduz retenção do histórico imutável de estados para reproduzir evicção real
    svc = L2MicrostructureService(
        symbol="BTCUSDT",
        snapshot_limit=50,
        max_depth=50,
        max_state_history=5,
    )
    svc.sync_manager.start_buffering()
    assert svc.apply_snapshot(_make_snapshot(100, close_ms - 1000, base_bid=50000.0, depth=25)) is True

    # 3 causais + 8 futuros (> maxlen=5) => todos os causais são evictados
    for i, t in enumerate([close_ms - 300, close_ms - 100, close_ms]):
        assert svc.on_depth_update(
            _make_update(99 if i == 0 else 101 + i, 101 + i, 98 if i == 0 else 100 + i, t, "3.0", "2.0"),
            received_at_ms=wall_ms - 200,
        ) is True
    for j in range(8):
        u_id = 104 + j
        t = close_ms + 100 * (j + 1)
        assert svc.on_depth_update(
            _make_update(u_id, u_id, u_id - 1, t, "8.0", "1.0"),
            received_at_ms=wall_ms - 50,
        ) is True

    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    payload = svc.get_metrics_payload(now_ms=close_ms, local_now_ms=wall_ms, **_live_clock_kwargs())
    assert payload["microprice_series"] is None
    assert payload["microprice_series_available"] is False
    assert payload["microprice_series_status"] == "TRUNCATED"
    assert payload["decision_eligible"] is False
    assert payload["fresh_for_decision"] is False
    assert payload["unavailable_reason"] == "L2_CAUSAL_HISTORY_TRUNCATED"


def test_iter2_usable_for_decision_rejects_int_1_and_string_true():
    ts = int(time.time() * 1000) - 500
    for bad_flag in (1, "true", "True"):
        cur_abs = {
            "index": 0.72,
            "buyer_strength": 8.0,
            "seller_exhaustion": 1.0,
            "continuation_probability": 0.55,
            "quality_status": "CALIBRATED",
            "usable_for_decision": bad_flag,
        }
        evt = {
            "symbol": "BTCUSDT",
            "epoch_ms": ts,
            "indice_absorcao": 12.0,
            "fluxo_continuo": {
                "order_flow": {"flow_imbalance": 0.2},
                "absorption_analysis": {"current_absorption": cur_abs},
            },
        }
        compact = build_compact_payload(evt)
        assert "abs_idx" not in compact["flow"]
        assert "abs_cont" not in compact["flow"]

        comp_v3 = compress_payload_v3(evt)
        assert "abs_idx" not in comp_v3["flow"]
        assert "cont_prob" not in comp_v3["flow"]

        opt = AIPayloadOptimizer.optimize(evt)
        assert "abs_idx" not in opt["flow"]
        assert opt["flow"]["abs_idx_usable"] is False


def test_iter2_on_depth_update_concurrent_with_get_metrics_payload(monkeypatch):
    import threading

    ts = int(time.time() * 1000) - 500
    svc = L2MicrostructureService(symbol="BTCUSDT", snapshot_limit=50, max_depth=50)
    svc.sync_manager.start_buffering()
    assert svc.apply_snapshot(_make_snapshot(100, ts - 1000, base_bid=50000.0, depth=25)) is True
    assert svc.on_depth_update(
        _make_update(99, 101, 98, ts - 100, "4.0", "2.0", base_bid=50000.0),
        received_at_ms=ts - 100,
    ) is True

    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    inside_check = threading.Event()
    intercept_hit = threading.Event()
    update_started = threading.Event()
    update_finished = threading.Event()
    orig_get_dv = svc.orderbook.get_depth_validity
    first_call = [True]

    def _wrapped_get_dv(requested_depths=None):
        res = orig_get_dv(requested_depths=requested_depths)
        if first_call[0]:
            first_call[0] = False
            intercept_hit.set()
            inside_check.set()
            update_started.wait(timeout=1.0)
            update_finished.wait(timeout=0.15)
            assert not update_finished.is_set(), "on_depth_update completou durante get_metrics_payload"
        return res

    monkeypatch.setattr(svc.orderbook, "get_depth_validity", _wrapped_get_dv)

    def _gap_updater():
        if not inside_check.wait(timeout=1.0):
            return
        update_started.set()
        # Gap (pu=999 != 101) força transição para RESYNCING + limpeza de _state_history
        svc.on_depth_update(_make_update(500, 500, 999, ts - 50, "2.0", "2.0"), received_at_ms=ts - 50)
        update_finished.set()

    t = threading.Thread(target=_gap_updater)
    t.start()
    payload = svc.get_metrics_payload(now_ms=ts, **_live_clock_kwargs())
    t.join(timeout=2.0)

    # F-5: o teste DEVE falhar se o ponto interceptado não for executado
    assert intercept_hit.is_set(), "ponto interceptado não foi executado"
    assert update_finished.is_set()
    # Com sync_manager._lock, leitura atômica preserva estado e série da mesma época sincronizada
    assert payload["is_synchronized"] is True
    assert payload["microprice"] is not None
    assert isinstance(payload["microprice_series"], list) and len(payload["microprice_series"]) == 1
    # Após retorno do gap update, serviço está em resync e inelegível
    after = svc.get_metrics_payload(now_ms=ts, **_live_clock_kwargs())
    assert after["is_synchronized"] is False
    assert after["decision_eligible"] is False
    assert after["microprice_series"] is None


@pytest.mark.asyncio
async def test_iter2_cleanup_restores_filters_without_masking_primary_error():
    sentinel = logging.Filter("sentinel_filter")
    orig_filters = list(logging.getLogger().filters)
    logging.getLogger().addFilter(sentinel)

    class _FailingShutdownBot:
        async def shutdown(self):
            raise RuntimeError("shutdown_boom")

    primary = ValueError("primary_boom")
    try:
        await _cleanup_bot_and_filters(_FailingShutdownBot(), orig_filters, primary)
        assert sentinel not in logging.getLogger().filters
        # Com erro primário ausente, erro de shutdown NÃO é silenciado
        with pytest.raises(RuntimeError, match="shutdown_boom"):
            await _cleanup_bot_and_filters(_FailingShutdownBot(), orig_filters, None)
    finally:
        logging.getLogger().filters[:] = orig_filters


def test_f2_ai_runner_build_payload_to_groq_summary_mp_series_and_mp_dyn(monkeypatch):
    from market_orchestrator.ai.ai_runner import AIRunner
    from market_orchestrator.ai.analyzer_qwen import AIAnalyzer

    ts = int(time.time() * 1000) - 500
    l2_base = {
        "symbol": "BTCUSDT",
        "source": "binance_futures_l2_ws",
        "enabled": True,
        "is_synchronized": True,
        "fresh_for_decision": True,
        "unavailable_reason": None,
        "microprice": 50000.6,
        "microprice_dev_bps": 0.2,
        "microprice_series": [
            {"ts_ms": ts - 200, "microprice": 50000.4, "mid_price": 50000.5, "dev_bps": -0.2},
            {"ts_ms": ts - 100, "microprice": 50000.6, "mid_price": 50000.5, "dev_bps": 0.2},
        ],
    }
    mp_dyn = {
        "decision_eligible": True,
        "count": 2,
        "latest_microprice": 50000.6,
        "latest_dev_bps": 0.2,
        "mean_dev_bps": 0.0,
        "slope_dev_bps": 0.4,
        "max_abs_dev_bps": 0.2,
        "span_ms": 100,
        "timestamp_ms": ts - 100,
        "unit": "usd_and_bps",
        "source": "binance_futures_l2_ws",
    }
    runner = AIRunner.create()

    # 1) Experimental (CONTINUOUS_L2=False): nada L2 contínuo sobrevive até _build_groq_payload_summary
    monkeypatch.setattr(cap, "CONTINUOUS_L2", False)
    compact_exp = runner.build_payload({
        "symbol": "BTCUSDT",
        "epoch_ms": ts,
        "l2_experimental": l2_base,
        "institutional_analytics": {"microprice_dynamics": mp_dyn},
    })
    groq_exp = AIAnalyzer._build_groq_payload_summary(compact_exp)
    for k in ("microprice", "microprice_dev_bps", "mp_series", "mp_series_unit", "mp_dyn"):
        assert k not in compact_exp["ob"]
        assert k not in groq_exp.get("ob", {})

    # 2) Elegível simulado (CONTINUOUS_L2=True): mp_series e mp_dyn sobrevivem até _build_groq_payload_summary
    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    compact_elig = runner.build_payload({
        "symbol": "BTCUSDT",
        "epoch_ms": ts,
        "l2_microstructure": l2_base,
        "institutional_analytics": {"microprice_dynamics": mp_dyn},
    })
    groq_elig = AIAnalyzer._build_groq_payload_summary(compact_elig)
    assert len(groq_elig["ob"]["mp_series"]) == 2
    assert groq_elig["ob"]["mp_series_unit"] == "ts_ms,usd,bps"
    assert groq_elig["ob"]["mp_dyn"]["n"] == 2
    assert groq_elig["ob"]["mp_dyn"]["unit"] == "bps"
    assert groq_elig["ob"]["microprice"] == pytest.approx(50000.6)
    assert groq_elig["ob"]["microprice_dev_bps"] == pytest.approx(0.2)

    # 3) Defesa em profundidade: se l2_eligible=False, _build_groq_payload_summary bloqueia mp_series/mp_dyn
    tampered = {
        **compact_elig,
        "ob": {**compact_elig["ob"], "l2_eligible": False},
    }
    groq_tampered = AIAnalyzer._build_groq_payload_summary(tampered)
    for k in ("microprice", "microprice_dev_bps", "mp_series", "mp_series_unit", "mp_dyn"):
        assert k not in groq_tampered.get("ob", {})


def test_f3_microstructure_depth_breach_does_not_contaminate_new_epoch_after_resync():
    from orderbook_core.l2_sync import ParsedDepthEvent
    from orderbook_core.microstructure import L2MicrostructureTracker

    tracker = L2MicrostructureTracker(depths=(5, 10), windows_sec=(5.0,))
    t0 = 1_798_500_000_000

    # Época 1: profundidade garantida insuficiente em top_10 causa breach
    ev1 = ParsedDepthEvent(
        symbol="BTCUSDT",
        first_update_id=101,
        final_update_id=101,
        prev_final_update_id=100,
        event_time_ms=t0,
        transaction_time_ms=t0,
        bids=(),
        asks=(),
        received_at_ms=t0,
    )
    bids_small = [(50000.0 - i, 1.0) for i in range(6)]
    asks_small = [(50001.0 + i, 1.0) for i in range(6)]
    tracker.on_book_update(
        bids_small,
        asks_small,
        bids_small,
        asks_small,
        event=ev1,
        is_synchronized=True,
        prev_guaranteed_bid=6,
        prev_guaranteed_ask=6,
        curr_guaranteed_bid=6,
        curr_guaranteed_ask=6,
    )
    ok_e1, reason_e1 = tracker.explain_ofi_window_status(levels=10, window_sec=5.0, now_ms=t0 + 100)
    assert ok_e1 is False and "INSUFFICIENT" in str(reason_e1)

    # Perda de sincronização limpa _last_invalid_depth_ts e amostras da época 1
    tracker.mark_unsynchronized()
    ok_unsync, reason_unsync = tracker.explain_ofi_window_status(levels=10, window_sec=5.0, now_ms=t0 + 500)
    assert ok_unsync is False and reason_unsync == "UNSYNCHRONIZED"

    # Nova época (dentro dos mesmos 5s do breach da época 1) com profundidade válida e 1 amostra
    t1 = t0 + 1000
    ev2 = ParsedDepthEvent(
        symbol="BTCUSDT",
        first_update_id=201,
        final_update_id=201,
        prev_final_update_id=200,
        event_time_ms=t1,
        transaction_time_ms=t1,
        bids=(),
        asks=(),
        received_at_ms=t1,
    )
    bids_full = [(51000.0 - i, 2.0) for i in range(12)]
    asks_full = [(51001.0 + i, 2.0) for i in range(12)]
    tracker.on_book_update(
        bids_full,
        asks_full,
        bids_full,
        asks_full,
        event=ev2,
        is_synchronized=True,
        prev_guaranteed_bid=12,
        prev_guaranteed_ask=12,
        curr_guaranteed_bid=12,
        curr_guaranteed_ask=12,
    )
    # Com amostras válidas na época 2, NÃO deve herdar DEPTH_BREACHED_IN_WINDOW da época 1
    ok_e2, reason_e2 = tracker.explain_ofi_window_status(levels=10, window_sec=5.0, now_ms=t1 + 100)
    assert ok_e2 is True and reason_e2 is None

    # Mas se a época 2 for consultada numa janela sem amostras (ou após mark_unsynchronized), continua inválida
    tracker.mark_unsynchronized()
    tracker._is_synchronized = True
    tracker._depth_currently_valid[10] = True
    ok_empty, reason_empty = tracker.explain_ofi_window_status(levels=10, window_sec=5.0, now_ms=t1 + 200)
    assert ok_empty is False and reason_empty == "NO_SAMPLES_IN_WINDOW"


def test_f5_operational_error_distinguished_from_disabled_service():
    ts = int(time.time() * 1000) - 500
    disabled = build_disabled_l2_payload("BTCUSDT", now_ms=ts)
    assert disabled["enabled"] is False
    assert disabled["l2_sync"]["state"] == "DISABLED"
    assert disabled["classification"] == "DISABLED"
    assert disabled["decision_eligible"] is False

    err = build_unavailable_l2_payload("BTCUSDT", now_ms=ts, reason="L2_SNAPSHOT_ERROR")
    assert err["enabled"] is True
    assert err["l2_sync"]["state"] == "ERROR"
    assert err["classification"] == "EXPERIMENTAL_NON_ELIGIBLE"
    assert err["decision_eligible"] is False
    assert err["is_synchronized"] is False
    assert err["fresh_for_decision"] is False
    assert err["unavailable_reason"] == "L2_SNAPSHOT_ERROR"
    assert err["microprice"] is None
    assert err["microprice_series"] is None
    assert err["ofi_l2"] is None


def test_f6_prompt_and_payloads_distinguish_legacy_unavailable_and_eligible_abs_idx():
    from market_orchestrator.ai.analyzer_qwen import SYSTEM_PROMPT

    assert "flow.abs_idx" in SYSTEM_PROMPT
    assert "abs_idx_usable=false" in SYSTEM_PROMPT
    assert "btc_per_usdt_range" in SYSTEM_PROMPT
    assert "0.0" in SYSTEM_PROMPT

    # Elegível (0.0 e 0.72), indisponível e legado no payload otimizado (sem envio à IA)
    opt_elig_zero = AIPayloadOptimizer.optimize({
        "symbol": "BTCUSDT",
        "indice_absorcao": 15.0,
        "fluxo_continuo": {"absorption_analysis": {"current_absorption": {"index": 0.0, "usable_for_decision": True}}},
    })
    assert opt_elig_zero["flow"]["abs_idx"] == 0.0
    assert opt_elig_zero["flow"]["abs_idx_usable"] is True

    opt_unavail = AIPayloadOptimizer.optimize({
        "symbol": "BTCUSDT",
        "indice_absorcao": 15.0,
        "fluxo_continuo": {"absorption_analysis": {"current_absorption": {"index": 0.72, "usable_for_decision": False}}},
    })
    assert "abs_idx" not in opt_unavail["flow"]
    assert opt_unavail["flow"]["abs_idx_usable"] is False

    opt_legacy_only = AIPayloadOptimizer.optimize({
        "symbol": "BTCUSDT",
        "indice_absorcao": 15.0,
        "fluxo_continuo": {"order_flow": {"flow_imbalance": 0.1}},
    })
    assert "abs_idx" not in opt_legacy_only["flow"]
    assert opt_legacy_only["flow"]["abs_idx_usable"] is False


def test_h1_l2_runtime_rejects_future_seconds_string_and_float_timestamps(monkeypatch):
    ts = int(time.time() * 1000) - 500
    wall_ms = ts + 500
    svc = L2MicrostructureService(symbol="BTCUSDT", snapshot_limit=50, max_depth=50)
    svc.sync_manager.start_buffering()
    assert svc.apply_snapshot(_make_snapshot(100, ts - 1000, base_bid=50000.0, depth=25)) is True

    # Evento bridge com T em ms válidos (exchange_tx_time)
    assert svc.on_depth_update(
        _make_update(99, 101, 98, ts - 100, "4.0", "2.0", base_bid=50000.0),
        received_at_ms=wall_ms - 50,
    ) is True
    # F-8: evento u=102 sem T/E válido é rejeitado ANTES de alterar o OrderBook e dispara RESYNCING.
    assert svc.on_depth_update(
        {
            "e": "depthUpdate",
            "s": "BTCUSDT",
            "U": 102,
            "u": 102,
            "pu": 101,
            "E": None,
            "T": None,
            "b": [["50000.0", "7.0"]],
            "a": [["50001.0", "1.0"]],
        },
        received_at_ms=wall_ms - 20,
    ) is False
    assert svc.sync_manager.is_synchronized is False
    assert svc.sync_manager._last_u == 101

    # Em RESYNCING, eventos subsequentes podem ser bufferizados para o próximo snapshot,
    # mas NÃO são aplicados nem reabilitam o livro.
    for idx, (e_val, t_val) in enumerate([
        (1_798_500_000, 1_798_500_000),  # segundos
        ("bad", "bad"),
    ]):
        u_id = 103 + idx
        svc.on_depth_update(
            {
                "e": "depthUpdate",
                "s": "BTCUSDT",
                "U": u_id,
                "u": u_id,
                "pu": u_id - 1,
                "E": e_val,
                "T": t_val,
                "b": [["50000.0", "7.0"]],
                "a": [["50001.0", "1.0"]],
            },
            received_at_ms=wall_ms - 20,
        )
        assert svc.sync_manager.is_synchronized is False
        assert svc.sync_manager._last_u == 101

    # Evento válido sem snapshot intermediário NÃO reabilita após F-8
    svc.on_depth_update(
        {
            "e": "depthUpdate",
            "s": "BTCUSDT",
            "U": 105,
            "u": 105,
            "pu": 104,
            "E": ts,
            "T": None,
            "b": [["50000.0", "5.0"]],
            "a": [["50001.0", "2.0"]],
        },
        received_at_ms=wall_ms - 10,
    )
    assert svc.sync_manager.is_synchronized is False
    assert svc.sync_manager._last_u == 101

    # Somente novo snapshot + evento bridge restaura elegibilidade; fallback T->E explícito
    assert svc.apply_snapshot(_make_snapshot(200, ts - 500, base_bid=50000.0, depth=25)) is True
    assert svc.on_depth_update(
        {
            "e": "depthUpdate",
            "s": "BTCUSDT",
            "U": 199,
            "u": 201,
            "pu": 198,
            "E": ts,
            "T": None,
            "b": [["50000.0", "5.0"]],
            "a": [["50001.0", "2.0"]],
        },
        received_at_ms=wall_ms - 10,
    ) is True

    # Evento posterior ao fechamento (ts + 1) é ignorado na consulta causal de ts
    assert svc.on_depth_update(
        _make_update(202, 202, 201, ts + 1, "9.0", "1.0", base_bid=50000.0),
        received_at_ms=wall_ms,
    ) is True

    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    payload = svc.get_metrics_payload(now_ms=ts, local_now_ms=wall_ms, **_live_clock_kwargs())
    assert payload["fresh_for_decision"] is True
    assert payload["timestamp_ms"] == ts
    assert payload["timestamp_source"] == "exchange_event_time"
    assert payload["last_update_id"] == 201
    # Contador cumulativo preservado através do resync (apenas o evento u=102 chegou ao validador
    # enquanto SYNCHRONIZED; u=103/104 foram descartados ainda em RESYNCING).
    assert payload["invalid_timestamp_events_count"] == 1
    assert [(p["ts_ms"],) for p in payload["microprice_series"]] == [(ts,)]


def test_h2_compact_payload_drops_stale_mp_dyn_when_signal_reused(monkeypatch):
    ts = int(time.time() * 1000) - 500
    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)

    l2_new = {
        "symbol": "BTCUSDT",
        "source": "binance_futures_l2_ws",
        "enabled": True,
        "is_synchronized": True,
        "fresh_for_decision": True,
        "unavailable_reason": None,
        "microprice": 50010.6,
        "microprice_dev_bps": 0.2,
        "microprice_series": [
            {"ts_ms": ts - 100, "microprice": 50010.6, "mid_price": 50010.5, "dev_bps": 0.2},
        ],
    }
    stale_mp_dyn = {
        "decision_eligible": True,
        "count": 2,
        "mean_dev_bps": 1.5,
        "slope_dev_bps": 3.0,
        "max_abs_dev_bps": 3.0,
        "span_ms": 100,
        "timestamp_ms": ts - 60_000,  # janela antiga reutilizada
    }
    compact_stale = build_compact_payload({
        "symbol": "BTCUSDT",
        "epoch_ms": ts,
        "l2_microstructure": l2_new,
        "institutional_analytics": {"microprice_dynamics": stale_mp_dyn},
    })
    assert "mp_series" in compact_stale["ob"]
    assert "mp_dyn" not in compact_stale["ob"]

    fresh_mp_dyn = {**stale_mp_dyn, "timestamp_ms": ts - 100}
    compact_fresh = build_compact_payload({
        "symbol": "BTCUSDT",
        "epoch_ms": ts,
        "l2_microstructure": l2_new,
        "institutional_analytics": {"microprice_dynamics": fresh_mp_dyn},
    })
    assert compact_fresh["ob"]["mp_dyn"]["ts_ms"] == ts - 100

    # H2: sem série confiável no payload L2, mp_dyn também é descartado (não aceita dinâmica sem referência)
    l2_no_series = {**l2_new, "microprice_series": None}
    compact_no_series = build_compact_payload({
        "symbol": "BTCUSDT",
        "epoch_ms": ts,
        "l2_microstructure": l2_no_series,
        "institutional_analytics": {"microprice_dynamics": fresh_mp_dyn},
    })
    assert "mp_series" not in compact_no_series["ob"]
    assert "mp_dyn" not in compact_no_series["ob"]


def test_h3_concurrent_mark_unsynchronized_cannot_split_snapshot_and_history(monkeypatch):
    import threading

    ts = int(time.time() * 1000) - 500
    svc = L2MicrostructureService(symbol="BTCUSDT", snapshot_limit=50, max_depth=50)
    svc.sync_manager.start_buffering()
    assert svc.apply_snapshot(_make_snapshot(100, ts - 1000, base_bid=50000.0, depth=25)) is True
    assert svc.on_depth_update(
        _make_update(99, 101, 98, ts - 100, "4.0", "2.0", base_bid=50000.0),
        received_at_ms=ts - 100,
    ) is True

    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    inside_check = threading.Event()
    intercept_hit = threading.Event()
    disconnect_started = threading.Event()
    disconnect_finished = threading.Event()
    orig_get_dv = svc.orderbook.get_depth_validity
    first_call = [True]

    def _wrapped_get_dv(requested_depths=None):
        res = orig_get_dv(requested_depths=requested_depths)
        if first_call[0]:
            first_call[0] = False
            intercept_hit.set()
            inside_check.set()
            disconnect_started.wait(timeout=1.0)
            disconnect_finished.wait(timeout=0.15)
            assert not disconnect_finished.is_set(), "on_disconnect completou durante get_metrics_payload"
        return res

    monkeypatch.setattr(svc.orderbook, "get_depth_validity", _wrapped_get_dv)

    def _disconnector():
        if not inside_check.wait(timeout=1.0):
            return
        disconnect_started.set()
        svc.on_disconnect("concurrent_drop")
        disconnect_finished.set()

    t = threading.Thread(target=_disconnector)
    t.start()
    payload = svc.get_metrics_payload(now_ms=ts, **_live_clock_kwargs())
    t.join(timeout=2.0)

    # F-5: o teste DEVE falhar se o ponto interceptado não for executado
    assert intercept_hit.is_set(), "ponto interceptado não foi executado"
    assert disconnect_finished.is_set()
    # Com sync_manager._lock, leitura atômica preserva estado e série juntos
    assert payload["is_synchronized"] is True
    assert payload["microprice"] is not None
    assert isinstance(payload["microprice_series"], list) and len(payload["microprice_series"]) == 1
    # Após retorno da thread, serviço está claramente desconectado e inelegível
    after = svc.get_metrics_payload(now_ms=ts, **_live_clock_kwargs())
    assert after["is_synchronized"] is False
    assert after["decision_eligible"] is False
    assert after["microprice_series"] is None


def test_causal_clock_delays_and_local_skew_match_exact_close_values(monkeypatch):
    """10 updates/s com atrasos de 0, 100, 500 e 1000 ms e desvio de relógio local de -500 a +500 ms."""
    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    close_ms = 1_798_500_060_000  # boundary exato no relógio da exchange
    # 15 updates antes/em close_ms (10/s => dt=100ms) + 10 updates depois de close_ms
    exchange_times = [close_ms - 1400 + i * 100 for i in range(25)]

    baseline = None
    for delay_ms in (0, 100, 500, 1000):
        for skew_ms in (-500, -250, 0, 250, 500):
            svc = L2MicrostructureService(
                symbol="BTCUSDT",
                snapshot_limit=50,
                max_depth=50,
                max_staleness_ms=5_000,
                max_causal_age_ms=5_000,
            )
            svc.sync_manager.start_buffering()
            assert svc.apply_snapshot(_make_snapshot(100, close_ms - 2000, base_bid=50000.0, depth=25)) is True

            last_local = None
            for i, t_tx in enumerate(exchange_times):
                u_id = 101 + i
                U_id = 99 if i == 0 else u_id
                pu_id = 98 if i == 0 else u_id - 1
                bid_q = f"{2.0 + (i % 7) * 0.4:.1f}"
                ask_q = f"{1.8 + (i % 5) * 0.3:.1f}"
                recv_local = t_tx + delay_ms + skew_ms
                last_local = recv_local
                assert svc.on_depth_update(
                    {
                        "e": "depthUpdate",
                        "s": "BTCUSDT",
                        "U": U_id,
                        "u": u_id,
                        "pu": pu_id,
                        "E": t_tx + 2,
                        "T": t_tx,
                        "b": [["50000.0", bid_q]],
                        "a": [["50001.0", ask_q]],
                    },
                    received_at_ms=recv_local,
                ) is True

            # Consulta no fechamento da janela com o relógio local atual (também com skew_ms!)
            payload = svc.get_metrics_payload(now_ms=close_ms, local_now_ms=last_local + 50, **_live_clock_kwargs())
            assert payload["fresh_for_decision"] is True
            assert payload["decision_eligible"] is True
            assert payload["timestamp_ms"] == close_ms
            assert payload["timestamp_source"] == "exchange_tx_time"
            assert payload["exchange_age_ms"] == 0
            assert payload["age_ms"] == 0
            assert payload["local_stream_age_ms"] == 50
            assert payload["last_update_id"] == 115  # 101 + 14 (exatamente t_tx == close_ms)

            if baseline is None:
                baseline = payload
            else:
                for k in (
                    "microprice",
                    "microprice_dev_usd",
                    "microprice_dev_bps",
                    "mid_price",
                    "static_book_imbalance",
                    "ofi_l2",
                    "microprice_series",
                    "timestamp_ms",
                    "exchange_age_ms",
                    "age_ms",
                    "sync_epoch",
                    "last_update_id",
                ):
                    assert payload[k] == baseline[k], f"Divergência em {k} para delay={delay_ms}, skew={skew_ms}"


def test_causal_state_immutability_and_fail_closed_limits(monkeypatch):
    from dataclasses import FrozenInstanceError

    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    close_ms = 1_798_500_120_000
    wall_ms = close_ms + 3_000
    svc = L2MicrostructureService(
        symbol="BTCUSDT",
        snapshot_limit=50,
        max_depth=50,
        max_staleness_ms=5_000,
        max_causal_age_ms=5_000,
    )
    svc.sync_manager.start_buffering()
    assert svc.apply_snapshot(_make_snapshot(100, close_ms - 1000, base_bid=50000.0, depth=25)) is True
    assert svc.on_depth_update(
        _make_update(99, 101, 98, close_ms, "4.0", "2.0"),
        received_at_ms=wall_ms - 100,
    ) is True

    # 1) Imutabilidade real do estado retido e isolamento do payload retornado
    stored = svc._state_history[-1]
    with pytest.raises(FrozenInstanceError):
        stored.microprice = 99999.0  # type: ignore[misc]
    with pytest.raises(TypeError):
        stored.ofi_win_states[0] = None  # type: ignore[index]

    p1 = svc.get_metrics_payload(now_ms=close_ms, local_now_ms=wall_ms, **_live_clock_kwargs())
    orig_mp = p1["microprice"]
    p1["microprice_series"][0]["microprice"] = 12345.0
    p1["ofi_l2"]["top_5"]["is_depth_valid"] = False
    p2 = svc.get_metrics_payload(now_ms=close_ms, local_now_ms=wall_ms, **_live_clock_kwargs())
    assert p2["microprice_series"][0]["microprice"] == pytest.approx(orig_mp)
    assert p2["ofi_l2"]["top_5"]["is_depth_valid"] is True

    # 2) Nenhum estado <= close_ms (antes do primeiro update) -> L2_NO_CAUSAL_STATE
    p_none = svc.get_metrics_payload(now_ms=close_ms - 1, local_now_ms=wall_ms, **_live_clock_kwargs())
    assert p_none["fresh_for_decision"] is False
    assert p_none["decision_eligible"] is False
    assert p_none["unavailable_reason"] == "L2_NO_CAUSAL_STATE"
    assert p_none["microprice_series"] is None

    # 3) Estado causal velho demais (exchange_age_ms = 5001 > 5000) -> CAUSAL_STATE_EXPIRED
    p_exp = svc.get_metrics_payload(now_ms=close_ms + 5_001, local_now_ms=wall_ms, **_live_clock_kwargs())
    assert p_exp["fresh_for_decision"] is False
    assert p_exp["decision_eligible"] is False
    assert p_exp["unavailable_reason"] == "L2_BOOK_STALE"
    assert p_exp["stale_reason"] == "CAUSAL_STATE_EXPIRED"
    assert p_exp["local_stream_stale"] is False
    assert p_exp["exchange_age_ms"] == 5_001
    assert p_exp["microprice"] is None
    assert p_exp["ofi_l2"] is None

    # 4) Stream local parado (local_now_ms - last_local = 5101 > 5000) -> LOCAL_STREAM_STALE
    p_stream_stale = svc.get_metrics_payload(now_ms=close_ms, local_now_ms=wall_ms + 5_001, **_live_clock_kwargs())
    assert p_stream_stale["fresh_for_decision"] is False
    assert p_stream_stale["decision_eligible"] is False
    assert p_stream_stale["unavailable_reason"] == "L2_BOOK_STALE"
    assert p_stream_stale["stale_reason"] == "LOCAL_STREAM_STALE"
    assert p_stream_stale["local_stream_stale"] is True
    assert p_stream_stale["microprice"] is None
    assert p_stream_stale["ofi_l2"] is None


def test_high_rate_exhausted_history_and_gap_before_after_close(monkeypatch):
    """Taxa alta (100/s), histórico esgotado e gap antes/depois do fechamento + troca de época."""
    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    close_ms = 1_798_500_180_000
    wall_ms = close_ms + 1_000
    svc = L2MicrostructureService(
        symbol="BTCUSDT",
        snapshot_limit=50,
        max_depth=50,
        max_state_history=20,
    )
    svc.sync_manager.start_buffering()
    assert svc.apply_snapshot(_make_snapshot(100, close_ms - 1000, base_bid=50000.0, depth=25)) is True

    # 1) Taxa alta: 15 updates antes/em close_ms + 25 depois (100/s, dt=10ms) com max_state_history=20
    last_u = 100
    for i in range(40):
        t_tx = close_ms - 140 + i * 10
        U_id = 99 if i == 0 else last_u + 1
        u_id = 101 if i == 0 else last_u + 1
        pu_id = 98 if i == 0 else last_u
        assert svc.on_depth_update(
            _make_update(U_id, u_id, pu_id, t_tx, f"{2.0 + (i % 6) * 0.3:.1f}", "2.0"),
            received_at_ms=wall_ms - 200 + i * 5,
        ) is True
        last_u = u_id

    assert len(svc._state_history) == 20
    p_trunc = svc.get_metrics_payload(now_ms=close_ms, local_now_ms=wall_ms, **_live_clock_kwargs())
    assert p_trunc["fresh_for_decision"] is False
    assert p_trunc["unavailable_reason"] == "L2_CAUSAL_HISTORY_TRUNCATED"
    assert p_trunc["microprice_series_status"] == "TRUNCATED"

    # 2) Gap DEPOIS do fechamento: limpa histórico e bloqueia imediatamente
    assert svc.on_depth_update(
        _make_update(999, 999, 998, close_ms + 500, "2.0", "2.0"),
        received_at_ms=wall_ms + 10,
    ) is False
    p_gap_after = svc.get_metrics_payload(now_ms=close_ms, local_now_ms=wall_ms + 20, **_live_clock_kwargs())
    assert p_gap_after["is_synchronized"] is False
    assert p_gap_after["fresh_for_decision"] is False
    assert p_gap_after["unavailable_reason"] == "L2_STATE_RESYNCING"
    assert p_gap_after["microprice"] is None

    # 3) Nova época após resync com evento posterior a close_ms:
    #    NÃO pode ressuscitar estados da época anterior mesmo que close_ms ainda esteja no passado
    assert svc.apply_snapshot(_make_snapshot(2000, close_ms + 400, base_bid=51000.0, depth=25)) is True
    assert svc.on_depth_update(
        _make_update(1999, 2001, 1998, close_ms + 600, "3.0", "2.0", base_bid=51000.0),
        received_at_ms=wall_ms + 40,
    ) is True
    p_new_epoch = svc.get_metrics_payload(now_ms=close_ms, local_now_ms=wall_ms + 50, **_live_clock_kwargs())
    assert p_new_epoch["is_synchronized"] is True
    assert p_new_epoch["fresh_for_decision"] is False
    assert p_new_epoch["unavailable_reason"] == "L2_NO_CAUSAL_STATE"
    assert p_new_epoch["microprice"] is None

    # 4) Gap ANTES do fechamento da próxima janela (close_ms + 60_000) -> RESYNCING fail-closed
    assert svc.on_depth_update(
        _make_update(5000, 5000, 4999, close_ms + 59_500, "3.0", "2.0"),
        received_at_ms=wall_ms + 60,
    ) is False
    p_gap_before = svc.get_metrics_payload(now_ms=close_ms + 60_000, local_now_ms=wall_ms + 70, **_live_clock_kwargs())
    assert p_gap_before["is_synchronized"] is False
    assert p_gap_before["fresh_for_decision"] is False
    assert p_gap_before["unavailable_reason"] == "L2_STATE_RESYNCING"


def test_f2_non_monotonic_t_and_e_fail_closed_with_counters(monkeypatch):
    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    close_ms = 1_798_500_240_000
    wall_ms = close_ms + 500
    svc = L2MicrostructureService(symbol="BTCUSDT", snapshot_limit=50, max_depth=50)
    svc.sync_manager.start_buffering()
    assert svc.apply_snapshot(_make_snapshot(100, close_ms - 1000, base_bid=50000.0, depth=25)) is True

    # Update inicial válido com T=close_ms-100, E=close_ms-95
    assert svc.on_depth_update(
        {"e": "depthUpdate", "s": "BTCUSDT", "U": 99, "u": 101, "pu": 98, "T": close_ms - 100, "E": close_ms - 95, "b": [["50000.0", "3.0"]], "a": [["50001.0", "2.0"]]},
        received_at_ms=wall_ms - 100,
    ) is True
    assert svc.get_metrics_payload(now_ms=close_ms, local_now_ms=wall_ms, **_live_clock_kwargs())["fresh_for_decision"] is True

    # F-8: regressão em T (T=close_ms-101 < close_ms-100) rejeita antes do OrderBook e exige resync
    assert svc.on_depth_update(
        {"e": "depthUpdate", "s": "BTCUSDT", "U": 102, "u": 102, "pu": 101, "T": close_ms - 101, "E": close_ms - 90, "b": [["50000.0", "4.0"]], "a": [["50001.0", "2.0"]]},
        received_at_ms=wall_ms - 80,
    ) is False
    assert svc.sync_manager._last_u == 101
    p_reg_t = svc.get_metrics_payload(now_ms=close_ms, local_now_ms=wall_ms, **_live_clock_kwargs())
    assert p_reg_t["is_synchronized"] is False
    assert p_reg_t["fresh_for_decision"] is False
    assert p_reg_t["unavailable_reason"] == "L2_NON_MONOTONIC_TX_TIME"
    assert p_reg_t["non_monotonic_t_count"] == 1
    assert p_reg_t["non_monotonic_e_count"] == 0
    assert p_reg_t["microprice"] is None

    # Evento válido sem snapshot NÃO reabilita sozinho após F-8 (é apenas bufferizado em RESYNCING)
    svc.on_depth_update(
        {"e": "depthUpdate", "s": "BTCUSDT", "U": 103, "u": 103, "pu": 102, "T": close_ms - 50, "E": close_ms - 45, "b": [["50000.0", "5.0"]], "a": [["50001.0", "2.0"]]},
        received_at_ms=wall_ms - 60,
    )
    assert svc.sync_manager._last_u == 101
    assert svc.get_metrics_payload(now_ms=close_ms, local_now_ms=wall_ms, **_live_clock_kwargs())["is_synchronized"] is False

    # Somente novo snapshot + bridge restaura elegibilidade; contadores permanecem cumulativos
    assert svc.apply_snapshot(_make_snapshot(200, close_ms - 800, base_bid=50000.0, depth=25)) is True
    assert svc.on_depth_update(
        {"e": "depthUpdate", "s": "BTCUSDT", "U": 199, "u": 201, "pu": 198, "T": close_ms - 50, "E": close_ms - 45, "b": [["50000.0", "5.0"]], "a": [["50001.0", "2.0"]]},
        received_at_ms=wall_ms - 60,
    ) is True
    p_ok = svc.get_metrics_payload(now_ms=close_ms, local_now_ms=wall_ms, **_live_clock_kwargs())
    assert p_ok["fresh_for_decision"] is True
    assert p_ok["non_monotonic_t_count"] == 1

    # F-8: regressão em E (E=close_ms-46 < close_ms-45) rejeita antes do OrderBook e exige resync
    assert svc.on_depth_update(
        {"e": "depthUpdate", "s": "BTCUSDT", "U": 202, "u": 202, "pu": 201, "T": close_ms - 40, "E": close_ms - 46, "b": [["50000.0", "6.0"]], "a": [["50001.0", "2.0"]]},
        received_at_ms=wall_ms - 40,
    ) is False
    assert svc.sync_manager._last_u == 201
    p_reg_e = svc.get_metrics_payload(now_ms=close_ms, local_now_ms=wall_ms, **_live_clock_kwargs())
    assert p_reg_e["is_synchronized"] is False
    assert p_reg_e["fresh_for_decision"] is False
    assert p_reg_e["unavailable_reason"] == "L2_NON_MONOTONIC_EVENT_TIME"
    assert p_reg_e["non_monotonic_t_count"] == 1
    assert p_reg_e["non_monotonic_e_count"] == 1
    assert p_reg_e["microprice"] is None


def test_f1_f6_consumption_delay_and_invalid_timestamp_invalidation(monkeypatch):
    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    close_ms = 1_798_500_300_000
    wall_ms = close_ms + 750
    detected_mono_ns = 10_000_000_000
    now_mono_ns = detected_mono_ns + 420_000_000  # 420 ms monotônicos
    svc = L2MicrostructureService(symbol="BTCUSDT", snapshot_limit=50, max_depth=50)
    svc.sync_manager.start_buffering()
    assert svc.apply_snapshot(_make_snapshot(100, close_ms - 1000, base_bid=50000.0, depth=25)) is True
    assert svc.on_depth_update(
        _make_update(99, 101, 98, close_ms - 200, "4.0", "2.0"),
        received_at_ms=wall_ms - 100,
    ) is True

    # A1: em modo LIVE causal, sem window_detected_mono_ns falha fechado (nunca usa wall_ms - close_ms)
    p_no_mono = svc.get_metrics_payload(now_ms=close_ms, local_now_ms=wall_ms)
    assert p_no_mono["decision_eligible"] is False
    assert p_no_mono["fresh_for_decision"] is False
    assert p_no_mono["unavailable_reason"] == "L2_DECISION_CLOCK_REQUIRED"
    assert p_no_mono["decision_delay_ms"] is None
    assert p_no_mono["consumption_delay_ms"] is None

    # F-9 / A1: com window_detected_mono_ns e domínio válidos, atraso usa time.monotonic_ns()
    p1 = svc.get_metrics_payload(
        now_ms=close_ms,
        local_now_ms=wall_ms,
        window_detected_mono_ns=detected_mono_ns,
        window_detected_clock_domain=get_process_monotonic_clock_domain(),
        local_now_mono_ns=now_mono_ns,
    )
    assert p1["age_ms"] == 200
    assert p1["exchange_age_ms"] == 200
    assert p1["decision_delay_ms"] == 420
    assert p1["consumption_delay_ms"] == 420
    assert p1["fresh_for_decision"] is True

    # F-8: evento sem T/E válido é rejeitado antes do OrderBook e exige resync
    assert svc.on_depth_update(
        {"e": "depthUpdate", "s": "BTCUSDT", "U": 102, "u": 102, "pu": 101, "T": None, "E": None, "b": [["50000.0", "8.0"]], "a": [["50001.0", "1.0"]]},
        received_at_ms=wall_ms - 50,
    ) is False
    p_inv = svc.get_metrics_payload(
        now_ms=close_ms,
        local_now_ms=wall_ms,
        window_detected_mono_ns=detected_mono_ns,
        window_detected_clock_domain=get_process_monotonic_clock_domain(),
        local_now_mono_ns=now_mono_ns,
    )
    assert p_inv["is_synchronized"] is False
    assert p_inv["fresh_for_decision"] is False
    assert p_inv["unavailable_reason"] == "L2_INVALID_EVENT_TIMESTAMP"
    assert p_inv["invalid_timestamp_events_count"] == 1
    assert p_inv["decision_delay_ms"] == 420
    assert p_inv["microprice"] is None
    assert p_inv["microprice_series"] is None

    # Evento válido sem snapshot NÃO reabilita (é apenas bufferizado em RESYNCING)
    svc.on_depth_update(
        _make_update(103, 103, 102, close_ms - 50, "3.0", "3.0"),
        received_at_ms=wall_ms - 10,
    )
    assert svc.sync_manager._last_u == 101
    assert svc.get_metrics_payload(now_ms=close_ms, local_now_ms=wall_ms, **_live_clock_kwargs())["is_synchronized"] is False

    # Novo snapshot + evento bridge confiável restaura o estado apenas da nova época
    assert svc.apply_snapshot(_make_snapshot(200, close_ms - 500, base_bid=50000.0, depth=25)) is True
    assert svc.on_depth_update(
        _make_update(199, 201, 198, close_ms - 50, "3.0", "3.0"),
        received_at_ms=wall_ms - 10,
    ) is True
    p_rec = svc.get_metrics_payload(now_ms=close_ms, local_now_ms=wall_ms, **_live_clock_kwargs())
    assert p_rec["fresh_for_decision"] is True
    assert p_rec["last_update_id"] == 201
    assert len(p_rec["microprice_series"]) == 1
    assert p_rec["microprice_series"][0]["ts_ms"] == close_ms - 50


def test_item1_require_finalized_and_single_window_cache(monkeypatch):
    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    close_ms = 1_798_500_360_000
    wall_ms = close_ms + 300
    svc = L2MicrostructureService(symbol="BTCUSDT", snapshot_limit=50, max_depth=50)
    svc.sync_manager.start_buffering()
    assert svc.apply_snapshot(_make_snapshot(100, close_ms - 1000, base_bid=50000.0, depth=25)) is True
    assert svc.on_depth_update(
        _make_update(99, 101, 98, close_ms, "4.0", "2.0"),
        received_at_ms=wall_ms - 100,
    ) is True

    # Antes de chegar T > close_ms: is_provisional=True; com require_finalized=True fica fail-closed
    p_prov = svc.get_metrics_payload(now_ms=close_ms, local_now_ms=wall_ms, require_finalized=True, **_live_clock_kwargs())
    assert p_prov["is_provisional"] is True
    assert p_prov["is_finalized"] is False
    assert p_prov["fresh_for_decision"] is False
    assert p_prov["unavailable_reason"] == "L2_WINDOW_PROVISIONAL"
    assert p_prov["microprice"] is None

    # Após chegar evento com T > close_ms: is_finalized=True e elegível
    assert svc.on_depth_update(
        _make_update(102, 102, 101, close_ms + 50, "9.0", "1.0"),
        received_at_ms=wall_ms - 20,
    ) is True
    p_fin = svc.get_metrics_payload(now_ms=close_ms, local_now_ms=wall_ms, require_finalized=True, **_live_clock_kwargs())
    assert p_fin["is_finalized"] is True
    assert p_fin["is_provisional"] is False
    assert p_fin["finalized_by_exchange_ts_ms"] == close_ms + 50
    assert p_fin["fresh_for_decision"] is True
    assert p_fin["last_update_id"] == 101


def test_window_l2_snapshot_cache_cleared_on_gap_disconnect_reconnect_and_epoch_change(monkeypatch):
    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    close_ms = 1_798_500_420_000
    wall_ms = close_ms + 200
    svc = L2MicrostructureService(symbol="BTCUSDT", snapshot_limit=50, max_depth=50)
    svc.sync_manager.start_buffering()
    assert svc.apply_snapshot(_make_snapshot(100, close_ms - 1000, base_bid=50000.0, depth=25)) is True
    assert svc.on_depth_update(
        _make_update(99, 101, 98, close_ms, "4.0", "2.0"),
        received_at_ms=wall_ms - 50,
    ) is True

    # Dummy mínimo que reproduz os mesmos campos/método do EnhancedMarketBot
    class _CacheHost:
        def __init__(self, service):
            self.l2_service = service
            self._window_l2_snapshot_cache = {}
            self._window_l2_cache_epoch = None
            self.l2_service.register_cache_invalidator(self.clear_window_l2_snapshot_cache)

        clear_window_l2_snapshot_cache = EnhancedMarketBot.clear_window_l2_snapshot_cache

    host = _CacheHost(svc)

    def _populate():
        snap = svc.get_metrics_payload(now_ms=close_ms, local_now_ms=wall_ms, **_live_clock_kwargs())
        host._window_l2_snapshot_cache[close_ms] = dict(snap)
        host._window_l2_cache_epoch = snap["sync_epoch"]
        assert close_ms in host._window_l2_snapshot_cache

    # 1) Gap (pu_mismatch) limpa o cache
    _populate()
    assert svc.on_depth_update(_make_update(999, 999, 998, close_ms + 100, "2.0", "2.0"), received_at_ms=wall_ms) is False
    assert host._window_l2_snapshot_cache == {}
    assert host._window_l2_cache_epoch is None

    # 2) Desconexão limpa o cache
    assert svc.apply_snapshot(_make_snapshot(2000, close_ms - 500, base_bid=50000.0, depth=25)) is True
    assert svc.on_depth_update(_make_update(1999, 2001, 1998, close_ms, "4.0", "2.0"), received_at_ms=wall_ms) is True
    _populate()
    svc.on_disconnect("network_drop")
    assert host._window_l2_snapshot_cache == {}
    assert host._window_l2_cache_epoch is None

    # 3) Reconexão limpa o cache
    host._window_l2_snapshot_cache[close_ms] = {"stale": True}
    host._window_l2_cache_epoch = 2
    svc.on_reconnect()
    assert host._window_l2_snapshot_cache == {}
    assert host._window_l2_cache_epoch is None

    # 4) Troca de época detectada no _enrich_signal / leitura também limpa o cache
    assert svc.apply_snapshot(_make_snapshot(3000, close_ms - 500, base_bid=50000.0, depth=25)) is True
    assert svc.on_depth_update(_make_update(2999, 3001, 2998, close_ms, "4.0", "2.0"), received_at_ms=wall_ms) is True
    host._window_l2_snapshot_cache[close_ms] = {"old_epoch": True}
    host._window_l2_cache_epoch = svc.sync_manager.sync_epoch - 1  # época antiga
    if host._window_l2_cache_epoch != svc.sync_manager.sync_epoch:
        host.clear_window_l2_snapshot_cache()
    assert host._window_l2_snapshot_cache == {}
    assert host._window_l2_cache_epoch is None


def test_n1_absorption_fields_reach_groq_summary_with_eligibility():
    from market_orchestrator.ai.analyzer_qwen import AIAnalyzer, SYSTEM_PROMPT

    ts = int(time.time() * 1000) - 500
    assert "f.abs_idx" in SYSTEM_PROMPT
    assert "f.abs_q" in SYSTEM_PROMPT
    assert "f.abs_cont" in SYSTEM_PROMPT

    def _summary(current_abs: Dict[str, Any], legacy: Any = 15.0) -> Dict[str, Any]:
        compact = build_compact_payload({
            "symbol": "BTCUSDT",
            "epoch_ms": ts,
            "indice_absorcao": legacy,
            "fluxo_continuo": {
                "order_flow": {"flow_imbalance": 0.25},
                "absorption_analysis": {"current_absorption": current_abs},
            },
        })
        return AIAnalyzer._build_groq_payload_summary(compact)

    # 1) Elegível positivo
    s_ok = _summary({
        "index": 0.724,
        "buyer_strength": 8.0,
        "seller_exhaustion": 1.0,
        "continuation_probability": 0.456,
        "quality_status": "CALIBRATED",
        "usable_for_decision": True,
    })
    assert s_ok["f"]["abs_idx"] == pytest.approx(0.72)
    assert s_ok["f"]["abs_cont"] == pytest.approx(0.46)
    assert s_ok["f"]["abs_q"] == "CAL"
    assert s_ok["f"]["abs_buy_str"] == 8.0
    assert s_ok["f"]["abs_sell_exh"] == 1.0

    # 2) Elegível com 0.0 observado (preservado)
    s_zero = _summary({
        "index": 0.0,
        "buyer_strength": 5.0,
        "seller_exhaustion": 0.0,
        "continuation_probability": 0.0,
        "quality_status": "CALIBRATED",
        "usable_for_decision": True,
    })
    assert s_zero["f"]["abs_idx"] == 0.0
    assert s_zero["f"]["abs_cont"] == 0.0

    # 3) Inelegível (fallback não calibrado) -> nunca expõe abs_idx/abs_cont nem legado
    s_uncal = _summary({
        "index": 0.88,
        "buyer_strength": 7.0,
        "seller_exhaustion": 1.5,
        "continuation_probability": 0.75,
        "quality_status": "UNCALIBRATED_FALLBACK",
        "usable_for_decision": False,
    })
    assert "abs_idx" not in s_uncal["f"]
    assert "abs_cont" not in s_uncal["f"]
    assert s_uncal["f"]["abs_q"] == "UNCAL"

    # 4) Ausente (apenas legado presente) -> nunca expõe abs_idx/abs_cont
    s_missing = _summary({})
    assert "abs_idx" not in s_missing["f"]
    assert "abs_cont" not in s_missing["f"]


def test_n2_groq_summary_distinguishes_disabled_error_experimental_and_eligible_l2(monkeypatch):
    from market_orchestrator.ai.analyzer_qwen import AIAnalyzer

    ts = int(time.time() * 1000) - 500

    # 1) Desativado
    g_dis = AIAnalyzer._build_groq_payload_summary(build_compact_payload({
        "symbol": "BTCUSDT",
        "epoch_ms": ts,
        "l2_experimental": build_disabled_l2_payload("BTCUSDT", now_ms=ts),
    }))
    assert g_dis["ob"]["l2_eligible"] is False
    assert g_dis["ob"]["l2_sync_state"] == "DISABLED"
    assert g_dis["ob"]["l2_unavail"] == "L2_SERVICE_DISABLED"
    assert g_dis["ob"]["l2_class"] == "DISABLED"
    for forbidden in ("microprice", "microprice_dev_bps", "mp_series", "mp_dyn"):
        assert forbidden not in g_dis["ob"]

    # 2) Erro operacional
    g_err = AIAnalyzer._build_groq_payload_summary(build_compact_payload({
        "symbol": "BTCUSDT",
        "epoch_ms": ts,
        "l2_experimental": build_unavailable_l2_payload("BTCUSDT", now_ms=ts, reason="L2_SNAPSHOT_ERROR"),
    }))
    assert g_err["ob"]["l2_eligible"] is False
    assert g_err["ob"]["l2_sync_state"] == "ERROR"
    assert g_err["ob"]["l2_unavail"] == "L2_SNAPSHOT_ERROR"
    assert g_err["ob"]["l2_class"] == "EXPERIMENTAL_NON_ELIGIBLE"
    for forbidden in ("microprice", "microprice_dev_bps", "mp_series", "mp_dyn"):
        assert forbidden not in g_err["ob"]

    # 3) Experimental (CONTINUOUS_L2=False) -> não expõe métricas
    l2_live = {
        "symbol": "BTCUSDT",
        "source": "binance_futures_l2_ws",
        "enabled": True,
        "l2_sync": {"state": "SYNCHRONIZED", "age_ms": 42},
        "is_synchronized": True,
        "fresh_for_decision": True,
        "unavailable_reason": None,
        "timestamp_ms": ts - 42,
        "age_ms": 42,
        "microprice": 50000.6,
        "microprice_dev_bps": 0.2,
        "microprice_series": [
            {"ts_ms": ts - 42, "microprice": 50000.6, "mid_price": 50000.5, "dev_bps": 0.2},
        ],
    }
    monkeypatch.setattr(cap, "CONTINUOUS_L2", False)
    g_exp = AIAnalyzer._build_groq_payload_summary(build_compact_payload({
        "symbol": "BTCUSDT",
        "epoch_ms": ts,
        "l2_experimental": l2_live,
    }))
    assert g_exp["ob"]["l2_eligible"] is False
    assert g_exp["ob"]["l2_sync_state"] == "SYNCHRONIZED"
    assert g_exp["ob"]["l2_unavail"] == "CAPABILITY_CONTINUOUS_L2_FALSE"
    for forbidden in ("microprice", "microprice_dev_bps", "mp_series", "mp_dyn"):
        assert forbidden not in g_exp["ob"]

    # 4) Elegível (CONTINUOUS_L2=True) -> estado, timestamp, idade e métricas
    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    g_ok = AIAnalyzer._build_groq_payload_summary(build_compact_payload({
        "symbol": "BTCUSDT",
        "epoch_ms": ts,
        "l2_microstructure": l2_live,
    }))
    assert g_ok["ob"]["l2_eligible"] is True
    assert g_ok["ob"]["l2_sync_state"] == "SYNCHRONIZED"
    assert g_ok["ob"]["l2_ts_ms"] == ts - 42
    assert g_ok["ob"]["l2_age_ms"] == 42
    assert g_ok["ob"]["microprice"] == pytest.approx(50000.6)
    assert len(g_ok["ob"]["mp_series"]) == 1


def test_h4_slope_dev_bps_is_simple_delta_without_division_by_dt(monkeypatch):
    ts = int(time.time() * 1000) - 500
    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    engine = InstitutionalAnalyticsEngine(symbol="BTCUSDT")
    res = engine.compute_all(
        current_price=50000.5,
        flow_metrics={
            "l2_microstructure": {
                "symbol": "BTCUSDT",
                "source": "binance_futures_l2_ws",
                "enabled": True,
                "is_synchronized": True,
                "fresh_for_decision": True,
                "unavailable_reason": None,
                "microprice_series": [
                    {"ts_ms": ts - 1, "microprice": 50000.5, "mid_price": 50000.5, "dev_bps": 0.0},
                    {"ts_ms": ts,     "microprice": 50001.5, "mid_price": 50000.5, "dev_bps": 0.2},
                ],
            }
        },
    )
    dyn = res["microprice_dynamics"]
    assert dyn["count"] == 2
    assert dyn["span_ms"] == 1
    # Diferença simples em bps (last_dev - first_dev), sem divisão por span_ms
    assert dyn["slope_dev_bps"] == pytest.approx(0.2)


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


# =====================================================================
# Critérios de aceite A–F (contrato decisório F-7, F-8, F-9, F-10, F-3)
# =====================================================================

def _make_mock_bot_for_f7(monkeypatch, symbol: str, base_close_ms: int):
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
    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)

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
    bot.warming_up = False
    bot.warmup_windows_remaining = 0
    monkeypatch.setattr(bot.context_collector, "get_context", lambda: {
        "historical_vp": {"daily": {"poc": 50000.0, "vah": 50100.0, "val": 49900.0}},
        "mtf_trends": {"15m": {"tendencia": "Alta", "rsi_short": 55, "atr": 80, "mme_21": 49980}},
        "derivatives": {"BTCUSDT": {"funding_rate_percent": 0.01, "long_short_ratio": 1.1, "open_interest": 10000}},
        "market_context": {"trading_session": "NY"},
        "market_environment": {"volatility_regime": "NORMAL"},
    })
    return bot


def _assert_no_eligible_l2_leaked(sig: Dict[str, Any], saved_evt: Dict[str, Any], fs_entry: Dict[str, Any]) -> None:
    from market_orchestrator.ai.analyzer_qwen import AIAnalyzer

    assert sig["l2_decision_eligible"] is False
    assert "l2_microstructure" not in sig
    assert sig["l2_experimental"]["unavailable_reason"] == "L2_WINDOW_INVALIDATED"
    assert sig["l2_experimental"]["decision_eligible"] is False
    assert sig["l2_experimental"]["microprice"] is None
    assert sig["l2_experimental"]["ofi_l2"] is None
    ia_blk = sig.get("institutional_analytics") or {}
    assert "microprice_dynamics" not in ia_blk
    fluxo_sig = sig.get("fluxo_continuo") or {}
    assert "l2_microstructure" not in fluxo_sig
    assert fluxo_sig.get("l2_ofi_normalized") is None
    cur_abs_sig = ((fluxo_sig.get("absorption_analysis") or {}).get("current_absorption") or {})
    assert "l2_defense_score" not in cur_abs_sig
    assert cur_abs_sig.get("l2_evidence_used") is not True

    # Persistência (event_saver)
    assert "l2_microstructure" not in saved_evt
    assert "microprice_dynamics" not in (saved_evt.get("institutional_analytics") or {})
    assert saved_evt.get("l2_decision_eligible") is False

    # FeatureStore
    assert "l2_microstructure" not in fs_entry["features"]
    assert fs_entry["metadata"]["l2_decision_eligible"] is False
    assert fs_entry["metadata"]["l2_unavailable_reason"] == "L2_WINDOW_INVALIDATED"

    # Payloads efetivos de IA (compact + Groq summary)
    compact = build_compact_payload(sig)
    groq = AIAnalyzer._build_groq_payload_summary(compact)
    for out_ob in (compact["ob"], groq.get("ob", {})):
        assert out_ob.get("l2_eligible") is False
        assert out_ob.get("l2_unavail") == "L2_WINDOW_INVALIDATED"
        for forbidden in ("microprice", "microprice_dev_bps", "mp_series", "mp_dyn", "ofi_l2_t5", "ofi_l2_t10", "ofi_l2_t20"):
            assert forbidden not in out_ob


@pytest.mark.asyncio
async def test_criterion_a_f7_invalidation_before_process_signals_scrubs_all_destinations(monkeypatch):
    symbol = "BTCUSDT"
    base_close_ms = int(time.time() * 1000) - 2_000
    orig_filters = list(logging.getLogger().filters)
    bot = _make_mock_bot_for_f7(monkeypatch, symbol, base_close_ms)
    signals: List[Dict[str, Any]] = []
    saved_events: List[Dict[str, Any]] = []
    features: List[Dict[str, Any]] = []
    captured_flow: List[Dict[str, Any]] = []
    captured_macro: List[Dict[str, Any]] = []
    bot.event_bus.subscribe("signal", lambda evt: signals.append(evt))
    monkeypatch.setattr(bot.event_saver, "save_event", lambda evt: saved_events.append(evt))

    class _MemStore:
        def save_features(self, window_id, feat, metadata=None, continuity=None):
            features.append({"window_id": window_id, "features": dict(feat), "metadata": dict(metadata or {})})

        def close(self):
            pass

    bot.feature_store = _MemStore()

    orig_process_signals = bot._process_signals

    def _spy_process_signals(sigs, pipeline, fm, hp, mc, *args, **kwargs):
        captured_flow.append(fm)
        captured_macro.append(mc)
        return orig_process_signals(sigs, pipeline, fm, hp, mc, *args, **kwargs)

    monkeypatch.setattr(bot, "_process_signals", _spy_process_signals)

    _primary_exc: BaseException | None = None
    try:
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
            ) is True

        # Injeta invalidação + resync RÁPIDO (novo estado elegível) entre captura e promoção!
        # O sistema NÃO pode reler o novo estado elegível da época 2.
        orig_get_fm = bot.flow_analyzer.get_flow_metrics
        injected = [False]

        def _inv_after_flow(*args, **kwargs):
            fm = orig_get_fm(*args, **kwargs)
            if not injected[0]:
                injected[0] = True
                bot.l2_service.on_disconnect("injected_before_promotion")
                # Novo snapshot + bridge válido antes mesmo de chegar em _process_signals
                bot.l2_service.apply_snapshot(_make_snapshot(2000, base_close_ms - 500, base_bid=51000.0))
                bot.l2_service.on_depth_update(
                    _make_update(1999, 2001, 1998, base_close_ms - 100, "6.0", "1.0", base_bid=51000.0),
                )
            return fm

        monkeypatch.setattr(bot.flow_analyzer, "get_flow_metrics", _inv_after_flow)

        trades = _make_trades(base_close_ms)
        for tr in trades:
            bot.flow_analyzer.process_trade(tr)
        bot.window_count = 1
        _global_validator.seen_events.clear()
        process_window_snapshot(bot, _make_envelope(symbol, trades, base_close_ms, seq=1))
        sig = await _wait_signal(signals)

        assert injected[0] is True
        assert captured_flow and "l2_microstructure" not in captured_flow[-1]
        assert captured_flow[-1].get("l2_ofi_normalized") is None
        assert captured_macro and "l2_microstructure" not in captured_macro[-1]
        assert saved_events
        assert features
        _assert_no_eligible_l2_leaked(sig, saved_events[-1], features[-1])
    except BaseException as _exc:
        _primary_exc = _exc
        raise
    finally:
        await _cleanup_bot_and_filters(bot, orig_filters, _primary_exc)


@pytest.mark.asyncio
async def test_criterion_a_f7_invalidation_inside_enrich_signal_and_post_publish_immutability(monkeypatch):
    import copy as _copy

    symbol = "BTCUSDT"
    base_close_ms = int(time.time() * 1000) - 2_000
    orig_filters = list(logging.getLogger().filters)
    bot = _make_mock_bot_for_f7(monkeypatch, symbol, base_close_ms)
    signals: List[Dict[str, Any]] = []
    saved_events: List[Dict[str, Any]] = []
    features: List[Dict[str, Any]] = []
    bot.event_bus.subscribe("signal", lambda evt: signals.append(evt))
    monkeypatch.setattr(bot.event_saver, "save_event", lambda evt: saved_events.append(evt))

    class _MemStore:
        def save_features(self, window_id, feat, metadata=None, continuity=None):
            features.append({"window_id": window_id, "features": dict(feat), "metadata": dict(metadata or {})})

        def close(self):
            pass

    bot.feature_store = _MemStore()

    _primary_exc: BaseException | None = None
    try:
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
            ) is True

        # Parte 1: invalidação + resync RÁPIDO durante institutional_analytics.compute_all
        # (depois de microprice_dynamics ter sido calculado, antes de event_bus.publish)
        orig_compute_all = bot.institutional_analytics.compute_all
        injected = [False]

        def _inv_during_compute(*args, **kwargs):
            res = orig_compute_all(*args, **kwargs)
            if not injected[0]:
                injected[0] = True
                assert "microprice_dynamics" in res  # estava presente antes da barreira!
                bot.l2_service.on_disconnect("injected_during_enrich")
                bot.l2_service.apply_snapshot(_make_snapshot(2000, base_close_ms - 400, base_bid=51000.0))
                bot.l2_service.on_depth_update(
                    _make_update(1999, 2001, 1998, base_close_ms - 80, "7.0", "1.0", base_bid=51000.0),
                )
            return res

        monkeypatch.setattr(bot.institutional_analytics, "compute_all", _inv_during_compute)

        trades1 = _make_trades(base_close_ms)
        for tr in trades1:
            bot.flow_analyzer.process_trade(tr)
        bot.window_count = 1
        _global_validator.seen_events.clear()
        process_window_snapshot(bot, _make_envelope(symbol, trades1, base_close_ms, seq=1))
        sig1 = await _wait_signal(signals)
        assert injected[0] is True
        _assert_no_eligible_l2_leaked(sig1, saved_events[-1], features[-1])

        # Parte 2: invalidação APÓS publicação não reescreve o sinal/evento já consumido
        signals.clear()
        saved_events.clear()
        features.clear()
        close2 = base_close_ms + 1_000
        assert bot.l2_service.on_depth_update(
            _make_update(2002, 2002, 2001, close2 - 100, "6.0", "2.0", base_bid=51000.0),
        ) is True
        trades2 = _make_trades(close2)
        for tr in trades2:
            bot.flow_analyzer.process_trade(tr)
        bot.window_count = 2
        _global_validator.seen_events.clear()
        process_window_snapshot(bot, _make_envelope(symbol, trades2, close2, seq=2))
        sig2 = await _wait_signal(signals)
        assert sig2["l2_decision_eligible"] is True
        snap_sig2 = _copy.deepcopy(sig2["l2_microstructure"])
        snap_saved2 = _copy.deepcopy(saved_events[-1].get("l2_microstructure"))
        snap_fs_elig2 = features[-1]["metadata"]["l2_decision_eligible"]

        # Agora invalida após decisão publicada
        bot.l2_service.on_disconnect("after_publish")
        assert sig2["l2_decision_eligible"] is True
        assert sig2["l2_microstructure"] == snap_sig2
        assert saved_events[-1].get("l2_microstructure") == snap_saved2
        assert snap_fs_elig2 is True
    except BaseException as _exc:
        _primary_exc = _exc
        raise
    finally:
        await _cleanup_bot_and_filters(bot, orig_filters, _primary_exc)


def test_criterion_b_f8_orderbook_byte_for_byte_unchanged_on_regressed_or_invalid_ts(monkeypatch):
    import json

    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    base_ms = 1_798_500_500_000
    wall_ms = base_ms + 200

    cases = [
        ("L2_NON_MONOTONIC_TX_TIME", {"T": base_ms - 101, "E": base_ms - 90}),
        ("L2_NON_MONOTONIC_EVENT_TIME", {"T": base_ms - 90, "E": base_ms - 96}),
        ("L2_INVALID_EVENT_TIMESTAMP", {"T": None, "E": None}),
        ("L2_INVALID_EVENT_TIMESTAMP", {"T": 1_798_500_500, "E": 1_798_500_500}),
    ]
    for expected_reason, bad_ts in cases:
        svc = L2MicrostructureService(symbol="BTCUSDT", snapshot_limit=50, max_depth=50)
        svc.sync_manager.start_buffering()
        assert svc.apply_snapshot(_make_snapshot(100, base_ms - 1000, base_bid=50000.0, depth=25)) is True
        assert svc.on_depth_update(
            {
                "e": "depthUpdate",
                "s": "BTCUSDT",
                "U": 99,
                "u": 101,
                "pu": 98,
                "T": base_ms - 100,
                "E": base_ms - 95,
                "b": [["50000.0", "4.0"]],
                "a": [["50001.0", "2.0"]],
            },
            received_at_ms=wall_ms - 50,
        ) is True

        # Fotografia exata (byte a byte) do OrderBook antes do evento inválido
        def _book_bytes():
            bids = sorted((float(o.price), float(o.quantity)) for o in svc.orderbook.bids)
            asks = sorted((float(o.price), float(o.quantity)) for o in svc.orderbook.asks)
            return (
                json.dumps(bids, separators=(",", ":")).encode(),
                json.dumps(asks, separators=(",", ":")).encode(),
            )

        before_bids_bytes, before_asks_bytes = _book_bytes()
        before_dict_bids = dict(svc.orderbook._bids_dict)
        before_dict_asks = dict(svc.orderbook._asks_dict)
        before_last_u = svc.sync_manager._last_u

        tracker_calls = []
        orig_tracker = svc.tracker.on_book_update
        monkeypatch.setattr(svc.tracker, "on_book_update", lambda *a, **k: (tracker_calls.append(1), orig_tracker(*a, **k))[1])

        bad_ev = {
            "e": "depthUpdate",
            "s": "BTCUSDT",
            "U": 102,
            "u": 102,
            "pu": 101,
            "T": bad_ts["T"],
            "E": bad_ts["E"],
            "b": [["50000.0", "99.0"]],
            "a": [["50001.0", "0.1"]],
        }
        assert svc.on_depth_update(bad_ev, received_at_ms=wall_ms) is False

        after_bids_bytes, after_asks_bytes = _book_bytes()
        assert after_bids_bytes == before_bids_bytes
        assert after_asks_bytes == before_asks_bytes
        assert svc.orderbook._bids_dict == before_dict_bids
        assert svc.orderbook._asks_dict == before_dict_asks
        assert svc.sync_manager._last_u == before_last_u
        assert tracker_calls == []
        assert svc.sync_manager.is_synchronized is False

        p_bad = svc.get_metrics_payload(now_ms=base_ms, local_now_ms=wall_ms, **_live_clock_kwargs())
        assert p_bad["decision_eligible"] is False
        assert p_bad["unavailable_reason"] == expected_reason

        # Próximo evento válido NÃO reabilita sozinho (é apenas bufferizado em RESYNCING; book segue byte a byte igual)
        svc.on_depth_update(
            {
                "e": "depthUpdate",
                "s": "BTCUSDT",
                "U": 103,
                "u": 103,
                "pu": 102,
                "T": base_ms - 50,
                "E": base_ms - 45,
                "b": [["50000.0", "5.0"]],
                "a": [["50001.0", "2.0"]],
            },
            received_at_ms=wall_ms + 10,
        )
        assert svc.sync_manager.is_synchronized is False
        assert svc.sync_manager._last_u == before_last_u
        still_bids_bytes, still_asks_bytes = _book_bytes()
        assert still_bids_bytes == before_bids_bytes
        assert still_asks_bytes == before_asks_bytes
        assert tracker_calls == []

        # Somente snapshot + bridge restaura elegibilidade
        assert svc.apply_snapshot(_make_snapshot(200, base_ms - 400, base_bid=50000.0, depth=25)) is True
        assert svc.on_depth_update(
            {
                "e": "depthUpdate",
                "s": "BTCUSDT",
                "U": 199,
                "u": 201,
                "pu": 198,
                "T": base_ms - 10,
                "E": base_ms - 8,
                "b": [["50000.0", "5.0"]],
                "a": [["50001.0", "2.0"]],
            },
            received_at_ms=wall_ms + 20,
        ) is True
        p_rec = svc.get_metrics_payload(now_ms=base_ms, local_now_ms=wall_ms + 30, **_live_clock_kwargs())
        assert p_rec["is_synchronized"] is True
        assert p_rec["decision_eligible"] is True
        if expected_reason == "L2_NON_MONOTONIC_TX_TIME":
            assert p_rec["non_monotonic_t_count"] == 1
        elif expected_reason == "L2_NON_MONOTONIC_EVENT_TIME":
            assert p_rec["non_monotonic_e_count"] == 1
        else:
            assert p_rec["invalid_timestamp_events_count"] == 1


def test_criterion_c_f9_decision_delay_boundaries_and_effective_ai_metadata(monkeypatch):
    from market_orchestrator.ai.analyzer_qwen import AIAnalyzer

    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    close_ms = 1_798_500_600_000
    wall_ms = close_ms + 10_000  # relógio de parede muito atrasado NÃO interfere
    detected_mono_ns = 1_000_000_000_000
    svc = L2MicrostructureService(symbol="BTCUSDT", snapshot_limit=50, max_depth=50)
    svc.sync_manager.start_buffering()
    assert svc.apply_snapshot(_make_snapshot(100, close_ms - 1000, base_bid=50000.0, depth=25)) is True
    assert svc.on_depth_update(
        _make_update(99, 101, 98, close_ms - 100, "4.0", "2.0"),
        received_at_ms=wall_ms - 50,
    ) is True

    # 1) Exatamente no limite (3000 ms) -> elegível, metadados propagados até compact e Groq
    p_lim = svc.get_metrics_payload(
        now_ms=close_ms,
        local_now_ms=wall_ms,
        window_detected_mono_ns=detected_mono_ns,
        window_detected_clock_domain=get_process_monotonic_clock_domain(),
        local_now_mono_ns=detected_mono_ns + 3_000_000_000,
    )
    assert p_lim["decision_eligible"] is True
    assert p_lim["decision_delay_ms"] == 3000
    assert p_lim["max_decision_delay_ms"] == 3000
    compact_lim = build_compact_payload({"symbol": "BTCUSDT", "epoch_ms": close_ms, "l2_microstructure": p_lim})
    groq_lim = AIAnalyzer._build_groq_payload_summary(compact_lim)
    for out_ob in (compact_lim["ob"], groq_lim["ob"]):
        assert out_ob["l2_eligible"] is True
        assert out_ob["l2_ts_src"] == "T"
        assert out_ob["l2_prov"] is True
        assert out_ob["l2_fin"] is False
        assert out_ob["l2_dd_ms"] == 3000
        # Contadores operacionais NÃO entram no payload enviado à IA
        assert "non_monotonic_t_count" not in out_ob
        assert "non_monotonic_e_count" not in out_ob
        assert "invalid_timestamp_events_count" not in out_ob

    # 2) Limite + 1 ms (3001 ms) e 10 s (10000 ms) -> fail-closed L2_DECISION_DELAY_EXCEEDED
    for delay_ms in (3001, 10_000):
        p_exc = svc.get_metrics_payload(
            now_ms=close_ms,
            local_now_ms=wall_ms,
            window_detected_mono_ns=detected_mono_ns,
            window_detected_clock_domain=get_process_monotonic_clock_domain(),
            local_now_mono_ns=detected_mono_ns + delay_ms * 1_000_000,
        )
        assert p_exc["decision_eligible"] is False
        assert p_exc["fresh_for_decision"] is False
        assert p_exc["unavailable_reason"] == "L2_DECISION_DELAY_EXCEEDED"
        assert p_exc["decision_delay_ms"] == delay_ms
        assert p_exc["microprice"] is None
        assert p_exc["ofi_l2"] is None
        compact_exc = build_compact_payload({"symbol": "BTCUSDT", "epoch_ms": close_ms, "l2_experimental": p_exc})
        groq_exc = AIAnalyzer._build_groq_payload_summary(compact_exc)
        for out_ob in (compact_exc["ob"], groq_exc["ob"]):
            assert out_ob["l2_eligible"] is False
            assert out_ob["l2_unavail"] == "L2_DECISION_DELAY_EXCEEDED"
            assert out_ob["l2_dd_ms"] == delay_ms
            assert "microprice" not in out_ob


def test_criterion_d_f10_faithful_live_replay_vs_research_final(monkeypatch):
    import copy as _copy
    from market_orchestrator.ai.analyzer_qwen import AIAnalyzer
    from orderbook_core.l2_runtime import (
        L2_REPLAY_MODE_FAITHFUL,
        L2_REPLAY_MODE_RESEARCH_FINAL,
        replay_l2_decision_faithful,
    )

    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    close_ms = 1_798_500_660_000
    wall_ms = close_ms + 200
    detected_mono_ns = 2_000_000_000_000
    svc = L2MicrostructureService(symbol="BTCUSDT", snapshot_limit=50, max_depth=50)
    svc.sync_manager.start_buffering()
    assert svc.apply_snapshot(_make_snapshot(100, close_ms - 1000, base_bid=50000.0, depth=25)) is True
    assert svc.on_depth_update(
        _make_update(99, 101, 98, close_ms - 50, "4.0", "2.0"),
        received_at_ms=wall_ms - 100,
    ) is True

    # Captura ao vivo PROVISÓRIA (antes de T > close_ms) e persiste
    live_snap = svc.get_metrics_payload(
        now_ms=close_ms,
        local_now_ms=wall_ms,
        window_detected_mono_ns=detected_mono_ns,
        window_detected_clock_domain=get_process_monotonic_clock_domain(),
        local_now_mono_ns=detected_mono_ns + 120_000_000,
        require_finalized=False,
        replay_mode="LIVE",
    )
    assert live_snap["decision_eligible"] is True
    assert live_snap["is_provisional"] is True
    assert live_snap["is_finalized"] is False
    saved_event = {
        "event_id": "evt_f10_1",
        "symbol": "BTCUSDT",
        "epoch_ms": close_ms,
        "l2_microstructure": _copy.deepcopy(live_snap),
    }

    # Chegam eventos posteriores: um exatamente em close_ms (muda preço!) e outro em close_ms + 50 (finaliza)
    assert svc.on_depth_update(
        _make_update(102, 102, 101, close_ms, "12.0", "1.0"),
        received_at_ms=wall_ms - 50,
    ) is True
    assert svc.on_depth_update(
        _make_update(103, 103, 102, close_ms + 50, "2.0", "8.0"),
        received_at_ms=wall_ms - 10,
    ) is True

    # 1) Replay fiel reproduz exatamente o payload salvo ao vivo (provisório, u=101),
    #    sem alterar o payload histórico e separando recorded_decision_eligible de live_decision_eligible=False.
    faithful = replay_l2_decision_faithful(saved_event)
    assert faithful["replay_mode"] == L2_REPLAY_MODE_FAITHFUL
    assert faithful["replay_status"] == "OK"
    assert faithful["rejection_reason"] is None
    assert faithful["recorded_decision_eligible"] is True
    assert faithful["live_decision_eligible"] is False
    assert faithful["decision_eligible"] is False
    assert faithful["recorded_payload"] == live_snap
    assert faithful["recorded_payload"]["faithful_live_replay"] is False
    assert faithful["recorded_payload"]["replay_mode"] == "LIVE"
    assert faithful["recorded_payload"]["last_update_id"] == 101
    assert faithful["recorded_payload"]["is_provisional"] is True
    assert faithful["recorded_payload"]["is_finalized"] is False
    assert faithful["recorded_payload"]["decision_delay_ms"] == 120

    # 2) RESEARCH_FINAL vê o estado u=102 (diverge do vivo!) e é rejeitado pelo replay fiel
    research = svc.get_metrics_payload(
        now_ms=close_ms,
        local_now_ms=wall_ms,
        window_detected_mono_ns=detected_mono_ns,
        window_detected_clock_domain=get_process_monotonic_clock_domain(),
        local_now_mono_ns=detected_mono_ns + 500_000_000,
        require_finalized=True,
        replay_mode=L2_REPLAY_MODE_RESEARCH_FINAL,
    )
    assert research["last_update_id"] == 102
    assert research["microprice"] != pytest.approx(live_snap["microprice"])
    assert research["is_finalized"] is True
    assert research["is_provisional"] is False
    assert research["classification"] == "RESEARCH_FINAL"
    assert research["decision_eligible"] is False
    assert research["research_only"] is True
    assert research["faithful_live_replay"] is False
    assert research["eligibility_reason"] == "L2_RESEARCH_FINAL_NOT_LIVE_DECISION"
    rej_research = replay_l2_decision_faithful({
        "symbol": "BTCUSDT",
        "epoch_ms": close_ms,
        "l2_experimental": _copy.deepcopy(research),
    })
    assert rej_research["replay_status"] == "REJECTED"
    assert rej_research["rejection_reason"] == "L2_REPLAY_REJECTED_RESEARCH_FINAL"
    assert rej_research["live_decision_eligible"] is False
    assert rej_research["recorded_payload"]["research_only"] is True
    compact_r = build_compact_payload({"symbol": "BTCUSDT", "epoch_ms": close_ms, "l2_experimental": research})
    groq_r = AIAnalyzer._build_groq_payload_summary(compact_r)
    assert groq_r["ob"]["l2_replay"] == L2_REPLAY_MODE_RESEARCH_FINAL
    assert groq_r["ob"]["l2_eligible"] is False
    assert groq_r["ob"]["l2_class"] == "RESEARCH_FINAL"
    assert "microprice" not in groq_r["ob"]

    # 3) Evento sem payload vivo salvo falha fechado
    missing = replay_l2_decision_faithful({"symbol": "BTCUSDT", "epoch_ms": close_ms})
    assert missing["replay_mode"] == L2_REPLAY_MODE_FAITHFUL
    assert missing["replay_status"] == "REJECTED"
    assert missing["decision_eligible"] is False
    assert missing["live_decision_eligible"] is False
    assert missing["rejection_reason"] == "L2_LIVE_PAYLOAD_MISSING"


def test_criterion_e_f3_wall_clock_jumps_and_truly_stalled_stream(monkeypatch):
    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    base_wall_s = 1_798_500_720.0
    base_mono_ns = 5_000_000_000_000
    state = {"wall": base_wall_s, "mono": base_mono_ns}
    monkeypatch.setattr(time, "time", lambda: state["wall"])
    monkeypatch.setattr(time, "monotonic_ns", lambda: state["mono"])

    svc = L2MicrostructureService(symbol="BTCUSDT", snapshot_limit=50, max_depth=50, max_staleness_ms=5_000)
    svc.sync_manager.start_buffering()
    ex_ms = int(base_wall_s * 1000) - 500
    assert svc.apply_snapshot(_make_snapshot(100, ex_ms - 500, base_bid=50000.0, depth=25)) is True
    assert svc.on_depth_update(_make_update(99, 101, 98, ex_ms, "4.0", "2.0")) is True

    # 1) Wall clock salta +60s para frente com monotônico avançando apenas 200ms -> stream continua fresco!
    state["wall"] = base_wall_s + 60.0
    state["mono"] = base_mono_ns + 200_000_000
    p_fwd = svc.get_metrics_payload(now_ms=None)
    assert p_fwd["local_stream_age_ms"] == 200
    assert p_fwd["age_ms"] == 200
    assert p_fwd["local_stream_stale"] is False
    assert p_fwd["fresh_for_decision"] is True
    assert p_fwd["decision_eligible"] is True

    # 2) Wall clock salta -60s para trás com monotônico avançando apenas 400ms -> nunca negativo!
    state["wall"] = base_wall_s - 60.0
    state["mono"] = base_mono_ns + 400_000_000
    p_bwd = svc.get_metrics_payload(now_ms=None)
    assert p_bwd["local_stream_age_ms"] == 400
    assert p_bwd["age_ms"] == 400
    assert p_bwd["local_stream_stale"] is False
    assert p_bwd["fresh_for_decision"] is True

    # 3) Stream realmente parado (monotônico +5001ms) mesmo com wall clock congelado/atrasado -> LOCAL_STREAM_STALE
    state["wall"] = base_wall_s - 120.0
    state["mono"] = base_mono_ns + 5_001_000_000
    p_stalled = svc.get_metrics_payload(now_ms=None)
    assert p_stalled["local_stream_age_ms"] == 5001
    assert p_stalled["local_stream_stale"] is True
    assert p_stalled["fresh_for_decision"] is False
    assert p_stalled["decision_eligible"] is False
    assert p_stalled["unavailable_reason"] == "L2_BOOK_STALE"
    assert p_stalled["stale_reason"] == "LOCAL_STREAM_STALE"
    assert p_stalled["microprice"] is None


def test_criterion_f_flags_default_false_and_no_experimental_leak():
    from market_orchestrator.ai.analyzer_qwen import AIAnalyzer

    assert cap.CONTINUOUS_L2 is False
    assert config.ENABLE_CONTINUOUS_L2 is False
    ts = int(time.time() * 1000) - 500
    raw_exp = {
        "symbol": "BTCUSDT",
        "source": "binance_futures_l2_ws",
        "enabled": True,
        "l2_sync": {"state": "SYNCHRONIZED", "age_ms": 50},
        "is_synchronized": True,
        "fresh_for_decision": True,
        "timestamp_source": "exchange_tx_time",
        "is_provisional": True,
        "is_finalized": False,
        "decision_delay_ms": 150,
        "microprice": 50000.7,
        "microprice_dev_bps": 0.4,
        "microprice_series": [{"ts_ms": ts - 50, "microprice": 50000.7, "mid_price": 50000.5, "dev_bps": 0.4}],
        "ofi_l2": {"top_5": {"5s": 0.5, "is_depth_valid": True}},
    }
    seg = segregate_l2_diagnostic(raw_exp)
    assert seg["decision_eligible"] is False
    compact = build_compact_payload({"symbol": "BTCUSDT", "epoch_ms": ts, "l2_experimental": seg})
    groq = AIAnalyzer._build_groq_payload_summary(compact)
    for out_ob in (compact["ob"], groq["ob"]):
        assert out_ob["l2_eligible"] is False
        assert out_ob["l2_unavail"] == "CAPABILITY_CONTINUOUS_L2_FALSE"
        for forbidden in ("microprice", "microprice_dev_bps", "mp_series", "mp_dyn", "ofi_l2_t5", "ofi_l2_t10", "ofi_l2_t20"):
            assert forbidden not in out_ob


# =====================================================================
# Testes dedicados da revisão independente: A1, A2 e A3
# =====================================================================

@pytest.mark.asyncio
async def test_a1_decision_clock_required_invalid_future_wrong_domain_and_delay_bounds(monkeypatch):
    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    close_ms = 1_798_500_800_000
    wall_ms = close_ms + 300
    mono_now = 10_000_000_000_000
    dom = get_process_monotonic_clock_domain()

    svc = L2MicrostructureService(symbol="BTCUSDT", snapshot_limit=50, max_depth=50)
    svc.sync_manager.start_buffering()
    assert svc.apply_snapshot(_make_snapshot(100, close_ms - 1000, base_bid=50000.0, depth=25)) is True
    assert svc.on_depth_update(
        _make_update(99, 101, 98, close_ms - 50, "4.0", "2.0"),
        received_at_ms=wall_ms - 50,
    ) is True

    # 1) Casos inválidos/ausentes/futuro/outro processo -> fail-closed e decision_delay_ms=None
    invalid_cases = [
        ("L2_DECISION_CLOCK_REQUIRED", None, dom),
        ("L2_DECISION_CLOCK_INVALID", True, dom),
        ("L2_DECISION_CLOCK_INVALID", False, dom),
        ("L2_DECISION_CLOCK_INVALID", 0, dom),
        ("L2_DECISION_CLOCK_INVALID", -100, dom),
        ("L2_DECISION_CLOCK_INVALID", "1000", dom),
        ("L2_DECISION_CLOCK_DOMAIN_MISMATCH", mono_now - 100_000_000, None),
        ("L2_DECISION_CLOCK_DOMAIN_MISMATCH", mono_now - 100_000_000, ""),
        ("L2_DECISION_CLOCK_DOMAIN_MISMATCH", mono_now - 100_000_000, "99999:other-process-domain"),
        ("L2_DECISION_CLOCK_FUTURE", mono_now + 10_000_000, dom),
    ]
    for expected_reason, det_ns, det_dom in invalid_cases:
        p = svc.get_metrics_payload(
            now_ms=close_ms,
            local_now_ms=wall_ms,
            local_now_mono_ns=mono_now,
            window_detected_mono_ns=det_ns,
            window_detected_clock_domain=det_dom,
            replay_mode="LIVE",
        )
        assert p["decision_eligible"] is False
        assert p["fresh_for_decision"] is False
        assert p["decision_delay_ms"] is None
        assert p["unavailable_reason"] == expected_reason
        assert p["microprice"] is None

    # 2) Fronteiras: exatamente 3000 ms (elegível), 3001 ms e 10000 ms (inelegível)
    p_3000 = svc.get_metrics_payload(
        now_ms=close_ms,
        local_now_ms=wall_ms,
        local_now_mono_ns=mono_now,
        window_detected_mono_ns=mono_now - 3_000_000_000,
        window_detected_clock_domain=dom,
        replay_mode="LIVE",
    )
    assert p_3000["decision_eligible"] is True
    assert p_3000["decision_delay_ms"] == 3000

    for d_ms in (3001, 10_000):
        p_over = svc.get_metrics_payload(
            now_ms=close_ms,
            local_now_ms=wall_ms,
            local_now_mono_ns=mono_now,
            window_detected_mono_ns=mono_now - d_ms * 1_000_000,
            window_detected_clock_domain=dom,
            replay_mode="LIVE",
        )
        assert p_over["decision_eligible"] is False
        assert p_over["decision_delay_ms"] == d_ms
        assert p_over["unavailable_reason"] == "L2_DECISION_DELAY_EXCEEDED"

    # 3) Pipeline real: envelope sem relógio decisório (ex.: restart/replay) continua,
    #    mas L2 fica inelegível; _enrich_signal NÃO relê L2 sem relógio da janela.
    symbol = "BTCUSDT"
    base_close_ms = int(time.time() * 1000) - 2_000
    orig_filters = list(logging.getLogger().filters)
    bot = _make_mock_bot_for_f7(monkeypatch, symbol, base_close_ms)
    signals: List[Dict[str, Any]] = []
    features: List[Dict[str, Any]] = []
    bot.event_bus.subscribe("signal", lambda evt: signals.append(evt))
    monkeypatch.setattr(bot.event_saver, "save_event", lambda evt: None)

    class _MemStore:
        def save_features(self, window_id, feat, metadata=None, continuity=None):
            features.append({"features": dict(feat), "metadata": dict(metadata or {})})

        def close(self):
            pass

    bot.feature_store = _MemStore()
    _primary_exc: BaseException | None = None
    try:
        bot.l2_service.sync_manager.start_buffering()
        assert bot.l2_service.apply_snapshot(_make_snapshot(1000, base_close_ms - 1500)) is True
        assert bot.l2_service.on_depth_update(_make_update(999, 1001, 998, base_close_ms - 100, "4.0", "2.0")) is True

        trades = _make_trades(base_close_ms)
        for tr in trades:
            bot.flow_analyzer.process_trade(tr)
        bot.window_count = 1
        _global_validator.seen_events.clear()
        from dataclasses import replace as _replace
        env_no_clock = _replace(
            _make_envelope(symbol, trades, base_close_ms, seq=1),
            detected_at_mono_ns=None,
            detected_at_clock_domain=None,
        )
        process_window_snapshot(bot, env_no_clock)
        sig = await _wait_signal(signals)
        assert sig["l2_decision_eligible"] is False
        assert "l2_microstructure" not in sig
        assert sig["l2_experimental"]["unavailable_reason"] == "L2_DECISION_CLOCK_REQUIRED"
        assert sig["l2_experimental"]["decision_delay_ms"] is None
        assert features[-1]["metadata"]["l2_decision_eligible"] is False
        assert features[-1]["metadata"]["l2_unavailable_reason"] == "L2_DECISION_CLOCK_REQUIRED"

        # Sem fallback silencioso de TypeError: falha fechado (L2_SNAPSHOT_ERROR)
        signals.clear()
        close2 = base_close_ms + 1_000
        def _old_sig_only(now_ms=None):
            return {"decision_eligible": True}
        monkeypatch.setattr(bot, "get_l2_microstructure_payload", _old_sig_only)
        trades2 = _make_trades(close2)
        for tr in trades2:
            bot.flow_analyzer.process_trade(tr)
        bot.window_count = 2
        _global_validator.seen_events.clear()
        process_window_snapshot(bot, _make_envelope(symbol, trades2, close2, seq=2))
        sig2 = await _wait_signal(signals)
        assert sig2["l2_decision_eligible"] is False
        assert "l2_microstructure" not in sig2
        assert sig2["l2_experimental"]["unavailable_reason"] == "L2_SNAPSHOT_ERROR"
    except BaseException as _exc:
        _primary_exc = _exc
        raise
    finally:
        await _cleanup_bot_and_filters(bot, orig_filters, _primary_exc)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "position",
    [
        "before_process_signals",
        "after_enrich",
        "before_featurestore",
        "before_save",
        "before_publish",
    ],
)
async def test_a2_invalidation_all_five_positions(monkeypatch, position):
    from market_orchestrator.ai.analyzer_qwen import AIAnalyzer

    symbol = "BTCUSDT"
    base_close_ms = int(time.time() * 1000) - 2_000
    orig_filters = list(logging.getLogger().filters)
    bot = _make_mock_bot_for_f7(monkeypatch, symbol, base_close_ms)
    published_signals: List[Dict[str, Any]] = []
    saved_events: List[Dict[str, Any]] = []
    features: List[Dict[str, Any]] = []
    captured_flow: List[Dict[str, Any]] = []
    captured_macro: List[Dict[str, Any]] = []
    bot.event_bus.subscribe("signal", lambda evt: published_signals.append(evt))

    class _MemStore:
        def save_features(self, window_id, feat, metadata=None, continuity=None):
            features.append({"window_id": window_id, "features": dict(feat), "metadata": dict(metadata or {})})

        def close(self):
            pass

    bot.feature_store = _MemStore()
    injected = [False]

    def _invalidate_and_fast_resync():
        if injected[0]:
            return
        injected[0] = True
        bot.l2_service.on_disconnect(f"injected_{position}")
        bot.l2_service.apply_snapshot(_make_snapshot(2000, base_close_ms - 400, base_bid=51000.0))
        bot.l2_service.on_depth_update(
            _make_update(1999, 2001, 1998, base_close_ms - 80, "7.0", "1.0", base_bid=51000.0),
        )

    orig_process_signals = bot._process_signals
    def _spy_process_signals(sigs, pipeline, fm, hp, mc, *args, **kwargs):
        captured_flow.append(fm)
        captured_macro.append(mc)
        return orig_process_signals(sigs, pipeline, fm, hp, mc, *args, **kwargs)
    monkeypatch.setattr(bot, "_process_signals", _spy_process_signals)

    if position == "before_process_signals":
        orig_get_fm = bot.flow_analyzer.get_flow_metrics
        def _hook(*a, **k):
            fm = orig_get_fm(*a, **k)
            _invalidate_and_fast_resync()
            return fm
        monkeypatch.setattr(bot.flow_analyzer, "get_flow_metrics", _hook)
    elif position == "after_enrich":
        orig_compute_all = bot.institutional_analytics.compute_all
        def _hook(*a, **k):
            res = orig_compute_all(*a, **k)
            assert "microprice_dynamics" in res
            _invalidate_and_fast_resync()
            return res
        monkeypatch.setattr(bot.institutional_analytics, "compute_all", _hook)
    elif position == "before_featurestore":
        # Sem sinais publicados (zero commit lógico) para testar guarda própria de before_featurestore
        def _no_publish_signals(sigs, pipeline, fm, hp, mc, *args, **kwargs):
            captured_flow.append(fm)
            captured_macro.append(mc)
            _invalidate_and_fast_resync()
            return None
        monkeypatch.setattr(bot, "_process_signals", _no_publish_signals)
    elif position == "before_save":
        orig_build_inst = bot._build_institutional_event
        def _hook(sig):
            evt = orig_build_inst(sig)
            _invalidate_and_fast_resync()
            return evt
        monkeypatch.setattr(bot, "_build_institutional_event", _hook)
    elif position == "before_publish":
        # Invalida imediatamente após event_saver receber o evento e antes de event_bus.publish
        def _save_then_inv(evt):
            saved_events.append(evt)
            if not injected[0]:
                _invalidate_and_fast_resync()
        monkeypatch.setattr(bot.event_saver, "save_event", _save_then_inv)

    if position != "before_publish":
        monkeypatch.setattr(bot.event_saver, "save_event", lambda evt: saved_events.append(evt))

    _primary_exc: BaseException | None = None
    try:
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
            ) is True

        trades = _make_trades(base_close_ms)
        for tr in trades:
            bot.flow_analyzer.process_trade(tr)
        bot.window_count = 1
        _global_validator.seen_events.clear()
        process_window_snapshot(bot, _make_envelope(symbol, trades, base_close_ms, seq=1))

        assert injected[0] is True
        assert features
        assert "l2_microstructure" not in features[-1]["features"]
        assert features[-1]["metadata"]["l2_decision_eligible"] is False
        assert features[-1]["metadata"]["l2_unavailable_reason"] == "L2_WINDOW_INVALIDATED"

        if position != "before_featurestore":
            sig = await _wait_signal(published_signals)
            assert sig["l2_decision_eligible"] is False
            assert "l2_microstructure" not in sig
            assert sig["l2_experimental"]["unavailable_reason"] == "L2_WINDOW_INVALIDATED"
            assert "microprice_dynamics" not in (sig.get("institutional_analytics") or {})
            assert captured_flow and "l2_microstructure" not in captured_flow[-1]
            assert captured_macro and "l2_microstructure" not in captured_macro[-1]
            assert saved_events

            if position == "before_publish":
                # Tombstone L2_WINDOW_INVALIDATED gravado após save_event (sem cópia elegível órfã)
                tombstones = [se for se in saved_events if se.get("l2_tombstone") is True]
                assert tombstones, f"Nenhum tombstone gravado em {len(saved_events)} eventos"
                for tb in tombstones:
                    assert tb.get("l2_decision_eligible") is False
                    assert "l2_microstructure" not in tb
                    assert tb.get("supersedes_event_id") is not None
                    assert tb["l2_experimental"]["unavailable_reason"] == "L2_WINDOW_INVALIDATED"
                for se in saved_events:
                    assert se.get("l2_decision_eligible") is False
                    assert "l2_microstructure" not in se
                for ps in published_signals:
                    assert ps.get("l2_decision_eligible") is False
                    assert "l2_microstructure" not in ps
            else:
                for se in saved_events:
                    assert se.get("l2_decision_eligible") is False
                    assert "l2_microstructure" not in se
                    assert "microprice_dynamics" not in (se.get("institutional_analytics") or {})

            compact = build_compact_payload(sig)
            groq = AIAnalyzer._build_groq_payload_summary(compact)
            for out_ob in (compact["ob"], groq.get("ob", {})):
                assert out_ob.get("l2_eligible") is False
                assert out_ob.get("l2_unavail") == "L2_WINDOW_INVALIDATED"
                for forbidden in ("microprice", "microprice_dev_bps", "mp_series", "mp_dyn", "ofi_l2_t5", "ofi_l2_t10", "ofi_l2_t20"):
                    assert forbidden not in out_ob
    except BaseException as _exc:
        _primary_exc = _exc
        raise
    finally:
        await _cleanup_bot_and_filters(bot, orig_filters, _primary_exc)


@pytest.mark.asyncio
async def test_a2_late_invalidation_after_publish_increments_counter_without_rewriting(monkeypatch):
    import copy as _copy

    symbol = "BTCUSDT"
    base_close_ms = int(time.time() * 1000) - 2_000
    orig_filters = list(logging.getLogger().filters)
    bot = _make_mock_bot_for_f7(monkeypatch, symbol, base_close_ms)
    signals: List[Dict[str, Any]] = []
    saved_events: List[Dict[str, Any]] = []
    features: List[Dict[str, Any]] = []
    bot.event_bus.subscribe("signal", lambda evt: signals.append(evt))
    monkeypatch.setattr(bot.event_saver, "save_event", lambda evt: saved_events.append(evt))

    class _MemStore:
        def save_features(self, window_id, feat, metadata=None, continuity=None):
            features.append({"features": dict(feat), "metadata": dict(metadata or {})})

        def close(self):
            pass

    bot.feature_store = _MemStore()
    _primary_exc: BaseException | None = None
    try:
        bot.l2_service.sync_manager.start_buffering()
        assert bot.l2_service.apply_snapshot(_make_snapshot(1000, base_close_ms - 1500)) is True
        assert bot.l2_service.on_depth_update(_make_update(999, 1001, 998, base_close_ms - 100, "4.0", "2.0")) is True

        trades = _make_trades(base_close_ms)
        for tr in trades:
            bot.flow_analyzer.process_trade(tr)
        bot.window_count = 1
        _global_validator.seen_events.clear()
        process_window_snapshot(bot, _make_envelope(symbol, trades, base_close_ms, seq=1))
        sig = await _wait_signal(signals)
        assert sig["l2_decision_eligible"] is True
        snap_sig = _copy.deepcopy(sig["l2_microstructure"])
        snap_saved = _copy.deepcopy(saved_events[-1]["l2_microstructure"])
        assert bot._l2_late_invalidation_count == 0

        bot.l2_service.on_disconnect("late_after_publish")
        assert bot._l2_late_invalidation_count >= 1
        assert sig["l2_decision_eligible"] is True
        assert sig["l2_microstructure"] == snap_sig
        assert saved_events[-1]["l2_microstructure"] == snap_saved
        assert features[-1]["metadata"]["l2_decision_eligible"] is True
    except BaseException as _exc:
        _primary_exc = _exc
        raise
    finally:
        await _cleanup_bot_and_filters(bot, orig_filters, _primary_exc)


def test_a3_faithful_replay_real_sqlite_subprocess_and_rejections(monkeypatch, tmp_path):
    import copy as _copy
    import json
    import subprocess
    import sys
    from pathlib import Path
    from database.event_store import EventStore

    db_path = tmp_path / "events_a3.db"
    store = EventStore(db_path=str(db_path), enforce_financial_validation=False)
    close_ms = 1_798_500_900_000
    wall_ms = close_ms + 200
    mono_ns = 3_000_000_000_000
    dom = get_process_monotonic_clock_domain()

    svc = L2MicrostructureService(symbol="BTCUSDT", snapshot_limit=50, max_depth=50)
    svc.sync_manager.start_buffering()
    assert svc.apply_snapshot(_make_snapshot(100, close_ms - 1000, base_bid=50000.0, depth=25)) is True
    assert svc.on_depth_update(_make_update(99, 101, 98, close_ms - 50, "4.0", "2.0"), received_at_ms=wall_ms - 50) is True

    # a) Persiste evento elegível (em teste controlado) no EventStore SQLite real
    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    live_snap = svc.get_metrics_payload(
        now_ms=close_ms,
        local_now_ms=wall_ms,
        window_detected_mono_ns=mono_ns,
        window_detected_clock_domain=dom,
        local_now_mono_ns=mono_ns + 150_000_000,
        replay_mode="LIVE",
    )
    assert live_snap["decision_eligible"] is True
    # Persiste também um evento experimental (CONTINUOUS_L2=False), RESEARCH_FINAL e inválidos
    monkeypatch.setattr(cap, "CONTINUOUS_L2", False)
    exp_snap = svc.get_metrics_payload(
        now_ms=close_ms,
        local_now_ms=wall_ms,
        window_detected_mono_ns=mono_ns,
        window_detected_clock_domain=dom,
        local_now_mono_ns=mono_ns + 150_000_000,
        replay_mode="LIVE",
    )
    research_snap = svc.get_metrics_payload(
        now_ms=close_ms,
        local_now_ms=wall_ms,
        window_detected_mono_ns=mono_ns,
        window_detected_clock_domain=dom,
        local_now_mono_ns=mono_ns + 200_000_000,
        replay_mode="RESEARCH_FINAL",
    )
    missing_prov_snap = _copy.deepcopy(live_snap)
    missing_prov_snap.pop("sync_epoch", None)
    bad_contract_snap = _copy.deepcopy(live_snap)
    bad_contract_snap["decision_delay_ms"] = None
    non_live_snap = _copy.deepcopy(live_snap)
    non_live_snap["replay_mode"] = "LIVE_REPLAY_FAITHFUL"
    research_only_snap = _copy.deepcopy(live_snap)
    research_only_snap["research_only"] = True

    events_to_save = [
        {"event_id": "evt_live_ok", "symbol": "BTCUSDT", "epoch_ms": close_ms, "tipo_evento": "ANALYSIS_TRIGGER", "l2_microstructure": live_snap},
        {"event_id": "evt_exp_ok", "symbol": "BTCUSDT", "epoch_ms": close_ms + 1, "tipo_evento": "ANALYSIS_TRIGGER", "l2_experimental": exp_snap},
        {"event_id": "evt_research", "symbol": "BTCUSDT", "epoch_ms": close_ms + 2, "tipo_evento": "ANALYSIS_TRIGGER", "l2_experimental": research_snap},
        {"event_id": "evt_research_only", "symbol": "BTCUSDT", "epoch_ms": close_ms + 3, "tipo_evento": "ANALYSIS_TRIGGER", "l2_microstructure": research_only_snap},
        {"event_id": "evt_non_live", "symbol": "BTCUSDT", "epoch_ms": close_ms + 4, "tipo_evento": "ANALYSIS_TRIGGER", "l2_microstructure": non_live_snap},
        {"event_id": "evt_missing_prov", "symbol": "BTCUSDT", "epoch_ms": close_ms + 5, "tipo_evento": "ANALYSIS_TRIGGER", "l2_microstructure": missing_prov_snap},
        {"event_id": "evt_bad_contract", "symbol": "BTCUSDT", "epoch_ms": close_ms + 6, "tipo_evento": "ANALYSIS_TRIGGER", "l2_microstructure": bad_contract_snap},
    ]
    res_save = store.save_batch(events_to_save)
    assert res_save.commit_status == "COMMITTED"
    before_stats = store.get_stats()
    entry = str(Path(__file__).resolve().parents[2] / "scripts" / "diagnostics" / "replay_l2_decision_faithful.py")

    def _run_cli(evt_id: str):
        return subprocess.run(
            [sys.executable, entry, "--db", str(db_path), "--event-id", evt_id],
            capture_output=True,
            text=True,
            timeout=30,
        )

    # b/c/d) Subprocesso real com CONTINUOUS_L2=False padrão: igualdade exata e live_decision_eligible=False
    r_ok = _run_cli("evt_live_ok")
    assert r_ok.returncode == 0, r_ok.stderr
    out_ok = json.loads(r_ok.stdout)
    assert out_ok["replay_status"] == "OK"
    assert out_ok["recorded_decision_eligible"] is True
    assert out_ok["live_decision_eligible"] is False
    assert out_ok["decision_eligible"] is False
    assert out_ok["recorded_payload"] == live_snap
    assert out_ok["recorded_payload"]["faithful_live_replay"] is False
    assert out_ok["recorded_payload"]["research_only"] is False

    r_exp = _run_cli("evt_exp_ok")
    assert r_exp.returncode == 0, r_exp.stderr
    out_exp = json.loads(r_exp.stdout)
    assert out_exp["replay_status"] == "OK"
    assert out_exp["recorded_decision_eligible"] is False
    assert out_exp["live_decision_eligible"] is False
    assert out_exp["recorded_payload"] == exp_snap
    assert out_exp["recorded_payload"]["capability_continuous_l2"] is False

    # e) Rejeições obrigatórias (rc=2, live_decision_eligible=False, payload intacto)
    for evt_id, expected_reason in [
        ("evt_research", "L2_REPLAY_REJECTED_RESEARCH_FINAL"),
        ("evt_research_only", "L2_REPLAY_REJECTED_RESEARCH_FINAL"),
        ("evt_non_live", "L2_REPLAY_REJECTED_NON_LIVE_MODE"),
        ("evt_missing_prov", "L2_REPLAY_REJECTED_MISSING_PROVENANCE"),
        ("evt_bad_contract", "L2_REPLAY_REJECTED_INVALID_CONTRACT"),
    ]:
        r_rej = _run_cli(evt_id)
        assert r_rej.returncode == 2, f"{evt_id}: rc={r_rej.returncode} stdout={r_rej.stdout}"
        out_rej = json.loads(r_rej.stdout)
        assert out_rej["replay_status"] == "REJECTED"
        assert out_rej["rejection_reason"] == expected_reason
        assert out_rej["live_decision_eligible"] is False
        assert out_rej["decision_eligible"] is False

    # Read-only real: nenhuma linha nova ou mutação no SQLite
    after_stats = store.get_stats()
    assert after_stats["total_events"] == before_stats["total_events"]
