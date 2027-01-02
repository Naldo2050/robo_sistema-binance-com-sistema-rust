# tests/integration/test_l2_e2e_window_pipeline.py
"""Teste de integração ponta a ponta com transporte Binance Futures simulado (WS + REST).

Percorre o caminho real:
bootstrap L2 (aiohttp WS + REST local) -> snapshot/deltas -> trades ->
WindowEnvelope -> process_window_snapshot -> _process_signals / _enrich_signal ->
InstitutionalAnalyticsEngine (Absorção + Sweep) -> FeatureStore (quant) ->
build_compact_payload (IA) -> gap / stale / disabled / shutdown cooperativo.
"""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any, Dict, List

from aiohttp import web
import pytest

import config
from common.continuity_quality import ContinuityQuality, STATUS_FULL, STATUS_PARTIAL
from data_processing.data_validator import validator
from market_orchestrator import capabilities as cap
from market_orchestrator.ai.payload_builder_compact import build_compact_payload
from market_orchestrator.continuity import WindowEnvelope
from market_orchestrator.market_orchestrator import EnhancedMarketBot
from market_orchestrator.windows.window_processor import process_window_snapshot
from orderbook_core.l2_runtime import L2MicrostructureService


class _FakeBinanceFuturesServer:
    """Servidor HTTP + WebSocket local simulando /fapi/v1/depth e /ws/<sym>@depth@100ms."""

    def __init__(self, snapshot_data: Dict[str, Any]) -> None:
        self.snapshot_data = snapshot_data
        self.ws_clients: List[web.WebSocketResponse] = []
        self.ws_connections_total = 0
        self.snapshot_requests = 0
        self.app = web.Application()
        self.app.router.add_get("/fapi/v1/depth", self._handle_depth_rest)
        self.app.router.add_get("/ws/{stream_name}", self._handle_ws)
        self._runner: web.AppRunner | None = None
        self._site: web.TCPSite | None = None
        self.port: int = 0

    async def _handle_depth_rest(self, request: web.Request) -> web.Response:
        self.snapshot_requests += 1
        return web.json_response(self.snapshot_data)

    async def _handle_ws(self, request: web.Request) -> web.WebSocketResponse:
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        self.ws_connections_total += 1
        self.ws_clients.append(ws)
        try:
            async for _ in ws:
                pass
        finally:
            if ws in self.ws_clients:
                self.ws_clients.remove(ws)
        return ws

    async def broadcast_depth(self, event: Dict[str, Any]) -> None:
        payload = json.dumps(event)
        for ws in list(self.ws_clients):
            if not ws.closed:
                await ws.send_str(payload)

    async def start(self) -> None:
        self._runner = web.AppRunner(self.app)
        await self._runner.setup()
        self._site = web.TCPSite(self._runner, "127.0.0.1", 0)
        await self._site.start()
        sockets = self._site._server.sockets  # type: ignore[union-attr]
        self.port = sockets[0].getsockname()[1]

    async def stop(self) -> None:
        for ws in list(self.ws_clients):
            if not ws.closed:
                await ws.close()
        if self._runner is not None:
            await self._runner.cleanup()


def _make_snapshot(last_u: int, ts_ms: int, depth: int = 25) -> Dict[str, Any]:
    return {
        "lastUpdateId": last_u,
        "E": ts_ms,
        "T": ts_ms,
        "bids": [[f"{50000.0 - i:.1f}", "2.0"] for i in range(depth)],
        "asks": [[f"{50001.0 + i:.1f}", "2.0"] for i in range(depth)],
    }


def _make_window_trades(
    close_ms: int,
    *,
    open_p: float,
    high_p: float,
    low_p: float,
    close_p: float,
    buy_qty_each: float = 0.25,
    sell_qty_each: float = 0.55,
    n_trades: int = 30,
) -> List[Dict[str, Any]]:
    start_ms = close_ms - 59_000
    step = 58_000 // max(1, n_trades - 1)
    prices = [open_p, high_p, low_p] + [close_p] * max(1, n_trades - 3)
    trades: List[Dict[str, Any]] = []
    for idx in range(n_trades):
        t_ms = start_ms + idx * step
        is_sell = (idx % 2 == 0)  # m=True => agressão vendedora
        qty = sell_qty_each if is_sell else buy_qty_each
        trades.append(
            {
                "p": prices[idx],
                "q": qty,
                "T": t_ms,
                "m": is_sell,
                "price": prices[idx],
                "qty": qty,
                "ts_ms": t_ms,
                "is_buyer_maker": is_sell,
            }
        )
    return trades


def _make_envelope(
    symbol: str,
    trades: List[Dict[str, Any]],
    close_ms: int,
    seq: int,
    *,
    partial: bool = False,
) -> WindowEnvelope:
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
        status=STATUS_PARTIAL if partial else STATUS_FULL,
        quality_known=True,
        quality_reasons=("PARTIAL_RECONNECT",) if partial else (),
        partial={"reason": "PARTIAL_RECONNECT"} if partial else None,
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


@pytest.mark.asyncio
async def test_e2e_simulated_binance_l2_through_window_close_quant_sweep_and_ai_payload(monkeypatch):
    # Isola a referência temporal do singleton global entre testes da suíte.
    monkeypatch.setattr(validator, "last_event_timestamp_ms", 0)
    symbol = "BTCUSDT"
    now_wall_ms = int(time.time() * 1000)
    # Alinha janelas ao relógio real (todas <= now_wall_ms) para evitar rejeição de timestamp futuro/atraso extremo.
    # -240s deixa espaço para as janelas live, stale, gap e recovery (esta última em now-60s).
    base_close_ms = now_wall_ms - 240_000
    snap_data = _make_snapshot(last_u=1000, ts_ms=base_close_ms - 2_000, depth=25)
    server = _FakeBinanceFuturesServer(snap_data)
    await server.start()

    monkeypatch.setattr(config, "ENABLE_CONTINUOUS_L2", False, raising=False)
    bot = EnhancedMarketBot(
        stream_url=f"ws://127.0.0.1:{server.port}/ws/btcusdt@aggTrade",
        symbol=symbol,
        window_size_minutes=1,
        vol_factor_exh=2.0,
        history_size=30,
        delta_std_dev_factor=2.0,
        context_sma_period=20,
        liquidity_flow_alert_percentage=0.4,
        wall_std_dev_factor=3.0,
    )
    assert bot.l2_service is None  # default/flag False: serviço L2 não é criado
    assert cap.CONTINUOUS_L2 is False

    published_signals: List[Dict[str, Any]] = []
    saved_features: List[Dict[str, Any]] = []
    bot.event_bus.subscribe("signal", lambda evt: published_signals.append(evt))

    async def _await_published_signal() -> Dict[str, Any]:
        for _ in range(60):
            if published_signals:
                return published_signals[-1]
            await asyncio.sleep(0.02)
        raise AssertionError("Sinal não entregue pelo EventBus dentro do timeout")

    class _MemFeatureStore:
        def save_features(self, window_id, features, metadata=None):
            saved_features.append({"window_id": window_id, "features": dict(features), "metadata": dict(metadata or {})})

        def close(self):
            pass

    bot.feature_store = _MemFeatureStore()
    bot.warming_up = False
    bot.warmup_windows_remaining = 0

    def _mock_rest_ob(_bot, c_ms, timeout_sec=None):
        now_consume = int(time.time() * 1000)
        ex_ms = max(c_ms, now_consume - 200)
        return {
            "symbol": symbol,
            "is_valid": True,
            "source": "live_sync",
            "source_type": "live_sync",
            "timestamps": {"exchange_ms": ex_ms, "received_ms": ex_ms + 20},
            "data_quality": {"is_valid": True, "data_source": "live", "age_seconds": 0.1},
            "orderbook_data": {
                "is_valid": True,
                "bid_depth_usd": 500_000.0,
                "ask_depth_usd": 450_000.0,
                "mid": 50000.5,
                "spread": 1.0,
                "spread_percent": 0.002,
                "imbalance": 0.05,
                "timestamps": {"exchange_ms": ex_ms, "received_ms": ex_ms + 20},
            },
        }

    monkeypatch.setattr("market_orchestrator.windows.window_processor.fetch_orderbook_with_retry", _mock_rest_ob)
    monkeypatch.setattr(bot.context_collector, "get_context", lambda: {
        "historical_vp": {"daily": {"poc": 50000.0, "vah": 50100.0, "val": 49900.0}},
        "mtf_trends": {"15m": {"tendencia": "Alta", "rsi_short": 55, "atr": 80, "mme_21": 49980}},
        "derivatives": {"BTCUSDT": {"funding_rate_percent": 0.01, "long_short_ratio": 1.1, "open_interest": 10000}},
        "market_context": {"trading_session": "NY"},
        "market_environment": {"volatility_regime": "NORMAL"},
    })
    monkeypatch.setattr(bot.event_saver, "save_event", lambda evt: None)

    try:
        # =====================================================================
        # 1) CENÁRIO L2 DESABILITADO (l2_service = None)
        # =====================================================================
        disabled_close_ms = base_close_ms - 420_000
        trades_w0 = _make_window_trades(
            disabled_close_ms, open_p=50000.0, high_p=50020.0, low_p=49990.0, close_p=50005.0
        )
        for tr in trades_w0:
            bot.flow_analyzer.process_trade(tr)
        bot.window_count = 1
        process_window_snapshot(
            bot,
            _make_envelope(symbol, trades_w0, disabled_close_ms, 1),
        )
        sig_disabled = await _await_published_signal()
        assert "l2_microstructure" not in sig_disabled
        assert sig_disabled["l2_decision_eligible"] is False
        assert sig_disabled["l2_experimental"]["enabled"] is False
        assert sig_disabled["l2_experimental"]["diagnostic_only"] is True
        assert sig_disabled["l2_experimental"]["classification"] == "DISABLED"
        assert sig_disabled["l2_experimental"]["unavailable_reason"] == "L2_SERVICE_DISABLED"
        compact_disabled = build_compact_payload(sig_disabled)
        assert compact_disabled["ob"]["l2_sync_state"] == "DISABLED"
        assert compact_disabled["ob"]["l2_eligible"] is False
        assert compact_disabled["ob"]["l2_class"] == "DISABLED"
        assert compact_disabled["ob"]["l2_unavail"] == "L2_SERVICE_DISABLED"
        assert "microprice" not in compact_disabled["ob"]
        assert "ofi_l2_t10" not in compact_disabled["ob"]

        # =====================================================================
        # 2) BOOTSTRAP REAL DO SERVIÇO L2 CONECTADO AO TRANSPORTE SIMULADO
        # =====================================================================
        l2_svc = L2MicrostructureService(
            symbol,
            max_depth=50,
            snapshot_limit=25,
            ofi_depths=(5, 10, 20),
            ofi_windows_sec=(1.0, 5.0, 30.0),
            max_staleness_ms=5_000,
        )
        l2_svc.stream.ws_base_url = f"ws://127.0.0.1:{server.port}/ws"
        l2_svc.stream.rest_depth_url = f"http://127.0.0.1:{server.port}/fapi/v1/depth"
        bot.l2_service = l2_svc

        l2_task = asyncio.create_task(l2_svc.stream.run())
        for _ in range(50):
            if server.ws_clients and server.snapshot_requests >= 1:
                break
            await asyncio.sleep(0.02)
        assert server.snapshot_requests >= 1

        # Envia bridge + deltas negativos no OFI (pressão vendedora L2 nos asks pós-varredura de topo)
        await server.broadcast_depth({
            "e": "depthUpdate", "E": base_close_ms - 1500, "T": base_close_ms - 1500,
            "s": symbol, "U": 999, "u": 1001, "pu": 998,
            "b": [["50000.0", "1.5"]], "a": [["50001.0", "6.0"]],
        })
        await server.broadcast_depth({
            "e": "depthUpdate", "E": base_close_ms - 800, "T": base_close_ms - 800,
            "s": symbol, "U": 1002, "u": 1003, "pu": 1001,
            "b": [["50000.0", "1.0"], ["49999.0", "1.2"]],
            "a": [["50001.0", "9.0"], ["50002.0", "5.0"]],
        })
        for _ in range(50):
            if l2_svc.sync_manager.is_synchronized and l2_svc.sync_manager.get_health().last_update_id == 1003:
                break
            await asyncio.sleep(0.02)
        assert l2_svc.sync_manager.is_synchronized is True

        # Alimenta histórico prévio (6 candles com Swing High em 50100.0 confirmado e baseline de trades p/ absorção)
        swing_candles = [
            (base_close_ms - 360_000, 50010, 50020, 49990, 50005, 8.0),
            (base_close_ms - 300_000, 50005, 50040, 49995, 50030, 8.0),
            (base_close_ms - 240_000, 50030, 50100, 50010, 50045, 9.0),  # Swing High = 50100
            (base_close_ms - 180_000, 50045, 50060, 50000, 50020, 8.0),
            (base_close_ms - 120_000, 50020, 50050, 49995, 50015, 8.0),  # confirma Swing High
            (base_close_ms - 60_000,  50015, 50045, 49998, 50010, 8.0),
        ]
        bot.pattern_ohlc_history.clear()
        for c_close, o_p, h_p, l_p, c_p, v_b in swing_candles:
            bot.pattern_ohlc_history.append({
                "timestamp": c_close - 60_000,
                "open_time": c_close - 60_000,
                "close_time": c_close,
                "open": float(o_p), "high": float(h_p), "low": float(l_p), "close": float(c_p),
                "volume": float(v_b), "timeframe": "1m", "is_closed": True,
            })
            for tr in _make_window_trades(c_close, open_p=o_p, high_p=h_p, low_p=l_p, close_p=c_p):
                bot.flow_analyzer.process_trade(tr)

        published_signals.clear()
        saved_features.clear()
        trades_sweep = _make_window_trades(
            base_close_ms,
            open_p=50010.0,
            high_p=50130.0,
            low_p=50000.0,
            close_p=50012.0,
            buy_qty_each=0.4,
            sell_qty_each=0.9,
            n_trades=30,
        )
        for tr in trades_sweep:
            bot.flow_analyzer.process_trade(tr)

        bot.window_count = 7
        process_window_snapshot(
            bot,
            _make_envelope(symbol, trades_sweep, base_close_ms, 7),
        )

        # --- Verifica segregação no motor quantitativo / FeatureStore (CONTINUOUS_L2=False) ---
        assert len(saved_features) == 1
        assert "l2_microstructure" not in saved_features[0]["features"]
        assert saved_features[0]["metadata"]["l2_sync_state"] == "SYNCHRONIZED"
        assert saved_features[0]["metadata"]["l2_decision_eligible"] is False
        assert saved_features[0]["metadata"]["l2_classification"] == "EXPERIMENTAL_NON_ELIGIBLE"
        assert saved_features[0]["metadata"]["l2_eligibility_reason"] == "CAPABILITY_CONTINUOUS_L2_FALSE"

        # --- Verifica segregação em Absorção, Sweep e Payload IA ---
        sig_live = await _await_published_signal()
        assert "l2_microstructure" not in sig_live
        assert sig_live["l2_decision_eligible"] is False
        exp_live = sig_live["l2_experimental"]
        assert exp_live["diagnostic_only"] is True
        assert exp_live["classification"] == "EXPERIMENTAL_NON_ELIGIBLE"
        assert exp_live["eligibility_reason"] == "CAPABILITY_CONTINUOUS_L2_FALSE"
        assert exp_live["fresh_for_decision"] is True
        assert exp_live["microprice"] < exp_live["mid_price"]

        cur_abs = sig_live["fluxo_continuo"]["absorption_analysis"]["current_absorption"]
        assert cur_abs["index_method"] == "effort_response_v2"
        assert cur_abs["reference_range_calibrated"] is True
        assert cur_abs["quality_status"] == "CALIBRATED"
        assert cur_abs["usable_for_decision"] is True
        # OFI experimental NÃO pode influenciar o índice nem a defesa L2 da absorção
        assert cur_abs["l2_defense_score"] is None

        ms_live = sig_live["institutional_analytics"]["market_structure"]
        assert ms_live["status"] == "VALID"
        assert ms_live["sweep"] is not None
        assert ms_live["sweep"]["type"] == "buy_side"
        assert ms_live["sweep"]["follow_through_confirmed"] is None
        # OFI experimental NÃO pode confirmar sweep
        assert "l2_ofi_reversal_confirmed" not in ms_live["sweep"]["confirmation_reasons"]

        compact_live = build_compact_payload(sig_live)
        ob_c = compact_live["ob"]
        assert ob_c["l2_sync_state"] == "SYNCHRONIZED"
        assert ob_c["l2_eligible"] is False
        assert ob_c["l2_class"] == "EXPERIMENTAL_NON_ELIGIBLE"
        assert ob_c["l2_unavail"] == "CAPABILITY_CONTINUOUS_L2_FALSE"
        assert "microprice" not in ob_c
        assert "microprice_dev_bps" not in ob_c
        assert "static_imb_t10" not in ob_c
        assert "ofi_l2_t5" not in ob_c
        assert "ofi_l2_t10" not in ob_c
        assert "ofi_l2_t20" not in ob_c
        assert "l2_ofi_win" not in ob_c
        assert compact_live["flow"]["abs_q"] == "CAL"
        assert compact_live["ms"]["sw"] == "BUY_50100"
        assert compact_live["ms"]["sw_ft"] == "PEND"

        # =====================================================================
        # 3) DADOS VENCIDOS (STALE) BLOQUEIAM MÉTRICAS L2 NO FECHAMENTO DA JANELA
        # =====================================================================
        stale_close_ms = base_close_ms + 60_000  # <= now_wall_ms - 120_000
        published_signals.clear()
        trades_next = _make_window_trades(
            stale_close_ms, open_p=50012.0, high_p=50015.0, low_p=49970.0, close_p=49980.0
        )
        for tr in trades_next:
            bot.flow_analyzer.process_trade(tr)
        bot.window_count = 8
        process_window_snapshot(
            bot,
            _make_envelope(symbol, trades_next, stale_close_ms, 8),
        )
        sig_stale = await _await_published_signal()
        assert "l2_microstructure" not in sig_stale
        assert sig_stale["l2_decision_eligible"] is False
        assert sig_stale["l2_experimental"]["fresh_for_decision"] is False
        assert sig_stale["l2_experimental"]["unavailable_reason"] == "L2_BOOK_STALE"
        assert sig_stale["l2_experimental"]["microprice"] is None
        assert sig_stale["l2_experimental"]["ofi_l2"] is None
        assert "l2_microstructure" not in saved_features[-1]["features"]
        assert saved_features[-1]["metadata"]["l2_sync_state"] == "SYNCHRONIZED"
        assert saved_features[-1]["metadata"]["l2_decision_eligible"] is False
        assert saved_features[-1]["metadata"]["l2_fresh_for_decision"] is False
        assert saved_features[-1]["metadata"]["l2_unavailable_reason"] == "L2_BOOK_STALE"
        stale_abs = sig_stale["fluxo_continuo"]["absorption_analysis"]["current_absorption"]
        assert stale_abs.get("l2_defense_score") is None
        compact_stale = build_compact_payload(sig_stale)
        assert compact_stale["ob"]["l2_eligible"] is False
        assert compact_stale["ob"]["l2_unavail"] == "L2_BOOK_STALE"
        assert "microprice" not in compact_stale["ob"]
        assert "ofi_l2_t10" not in compact_stale["ob"]
        # E nesta janela seguinte (close 49980 < 50012), o follow-through do sweep anterior agora se confirma causalmente!
        assert compact_stale["ms"]["sw_ft"] == "CONF"

        # =====================================================================
        # 4) GAP DE SEQUÊNCIA BLOQUEIA MÉTRICAS IMEDIATAMENTE
        # =====================================================================
        await l2_svc.stream.stop()
        l2_task.cancel()
        try:
            await l2_task
        except asyncio.CancelledError:
            pass

        l2_svc.on_depth_update(
            {"e": "depthUpdate", "E": stale_close_ms + 100, "T": stale_close_ms + 100, "s": symbol, "U": 9999, "u": 10000, "pu": 9998, "b": [], "a": []},
            received_at_ms=stale_close_ms + 100,
        )
        gap_close_ms = stale_close_ms + 60_000  # <= now_wall_ms - 60_000
        published_signals.clear()
        trades_gap = _make_window_trades(
            gap_close_ms, open_p=49980.0, high_p=49995.0, low_p=49960.0, close_p=49975.0
        )
        for tr in trades_gap:
            bot.flow_analyzer.process_trade(tr)
        bot.window_count = 9
        process_window_snapshot(
            bot,
            _make_envelope(symbol, trades_gap, gap_close_ms, 9),
        )
        sig_gap = await _await_published_signal()
        assert "l2_microstructure" not in sig_gap
        assert sig_gap["l2_decision_eligible"] is False
        assert sig_gap["l2_experimental"]["is_synchronized"] is False
        assert sig_gap["l2_experimental"]["fresh_for_decision"] is False
        assert sig_gap["l2_experimental"]["unavailable_reason"] == "L2_STATE_RESYNCING"
        assert sig_gap["l2_experimental"]["microprice"] is None
        assert sig_gap["l2_experimental"]["ofi_l2"] is None
        assert "l2_microstructure" not in saved_features[-1]["features"]
        assert saved_features[-1]["metadata"]["l2_sync_state"] == "RESYNCING"
        assert saved_features[-1]["metadata"]["l2_decision_eligible"] is False
        assert saved_features[-1]["metadata"]["l2_fresh_for_decision"] is False
        assert saved_features[-1]["metadata"]["l2_unavailable_reason"] == "L2_STATE_RESYNCING"
        gap_abs = sig_gap["fluxo_continuo"]["absorption_analysis"]["current_absorption"]
        assert gap_abs.get("l2_defense_score") is None
        compact_gap = build_compact_payload(sig_gap)
        assert compact_gap["ob"]["l2_eligible"] is False
        assert compact_gap["ob"]["l2_sync_state"] == "RESYNCING"
        assert compact_gap["ob"]["l2_unavail"] == "L2_STATE_RESYNCING"
        assert "microprice" not in compact_gap["ob"]
        assert "ofi_l2_t10" not in compact_gap["ob"]

        # =====================================================================
        # 5) RECUPERAÇÃO: novo snapshot + deltas restauram coleta experimental,
        #    MAS mantêm elegibilidade decisória bloqueada enquanto CONTINUOUS_L2=False.
        # =====================================================================
        recovery_close_ms = gap_close_ms + 60_000  # <= now_wall_ms - 60s
        server.snapshot_data = _make_snapshot(
            last_u=5000, ts_ms=recovery_close_ms - 2_000, depth=25
        )
        l2_task = asyncio.create_task(l2_svc.stream.run())
        for _ in range(100):
            if server.ws_connections_total >= 2 and server.snapshot_requests >= 2:
                break
            await asyncio.sleep(0.02)
        assert server.ws_connections_total >= 2
        assert server.snapshot_requests >= 2
        await server.broadcast_depth({
            "e": "depthUpdate",
            "E": recovery_close_ms - 800,
            "T": recovery_close_ms - 800,
            "s": symbol,
            "U": 4999,
            "u": 5001,
            "pu": 4998,
            "b": [["50000.0", "1.0"], ["49999.0", "1.2"]],
            "a": [["50001.0", "9.0"], ["50002.0", "5.0"]],
        })
        for _ in range(100):
            health = l2_svc.sync_manager.get_health()
            if l2_svc.sync_manager.is_synchronized and health.last_update_id == 5001:
                break
            await asyncio.sleep(0.02)
        assert l2_svc.sync_manager.is_synchronized is True

        published_signals.clear()
        saved_features.clear()
        trades_recovery = _make_window_trades(
            recovery_close_ms, open_p=49975.0, high_p=49990.0, low_p=49950.0, close_p=49960.0
        )
        for tr in trades_recovery:
            bot.flow_analyzer.process_trade(tr)
        bot.window_count = 10
        process_window_snapshot(
            bot,
            _make_envelope(symbol, trades_recovery, recovery_close_ms, 10),
        )
        sig_rec = await _await_published_signal()

        assert len(saved_features) == 1
        assert "l2_microstructure" not in saved_features[0]["features"]
        assert saved_features[0]["metadata"]["l2_sync_state"] == "SYNCHRONIZED"
        assert saved_features[0]["metadata"]["l2_decision_eligible"] is False
        assert saved_features[0]["metadata"]["l2_fresh_for_decision"] is True
        assert saved_features[0]["metadata"]["l2_classification"] == "EXPERIMENTAL_NON_ELIGIBLE"
        assert saved_features[0]["metadata"]["l2_eligibility_reason"] == "CAPABILITY_CONTINUOUS_L2_FALSE"
        assert saved_features[0]["metadata"]["decision_eligible"] is True

        assert "l2_microstructure" not in sig_rec
        assert sig_rec["l2_decision_eligible"] is False
        assert sig_rec["l2_experimental"]["fresh_for_decision"] is True
        assert sig_rec["l2_experimental"]["microprice"] is not None
        rec_abs = sig_rec["fluxo_continuo"]["absorption_analysis"]["current_absorption"]
        assert rec_abs["usable_for_decision"] is True
        assert rec_abs["l2_defense_score"] is None
        compact_rec = build_compact_payload(sig_rec)
        assert compact_rec["ob"]["l2_sync_state"] == "SYNCHRONIZED"
        assert compact_rec["ob"]["l2_eligible"] is False
        assert compact_rec["ob"]["l2_class"] == "EXPERIMENTAL_NON_ELIGIBLE"
        assert compact_rec["ob"]["l2_unavail"] == "CAPABILITY_CONTINUOUS_L2_FALSE"
        assert "microprice" not in compact_rec["ob"]
        assert "ofi_l2_t10" not in compact_rec["ob"]

    finally:
        # =====================================================================
        # 6) SHUTDOWN COOPERATIVO
        # =====================================================================
        await bot.shutdown()
        if "l2_task" in locals() and l2_task is not None and not l2_task.done():
            l2_task.cancel()
            try:
                await l2_task
            except asyncio.CancelledError:
                pass
        await server.stop()


@pytest.mark.asyncio
async def test_experimental_l2_opt_in_does_not_enable_decisions_or_claims(monkeypatch):
    """Gate experimental: ENABLE_CONTINUOUS_L2=True coleta L2, mas CONTINUOUS_L2=False,
    claims seguem bloqueados, iceberg é omitido e gates de decisão continuam dependendo
    apenas de continuidade + freshness do orderbook (L2 fresco não reabilita janela inelegível).
    """
    monkeypatch.setattr(validator, "last_event_timestamp_ms", 0)
    symbol = "BTCUSDT"
    now_wall_ms = int(time.time() * 1000)
    close_full = now_wall_ms - 240_000
    close_partial = close_full + 60_000
    close_obstale = close_full + 120_000

    expected_caps = {
        "CONTINUOUS_TRADES_WS": True,
        "POINT_IN_TIME_L2_SNAPSHOT": True,
        "CONTINUOUS_L2": False,
        "ORDER_CANCEL_TRACKING": False,
        "QUEUE_REPLENISHMENT_TRACKING": False,
        "ICEBERG_DETECTION_SUPPORTED": False,
        "SPOOFING_DETECTION_SUPPORTED": False,
        "HIDDEN_ORDERS_SUPPORTED": False,
    }
    for name, expected in expected_caps.items():
        assert getattr(cap, name) is expected, f"capability {name} mudou de contrato"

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
    try:
        assert isinstance(bot.l2_service, L2MicrostructureService)
        assert bot._l2_task is None
        # Flag experimental não altera o contrato de capabilities/claims.
        for name, expected in expected_caps.items():
            assert getattr(cap, name) is expected

        published_signals: List[Dict[str, Any]] = []
        saved_events: List[Dict[str, Any]] = []
        saved_features: List[Dict[str, Any]] = []
        bot.event_bus.subscribe("signal", lambda evt: published_signals.append(evt))

        class _MemFeatureStore:
            def save_features(self, window_id, features, metadata=None):
                saved_features.append({
                    "window_id": window_id,
                    "features": dict(features),
                    "metadata": dict(metadata or {}),
                })

            def close(self):
                pass

        bot.feature_store = _MemFeatureStore()
        bot.warming_up = False
        bot.warmup_windows_remaining = 0

        ob_state = {"stale": False}

        def _mock_rest_ob(_bot, c_ms, timeout_sec=None):
            if ob_state["stale"]:
                ex_ms = c_ms - 120_000
                recv_ms = c_ms - 119_000
                age_s = 120.0
            else:
                ex_ms = max(c_ms, int(time.time() * 1000) - 200)
                recv_ms = ex_ms + 20
                age_s = 0.1
            return {
                "symbol": symbol,
                "is_valid": True,
                "source": "live_sync",
                "source_type": "live_sync",
                "timestamps": {"exchange_ms": ex_ms, "received_ms": recv_ms},
                "data_quality": {"is_valid": True, "data_source": "live", "age_seconds": age_s},
                "orderbook_data": {
                    "is_valid": True,
                    "bid_depth_usd": 500_000.0,
                    "ask_depth_usd": 450_000.0,
                    "mid": 50000.5,
                    "spread": 1.0,
                    "spread_percent": 0.002,
                    "imbalance": 0.05,
                    "timestamps": {"exchange_ms": ex_ms, "received_ms": recv_ms},
                },
            }

        monkeypatch.setattr(
            "market_orchestrator.windows.window_processor.fetch_orderbook_with_retry",
            _mock_rest_ob,
        )
        monkeypatch.setattr(bot.context_collector, "get_context", lambda: {
            "historical_vp": {"daily": {"poc": 50000.0, "vah": 50100.0, "val": 49900.0}},
            "mtf_trends": {"15m": {"tendencia": "Alta", "rsi_short": 55, "atr": 80, "mme_21": 49980}},
            "derivatives": {"BTCUSDT": {"funding_rate_percent": 0.01, "long_short_ratio": 1.1, "open_interest": 10000}},
            "market_context": {"trading_session": "NY"},
            "market_environment": {"volatility_regime": "NORMAL"},
        })
        monkeypatch.setattr(bot.event_saver, "save_event", lambda evt: saved_events.append(evt))

        async def _wait_for(events: List[Dict[str, Any]], *, label: str) -> Dict[str, Any]:
            for _ in range(60):
                if events:
                    return events[-1]
                await asyncio.sleep(0.02)
            raise AssertionError(f"{label} não entregue dentro do timeout")

        def _last_audit_event() -> Dict[str, Any]:
            audits = [e for e in saved_events if e.get("tipo_evento") == "SIGNAL_AUDIT_ONLY"]
            assert audits, "evento SIGNAL_AUDIT_ONLY não persistido"
            return audits[-1]

        svc = bot.l2_service
        assert svc is not None
        assert svc.apply_snapshot(
            _make_snapshot(last_u=1000, ts_ms=close_full - 2_000, depth=25)
        ) is True
        assert svc.on_depth_update(
            {
                "e": "depthUpdate", "E": close_full - 1_500, "T": close_full - 1_500,
                "s": symbol, "U": 999, "u": 1001, "pu": 998,
                "b": [["50000.0", "1.5"]], "a": [["50001.0", "6.0"]],
            },
            received_at_ms=None,
        ) is True
        assert svc.on_depth_update(
            {
                "e": "depthUpdate", "E": close_full - 800, "T": close_full - 800,
                "s": symbol, "U": 1002, "u": 1003, "pu": 1001,
                "b": [["50000.0", "1.0"], ["49999.0", "1.2"]],
                "a": [["50001.0", "9.0"], ["50002.0", "5.0"]],
            },
            received_at_ms=None,
        ) is True
        assert svc.sync_manager.is_synchronized is True

        # ------------------------------------------------------------------
        # 1) Janela elegível (continuidade FULL + book fresco): coleta L2 fica
        #    segregada em l2_experimental; NÃO entra em decisão/quant/IA.
        # ------------------------------------------------------------------
        trades_full = _make_window_trades(
            close_full, open_p=50000.0, high_p=50020.0, low_p=49990.0, close_p=50005.0
        )
        for tr in trades_full:
            bot.flow_analyzer.process_trade(tr)
        bot.window_count = 1
        process_window_snapshot(bot, _make_envelope(symbol, trades_full, close_full, 1))
        sig_full = await _wait_for(published_signals, label="signal full")
        assert sig_full["decision_eligible"] is True
        assert "l2_microstructure" not in sig_full
        assert sig_full["l2_decision_eligible"] is False
        assert sig_full["l2_experimental"]["diagnostic_only"] is True
        assert sig_full["l2_experimental"]["classification"] == "EXPERIMENTAL_NON_ELIGIBLE"
        assert saved_features[-1]["metadata"]["decision_eligible"] is True
        assert saved_features[-1]["metadata"]["l2_sync_state"] == "SYNCHRONIZED"
        assert saved_features[-1]["metadata"]["l2_fresh_for_decision"] is True
        assert saved_features[-1]["metadata"]["l2_decision_eligible"] is False
        assert "l2_microstructure" not in saved_features[-1]["features"]
        compact_full = build_compact_payload(sig_full)
        assert compact_full["ob"]["l2_sync_state"] == "SYNCHRONIZED"
        assert compact_full["ob"]["l2_eligible"] is False
        assert compact_full["ob"]["l2_class"] == "EXPERIMENTAL_NON_ELIGIBLE"
        assert compact_full["ob"]["l2_unavail"] == "CAPABILITY_CONTINUOUS_L2_FALSE"
        assert "microprice" not in compact_full["ob"]
        assert "ofi_l2_t10" not in compact_full["ob"]
        assert "iceberg" not in compact_full
        # Mesmo se um detector declarar iceberg, gate de capability omite no payload.
        crafted = dict(sig_full)
        crafted["institutional_analytics"] = dict(
            sig_full.get("institutional_analytics") or {},
            iceberg_detector={"detected": True, "side": "buy", "estimated_size": 123.4},
        )
        assert "iceberg" not in build_compact_payload(crafted)

        # ------------------------------------------------------------------
        # 2) Continuidade PARTIAL + L2 fresco: L2 NÃO torna a janela elegível.
        # ------------------------------------------------------------------
        published_signals.clear()
        saved_events.clear()
        saved_features.clear()
        assert svc.on_depth_update(
            {
                "e": "depthUpdate", "E": close_partial - 800, "T": close_partial - 800,
                "s": symbol, "U": 1004, "u": 1005, "pu": 1003,
                "b": [["50000.0", "1.1"]], "a": [["50001.0", "8.5"]],
            },
            received_at_ms=None,
        ) is True
        from orderbook_core.l2_runtime import get_process_monotonic_clock_domain

        pre_partial_l2 = bot.get_l2_microstructure_payload(
            now_ms=close_partial,
            window_detected_mono_ns=time.monotonic_ns(),
            window_detected_clock_domain=get_process_monotonic_clock_domain(),
        )
        assert pre_partial_l2["fresh_for_decision"] is True
        assert pre_partial_l2["microprice"] is not None
        trades_partial = _make_window_trades(
            close_partial, open_p=50005.0, high_p=50015.0, low_p=49995.0, close_p=50000.0
        )
        for tr in trades_partial:
            bot.flow_analyzer.process_trade(tr)
        bot.window_count = 2
        process_window_snapshot(
            bot,
            _make_envelope(symbol, trades_partial, close_partial, 2, partial=True),
        )
        audit_partial = _last_audit_event()
        assert published_signals == []
        assert audit_partial["decision_eligible"] is False
        assert audit_partial["publish_disposition"] == "AUDIT_ONLY"
        assert "PARTIAL_RECONNECT" in audit_partial["gate_reason"]
        assert saved_features[-1]["metadata"]["decision_eligible"] is False
        assert saved_features[-1]["metadata"]["quality_status"] == "PARTIAL"
        # Coleta L2 permaneceu fresca em diagnóstico, mas não habilitou decisão nem entrou em features.
        assert saved_features[-1]["metadata"]["l2_fresh_for_decision"] is True
        assert saved_features[-1]["metadata"]["l2_decision_eligible"] is False
        assert "l2_microstructure" not in saved_features[-1]["features"]

        # ------------------------------------------------------------------
        # 3) Ordembook stale + continuidade FULL + L2 fresco: L2 NÃO substitui
        #    o gate de freshness do orderbook operacional.
        # ------------------------------------------------------------------
        published_signals.clear()
        saved_events.clear()
        saved_features.clear()
        assert svc.on_depth_update(
            {
                "e": "depthUpdate", "E": close_obstale - 800, "T": close_obstale - 800,
                "s": symbol, "U": 1006, "u": 1007, "pu": 1005,
                "b": [["50000.0", "1.2"]], "a": [["50001.0", "8.0"]],
            },
            received_at_ms=None,
        ) is True
        ob_state["stale"] = True
        pre_obstale_l2 = bot.get_l2_microstructure_payload(
            now_ms=close_obstale,
            window_detected_mono_ns=time.monotonic_ns(),
            window_detected_clock_domain=get_process_monotonic_clock_domain(),
        )
        assert pre_obstale_l2["fresh_for_decision"] is True
        trades_obstale = _make_window_trades(
            close_obstale, open_p=50000.0, high_p=50010.0, low_p=49990.0, close_p=49995.0
        )
        for tr in trades_obstale:
            bot.flow_analyzer.process_trade(tr)
        bot.window_count = 3
        process_window_snapshot(bot, _make_envelope(symbol, trades_obstale, close_obstale, 3))
        audit_obstale = _last_audit_event()
        assert published_signals == []
        assert audit_obstale["decision_eligible"] is False
        assert audit_obstale["publish_disposition"] == "AUDIT_ONLY"
        assert "ORDERBOOK_STALE" in audit_obstale["gate_reason"]
        assert audit_obstale["orderbook_freshness"]["fresh_for_decision"] is False
        assert saved_features[-1]["metadata"]["decision_eligible"] is False
        assert saved_features[-1]["metadata"]["orderbook_fresh_for_decision"] is False
        assert saved_features[-1]["metadata"]["l2_fresh_for_decision"] is True
    finally:
        await bot.shutdown()
