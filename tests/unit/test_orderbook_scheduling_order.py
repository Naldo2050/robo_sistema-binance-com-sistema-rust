# -*- coding: utf-8 -*-
"""Testes determinísticos da reordenação de aquisição do orderbook em window_processor.

Cobre:
1. Ordem real: fetch_orderbook_with_retry é chamado ANTES de get_context/DataPipeline,
   após close_ms (sem lookahead pré-close) e exatamente uma vez por janela.
2. Regressão ~3.4s: sequência antiga (get_context -> fetch) excede offset 1500ms;
   sequência nova (fetch -> get_context -> consume) preserva book fresco elegível.
3. Revalidação no consumo: book fresco no fetch (age=100ms), mas que envelhece
   >15000ms durante get_context/DataPipeline, vira stale/inelegível (ob_for_features=None).
4. Offset >1500ms continua rejeitado (FETCH_OFFSET_EXCEEDED_CACHE_STALE).
5. REST indisponível sem cache -> ORDERBOOK_UNAVAILABLE, fresh_for_decision=False.
6. Idade desconhecida -> ORDERBOOK_AGE_UNKNOWN, fresh_for_decision=False.
7. Exceção em get_context após fetch -> propaga/limpa sem duplicar aquisição.
8. Cancelamento antes do fetch -> fetch_orderbook_with_retry não é chamado.
"""
from __future__ import annotations

import threading
from typing import Any, Dict, List
from unittest.mock import MagicMock, patch

from market_orchestrator.orderbook import orderbook_wrapper as ow
from market_orchestrator.windows import window_processor as wp
from tests.integration.test_window_processor import FakeBot, FakePipeline


class _FakeClock:
    def __init__(self, start_ms: int) -> None:
        self.now_ms = int(start_ms)

    def time(self) -> float:
        return self.now_ms / 1000.0

    def advance(self, delta_ms: int) -> None:
        self.now_ms += int(delta_ms)


def _make_ob_event(exchange_ms: int, bid: float = 500_000.0, ask: float = 500_000.0) -> Dict[str, Any]:
    return {
        "is_valid": True,
        "schema_version": "2.1.0",
        "epoch_ms": exchange_ms,
        "timestamps": {"exchange_ms": exchange_ms, "received_ms": exchange_ms + 50},
        "orderbook_data": {
            "bid_depth_usd": bid,
            "ask_depth_usd": ask,
            "spread_bps": 0.5,
        },
        "data_quality": {"data_source": "live", "is_valid": True},
    }


def _make_bot(close_ms: int, trades: List[Dict[str, Any]], clock: _FakeClock) -> FakeBot:
    bot = FakeBot()
    bot.min_trades_for_pipeline = 3
    bot.window_data = list(trades)
    bot.window_end_ms = close_ms
    bot._orderbook_refresh_lock = threading.Lock()
    bot.last_valid_orderbook = None
    bot.last_valid_orderbook_time = 0.0
    bot.orderbook_fetch_failures = 0
    bot._orderbook_background_refresh = False
    bot._last_async_ob_refresh = 0.0
    bot._orderbook_bg_min_interval = 10.0
    bot._orderbook_refresh_thread = None
    bot.time_manager = MagicMock()
    bot.time_manager.now_ms.side_effect = lambda: clock.now_ms
    bot.time_manager.now_epoch_ms.side_effect = lambda: clock.now_ms
    bot.time_manager.now_utc_iso.return_value = "2026-12-18T17:00:00+00:00"
    return bot


def _trades(close_ms: int) -> List[Dict[str, Any]]:
    return [
        {"a": 1, "f": 1, "l": 1, "p": 100.0, "q": 1.0, "T": close_ms - 5000},
        {"a": 2, "f": 2, "l": 2, "p": 101.0, "q": 2.0, "T": close_ms - 2500},
        {"a": 3, "f": 3, "l": 3, "p": 102.0, "q": 3.0, "T": close_ms - 10},
    ]


def test_old_sequence_3411ms_delay_rejected_vs_new_sequence_fresh(monkeypatch):
    close_ms = 1_797_612_900_000
    old_evt = _make_ob_event(close_ms - 56_000)

    # 1) Sequência antiga simulada: get_context atrasa 3411ms ANTES do fetch -> offset 3943ms > 1500ms
    old_clock = _FakeClock(close_ms + 213)
    old_bot = _make_bot(close_ms, _trades(close_ms), old_clock)
    old_bot.last_valid_orderbook = old_evt
    old_bot.last_valid_orderbook_time = (close_ms - 56_000) / 1000.0
    old_clock.advance(3411)  # simula get_context bloqueante antes do fetch
    with patch.object(ow, "run_orderbook_analyze", return_value=_make_ob_event(close_ms + 3943)), \
         patch.object(ow.time, "time", side_effect=old_clock.time):
        old_res = ow.fetch_orderbook_with_retry(old_bot, close_ms, timeout_sec=1.5)
    assert old_res["orderbook_freshness"]["fresh_for_decision"] is False
    assert old_res["orderbook_freshness"]["stale_reason"] == "FETCH_OFFSET_EXCEEDED_CACHE_STALE"

    # 2) Sequência nova real em process_window: fetch acontece ANTES de get_context (atraso 3411ms)
    clock = _FakeClock(close_ms + 213)
    bot = _make_bot(close_ms, _trades(close_ms), clock)
    bot.last_valid_orderbook = old_evt
    bot.last_valid_orderbook_time = (close_ms - 56_000) / 1000.0
    events: List[str] = []
    fetch_times: List[int] = []

    def _ctx():
        events.append("get_context")
        clock.advance(3411)
        return {
            "historical_vp": {"daily": {"val": 1.0, "vah": 2.0, "poc": 1.5}},
            "mtf_trends": {"1h": "up"},
            "derivatives": {},
            "market_context": {},
            "market_environment": {},
        }

    def _fake_analyze(_bot, _close_ms, timeout_sec=None):
        events.append("fetch_ob")
        fetch_times.append(clock.now_ms)
        return _make_ob_event(close_ms + 300)

    captured_ob_ctx: List[Any] = []
    captured_mtf: List[Any] = []

    class _SpyPipeline(FakePipeline):
        def add_context(self, **kwargs):
            captured_ob_ctx.append(kwargs.get("orderbook_data"))
            captured_mtf.append(kwargs.get("multi_tf"))
            return super().add_context(**kwargs)

    bot.context_collector.get_context = _ctx
    monkeypatch.setattr(wp, "DataPipeline", _SpyPipeline)
    monkeypatch.setattr(wp, "create_absorption_event", lambda *a, **k: None)
    monkeypatch.setattr(wp, "create_exhaustion_event", lambda *a, **k: None)
    monkeypatch.setattr(ow, "run_orderbook_analyze", _fake_analyze)
    monkeypatch.setattr(ow.time, "time", clock.time)
    monkeypatch.setattr(wp.time, "time", clock.time)

    wp.process_window(bot)

    assert events == ["fetch_ob", "get_context"]
    assert len(fetch_times) == 1
    assert fetch_times[0] >= close_ms  # zero request pré-close
    assert captured_ob_ctx[0] is not None
    assert captured_ob_ctx[0]["orderbook_freshness"]["fresh_for_decision"] is True
    assert captured_ob_ctx[0]["orderbook_freshness"]["source"] == "live_sync"
    assert captured_mtf[0] == {"1h": "up"}  # contexto legítimo preservado


def test_fresh_at_fetch_but_stale_at_consume_is_blocked(monkeypatch):
    close_ms = 1_797_612_900_000
    clock = _FakeClock(close_ms + 200)
    bot = _make_bot(close_ms, _trades(close_ms), clock)

    def _slow_ctx():
        clock.advance(16_000)  # envelhece além de 15000ms após o fetch fresco
        return {
            "historical_vp": {"daily": {"val": 1.0, "vah": 2.0, "poc": 1.5}},
            "mtf_trends": {},
            "derivatives": {},
            "market_context": {},
            "market_environment": {},
        }

    captured_ob_ctx: List[Any] = []

    class _SpyPipeline(FakePipeline):
        def add_context(self, **kwargs):
            captured_ob_ctx.append(kwargs.get("orderbook_data"))
            return super().add_context(**kwargs)

    bot.context_collector.get_context = _slow_ctx
    monkeypatch.setattr(wp, "DataPipeline", _SpyPipeline)
    monkeypatch.setattr(
        wp,
        "create_absorption_event",
        lambda *a, **k: {"tipo_evento": "ABS", "resultado_da_batalha": "ABS_TEST"},
    )
    monkeypatch.setattr(wp, "create_exhaustion_event", lambda *a, **k: None)
    monkeypatch.setattr(ow, "run_orderbook_analyze", lambda *a, **k: _make_ob_event(close_ms + 250))
    monkeypatch.setattr(ow.time, "time", clock.time)
    monkeypatch.setattr(wp.time, "time", clock.time)

    wp.process_window(bot)

    assert captured_ob_ctx[0] is None  # book stale fora das features
    assert bot.last_process_signals_args is not None
    sig = bot.last_process_signals_args["signals"][0]
    assert sig["decision_eligible"] is False
    assert sig["orderbook_freshness"]["fresh_for_decision"] is False
    assert sig["orderbook_freshness"]["age_at_consume_ms"] > 15_000
    assert sig["orderbook_freshness"]["stale_reason"] == "ORDERBOOK_SNAPSHOT_STALE"


def test_offset_gt_1500_unavailable_and_unknown_age(monkeypatch):
    close_ms = 1_797_612_900_000
    clock = _FakeClock(close_ms + 200)

    # Offset > 1500ms sem cache -> unavailable / invalid
    bot_off = _make_bot(close_ms, _trades(close_ms), clock)
    bot_off.last_valid_orderbook = _make_ob_event(close_ms - 56_000)
    bot_off.last_valid_orderbook_time = (close_ms - 56_000) / 1000.0
    with patch.object(ow, "run_orderbook_analyze", return_value=_make_ob_event(close_ms + 1501)), \
         patch.object(ow.time, "time", side_effect=clock.time):
        res_off = ow.fetch_orderbook_with_retry(bot_off, close_ms, timeout_sec=1.5)
    assert res_off["orderbook_freshness"]["fresh_for_decision"] is False
    assert res_off["orderbook_freshness"]["stale_reason"] == "FETCH_OFFSET_EXCEEDED_CACHE_STALE"

    # REST indisponível sem cache -> ORDERBOOK_UNAVAILABLE
    bot_unavail = _make_bot(close_ms, _trades(close_ms), clock)
    with patch.object(ow, "run_orderbook_analyze", return_value=None), \
         patch.object(ow.time, "time", side_effect=clock.time):
        res_unavail = ow.fetch_orderbook_with_retry(bot_unavail, close_ms, timeout_sec=1.5)
    assert res_unavail["orderbook_freshness"]["fresh_for_decision"] is False
    assert res_unavail["orderbook_freshness"]["stale_reason"] == "ORDERBOOK_UNAVAILABLE"

    # Idade desconhecida -> ORDERBOOK_AGE_UNKNOWN
    no_ts_evt = {
        "is_valid": True,
        "schema_version": "2.1.0",
        "source": "live_sync",
        "orderbook_data": {"bid_depth_usd": 500_000.0, "ask_depth_usd": 500_000.0},
    }
    fresh_unk = ow.evaluate_orderbook_freshness(no_ts_evt, close_ms=close_ms, consumed_at_ms=clock.now_ms)
    assert fresh_unk["fresh_for_decision"] is False
    assert fresh_unk["stale_reason"] == "ORDERBOOK_AGE_UNKNOWN"


def test_context_exception_and_pre_fetch_cancel(monkeypatch):
    close_ms = 1_797_612_900_000
    clock = _FakeClock(close_ms + 200)

    # Cancelamento antes do fetch -> 0 chamadas de fetch
    bot_cancel = _make_bot(close_ms, _trades(close_ms), clock)
    cancel_ev = threading.Event()
    cancel_ev.set()
    calls = []
    monkeypatch.setattr(wp, "fetch_orderbook_with_retry", lambda *a, **k: calls.append(1))
    wp.process_window_snapshot(bot_cancel, _trades(close_ms), close_ms=close_ms, cancel_event=cancel_ev)
    assert calls == []

    # Exceção em get_context após fetch -> 1 única chamada, sem duplicação
    bot_err = _make_bot(close_ms, _trades(close_ms), clock)
    fetch_calls = []

    def _fetch_once(*a, **k):
        fetch_calls.append(1)
        return _make_ob_event(close_ms + 250)

    def _boom_ctx():
        raise RuntimeError("context_boom")

    bot_err.context_collector.get_context = _boom_ctx
    monkeypatch.setattr(wp, "fetch_orderbook_with_retry", _fetch_once)
    wp.process_window(bot_err)
    assert len(fetch_calls) == 1
