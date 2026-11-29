# tests/unit/test_orderbook_request_at_close.py
# -*- coding: utf-8 -*-
"""Testes do pedido antecipado do livro de ofertas no fechamento da janela."""
from __future__ import annotations

import asyncio
import threading
import time
from types import SimpleNamespace
from typing import Any, Dict, List, Optional

import pytest

import config
from market_orchestrator.market_orchestrator import EnhancedMarketBot
from market_orchestrator.orderbook import orderbook_wrapper as obw


class _FakeAnalyzer:
    """Analyzer assíncrono falso com atraso e retorno controláveis."""

    def __init__(
        self,
        *,
        delay_sec: float = 0.0,
        event_factory=None,
        return_none: bool = False,
        raise_exc: Optional[Exception] = None,
    ) -> None:
        self.symbol = "BTCUSDT"
        self.delay_sec = delay_sec
        self.event_factory = event_factory
        self.return_none = return_none
        self.raise_exc = raise_exc
        self.calls: List[Dict[str, Any]] = []

    async def analyze(
        self,
        current_snapshot: Optional[Dict[str, Any]] = None,
        *,
        event_epoch_ms: Optional[int] = None,
        window_id: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        self.calls.append(
            {
                "current_snapshot": current_snapshot,
                "event_epoch_ms": event_epoch_ms,
                "window_id": window_id,
            }
        )
        if self.delay_sec > 0:
            await asyncio.sleep(self.delay_sec)
        if self.raise_exc is not None:
            raise self.raise_exc
        if self.return_none:
            return None
        if self.event_factory is not None:
            return self.event_factory(event_epoch_ms, window_id)
        return _make_ob_event((event_epoch_ms or int(time.time() * 1000)) + 50)


def _make_ob_event(
    exchange_ms: int,
    *,
    bid_depth_usd: float = 20_000.0,
    ask_depth_usd: float = 21_000.0,
    is_valid: bool = True,
) -> Dict[str, Any]:
    return {
        "schema_version": "2.1.0",
        "engine_version": "2.0.0",
        "is_valid": is_valid,
        "timestamps": {
            "exchange_ms": exchange_ms,
            "received_ms": exchange_ms + 5,
        },
        "orderbook_data": {
            "bid_depth_usd": bid_depth_usd,
            "ask_depth_usd": ask_depth_usd,
            "mid": 65_000.0,
            "spread_bps": 0.5,
        },
    }


@pytest.fixture()
def async_loop_env():
    """Loop asyncio real rodando em thread dedicada, encerrado ao fim do teste."""
    loop = asyncio.new_event_loop()
    ready = threading.Event()

    def _runner() -> None:
        asyncio.set_event_loop(loop)
        ready.set()
        loop.run_forever()

    thread = threading.Thread(target=_runner, name="test_ob_async_loop", daemon=True)
    thread.start()
    ready.wait(timeout=2.0)

    try:
        yield loop, thread
    finally:
        try:
            loop.call_soon_threadsafe(loop.stop)
        except Exception:
            pass
        thread.join(timeout=2.0)
        try:
            if not loop.is_closed():
                loop.close()
        except Exception:
            pass


def _make_fake_bot(loop, loop_thread, analyzer, *, emergency_mode: bool = False):
    return SimpleNamespace(
        symbol="BTCUSDT",
        market_symbol="BTCUSDT",
        window_count=1,
        should_stop=False,
        is_cleaning_up=False,
        orderbook_analyzer=analyzer,
        last_valid_orderbook=None,
        last_valid_orderbook_time=0.0,
        orderbook_fetch_failures=0,
        orderbook_emergency_mode=emergency_mode,
        _orderbook_refresh_lock=threading.Lock(),
        _orderbook_background_refresh=False,
        _orderbook_bg_min_interval=999.0,
        _last_async_ob_refresh=0.0,
        _orderbook_refresh_thread=None,
        orderbook_top_n=20,
        orderbook_limit=100,
        _async_loop=loop,
        _async_loop_thread=loop_thread,
        health_monitor=None,
        _pending_ob_requests={},
        _pending_ob_lock=threading.Lock(),
    )


# ------------------------------------------------------------------
# Grupo A: garantias que já valem hoje (devem passar antes e depois)
# ------------------------------------------------------------------

def test_A1_excessive_offset_never_returns_live_sync(async_loop_env):
    loop, thr = async_loop_env
    close_ms = int(time.time() * 1000)

    analyzer = _FakeAnalyzer(
        event_factory=lambda c_ms, _wid: _make_ob_event(c_ms + 2000, bid_depth_usd=90_000.0)
    )
    bot = _make_fake_bot(loop, thr, analyzer, emergency_mode=False)
    bot.last_valid_orderbook = _make_ob_event(close_ms - 4000, bid_depth_usd=12_345.0)
    bot.last_valid_orderbook_time = time.time() - 4.0

    evt = obw.fetch_orderbook_with_retry(bot, close_ms=close_ms, timeout_sec=1.5)

    assert evt["is_valid"] is True
    assert evt["source"] == "cache_bg"
    assert evt["source"] != "live_sync"
    assert evt["orderbook_data"]["bid_depth_usd"] == 12_345.0


def test_A2_none_or_exception_without_cache_returns_invalid_fail_closed(async_loop_env):
    loop, thr = async_loop_env
    close_ms = int(time.time() * 1000)

    bot_none = _make_fake_bot(loop, thr, _FakeAnalyzer(return_none=True), emergency_mode=False)
    evt_none = obw.fetch_orderbook_with_retry(bot_none, close_ms=close_ms, timeout_sec=1.5)

    assert evt_none != {}
    assert evt_none["is_valid"] is False
    assert evt_none["should_skip"] is True
    assert evt_none["data_quality"]["is_valid"] is False
    assert evt_none["data_quality"]["data_source"] == "error"

    bot_err = _make_fake_bot(
        loop, thr, _FakeAnalyzer(raise_exc=RuntimeError("boom")), emergency_mode=False
    )
    evt_err = obw.fetch_orderbook_with_retry(bot_err, close_ms=close_ms, timeout_sec=1.5)

    assert evt_err != {}
    assert evt_err["is_valid"] is False
    assert evt_err["should_skip"] is True
    assert evt_err["data_quality"]["is_valid"] is False
    assert evt_err["data_quality"]["data_source"] == "error"


def test_A3_valid_offset_returns_live_sync_and_updates_cache(async_loop_env):
    loop, thr = async_loop_env
    close_ms = int(time.time() * 1000)

    analyzer = _FakeAnalyzer(
        event_factory=lambda c_ms, _wid: _make_ob_event(c_ms + 300, bid_depth_usd=33_333.0)
    )
    bot = _make_fake_bot(loop, thr, analyzer, emergency_mode=False)

    evt = obw.fetch_orderbook_with_retry(bot, close_ms=close_ms, timeout_sec=1.5)

    assert evt["is_valid"] is True
    assert evt["source"] == "live_sync"
    assert evt["snapshot_offset_ms"] == 300
    assert bot.last_valid_orderbook is not None
    assert bot.last_valid_orderbook["orderbook_data"]["bid_depth_usd"] == 33_333.0


def test_A4_orderbook_sync_timeout_sec_remains_1_5():
    assert config.ORDERBOOK_SYNC_TIMEOUT_SEC == 1.5


def test_A5_negative_offset_below_tolerance_triggers_fallback(async_loop_env):
    """Offset negativo além da tolerância (-3000ms < -500ms) NÃO vira live_sync; vai para fallback."""
    loop, thr = async_loop_env
    close_ms = int(time.time() * 1000)

    analyzer = _FakeAnalyzer(
        event_factory=lambda c_ms, _wid: _make_ob_event(c_ms - 3000, bid_depth_usd=88_888.0)
    )
    bot = _make_fake_bot(loop, thr, analyzer, emergency_mode=False)
    bot.last_valid_orderbook = _make_ob_event(close_ms - 4000, bid_depth_usd=12_345.0)
    bot.last_valid_orderbook_time = time.time() - 4.0

    evt = obw.fetch_orderbook_with_retry(bot, close_ms=close_ms, timeout_sec=1.5)

    assert evt["is_valid"] is True
    assert evt["source"] == "cache_bg"
    assert evt["source"] != "live_sync"
    assert evt["orderbook_data"]["bid_depth_usd"] == 12_345.0


# ------------------------------------------------------------------
# Grupo B: garantias novas (falham antes da edição e passam depois)
# ------------------------------------------------------------------

def test_B1_start_orderbook_request_is_non_blocking(async_loop_env):
    loop, thr = async_loop_env
    close_ms = int(time.time() * 1000)

    analyzer = _FakeAnalyzer(
        delay_sec=0.4,
        event_factory=lambda c_ms, _wid: _make_ob_event(c_ms + 250),
    )
    bot = _make_fake_bot(loop, thr, analyzer)

    t0 = time.perf_counter()
    fut = obw.start_orderbook_request(bot, close_ms)
    elapsed_ms = (time.perf_counter() - t0) * 1000.0

    assert fut is not None
    assert elapsed_ms < 100.0
    res = fut.result(timeout=2.0)
    assert res["is_valid"] is True


def test_B2_fetch_consumes_pending_request_without_second_call(async_loop_env):
    loop, thr = async_loop_env
    close_ms = int(time.time() * 1000)

    analyzer = _FakeAnalyzer(
        delay_sec=0.05,
        event_factory=lambda c_ms, _wid: _make_ob_event(c_ms + 180, bid_depth_usd=44_000.0),
    )
    bot = _make_fake_bot(loop, thr, analyzer)

    fut = obw.start_orderbook_request(bot, close_ms)
    assert fut is not None
    obw.register_pending_orderbook(bot, close_ms, fut)

    evt = obw.fetch_orderbook_with_retry(bot, close_ms=close_ms, timeout_sec=1.5)

    assert evt["is_valid"] is True
    assert evt["source"] == "live_sync"
    assert evt["snapshot_offset_ms"] == 180
    assert evt["orderbook_data"]["bid_depth_usd"] == 44_000.0
    assert len(analyzer.calls) == 1
    assert analyzer.calls[0]["window_id"] == f"C{close_ms}"
    assert close_ms not in bot._pending_ob_requests


def test_B3_pending_with_excessive_offset_triggers_fallback(async_loop_env):
    loop, thr = async_loop_env
    close_ms = int(time.time() * 1000)

    analyzer = _FakeAnalyzer(
        event_factory=lambda c_ms, _wid: _make_ob_event(c_ms + 1600, bid_depth_usd=77_777.0)
    )
    bot = _make_fake_bot(loop, thr, analyzer, emergency_mode=False)
    bot.last_valid_orderbook = _make_ob_event(close_ms - 5000, bid_depth_usd=11_111.0)
    bot.last_valid_orderbook_time = time.time() - 5.0

    fut = obw.start_orderbook_request(bot, close_ms)
    obw.register_pending_orderbook(bot, close_ms, fut)

    evt = obw.fetch_orderbook_with_retry(bot, close_ms=close_ms, timeout_sec=1.5)

    assert evt["is_valid"] is True
    assert evt["source"] == "cache_bg"
    assert evt["orderbook_data"]["bid_depth_usd"] == 11_111.0
    assert len(analyzer.calls) == 1


def test_B4_pending_error_none_or_timeout_falls_back_fail_closed_and_cancels(async_loop_env):
    loop, thr = async_loop_env
    close_ms = int(time.time() * 1000)

    # 1) Exceção no Future pendente
    bot_exc = _make_fake_bot(
        loop, thr, _FakeAnalyzer(raise_exc=RuntimeError("network down")), emergency_mode=False
    )
    fut_exc = obw.start_orderbook_request(bot_exc, close_ms)
    obw.register_pending_orderbook(bot_exc, close_ms, fut_exc)
    evt_exc = obw.fetch_orderbook_with_retry(bot_exc, close_ms=close_ms, timeout_sec=1.5)
    assert evt_exc["is_valid"] is False
    assert evt_exc["data_quality"]["data_source"] == "error"

    # 2) Future retorna None
    bot_none = _make_fake_bot(loop, thr, _FakeAnalyzer(return_none=True), emergency_mode=False)
    fut_none = obw.start_orderbook_request(bot_none, close_ms)
    obw.register_pending_orderbook(bot_none, close_ms, fut_none)
    evt_none = obw.fetch_orderbook_with_retry(bot_none, close_ms=close_ms, timeout_sec=1.5)
    assert evt_none["is_valid"] is False
    assert evt_none["data_quality"]["data_source"] == "error"

    # 3) Timeout no Future pendente -> cancela Future e retorna erro fail-closed
    bot_to = _make_fake_bot(
        loop, thr, _FakeAnalyzer(delay_sec=0.5), emergency_mode=False
    )
    fut_to = obw.start_orderbook_request(bot_to, close_ms, timeout_sec=1.5)
    # Simula prazo externo já quase estourado
    obw.register_pending_orderbook(
        bot_to, close_ms, fut_to, started_monotonic=time.monotonic() - 10.0
    )
    evt_to = obw.fetch_orderbook_with_retry(bot_to, close_ms=close_ms, timeout_sec=1.5)
    assert evt_to["is_valid"] is False
    assert evt_to["data_quality"]["data_source"] == "error"
    assert fut_to.cancelled() or fut_to.done()


def test_B5_pending_of_other_close_ms_is_not_consumed(async_loop_env):
    loop, thr = async_loop_env
    base = int(time.time() * 1000)
    c1 = base - 60_000
    c2 = base

    analyzer = _FakeAnalyzer(
        event_factory=lambda c_ms, _wid: _make_ob_event(c_ms + 100, bid_depth_usd=float(c_ms % 100000))
    )
    bot = _make_fake_bot(loop, thr, analyzer)

    fut1 = obw.start_orderbook_request(bot, c1)
    fut2 = obw.start_orderbook_request(bot, c2)
    obw.register_pending_orderbook(bot, c1, fut1)
    obw.register_pending_orderbook(bot, c2, fut2)

    evt1 = obw.fetch_orderbook_with_retry(bot, close_ms=c1, timeout_sec=1.5)
    assert evt1["is_valid"] is True
    assert evt1["source"] == "live_sync"
    assert c1 not in bot._pending_ob_requests
    assert c2 in bot._pending_ob_requests
    assert bot._pending_ob_requests[c2][0] is fut2

    # Consumir um terceiro close_ms sem pendente não toca em c2
    c3 = base + 1000
    evt3 = obw.fetch_orderbook_with_retry(bot, close_ms=c3, timeout_sec=1.5)
    assert evt3["is_valid"] is True
    assert c2 in bot._pending_ob_requests
    assert bot._pending_ob_requests[c2][0] is fut2

    fut2.result(timeout=2.0)


def test_B6_process_window_cancels_and_removes_when_submit_rejected(async_loop_env, monkeypatch):
    loop, thr = async_loop_env
    close_ms = int(time.time() * 1000)

    analyzer = _FakeAnalyzer(delay_sec=0.5)
    bot = _make_fake_bot(loop, thr, analyzer)
    bot.warming_up = False
    bot.window_end_ms = close_ms
    bot.window_data = [{"p": 65000.0, "q": 0.1, "T": close_ms - 10, "m": False}]
    bot.window_processor = SimpleNamespace(
        submit_window=lambda _b, _snap, _c: False,
        _queue=SimpleNamespace(qsize=lambda: 32),
    )

    created_futs: List[Any] = []
    cancel_calls: List[bool] = []
    cancel_pending_calls: List[Any] = []
    orig_start = obw.start_orderbook_request
    orig_cancel_pending = obw.cancel_pending_orderbook

    def _spy_start(b, c_ms, timeout_sec=None):
        fut = orig_start(b, c_ms, timeout_sec=timeout_sec)
        created_futs.append(fut)
        if fut is not None:
            orig_cancel = fut.cancel

            def _spy_cancel():
                # _chain_future também invoca fut.cancel() quando a Task conclui cancelada.
                res = orig_cancel()
                cancel_calls.append(res)
                return res

            fut.cancel = _spy_cancel  # type: ignore[method-assign]
        return fut

    def _spy_cancel_pending(b, c_ms):
        res = orig_cancel_pending(b, c_ms)
        cancel_pending_calls.append((c_ms, res))
        return res

    monkeypatch.setattr(obw, "start_orderbook_request", _spy_start)
    monkeypatch.setattr(obw, "cancel_pending_orderbook", _spy_cancel_pending)

    EnhancedMarketBot._process_window(bot)

    assert len(created_futs) == 1
    assert created_futs[0] is not None
    assert created_futs[0].cancelled() is True
    assert cancel_pending_calls == [(close_ms, True)]
    assert len(cancel_calls) >= 1
    assert close_ms not in bot._pending_ob_requests


def test_B7_process_window_calls_start_orderbook_before_submit_window(async_loop_env, monkeypatch):
    loop, thr = async_loop_env
    close_ms = int(time.time() * 1000)
    call_order: List[str] = []

    analyzer = _FakeAnalyzer(delay_sec=0.2)
    bot = _make_fake_bot(loop, thr, analyzer)
    bot.warming_up = False
    bot.window_end_ms = close_ms
    bot.window_data = [{"p": 65000.0, "q": 0.1, "T": close_ms - 10, "m": False}]

    orig_start = obw.start_orderbook_request

    def _spy_start(b, c_ms, timeout_sec=None):
        call_order.append("start_orderbook_request")
        return orig_start(b, c_ms, timeout_sec=timeout_sec)

    def _spy_submit(b, snap, c_ms):
        call_order.append("submit_window")
        return True

    monkeypatch.setattr(obw, "start_orderbook_request", _spy_start)
    bot.window_processor = SimpleNamespace(submit_window=_spy_submit)

    EnhancedMarketBot._process_window(bot)

    assert call_order == ["start_orderbook_request", "submit_window"]
    assert close_ms in bot._pending_ob_requests
    obw.cancel_all_pending_orderbooks(bot)


def test_B8_pending_registry_retains_only_last_5_windows_and_cancels_old():
    bot = SimpleNamespace(
        _pending_ob_requests={},
        _pending_ob_lock=threading.Lock(),
    )

    class _DummyFuture:
        def __init__(self, idx: int) -> None:
            self.idx = idx
            self.cancelled_called = False

        def cancel(self) -> bool:
            self.cancelled_called = True
            return True

    base_ms = 1_795_815_180_000
    futs = []
    for i in range(10):
        f = _DummyFuture(i)
        futs.append(f)
        obw.register_pending_orderbook(bot, base_ms + i * 60_000, f)

    assert len(bot._pending_ob_requests) == 5
    expected_kept = {base_ms + i * 60_000 for i in range(5, 10)}
    assert set(bot._pending_ob_requests.keys()) == expected_kept
    assert all(futs[i].cancelled_called for i in range(5))
    assert all(not futs[i].cancelled_called for i in range(5, 10))


def test_B9_should_stop_true_returns_none_and_schedules_nothing(async_loop_env):
    loop, thr = async_loop_env
    close_ms = int(time.time() * 1000)

    analyzer = _FakeAnalyzer()
    bot = _make_fake_bot(loop, thr, analyzer)
    bot.should_stop = True

    fut = obw.start_orderbook_request(bot, close_ms)

    assert fut is None
    time.sleep(0.05)
    assert len(analyzer.calls) == 0


@pytest.mark.parametrize("offset_ms", [-3000, -57000])
def test_B10_large_negative_offsets_go_to_fallback(async_loop_env, offset_ms):
    loop, thr = async_loop_env
    close_ms = int(time.time() * 1000)

    analyzer = _FakeAnalyzer(
        event_factory=lambda c_ms, _wid: _make_ob_event(c_ms + offset_ms, bid_depth_usd=88_000.0)
    )
    bot = _make_fake_bot(loop, thr, analyzer, emergency_mode=False)
    bot.last_valid_orderbook = _make_ob_event(close_ms - 5000, bid_depth_usd=12_345.0)
    bot.last_valid_orderbook_time = time.time() - 5.0

    evt = obw.fetch_orderbook_with_retry(bot, close_ms=close_ms, timeout_sec=1.5)

    assert evt["is_valid"] is True
    assert evt["source"] == "cache_bg"
    assert evt["source"] != "live_sync"
    assert evt["orderbook_data"]["bid_depth_usd"] == 12_345.0


def test_B11_negative_offset_minus_500_is_accepted_as_live_sync(async_loop_env):
    loop, thr = async_loop_env
    close_ms = int(time.time() * 1000)

    analyzer = _FakeAnalyzer(
        event_factory=lambda c_ms, _wid: _make_ob_event(c_ms - 500, bid_depth_usd=31_000.0)
    )
    bot = _make_fake_bot(loop, thr, analyzer, emergency_mode=False)

    evt = obw.fetch_orderbook_with_retry(bot, close_ms=close_ms, timeout_sec=1.5)

    assert evt["is_valid"] is True
    assert evt["source"] == "live_sync"
    assert evt["snapshot_offset_ms"] == -500


def test_B12_negative_offset_minus_501_triggers_fallback(async_loop_env):
    loop, thr = async_loop_env
    close_ms = int(time.time() * 1000)

    analyzer = _FakeAnalyzer(
        event_factory=lambda c_ms, _wid: _make_ob_event(c_ms - 501, bid_depth_usd=91_000.0)
    )
    bot = _make_fake_bot(loop, thr, analyzer, emergency_mode=False)
    bot.last_valid_orderbook = _make_ob_event(close_ms - 5000, bid_depth_usd=12_345.0)
    bot.last_valid_orderbook_time = time.time() - 5.0

    evt = obw.fetch_orderbook_with_retry(bot, close_ms=close_ms, timeout_sec=1.5)

    assert evt["is_valid"] is True
    assert evt["source"] == "cache_bg"
    assert evt["source"] != "live_sync"
    assert evt["orderbook_data"]["bid_depth_usd"] == 12_345.0


@pytest.mark.parametrize("offset_ms", [-50, 0])
def test_B13_small_negative_and_zero_offsets_are_live_sync(async_loop_env, offset_ms):
    loop, thr = async_loop_env
    close_ms = int(time.time() * 1000)

    analyzer = _FakeAnalyzer(
        event_factory=lambda c_ms, _wid: _make_ob_event(c_ms + offset_ms, bid_depth_usd=25_000.0)
    )
    bot = _make_fake_bot(loop, thr, analyzer, emergency_mode=False)

    evt = obw.fetch_orderbook_with_retry(bot, close_ms=close_ms, timeout_sec=1.5)

    assert evt["is_valid"] is True
    assert evt["source"] == "live_sync"
    assert evt["snapshot_offset_ms"] == offset_ms


def test_B14_positive_offset_1500_is_live_sync(async_loop_env):
    loop, thr = async_loop_env
    close_ms = int(time.time() * 1000)

    analyzer = _FakeAnalyzer(
        event_factory=lambda c_ms, _wid: _make_ob_event(c_ms + 1500, bid_depth_usd=26_000.0)
    )
    bot = _make_fake_bot(loop, thr, analyzer, emergency_mode=False)

    evt = obw.fetch_orderbook_with_retry(bot, close_ms=close_ms, timeout_sec=1.5)

    assert evt["is_valid"] is True
    assert evt["source"] == "live_sync"
    assert evt["snapshot_offset_ms"] == 1500


def test_B15_positive_offset_1501_triggers_fallback(async_loop_env):
    loop, thr = async_loop_env
    close_ms = int(time.time() * 1000)

    analyzer = _FakeAnalyzer(
        event_factory=lambda c_ms, _wid: _make_ob_event(c_ms + 1501, bid_depth_usd=92_000.0)
    )
    bot = _make_fake_bot(loop, thr, analyzer, emergency_mode=False)
    bot.last_valid_orderbook = _make_ob_event(close_ms - 5000, bid_depth_usd=12_345.0)
    bot.last_valid_orderbook_time = time.time() - 5.0

    evt = obw.fetch_orderbook_with_retry(bot, close_ms=close_ms, timeout_sec=1.5)

    assert evt["is_valid"] is True
    assert evt["source"] == "cache_bg"
    assert evt["source"] != "live_sync"
    assert evt["orderbook_data"]["bid_depth_usd"] == 12_345.0


def test_B16_negative_offset_rejection_does_not_overwrite_last_valid_cache(async_loop_env):
    loop, thr = async_loop_env
    close_ms = int(time.time() * 1000)

    sentinel_ob = _make_ob_event(close_ms - 5000, bid_depth_usd=12_345.0)
    sentinel_time = time.time() - 5.0

    analyzer = _FakeAnalyzer(
        event_factory=lambda c_ms, _wid: _make_ob_event(c_ms - 501, bid_depth_usd=99_999.0)
    )
    bot = _make_fake_bot(loop, thr, analyzer, emergency_mode=False)
    bot.last_valid_orderbook = sentinel_ob
    bot.last_valid_orderbook_time = sentinel_time

    evt = obw.fetch_orderbook_with_retry(bot, close_ms=close_ms, timeout_sec=1.5)

    assert evt["source"] == "cache_bg"
    assert bot.last_valid_orderbook is sentinel_ob
    assert bot.last_valid_orderbook["orderbook_data"]["bid_depth_usd"] == 12_345.0
    assert bot.last_valid_orderbook_time == sentinel_time


def test_B17_custom_tolerance_200ms_is_respected(async_loop_env, monkeypatch):
    loop, thr = async_loop_env
    close_ms = int(time.time() * 1000)
    monkeypatch.setattr(config, "ORDERBOOK_NEGATIVE_OFFSET_TOLERANCE_MS", 200, raising=False)

    bot_ok = _make_fake_bot(
        loop,
        thr,
        _FakeAnalyzer(event_factory=lambda c_ms, _wid: _make_ob_event(c_ms - 200, bid_depth_usd=28_000.0)),
        emergency_mode=False,
    )
    evt_ok = obw.fetch_orderbook_with_retry(bot_ok, close_ms=close_ms, timeout_sec=1.5)
    assert evt_ok["source"] == "live_sync"
    assert evt_ok["snapshot_offset_ms"] == -200

    bot_rej = _make_fake_bot(
        loop,
        thr,
        _FakeAnalyzer(event_factory=lambda c_ms, _wid: _make_ob_event(c_ms - 201, bid_depth_usd=93_000.0)),
        emergency_mode=False,
    )
    bot_rej.last_valid_orderbook = _make_ob_event(close_ms - 5000, bid_depth_usd=12_345.0)
    bot_rej.last_valid_orderbook_time = time.time() - 5.0
    evt_rej = obw.fetch_orderbook_with_retry(bot_rej, close_ms=close_ms, timeout_sec=1.5)
    assert evt_rej["source"] == "cache_bg"
    assert evt_rej["source"] != "live_sync"


@pytest.mark.parametrize(
    "invalid_tol",
    ["abc", None, True, False, -10, float("nan"), float("inf")],
)
def test_B18_invalid_tolerance_falls_back_to_500ms(async_loop_env, monkeypatch, invalid_tol):
    loop, thr = async_loop_env
    close_ms = int(time.time() * 1000)
    monkeypatch.setattr(config, "ORDERBOOK_NEGATIVE_OFFSET_TOLERANCE_MS", invalid_tol, raising=False)

    bot_ok = _make_fake_bot(
        loop,
        thr,
        _FakeAnalyzer(event_factory=lambda c_ms, _wid: _make_ob_event(c_ms - 500, bid_depth_usd=29_000.0)),
        emergency_mode=False,
    )
    evt_ok = obw.fetch_orderbook_with_retry(bot_ok, close_ms=close_ms, timeout_sec=1.5)
    assert evt_ok["source"] == "live_sync"
    assert evt_ok["snapshot_offset_ms"] == -500

    bot_rej = _make_fake_bot(
        loop,
        thr,
        _FakeAnalyzer(event_factory=lambda c_ms, _wid: _make_ob_event(c_ms - 501, bid_depth_usd=94_000.0)),
        emergency_mode=False,
    )
    bot_rej.last_valid_orderbook = _make_ob_event(close_ms - 5000, bid_depth_usd=12_345.0)
    bot_rej.last_valid_orderbook_time = time.time() - 5.0
    evt_rej = obw.fetch_orderbook_with_retry(bot_rej, close_ms=close_ms, timeout_sec=1.5)
    assert evt_rej["source"] == "cache_bg"
    assert evt_rej["source"] != "live_sync"

