"""Testes offline da captura de orderbook/derivativos em engineering_wrapper.py."""

from __future__ import annotations

from unittest.mock import patch

import pytest

from fetchers.context_collector import ContextCollector
from orderbook_analyzer.core import OrderBookAnalyzer
from scripts.diagnostics.engineering_wrapper import SameLoopObserver, install_hooks


class _FakeResp:
    def __init__(self, payload):
        self._payload = payload

    def raise_for_status(self):
        return None

    async def json(self):
        return self._payload

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _FakeSession:
    def __init__(self, responses):
        self._responses = responses
        self.calls = 0

    def get(self, url, *args, **kwargs):
        self.calls += 1
        params = kwargs.get("params") or {}
        key = (url, params.get("symbol"))
        return _FakeResp(self._responses[key])


def test_orderbook_raw_capture_preserves_return_value(tm):
    now_ms = tm.now_ms()
    raw_snap = {
        "lastUpdateId": 12345,
        "E": now_ms,
        "T": now_ms - 10,
        "bids": [["49418.9", "1.5"], ["49418.0", "2.0"]],
        "asks": [["49419.0", "0.8"], ["49420.0", "3.0"]],
    }
    ob = OrderBookAnalyzer(symbol="BTCUSDT", time_manager=tm)
    expected = ob._validate_snapshot(raw_snap)

    obs = SameLoopObserver()
    uninstall = install_hooks(obs)
    try:
        with obs.lock:
            obs._active_ob_close_ms = 1798299060000
        actual = ob._validate_snapshot(raw_snap)
    finally:
        uninstall()

    assert actual == expected
    assert len(obs.raw_orderbook_snapshots) == 1
    rec = obs.raw_orderbook_snapshots[0]
    assert rec["close_ms"] == 1798299060000
    assert rec["symbol"] == "BTCUSDT"
    assert rec["lastUpdateId"] == 12345
    assert rec["bids"] == raw_snap["bids"]
    assert rec["asks"] == raw_snap["asks"]
    assert obs.build_raw_capture_summary()["errors_count"] == 0


@pytest.mark.asyncio
async def test_derivatives_raw_capture_preserves_return_and_no_extra_requests():
    cc = ContextCollector.__new__(ContextCollector)
    cc.derivatives_symbols = ["BTCUSDT"]
    cc.funding_api_url = "https://fapi.binance.com/fapi/v1/fundingRate"
    cc.open_interest_api_url = "https://fapi.binance.com/fapi/v1/openInterest"
    cc.long_short_ratio_api_url = "https://fapi.binance.com/futures/data/globalLongShortAccountRatio"
    cc.mark_price_api_url = "https://fapi.binance.com/fapi/v1/premiumIndex"
    cc.update_interval = 300

    responses = {
        (cc.funding_api_url, "BTCUSDT"): [{"fundingRate": "0.000089", "fundingTime": 1798299000000}],
        (cc.open_interest_api_url, "BTCUSDT"): {"openInterest": "117020.143"},
        (cc.long_short_ratio_api_url, "BTCUSDT"): [{"longShortRatio": "1.4343"}],
    }

    async def _no_liq(*args, **kwargs):
        return []

    async def _fixed_price(*args, **kwargs):
        return 49400.0

    cc._fetch_liquidations_data = _no_liq
    cc._fetch_symbol_price = _fixed_price

    sess_no_hook = _FakeSession(responses)
    expected = await cc._fetch_derivatives_data(sess_no_hook)
    calls_without = sess_no_hook.calls

    obs = SameLoopObserver()
    uninstall = install_hooks(obs)
    try:
        sess_with_hook = _FakeSession(responses)
        actual = await cc._fetch_derivatives_data(sess_with_hook)
    finally:
        uninstall()

    assert actual == expected
    assert sess_with_hook.calls == calls_without
    assert len(obs.raw_derivatives_fetches) == 1
    cap = obs.raw_derivatives_fetches[0]
    assert cap["raw_responses"]["BTCUSDT"]["funding_rate"]["payload"] == responses[(cc.funding_api_url, "BTCUSDT")]
    assert cap["raw_responses"]["BTCUSDT"]["open_interest"]["payload"] == responses[(cc.open_interest_api_url, "BTCUSDT")]
    assert cap["raw_responses"]["BTCUSDT"]["long_short_ratio"]["payload"] == responses[(cc.long_short_ratio_api_url, "BTCUSDT")]
    assert obs.build_raw_capture_summary()["errors_count"] == 0


def test_capture_failure_does_not_affect_robot_and_is_recorded(tm):
    raw_snap = {
        "lastUpdateId": 99,
        "bids": [["100.0", "1.0"]],
        "asks": [["101.0", "1.0"]],
    }
    ob = OrderBookAnalyzer(symbol="BTCUSDT", time_manager=tm)
    expected = ob._validate_snapshot(raw_snap)

    obs = SameLoopObserver()
    uninstall = install_hooks(obs)
    try:
        with patch.object(obs, "raw_orderbook_snapshots", new=None):
            actual = ob._validate_snapshot(raw_snap)
    finally:
        uninstall()

    assert actual == expected
    summary = obs.build_raw_capture_summary()
    assert summary["errors_count"] == 1
    assert summary["status"] == "OK_WITH_ERRORS"
    assert summary["error_samples"]
