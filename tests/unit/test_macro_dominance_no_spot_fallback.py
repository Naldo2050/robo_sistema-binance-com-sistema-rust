# -*- coding: utf-8 -*-
"""Testes offline E14.3: dominância sem fallback Spot e TypeError em regime_detector."""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock

import pytest

from fetchers.macro_data_provider import MacroDataProvider
from market_analysis.regime_detector import EnhancedRegimeDetector


class _FakeResponse:
    def __init__(self, status: int, payload=None, json_exc=None):
        self.status = status
        self._payload = payload
        self._json_exc = json_exc

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def json(self):
        if self._json_exc is not None:
            raise self._json_exc
        return self._payload


class _FakeSession:
    def __init__(self, handler):
        self._handler = handler
        self.urls: list[str] = []

    def get(self, url, timeout=None):
        self.urls.append(url)
        return self._handler(url, timeout)


@pytest.fixture
def provider():
    MacroDataProvider.reset_instance()
    p = MacroDataProvider()
    yield p
    MacroDataProvider.reset_instance()


def test_single_coingecko_call_for_btc_and_eth_without_binance_spot(provider, monkeypatch):
    def handler(url, timeout):
        assert "api.binance.com" not in url
        return _FakeResponse(
            200,
            {"data": {"market_cap_percentage": {"btc": 54.2, "eth": 16.8}}},
        )

    fake_session = _FakeSession(handler)
    monkeypatch.setattr(provider, "_get_session", AsyncMock(return_value=fake_session))
    monkeypatch.setattr(provider, "_wait_for_rate_limit", AsyncMock())

    async def _run():
        return await asyncio.gather(
            provider.calculate_btc_dominance(),
            provider.calculate_eth_dominance(),
        )

    btc, eth = asyncio.run(_run())
    assert btc == pytest.approx(54.2)
    assert eth == pytest.approx(16.8)
    assert fake_session.urls == ["https://api.coingecko.com/api/v3/global"]
    assert provider._last_dominance_error == {}


@pytest.mark.parametrize(
    "handler_factory",
    [
        lambda: (lambda url, timeout: _FakeResponse(500)),
        lambda: (lambda url, timeout: _FakeResponse(200, {"data": {}})),
        lambda: (
            lambda url, timeout: _FakeResponse(
                200, {"data": {"market_cap_percentage": {"btc": 0, "eth": "bad"}}}
            )
        ),
        lambda: (
            lambda url, timeout: _FakeResponse(
                200, {"data": {"market_cap_percentage": {"btc": float("nan"), "eth": None}}}
            )
        ),
        lambda: (lambda url, timeout: (_ for _ in ()).throw(asyncio.TimeoutError())),
    ],
)
def test_failures_return_none_record_reason_and_do_not_cache(
    provider, monkeypatch, handler_factory
):
    fake_session = _FakeSession(handler_factory())
    monkeypatch.setattr(provider, "_get_session", AsyncMock(return_value=fake_session))
    monkeypatch.setattr(provider, "_wait_for_rate_limit", AsyncMock())

    async def _run():
        return await asyncio.gather(
            provider.calculate_btc_dominance(),
            provider.calculate_eth_dominance(),
        )

    btc, eth = asyncio.run(_run())
    assert btc is None
    assert eth is None
    assert all("api.binance.com" not in u for u in fake_session.urls)
    assert provider._get_cached_thread_safe("btc_dominance") is None
    assert provider._get_cached_thread_safe("eth_dominance") is None
    assert "btc_dominance" in provider._last_dominance_error
    assert "eth_dominance" in provider._last_dominance_error


@pytest.mark.xfail(strict=True, raises=TypeError, reason="E16: corrigir reativa RegimeBasedRules")
def test_detect_regime_handles_none_dominance_without_type_error():
    detector = EnhancedRegimeDetector()
    macro_data = {
        "vix": 18.0,
        "fear_greed_index": 50.0,
        "treasury_10y": None,
        "treasury_2y": None,
        "btc_dominance": None,
        "eth_dominance": None,
        "usdt_dominance": None,
    }
    analysis = detector.detect_regime(macro_data, {}, {})
    assert analysis.signals_summary["btc_dominance"] == "N/A"
    assert analysis.signals_summary["usdt_dominance"] == "N/A"
    assert detector._analyze_dominance(macro_data) == 0.0


def test_detect_regime_with_valid_dominance_values():
    detector = EnhancedRegimeDetector()
    fear = detector._analyze_dominance(
        {"btc_dominance": 60.0, "usdt_dominance": 8.0, "eth_dominance": 15.0}
    )
    assert fear == pytest.approx(0.7)

    risk_on = detector._analyze_dominance(
        {"btc_dominance": 45.0, "usdt_dominance": 5.0, "eth_dominance": 20.0}
    )
    assert risk_on == pytest.approx(-0.3)
