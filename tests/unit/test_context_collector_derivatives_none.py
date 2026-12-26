"""Testes unitários offline para tratamento fail-closed (None vs 0.0) em _fetch_derivatives_data."""

from __future__ import annotations

import pytest

from fetchers.context_collector import ContextCollector
from paper_trading.cost_model import CostModel, DEFAULT_PAPER_COST_CONFIG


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
    def __init__(self, mapping):
        self._mapping = mapping

    def get(self, url, *args, **kwargs):
        return _FakeResp(self._mapping[url])


def _make_collector(price_value):
    cc = ContextCollector.__new__(ContextCollector)
    cc.derivatives_symbols = ["BTCUSDT"]
    cc.funding_api_url = "https://fapi.binance.com/fapi/v1/fundingRate"
    cc.open_interest_api_url = "https://fapi.binance.com/fapi/v1/openInterest"
    cc.long_short_ratio_api_url = "https://fapi.binance.com/futures/data/globalLongShortAccountRatio"
    cc.update_interval = 300

    async def _no_liq(*args, **kwargs):
        return []

    async def _price(*args, **kwargs):
        return price_value

    cc._fetch_liquidations_data = _no_liq
    cc._fetch_symbol_price = _price
    return cc


@pytest.mark.asyncio
async def test_missing_or_invalid_derivatives_return_none():
    cc = _make_collector(50000.0)
    sess = _FakeSession(
        {
            cc.funding_api_url: [],
            cc.open_interest_api_url: {},
            cc.long_short_ratio_api_url: [{"longShortRatio": "NaN"}],
        }
    )
    res = await cc._fetch_derivatives_data(sess)
    btc = res["BTCUSDT"]
    assert btc["funding_rate_percent"] is None
    assert btc["open_interest"] is None
    assert btc["open_interest_usd"] is None
    assert btc["long_short_ratio"] is None
    assert btc["longs_usd"] is None
    assert btc["shorts_usd"] is None


@pytest.mark.asyncio
async def test_real_zero_from_api_stays_zero():
    cc = _make_collector(50000.0)
    sess = _FakeSession(
        {
            cc.funding_api_url: [{"fundingRate": "0.0"}],
            cc.open_interest_api_url: {"openInterest": "0.0"},
            cc.long_short_ratio_api_url: [{"longShortRatio": "0.0"}],
        }
    )
    res = await cc._fetch_derivatives_data(sess)
    btc = res["BTCUSDT"]
    assert btc["funding_rate_percent"] == 0.0
    assert btc["open_interest"] == 0.0
    assert btc["open_interest_usd"] == 0.0
    assert btc["long_short_ratio"] == 0.0
    assert btc["longs_usd"] == 0.0
    assert btc["shorts_usd"] == 0.0


@pytest.mark.asyncio
async def test_missing_price_sets_usd_fields_to_none_not_btc():
    cc = _make_collector(None)
    sess = _FakeSession(
        {
            cc.funding_api_url: [{"fundingRate": "0.0001"}],
            cc.open_interest_api_url: {"openInterest": "123.45"},
            cc.long_short_ratio_api_url: [{"longShortRatio": "1.5"}],
        }
    )
    res = await cc._fetch_derivatives_data(sess)
    btc = res["BTCUSDT"]
    assert btc["funding_rate_percent"] == 0.01
    assert btc["open_interest"] == 123.45
    assert btc["long_short_ratio"] == 1.5
    assert btc["open_interest_usd"] is None
    assert btc["longs_usd"] is None
    assert btc["shorts_usd"] is None


def test_paper_cost_model_does_not_treat_none_funding_as_zero():
    cm = CostModel(DEFAULT_PAPER_COST_CONFIG)
    # Cruza 00:00 UTC (1767225600000)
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
    assert bd.costs_complete is False
    assert bd.net_pnl_usdt is None
