from unittest.mock import Mock

import pytest

from orderbook_analyzer import OrderBookAnalyzer, core
from tests.conftest import make_valid_snapshot


def test_python_microstructure_without_extension(monkeypatch, tm):
    monkeypatch.setattr(core, "_rust_microstructure", None)
    analyzer = OrderBookAnalyzer(symbol="BTCUSDT", time_manager=tm)

    assert analyzer._microstructure_metrics([(99.0, 2.0)], [(101.0, 3.0)]) == {
        "mid": 100.0,
        "spread_bps": 200.0,
        "vwap_bid_topn": 99.0,
        "vwap_ask_topn": 101.0,
        "bid_avg_distance_bps_topn": 0.0,
        "ask_avg_distance_bps_topn": 0.0,
    }


@pytest.mark.parametrize("top_n", [0, 1, 5, 25, 1000])
def test_rust_microstructure_matches_python(monkeypatch, tm, top_n):
    native = pytest.importorskip("robo_sistema_binance_native")
    analyzer = OrderBookAnalyzer(symbol="BTCUSDT", time_manager=tm)
    bids = [(60_000.0 - i * 0.1, (i % 7 + 1) / 300) for i in range(500)]
    asks = [(60_000.1 + i * 0.2, (i % 5 + 1) / 250) for i in range(125)]
    bids[3] = (bids[3][0], 0.0)

    monkeypatch.setattr(core, "_rust_microstructure", None)
    expected = analyzer._microstructure_metrics(bids, asks, top_n=top_n)
    monkeypatch.setattr(core, "_rust_microstructure", native.orderbook_microstructure)
    monkeypatch.setattr(analyzer, "_python_microstructure_side", Mock(side_effect=AssertionError))

    assert analyzer._microstructure_metrics(bids, asks, top_n=top_n) == expected


def test_rust_microstructure_falls_back_for_legacy_level_types(monkeypatch, tm):
    native = pytest.importorskip("robo_sistema_binance_native")
    analyzer = OrderBookAnalyzer(symbol="BTCUSDT", time_manager=tm)
    bids = [(99, 2), (98, 3)]
    asks = [(101, 3), (102, 5)]

    monkeypatch.setattr(core, "_rust_microstructure", None)
    expected = analyzer._microstructure_metrics(bids, asks)
    monkeypatch.setattr(core, "_rust_microstructure", native.orderbook_microstructure)

    assert analyzer._microstructure_metrics(bids, asks) == expected


@pytest.mark.asyncio
async def test_analyze_includes_native_microstructure(monkeypatch, tm):
    native = pytest.importorskip("robo_sistema_binance_native")
    assert core._rust_microstructure is native.orderbook_microstructure
    rust_metrics = Mock(wraps=native.orderbook_microstructure)
    monkeypatch.setattr(core, "_rust_microstructure", rust_metrics)
    analyzer = OrderBookAnalyzer(symbol="BTCUSDT", time_manager=tm)
    monkeypatch.setattr(analyzer, "_python_microstructure_side", Mock(side_effect=AssertionError))
    timestamp = tm.now_ms()

    event = await analyzer.analyze(
        current_snapshot=make_valid_snapshot(timestamp), event_epoch_ms=timestamp
    )

    assert event["is_valid"]
    assert event["advanced_metrics"]["microstructure"]["vwap_bid_topn"] > 0
    assert event["advanced_metrics"]["microstructure"]["vwap_ask_topn"] > 0
    rust_metrics.assert_called_once()
