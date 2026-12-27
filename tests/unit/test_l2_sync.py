# tests/unit/test_l2_sync.py
"""Testes unitários para Order Book L2 contínuo e máquina de estados Binance Futures."""

import pytest

from orderbook_core.orderbook import OrderBook
from orderbook_core.l2_sync import (
    OrderBookSyncManager,
    SyncState,
    parse_futures_depth_event,
)


def _snap(last_update_id: int = 100, bids=None, asks=None):
    return {
        "lastUpdateId": last_update_id,
        "E": 1700000000000,
        "bids": bids or [["50000.0", "2.0"], ["49999.0", "1.5"], ["49998.0", "3.0"]],
        "asks": asks or [["50001.0", "1.0"], ["50002.0", "2.5"], ["50003.0", "4.0"]],
    }


def _delta(U: int, u: int, pu: int, bids=None, asks=None, symbol: str = "BTCUSDT", e_time: int = 1700000000100):
    return {
        "e": "depthUpdate",
        "E": e_time,
        "T": e_time,
        "s": symbol,
        "U": U,
        "u": u,
        "pu": pu,
        "b": bids if bids is not None else [],
        "a": asks if asks is not None else [],
    }


def test_parse_futures_depth_event_valid_and_combined():
    raw = {"stream": "btcusdt@depth@100ms", "data": _delta(10, 12, 9, bids=[["50000", "1.5"]])}
    ev = parse_futures_depth_event(raw, expected_symbol="BTCUSDT")
    assert ev is not None
    assert ev.first_update_id == 10
    assert ev.final_update_id == 12
    assert ev.prev_final_update_id == 9
    assert ev.bids == [(50000.0, 1.5)]


def test_parse_futures_depth_event_rejects_invalid():
    assert parse_futures_depth_event(None) is None
    assert parse_futures_depth_event({"U": 10, "u": 5, "b": [], "a": []}) is None
    assert parse_futures_depth_event(_delta(10, 12, 9, symbol="ETHUSDT"), expected_symbol="BTCUSDT") is None
    assert parse_futures_depth_event(_delta(10, 12, 9, bids=[["-1", "1"]])) is None
    assert parse_futures_depth_event(_delta(10, 12, 9, bids=[["nan", "1"]])) is None


def test_snapshot_and_buffered_deltas_sync():
    ob = OrderBook(symbol="BTCUSDT")
    mgr = OrderBookSyncManager(ob)
    mgr.start_buffering()
    assert mgr.state == SyncState.BUFFERING
    assert not mgr.can_compute_metrics

    # Evento antigo (u < 100) deve ser descartado
    assert mgr.on_depth_update(_delta(90, 99, 89, bids=[["50000.0", "9.9"]]))
    # Evento bridge (U <= 100 <= u)
    assert mgr.on_depth_update(_delta(98, 102, 97, bids=[["50000.0", "2.5"]]))
    # Evento sequencial válido (pu == 102)
    assert mgr.on_depth_update(_delta(103, 105, 102, asks=[["50001.0", "0.0"], ["50001.5", "0.8"]]))

    assert mgr.apply_snapshot(_snap(100)) is True
    assert mgr.state == SyncState.SYNCHRONIZED
    assert mgr.is_synchronized is True
    assert mgr.can_compute_metrics is True
    assert ob.get_best_bid() == pytest.approx(50000.0)
    assert ob.get_volume_at_price(50000.0, "bid") == pytest.approx(2.5)
    assert ob.get_volume_at_price(50001.0, "ask") == pytest.approx(0.0)
    assert ob.get_best_ask() == pytest.approx(50001.5)

    health = mgr.get_health()
    assert health.dropped_stale_events == 1
    assert health.applied_events == 2
    assert health.gap_count == 0


def test_snapshot_without_buffer_waits_for_bridge():
    ob = OrderBook(symbol="BTCUSDT")
    mgr = OrderBookSyncManager(ob)
    assert mgr.apply_snapshot(_snap(100)) is True
    assert mgr.state == SyncState.SYNCING
    assert not mgr.can_compute_metrics

    # Evento bridge conecta o snapshot
    assert mgr.on_depth_update(_delta(99, 101, 98, bids=[["50000.0", "3.0"]])) is True
    assert mgr.state == SyncState.SYNCHRONIZED
    assert mgr.can_compute_metrics is True
    assert ob.get_volume_at_price(50000.0, "bid") == pytest.approx(3.0)


def test_gap_detection_triggers_resync_and_blocks_metrics():
    ob = OrderBook(symbol="BTCUSDT")
    reasons = []
    mgr = OrderBookSyncManager(ob, on_resync_required=reasons.append)
    mgr.apply_snapshot(_snap(100))
    mgr.on_depth_update(_delta(100, 105, 99))
    assert mgr.state == SyncState.SYNCHRONIZED

    # GAP: pu=104 != last_u=105
    assert mgr.on_depth_update(_delta(106, 110, 104)) is False
    assert mgr.state == SyncState.RESYNCING
    assert mgr.needs_resync is True
    assert mgr.can_compute_metrics is False
    assert mgr.get_health().gap_count == 1
    assert len(reasons) == 1
    assert "pu_mismatch" in reasons[0]

    # Reconstrói após novo snapshot
    mgr.on_depth_update(_delta(198, 202, 197, bids=[["50000.0", "4.0"]]))
    assert mgr.apply_snapshot(_snap(200)) is True
    assert mgr.state == SyncState.SYNCHRONIZED
    assert mgr.can_compute_metrics is True


def test_duplicate_and_stale_updates_are_ignored():
    ob = OrderBook(symbol="BTCUSDT")
    mgr = OrderBookSyncManager(ob)
    mgr.apply_snapshot(_snap(100))
    mgr.on_depth_update(_delta(100, 105, 99, bids=[["50000.0", "2.0"]]))

    # Duplicado e atrasado
    assert mgr.on_depth_update(_delta(100, 105, 99, bids=[["50000.0", "99.0"]])) is False
    assert mgr.on_depth_update(_delta(95, 104, 94, bids=[["50000.0", "88.0"]])) is False
    assert ob.get_volume_at_price(50000.0, "bid") == pytest.approx(2.0)
    assert mgr.get_health().dropped_stale_events == 2


def test_disconnect_and_reconnect_invalidate_and_recover():
    ob = OrderBook(symbol="BTCUSDT")
    mgr = OrderBookSyncManager(ob)
    mgr.apply_snapshot(_snap(100))
    mgr.on_depth_update(_delta(100, 105, 99))
    assert mgr.is_synchronized

    mgr.on_disconnect("network_reset")
    assert mgr.state == SyncState.DISCONNECTED
    assert not mgr.is_synchronized
    assert not mgr.can_compute_metrics

    mgr.on_reconnect()
    assert mgr.state == SyncState.BUFFERING
    mgr.on_depth_update(_delta(299, 305, 298))
    assert mgr.apply_snapshot(_snap(300)) is True
    assert mgr.is_synchronized
    assert mgr.get_health().reconnect_count == 1
