# tests/unit/test_orderbook_worker_cache.py
# -*- coding: utf-8 -*-
"""Testes unitários do cache em segundo plano em refresh_orderbook_async (R4)."""
from __future__ import annotations

import copy
import math
import threading
import time
from types import SimpleNamespace

import pytest

import config
from market_orchestrator.orderbook import orderbook_wrapper as obw


@pytest.fixture(autouse=True)
def _default_neg_tolerance(monkeypatch):
    monkeypatch.setattr(config, "ORDERBOOK_NEGATIVE_OFFSET_TOLERANCE_MS", 500, raising=False)


class _HB:
    def __init__(self) -> None:
        self.calls = []

    def heartbeat(self, name: str) -> None:
        self.calls.append(name)


def _make_bot():
    obj_a = {"timestamps": {"exchange_ms": 1}, "marca": "A"}
    h_time = time.time() - 50.0
    return SimpleNamespace(
        _orderbook_background_refresh=True,
        _last_async_ob_refresh=0.0,
        _orderbook_bg_min_interval=0.0,
        _orderbook_refresh_thread=None,
        _orderbook_refresh_lock=threading.Lock(),
        last_valid_orderbook=obj_a,
        last_valid_orderbook_time=h_time,
        orderbook_fetch_failures=3,
        window_count=1,
        should_stop=False,
        is_cleaning_up=False,
        health_monitor=_HB(),
    )


def _run_refresh(bot, monkeypatch, fake):
    monkeypatch.setattr(obw, "run_orderbook_analyze", fake)
    obw.refresh_orderbook_async(bot, 1_000_000)
    thr = bot._orderbook_refresh_thread
    assert thr is not None
    thr.join(timeout=5)
    assert not thr.is_alive()
    return thr


def _make_delta_fake(delta_ms: int, produced_list: list, *, is_valid: bool = True):
    def fake(bot, close_ms, timeout_sec=None):
        x_ms = int(time.time() * 1000) + delta_ms
        evt = {
            "is_valid": is_valid,
            "schema_version": "2.1.0",
            "timestamps": {"exchange_ms": x_ms},
            "orderbook_data": {"bid_depth_usd": 111.0},
        }
        produced_list.append(evt)
        return evt

    return fake


def test_T1_fresh_snapshot_updates_cache_deepcopy_and_heartbeat(monkeypatch):
    bot = _make_bot()
    h_time = bot.last_valid_orderbook_time
    produced = []
    _run_refresh(bot, monkeypatch, _make_delta_fake(10, produced, is_valid=True))

    evt = produced[0]
    assert bot.last_valid_orderbook == evt
    assert bot.last_valid_orderbook is not evt
    assert bot.last_valid_orderbook_time > h_time
    assert bot.orderbook_fetch_failures == 0
    assert bot.health_monitor.calls == ["orderbook"]


def test_T2_stale_snapshot_keeps_previous_cache_and_skips_heartbeat(monkeypatch):
    bot = _make_bot()
    obj_a = bot.last_valid_orderbook
    h_time = bot.last_valid_orderbook_time
    produced = []
    _run_refresh(bot, monkeypatch, _make_delta_fake(-5001, produced, is_valid=True))

    assert bot.last_valid_orderbook is obj_a
    assert bot.last_valid_orderbook_time == h_time
    assert bot.orderbook_fetch_failures == 3
    assert bot.health_monitor.calls == []


def test_T3_snapshot_without_timestamps_keeps_previous_cache(monkeypatch):
    bot = _make_bot()
    obj_a = bot.last_valid_orderbook
    h_time = bot.last_valid_orderbook_time

    def fake(bot, close_ms, timeout_sec=None):
        return {
            "is_valid": True,
            "schema_version": "2.1.0",
            "orderbook_data": {"bid_depth_usd": 111.0},
        }

    _run_refresh(bot, monkeypatch, fake)

    assert bot.last_valid_orderbook is obj_a
    assert bot.last_valid_orderbook_time == h_time
    assert bot.orderbook_fetch_failures == 3
    assert bot.health_monitor.calls == []


def test_T4_invalid_snapshot_with_fresh_exchange_ms_is_not_stored(monkeypatch):
    bot = _make_bot()
    obj_a = bot.last_valid_orderbook
    h_time = bot.last_valid_orderbook_time
    produced = []
    _run_refresh(bot, monkeypatch, _make_delta_fake(10, produced, is_valid=False))

    assert bot.last_valid_orderbook is obj_a
    assert bot.last_valid_orderbook_time == h_time
    assert bot.orderbook_fetch_failures == 3
    assert bot.health_monitor.calls == []


def test_T5_none_result_does_not_overwrite_cache_and_finishes_thread(monkeypatch):
    bot = _make_bot()
    obj_a = bot.last_valid_orderbook
    h_time = bot.last_valid_orderbook_time

    def fake(bot, close_ms, timeout_sec=None):
        return None

    _run_refresh(bot, monkeypatch, fake)

    assert bot.last_valid_orderbook is obj_a
    assert bot.last_valid_orderbook_time == h_time
    assert bot.orderbook_fetch_failures == 3
    assert bot.health_monitor.calls == []


def test_T6_exception_in_analyze_keeps_cache_and_does_not_leak(monkeypatch):
    bot = _make_bot()
    obj_a = bot.last_valid_orderbook
    h_time = bot.last_valid_orderbook_time

    def fake(bot, close_ms, timeout_sec=None):
        raise RuntimeError("falha simulada")

    _run_refresh(bot, monkeypatch, fake)

    assert bot.last_valid_orderbook is obj_a
    assert bot.last_valid_orderbook_time == h_time
    assert bot.orderbook_fetch_failures == 3
    assert bot.health_monitor.calls == []


def test_T7_after_stale_discard_next_refresh_starts_new_thread_and_updates_cache(monkeypatch):
    bot = _make_bot()
    h_time = bot.last_valid_orderbook_time
    stale_produced = []
    thr1 = _run_refresh(bot, monkeypatch, _make_delta_fake(-5001, stale_produced, is_valid=True))

    bot._last_async_ob_refresh = 0.0
    fresh_produced = []
    thr2 = _run_refresh(bot, monkeypatch, _make_delta_fake(10, fresh_produced, is_valid=True))

    assert thr2 is not thr1
    assert bot.last_valid_orderbook == fresh_produced[0]
    assert bot.last_valid_orderbook is not fresh_produced[0]
    assert bot.last_valid_orderbook_time > h_time
    assert bot.orderbook_fetch_failures == 0
    assert "orderbook" in bot.health_monitor.calls


def test_H1_boundary_equal_to_started_minus_tolerance_is_accepted():
    fn = getattr(obw, "_should_store_background_snapshot")
    started_ms = 1_700_000_000_000
    evt = {"is_valid": True, "timestamps": {"exchange_ms": started_ms - 500}}
    assert fn(evt, started_ms, 500) == (True, "ok")


def test_H2_one_ms_below_boundary_is_rejected():
    fn = getattr(obw, "_should_store_background_snapshot")
    started_ms = 1_700_000_000_000
    evt = {"is_valid": True, "timestamps": {"exchange_ms": started_ms - 501}}
    assert fn(evt, started_ms, 500) == (False, "snapshot_anterior_ao_inicio")


def test_H3_exact_started_and_future_exchange_ms_are_accepted():
    fn = getattr(obw, "_should_store_background_snapshot")
    started_ms = 1_700_000_000_000
    assert fn({"timestamps": {"exchange_ms": started_ms}}, started_ms, 500) == (True, "ok")
    assert fn(
        {"timestamps": {"exchange_ms": started_ms + 999_999}}, started_ms, 500
    ) == (True, "ok")


def test_H4_missing_timestamps_or_non_dict_inputs_return_exchange_ms_ausente():
    fn = getattr(obw, "_should_store_background_snapshot")
    started_ms = 1_700_000_000_000
    cases = [
        {"timestamps": {}},
        {},
        {"timestamps": None},
        {"timestamps": "nao_dict"},
        {"timestamps": []},
        "nao_dict",
        [],
        None,
    ]
    for case in cases:
        assert fn(case, started_ms, 500) == (False, "exchange_ms_ausente")


def test_H5_invalid_exchange_ms_values_return_exchange_ms_ausente():
    fn = getattr(obw, "_should_store_background_snapshot")
    started_ms = 1_700_000_000_000
    bad_values = [True, False, "123", float("nan"), float("inf"), 0, -5]
    for val in bad_values:
        evt = {"timestamps": {"exchange_ms": val}}
        assert fn(evt, started_ms, 500) == (False, "exchange_ms_ausente")


def test_H6_helper_does_not_mutate_evt():
    fn = getattr(obw, "_should_store_background_snapshot")
    started_ms = 1_700_000_000_000
    evt_ok = {
        "is_valid": True,
        "timestamps": {"exchange_ms": started_ms},
        "orderbook_data": {"bid_depth_usd": 111.0},
    }
    evt_bad = {
        "is_valid": True,
        "timestamps": {"exchange_ms": started_ms - 501},
        "orderbook_data": {"bid_depth_usd": 111.0},
    }
    snap_ok = copy.deepcopy(evt_ok)
    snap_bad = copy.deepcopy(evt_bad)
    assert fn(evt_ok, started_ms, 500) == (True, "ok")
    assert fn(evt_bad, started_ms, 500) == (False, "snapshot_anterior_ao_inicio")
    assert evt_ok == snap_ok
    assert evt_bad == snap_bad
