# -*- coding: utf-8 -*-
"""Testes offline para ClockSync apontando para Binance USD-M Futures (E14.2)."""

from __future__ import annotations

import threading
from unittest.mock import MagicMock
from urllib.parse import urlsplit

import pytest
import requests

import monitoring.clock_sync as clock_sync_module
from monitoring.clock_sync import _BINANCE_TIME_URL, _TIMEOUT, ClockSync

EXPECTED_FUTURES_TIME_URL = "https://fapi.binance.com/fapi/v1/time"


def _make_response(payload=None, *, raise_for_status_exc=None, json_exc=None):
    resp = MagicMock()
    if raise_for_status_exc is not None:
        resp.raise_for_status.side_effect = raise_for_status_exc
    else:
        resp.raise_for_status.return_value = None

    if json_exc is not None:
        resp.json.side_effect = json_exc
    else:
        resp.json.return_value = payload
    return resp


@pytest.fixture(autouse=True)
def _isolate_network_and_singleton(monkeypatch):
    """Garante que requests.get esteja simulado antes de criar qualquer ClockSync."""
    mock_get = MagicMock(
        side_effect=AssertionError("requests.get chamado sem configuracao explicita no teste")
    )
    monkeypatch.setattr(clock_sync_module.requests, "get", mock_get)
    monkeypatch.setattr(clock_sync_module, "_clock_sync_instance", None)
    return mock_get


class TestClockSyncFuturesEndpointAndOffset:
    def test_endpoint_constant_points_to_usdm_futures(self):
        parsed = urlsplit(_BINANCE_TIME_URL)
        assert _BINANCE_TIME_URL == EXPECTED_FUTURES_TIME_URL
        assert parsed.scheme == "https"
        assert parsed.hostname == "fapi.binance.com"
        assert parsed.path == "/fapi/v1/time"

    def test_fetch_calls_futures_url_and_calculates_offset(self, monkeypatch):
        monkeypatch.setenv("BOT_TEST_MODE", "0")
        called_urls = []
        called_timeouts = []
        t0 = 1_700_000_000.0
        t1 = 1_700_000_000.2
        server_time_ms = 1_700_000_002_500
        expected_offset = (server_time_ms / 1000.0) - (t0 + (t1 - t0) / 2.0)
        phase = {"value": t0}

        def fake_get(url, timeout=None):
            called_urls.append(url)
            called_timeouts.append(timeout)
            # Simula avanco de 0.2s durante o request (latency = 0.1s)
            phase["value"] = t1
            return _make_response({"serverTime": server_time_ms})

        monkeypatch.setattr(clock_sync_module.requests, "get", fake_get)
        monkeypatch.setattr(clock_sync_module.time, "time", lambda: phase["value"])

        cs = ClockSync()
        try:
            assert cs.wait_for_sync(timeout=2.0) is True
            assert called_urls == [EXPECTED_FUTURES_TIME_URL]
            assert called_timeouts == [_TIMEOUT]
            assert cs.is_synced() is True
            assert cs.get_offset_seconds() == pytest.approx(expected_offset, abs=1e-9)
            assert cs.get_offset_seconds() == pytest.approx(2.4, abs=1e-6)
            now_check = 1_700_000_001.0
            phase["value"] = now_check
            assert cs.get_server_time_ms() == int((now_check + expected_offset) * 1000)
        finally:
            cs.stop()

    def test_fetch_server_time_in_test_mode_does_not_call_network(self, monkeypatch):
        monkeypatch.setenv("BOT_TEST_MODE", "1")
        mock_get = MagicMock(side_effect=AssertionError("Rede nao deve ser chamada em TEST_MODE"))
        monkeypatch.setattr(clock_sync_module.requests, "get", mock_get)

        cs = ClockSync()
        assert cs._fetch_server_time() == 0.0
        assert mock_get.call_count == 0


class TestClockSyncFailurePreservesState:
    @pytest.mark.parametrize(
        "exc_or_response",
        [
            requests.exceptions.Timeout("timeout"),
            requests.exceptions.ConnectionError("connection failed"),
            _make_response(
                raise_for_status_exc=requests.exceptions.HTTPError("500 Server Error")
            ),
            _make_response(json_exc=ValueError("invalid json")),
            _make_response({}),
            _make_response({"serverTime": "not-an-int"}),
        ],
    )
    def test_initial_failure_keeps_unsynced_state(self, monkeypatch, exc_or_response):
        monkeypatch.setenv("BOT_TEST_MODE", "0")
        called = threading.Event()

        def fake_get(url, timeout=None):
            assert url == EXPECTED_FUTURES_TIME_URL
            called.set()
            if isinstance(exc_or_response, Exception):
                raise exc_or_response
            return exc_or_response

        monkeypatch.setattr(clock_sync_module.requests, "get", fake_get)

        cs = ClockSync()
        try:
            assert called.wait(timeout=2.0) is True
            assert cs.wait_for_sync(timeout=0.05) is False
            assert cs.is_synced() is False
            assert cs.get_offset_seconds() == 0.0
            assert cs._sync_count == 0
            assert cs._last_sync is None
        finally:
            cs.stop()

    @pytest.mark.parametrize(
        "exc_or_response",
        [
            requests.exceptions.Timeout("timeout"),
            requests.exceptions.ConnectionError("connection failed"),
            _make_response(
                raise_for_status_exc=requests.exceptions.HTTPError("503 Service Unavailable")
            ),
            _make_response(json_exc=ValueError("invalid json")),
            _make_response({}),
            _make_response({"serverTime": None}),
        ],
    )
    def test_subsequent_failure_preserves_previous_offset_and_state(
        self, monkeypatch, exc_or_response
    ):
        monkeypatch.setenv("BOT_TEST_MODE", "0")
        attempts = {"count": 0}

        def fake_get(url, timeout=None):
            assert url == EXPECTED_FUTURES_TIME_URL
            attempts["count"] += 1
            if attempts["count"] == 1:
                return _make_response({"serverTime": 1_700_000_001_500})
            if isinstance(exc_or_response, Exception):
                raise exc_or_response
            return exc_or_response

        monkeypatch.setattr(clock_sync_module.requests, "get", fake_get)
        monkeypatch.setattr(clock_sync_module.time, "time", lambda: 1_700_000_000.0)

        cs = ClockSync()
        try:
            assert cs.wait_for_sync(timeout=2.0) is True
            offset_before = cs.get_offset_seconds()
            synced_before = cs.is_synced()
            count_before = cs._sync_count
            last_sync_before = cs._last_sync
            history_before = list(cs._offset_history)

            assert offset_before == pytest.approx(1.5, abs=1e-9)
            assert cs._fetch_server_time() is None

            assert cs.get_offset_seconds() == offset_before
            assert cs.is_synced() is synced_before
            assert cs._sync_count == count_before
            assert cs._last_sync == last_sync_before
            assert cs._offset_history == history_before
        finally:
            cs.stop()


class TestClockSyncInitOrderAndStop:
    def test_attributes_exist_before_thread_starts(self, monkeypatch):
        monkeypatch.setenv("BOT_TEST_MODE", "0")
        monkeypatch.setattr(
            clock_sync_module.requests,
            "get",
            lambda url, timeout=None: _make_response({"serverTime": 1_700_000_000_500}),
        )
        monkeypatch.setattr(clock_sync_module.time, "time", lambda: 1_700_000_000.0)

        real_thread_cls = clock_sync_module.threading.Thread
        observed = {}

        class InspectingThread(real_thread_cls):
            def start(self):
                # Verifica a instancia antes de disparar o loop da thread
                cs_instance = self._target.__self__
                observed["has_offset_history"] = hasattr(cs_instance, "_offset_history")
                observed["has_max_history"] = hasattr(cs_instance, "_max_history")
                observed["has_sync_count"] = hasattr(cs_instance, "_sync_count")
                observed["has_max_offset_warning"] = hasattr(cs_instance, "_max_offset_warning")
                observed["has_last_warning_offset"] = hasattr(cs_instance, "_last_warning_offset")
                observed["has_thread"] = hasattr(cs_instance, "_thread")
                # Executa _sync_loop sincronamente (1 iteracao) para garantir ausencia de AttributeError
                offset = cs_instance._fetch_server_time()
                assert offset is not None
                cs_instance._update_offset(offset, is_initial=True)
                observed["sync_count_after_immediate_update"] = cs_instance._sync_count
                super().start()

        monkeypatch.setattr(clock_sync_module.threading, "Thread", InspectingThread)

        cs = ClockSync()
        try:
            assert observed == {
                "has_offset_history": True,
                "has_max_history": True,
                "has_sync_count": True,
                "has_max_offset_warning": True,
                "has_last_warning_offset": True,
                "has_thread": True,
                "sync_count_after_immediate_update": 1,
            }
            assert cs.wait_for_sync(timeout=2.0) is True
            assert cs.is_synced() is True
            assert cs.get_offset_seconds() == pytest.approx(0.5, abs=1e-9)
        finally:
            cs.stop()

    def test_init_and_stop_in_test_mode(self, monkeypatch):
        monkeypatch.setenv("BOT_TEST_MODE", "1")
        mock_get = MagicMock(side_effect=AssertionError("Rede nao deve ser chamada em TEST_MODE"))
        monkeypatch.setattr(clock_sync_module.requests, "get", mock_get)

        cs = ClockSync()
        assert cs._thread is None
        assert cs.is_synced() is True
        assert cs.get_offset_seconds() == 0.0
        assert cs.wait_for_sync(timeout=0.1) is True

        cs.stop()
        assert cs._stop_event.is_set() is True
        assert mock_get.call_count == 0

    def test_init_and_stop_in_normal_mode(self, monkeypatch):
        monkeypatch.setenv("BOT_TEST_MODE", "0")
        called = threading.Event()

        def fake_get(url, timeout=None):
            assert url == EXPECTED_FUTURES_TIME_URL
            called.set()
            return _make_response({"serverTime": 1_700_000_000_000})

        monkeypatch.setattr(clock_sync_module.requests, "get", fake_get)
        monkeypatch.setattr(clock_sync_module.time, "time", lambda: 1_700_000_000.0)

        cs = ClockSync()
        try:
            assert cs._thread is not None
            assert cs._thread.daemon is True
            assert called.wait(timeout=2.0) is True
            assert cs.wait_for_sync(timeout=2.0) is True
        finally:
            cs.stop()

        assert cs._stop_event.is_set() is True
        assert cs._thread.is_alive() is False
