# -*- coding: utf-8 -*-
"""Testes offline de bind loopback em OBSERVATION_MODE=1 e parada limpa de threads."""
from __future__ import annotations

import threading
import time

import pytest

from monitoring import pipeline_health as ph
from monitoring.health_monitor import HealthMonitor
from monitoring.heartbeat_manager import HeartbeatManager


def _prod_threads_alive() -> list[str]:
    targets = ("heartbeat_auto_test_loop", "health-http", "pipeline-health")
    return [
        t.name
        for t in threading.enumerate()
        if t.is_alive() and (t.name in targets or "_monitor_loop" in t.name)
    ]


def test_resolve_metrics_bind_host_observation_uses_loopback(monkeypatch):
    monkeypatch.delenv("PROMETHEUS_HOST", raising=False)
    monkeypatch.setenv("OBSERVATION_MODE", "1")
    assert ph.resolve_metrics_bind_host() == "127.0.0.1"

    # Explicit host / env override preserved
    monkeypatch.setenv("PROMETHEUS_HOST", "127.0.0.1")
    assert ph.resolve_metrics_bind_host() == "127.0.0.1"
    assert ph.resolve_metrics_bind_host("127.0.0.2") == "127.0.0.2"

    # Outside observation mode preserves legacy default
    monkeypatch.delenv("PROMETHEUS_HOST", raising=False)
    monkeypatch.setenv("OBSERVATION_MODE", "0")
    assert ph.resolve_metrics_bind_host() == "0.0.0.0"


@pytest.mark.asyncio
async def test_health_loopback_bind_idempotent_stop_and_no_residual_threads(monkeypatch):
    monkeypatch.delenv("PROMETHEUS_HOST", raising=False)
    monkeypatch.setenv("OBSERVATION_MODE", "1")

    hm = HeartbeatManager(
        module_name="test_loop",
        heartbeat_interval=30,
        auto_beat_interval=30,
    )
    mon = HealthMonitor(
        max_silence_seconds=60,
        critical_silence_seconds=120,
        check_interval_seconds=30,
    )

    await hm.start()
    ph.start_pipeline_health(mon, interval=30)
    srv = ph.serve_metrics_and_health(port=0)  # ephemeral port

    try:
        assert srv.server_address[0] == "127.0.0.1"
        assert srv.server_address[0] != "0.0.0.0"
        assert len(_prod_threads_alive()) >= 3
    finally:
        t0 = time.monotonic()
        ph.stop_pipeline_health(timeout=2.0)
        ph.stop_metrics_and_health(srv, timeout=2.0)
        # Idempotência
        ph.stop_pipeline_health(timeout=2.0)
        ph.stop_metrics_and_health(srv, timeout=2.0)
        await hm.stop()
        mon.stop()
        elapsed = time.monotonic() - t0

    assert elapsed < 2.0, f"Shutdown demorou {elapsed:.2f}s (sleep bloqueante?)"
    # Pequena folga para o kernel coletar threads recém-encerradas
    deadline = time.monotonic() + 0.5
    while _prod_threads_alive() and time.monotonic() < deadline:
        time.sleep(0.02)
    assert _prod_threads_alive() == []
