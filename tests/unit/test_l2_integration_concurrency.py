# tests/unit/test_l2_integration_concurrency.py
"""Testes de integração, payload compacto, concorrência e desempenho do L2MicrostructureService."""

import threading
import time
import pytest

from orderbook_core.l2_runtime import (
    L2MicrostructureService,
    get_process_monotonic_clock_domain,
)


def _live_clock():
    return {
        "window_detected_mono_ns": time.monotonic_ns(),
        "window_detected_clock_domain": get_process_monotonic_clock_domain(),
    }
from market_orchestrator import capabilities as cap
from market_orchestrator.ai.payload_builder_compact import build_compact_payload


def _snap(last_update_id: int = 1000):
    return {
        "lastUpdateId": last_update_id,
        "E": int(time.time() * 1000),
        "bids": [[str(50000.0 - i), str(2.0 + i * 0.1)] for i in range(25)],
        "asks": [[str(50001.0 + i), str(1.5 + i * 0.1)] for i in range(25)],
    }


def _delta(U: int, u: int, pu: int, e_ms: int, bids=None, asks=None):
    return {
        "e": "depthUpdate",
        "E": e_ms,
        "T": e_ms,
        "s": "BTCUSDT",
        "U": U,
        "u": u,
        "pu": pu,
        "b": bids if bids is not None else [],
        "a": asks if asks is not None else [],
    }


def test_full_l2_to_compact_payload_and_unsynced_absence(monkeypatch):
    svc = L2MicrostructureService("BTCUSDT", ofi_depths=(5, 10, 20), ofi_windows_sec=(1.0, 5.0))
    now_ms = int(time.time() * 1000)

    # Antes de sincronizar: campos None (nunca 0.0 fabricado)
    p_unsync = svc.get_metrics_payload(now_ms=now_ms, **_live_clock())
    assert p_unsync["is_synchronized"] is False
    assert p_unsync["microprice"] is None
    assert p_unsync["microprice_dev_bps"] is None
    assert p_unsync["ofi_l2"] is None
    assert p_unsync["decision_eligible"] is False

    # Sincroniza
    assert svc.apply_snapshot(_snap(1000)) is True
    assert svc.on_depth_update(_delta(999, 1002, 998, now_ms, bids=[["50000.0", "5.0"]], asks=[["50001.0", "1.0"]]), received_at_ms=now_ms) is True

    # Capability CONTÍNUA default False: dados frescos são EXPERIMENTAIS e não elegíveis.
    l2_payload = svc.get_metrics_payload(now_ms=now_ms + 50, **_live_clock())
    assert l2_payload["is_synchronized"] is True
    assert l2_payload["fresh_for_decision"] is True
    assert l2_payload["microprice"] is not None
    assert l2_payload["microprice"] > l2_payload["mid_price"]
    assert l2_payload["microprice_dev_bps"] > 0
    assert "top_5" in l2_payload["ofi_l2"]
    assert "top_10" in l2_payload["ofi_l2"]
    assert "top_20" in l2_payload["ofi_l2"]
    assert l2_payload["decision_eligible"] is False
    assert l2_payload["classification"] == "EXPERIMENTAL_NON_ELIGIBLE"
    assert l2_payload["eligibility_reason"] == "CAPABILITY_CONTINUOUS_L2_FALSE"
    assert cap.CONTINUOUS_L2 is False

    base_event = {
        "symbol": "BTCUSDT",
        "tipo_evento": "ANALYSIS_TRIGGER",
        "preco_fechamento": 50000.5,
        "epoch_ms": now_ms + 50,
        "orderbook_data": {
            "bid_depth_usd": 100000.0,
            "ask_depth_usd": 80000.0,
            "mid": 50000.5,
            "spread": 1.0,
            "imbalance": 0.11,
            "is_valid": True,
        },
        "l2_microstructure": l2_payload,
        "ml_features": {},
        "multi_tf": {},
    }

    # IA: sem capability não recebe microprice/OFI experimentais; só status explícito.
    compact = build_compact_payload(base_event)
    ob_sec = compact["ob"]
    assert ob_sec["l2_sync_state"] == "SYNCHRONIZED"
    assert ob_sec["l2_eligible"] is False
    assert ob_sec["l2_class"] == "EXPERIMENTAL_NON_ELIGIBLE"
    assert ob_sec["l2_unavail"] == "CAPABILITY_CONTINUOUS_L2_FALSE"
    assert "microprice" not in ob_sec
    assert "microprice_dev_bps" not in ob_sec
    assert "ofi_l2_t5" not in ob_sec
    assert "ofi_l2_t10" not in ob_sec
    assert "ofi_l2_t20" not in ob_sec

    # Caminho elegível (capability True em teste): métricas L2 entram no payload.
    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    l2_payload_eligible = svc.get_metrics_payload(now_ms=now_ms + 50, **_live_clock())
    assert l2_payload_eligible["decision_eligible"] is True
    assert l2_payload_eligible["classification"] == "DECISION_ELIGIBLE"
    base_event["l2_microstructure"] = l2_payload_eligible
    compact_eligible = build_compact_payload(base_event)
    ob_elig = compact_eligible["ob"]
    assert ob_elig["l2_eligible"] is True
    assert ob_elig["l2_sync_state"] == "SYNCHRONIZED"
    assert ob_elig["microprice"] == pytest.approx(l2_payload_eligible["microprice"], abs=1e-3)
    assert ob_elig["microprice_dev_bps"] == pytest.approx(l2_payload_eligible["microprice_dev_bps"], abs=1e-3)
    assert "ofi_l2_t5" in ob_elig
    assert "ofi_l2_t10" in ob_elig
    assert "ofi_l2_t20" in ob_elig

    # Após gap, payload compacto NÃO expõe microprice nem OFI antigos
    svc.on_depth_update(_delta(1010, 1012, 1009, now_ms + 100), received_at_ms=now_ms + 100)
    stale_l2 = svc.get_metrics_payload(now_ms=now_ms + 100, **_live_clock())
    assert stale_l2["is_synchronized"] is False
    assert stale_l2["microprice"] is None
    assert stale_l2["decision_eligible"] is False
    base_event["l2_microstructure"] = stale_l2
    compact_after_gap = build_compact_payload(base_event)
    assert compact_after_gap["ob"]["l2_sync_state"] == "RESYNCING"
    assert compact_after_gap["ob"]["l2_eligible"] is False
    assert compact_after_gap["ob"]["l2_unavail"] == "L2_STATE_RESYNCING"
    assert "microprice" not in compact_after_gap["ob"]
    assert "ofi_l2_t10" not in compact_after_gap["ob"]


def test_concurrent_updates_and_reads_no_deadlock():
    svc = L2MicrostructureService("BTCUSDT", ofi_depths=(5, 10, 20), ofi_windows_sec=(1.0, 5.0))
    now_ms = int(time.time() * 1000)
    svc.apply_snapshot(_snap(100))
    svc.on_depth_update(_delta(99, 100, 98, now_ms), received_at_ms=now_ms)

    errors = []
    stop_flag = threading.Event()

    def writer():
        try:
            last_u = 100
            for i in range(1, 201):
                new_u = last_u + 1
                svc.on_depth_update(
                    _delta(
                        new_u,
                        new_u,
                        last_u,
                        now_ms + i * 10,
                        bids=[["50000.0", str(1.0 + (i % 5))]],
                        asks=[["50001.0", str(1.0 + ((i + 2) % 5))]],
                    ),
                    received_at_ms=now_ms + i * 10,
                )
                last_u = new_u
        except Exception as exc:
            errors.append(exc)
        finally:
            stop_flag.set()

    def reader():
        try:
            while not stop_flag.is_set():
                p = svc.get_metrics_payload(now_ms=now_ms + 500, **_live_clock())
                assert "is_synchronized" in p
        except Exception as exc:
            errors.append(exc)

    t_w = threading.Thread(target=writer)
    t_r1 = threading.Thread(target=reader)
    t_r2 = threading.Thread(target=reader)
    t_w.start()
    t_r1.start()
    t_r2.start()
    t_w.join(timeout=10.0)
    t_r1.join(timeout=10.0)
    t_r2.join(timeout=10.0)
    assert not errors
    assert not t_w.is_alive()
    assert not t_r1.is_alive()
    assert not t_r2.is_alive()
    assert svc.sync_manager.get_health().applied_events == 201


def test_delta_processing_latency_sanity():
    svc = L2MicrostructureService("BTCUSDT", ofi_depths=(5, 10, 20), ofi_windows_sec=(1.0, 5.0))
    now_ms = int(time.time() * 1000)
    svc.apply_snapshot(_snap(100))
    svc.on_depth_update(_delta(99, 100, 98, now_ms), received_at_ms=now_ms)

    n = 300
    t0 = time.perf_counter()
    last_u = 100
    for i in range(1, n + 1):
        new_u = last_u + 1
        svc.on_depth_update(
            _delta(new_u, new_u, last_u, now_ms + i, bids=[["50000.0", str(1.5 + (i % 3))]]),
            received_at_ms=now_ms + i,
        )
        last_u = new_u
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    avg_ms = elapsed_ms / n
    # Caminho crítico deve ser muito abaixo de 5ms/delta em Python puro
    assert avg_ms < 5.0
