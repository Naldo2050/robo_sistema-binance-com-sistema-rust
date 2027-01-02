# tests/unit/test_l2_hardening.py
"""Testes de reprodução e hardening: época, fronteiras de profundidade, anti-loop, calibração e payload."""

import asyncio
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import pytest

from orderbook_core.orderbook import OrderBook
from orderbook_core.l2_sync import OrderBookSyncManager, SyncState, parse_futures_depth_event
from orderbook_core.l2_stream import BinanceFuturesL2Stream
from orderbook_core.l2_runtime import (
    L2MicrostructureService,
    extract_validated_l2_ofi,
    get_process_monotonic_clock_domain,
)


def _live_clock():
    return {
        "window_detected_mono_ns": time.monotonic_ns(),
        "window_detected_clock_domain": get_process_monotonic_clock_domain(),
    }
from orderbook_core.microstructure import compute_level_ofi_delta
from flow_analyzer.absorption import AbsorptionAnalyzer
from flow_analyzer.core import FlowAnalyzer
from institutional.market_structure import MarketStructureDetector, SweepConfirmationStatus
from market_orchestrator.analysis.institutional_analytics import InstitutionalAnalyticsEngine
from market_orchestrator.ai.payload_builder_compact import build_compact_payload


def test_stale_epoch_snapshot_is_discarded():
    ob = OrderBook("BTCUSDT")
    mgr = OrderBookSyncManager(ob)
    old_epoch = mgr.start_buffering()
    mgr.on_disconnect("reconnect_simulated")
    new_epoch = mgr.on_reconnect()
    assert new_epoch > old_epoch

    snap = {
        "lastUpdateId": 100,
        "bids": [["50000.0", "2.0"]],
        "asks": [["50001.0", "2.0"]],
    }
    assert mgr.apply_snapshot(snap, expected_epoch=old_epoch) is False
    assert mgr.state == SyncState.BUFFERING
    assert mgr.apply_snapshot(snap, expected_epoch=new_epoch) is True
    assert mgr.state == SyncState.SYNCING


def test_non_depth_update_event_rejected():
    ev = {"e": "aggTrade", "s": "BTCUSDT", "U": 10, "u": 12, "pu": 9, "b": [], "a": []}
    assert parse_futures_depth_event(ev, expected_symbol="BTCUSDT") is None


def test_pruned_levels_entering_top_n_invalidates_depth_even_with_deep_visible_levels():
    """BLOQUEADOR 1A: níveis conhecidos removidos fazem nível previamente podado poder entrar no Top 5.

    Mesmo que existam >= 5 níveis visíveis por deltas avulsos abaixo da fronteira podada,
    Top 5 DEVE ser marcado como inválido e bloqueado no serviço L2.
    """
    svc = L2MicrostructureService(
        "BTCUSDT",
        max_depth=5,        # hard_cap = 10
        snapshot_limit=50,  # snapshot completo (< 50)
        ofi_depths=(5, 10),
        ofi_windows_sec=(5.0,),
    )
    t0 = 1_700_000_000_000
    # Snapshot com 8 níveis completos: bids 100..93, asks 101..108 (< snapshot_limit=50 -> sem fronteira de snapshot)
    snap = {
        "lastUpdateId": 100,
        "E": t0,
        "bids": [[str(100.0 - i), "1.0"] for i in range(8)],
        "asks": [[str(101.0 + i), "1.0"] for i in range(8)],
    }
    assert svc.apply_snapshot(snap, snapshot_limit=50) is True

    # Entram 5 novos bids melhores (100.5 .. 100.1) -> total 13 níveis; hard_cap=10 poda 95.0, 94.0, 93.0!
    # _pruned_bid_max passa a ser 95.0 (qualquer p <= 95.0 pode ter ordens descartadas!)
    new_top_bids = [[str(100.1 + i * 0.1), "1.0"] for i in range(5)]
    new_top_asks = [[str(100.9 - i * 0.05), "1.0"] for i in range(5)]  # asks > 100.5 para não cruzar: 100.7..100.9
    assert svc.on_depth_update(
        {"e": "depthUpdate", "E": t0 + 100, "T": t0 + 100, "s": "BTCUSDT", "U": 100, "u": 101, "pu": 99, "b": new_top_bids, "a": new_top_asks},
        received_at_ms=t0 + 100,
    )
    assert svc.orderbook._bid_depth_truncated is True
    assert svc.orderbook._pruned_bid_max == pytest.approx(95.0)

    # Chegam deltas avulsos muito abaixo da fronteira podada (p = 90, 89, 88)
    # E simultaneamente 8 dos 10 níveis conhecidos acima de 95.0 são consumidos (q = 0),
    # restando apenas 2 níveis garantidos (> 95.0) + 3 níveis avulsos (<= 90.0) = 5 níveis visíveis!
    to_remove = [[str(100.1 + i * 0.1), "0.0"] for i in range(5)] + [["100.0", "0.0"], ["99.0", "0.0"], ["98.0", "0.0"]]
    deep_stray = [["90.0", "2.0"], ["89.0", "2.0"], ["88.0", "2.0"]]
    assert svc.on_depth_update(
        {
            "e": "depthUpdate", "E": t0 + 200, "T": t0 + 200, "s": "BTCUSDT",
            "U": 102, "u": 102, "pu": 101,
            "b": to_remove + deep_stray,
            "a": [],
        },
        received_at_ms=t0 + 200,
    )

    # Há 5 bids visíveis, MAS apenas 2 bids garantidos (97.0 e 96.0); o nível 95.0 descartado antes entraria no Top 5!
    assert len(svc.orderbook.bids) == 5
    ok_t5, reason_t5 = svc.orderbook.is_depth_guaranteed(5)
    assert ok_t5 is False
    assert reason_t5 == "BID_PRUNED_FRONTIER_BREACHED"

    # Top 1 ainda é garantido (97.0 > 95.0), logo Microprice continua válido, mas OFI Top 5 é BLOQUEADO!
    payload = svc.get_metrics_payload(now_ms=t0 + 250, local_now_ms=t0 + 250, **_live_clock())
    assert payload["fresh_for_decision"] is True
    assert payload["microprice"] is not None
    assert payload["ofi_l2"]["top_5"]["is_depth_valid"] is False
    assert payload["ofi_l2"]["top_5"]["windows"]["5s"] is None
    assert "BID_GUARANTEED_DEPTH_INSUFFICIENT" in payload["ofi_l2"]["top_5"]["unavailable_reason"]

    # Se os 2 últimos níveis garantidos (97.0 e 96.0) também forem removidos, sobram apenas os 3 avulsos (90, 89, 88).
    # Agora NEM o Top 1 é garantido (95.0 descartado seria o verdadeiro melhor bid!): bloqueia até Microprice!
    assert svc.on_depth_update(
        {
            "e": "depthUpdate", "E": t0 + 300, "T": t0 + 300, "s": "BTCUSDT",
            "U": 103, "u": 103, "pu": 102,
            "b": [["97.0", "0.0"], ["96.0", "0.0"]],
            "a": [],
        },
        received_at_ms=t0 + 300,
    )
    payload_exhausted = svc.get_metrics_payload(now_ms=t0 + 350, local_now_ms=t0 + 350, **_live_clock())
    assert payload_exhausted["fresh_for_decision"] is False
    assert payload_exhausted["unavailable_reason"] == "TOP1_GUARANTEED_DEPTH_INSUFFICIENT"
    assert payload_exhausted["microprice"] is None
    assert payload_exhausted["ofi_l2"] is None


def test_snapshot_boundary_prevents_unknown_deep_levels_from_validating_top_n_and_avoids_resync_loop():
    """BLOQUEADOR 1B: limite do snapshot inicial + anti-loop de resync."""
    # Snapshot limitado a 5 níveis: exchange pode ter ordens em 95.5 que não vieram no snapshot!
    svc = L2MicrostructureService(
        "BTCUSDT",
        max_depth=50,
        snapshot_limit=5,
        ofi_depths=(5, 10),
        ofi_windows_sec=(5.0,),
        min_depth_resync_cooldown_ms=10_000,
    )
    t0 = 1_700_000_000_000
    snap = {
        "lastUpdateId": 50,
        "E": t0,
        "bids": [[str(100.0 - i), "1.0"] for i in range(5)],  # 100..96 -> floor = 96.0
        "asks": [[str(101.0 + i), "1.0"] for i in range(5)],  # 101..105 -> ceiling = 105.0
    }
    assert svc.apply_snapshot(snap, snapshot_limit=5) is True

    # Mesmo pedindo ofi_depths=(5, 10), snapshot_limit=5 nunca pode satisfazer Top 10:
    # needs_depth_refresh NÃO deve disparar para tentar atingir 10 (evita loop infinito!).
    svc.on_depth_update(
        {"e": "depthUpdate", "E": t0 + 50, "T": t0 + 50, "s": "BTCUSDT", "U": 50, "u": 51, "pu": 49, "b": [["100.0", "2.0"]], "a": []},
        received_at_ms=t0 + 50,
    )
    assert svc.sync_manager.needs_depth_refresh is False

    # Se chegarem 3 bids avulsos abaixo de 96.0 (94, 93, 92) e 2 bids do snapshot (100, 99) saírem:
    # Restam 6 bids visíveis (98, 97, 96, 94, 93, 92), mas só 3 garantidos (>= 96.0)!
    svc.on_depth_update(
        {
            "e": "depthUpdate", "E": t0 + 100, "T": t0 + 100, "s": "BTCUSDT",
            "U": 52, "u": 52, "pu": 51,
            "b": [["100.0", "0.0"], ["99.0", "0.0"], ["94.0", "1.0"], ["93.0", "1.0"], ["92.0", "1.0"]],
            "a": [],
        },
        received_at_ms=t0 + 100,
    )
    dv = svc.orderbook.get_depth_validity((1, 3, 5))
    assert dv["visible_bid_levels"] == 6
    assert dv["guaranteed_bid_levels"] == 3
    assert dv["depths"]["top_3"]["is_valid"] is True
    assert dv["depths"]["top_5"]["is_valid"] is False
    assert dv["depths"]["top_5"]["reason"] == "BID_SNAPSHOT_BOUNDARY_BREACHED"

    # Agora como guaranteed (3) caiu abaixo do snapshot_limit (5), o refresh é permitido UMA vez e respeita cooldown
    assert svc.sync_manager.needs_depth_refresh is True
    svc.sync_manager.mark_depth_refresh_started(now_ms=t0 + 100)
    assert svc.sync_manager.needs_depth_refresh is False

    # Novo delta durante o cooldown de 10s NÃO reativa needs_depth_refresh (sem tempestade REST)
    svc.on_depth_update(
        {"e": "depthUpdate", "E": t0 + 500, "T": t0 + 500, "s": "BTCUSDT", "U": 53, "u": 53, "pu": 52, "b": [["98.0", "1.5"]], "a": []},
        received_at_ms=t0 + 500,
    )
    assert svc.sync_manager.needs_depth_refresh is False


def test_l2_stream_resync_backoff_recovers_without_disconnect():
    stream = BinanceFuturesL2Stream("BTCUSDT")
    calls = {"n": 0}

    async def fake_fetch(session):
        calls["n"] += 1
        if calls["n"] < 3:
            return None
        return {
            "lastUpdateId": 100,
            "bids": [["50000.0", "2.0"]],
            "asks": [["50001.0", "2.0"]],
        }

    stream.fetch_snapshot = fake_fetch  # type: ignore[method-assign]
    ok = asyncio.run(
        stream._resync_with_backoff(None, initial_delay=0.01, max_delay=0.05, max_attempts=5)  # type: ignore[arg-type]
    )
    assert ok is True
    assert calls["n"] == 3
    assert stream.sync_manager.state == SyncState.SYNCING


def test_uncalibrated_10bps_fallback_is_blocked_from_decisions_and_zones():
    """ITEM 3: fallback não calibrado de 10 bps preserva distinção e não contamina zonas/IA."""
    an = AbsorptionAnalyzer()
    uncal = an.analyze(
        80_000.0, 100_000.0, 0.8, 90.0, 10.0, "Neutra", 1, price_displacement_bps=0.2
    )
    assert uncal is not None
    assert uncal.reference_range_calibrated is False
    assert uncal.quality_status == "UNCALIBRATED_FALLBACK"
    assert uncal.usable_for_decision is False

    # 1) InstitutionalAnalyticsEngine NÃO grava zona de 24h a partir de absorção não calibrada
    eng = InstitutionalAnalyticsEngine("BTCUSDT")
    eng._compute_flow_analysis(
        flow_metrics={"order_flow": {"last_price": 50000.0}, "last_price": 50000.0},
        orderbook_data={},
        absorption_data={"current_absorption": uncal.to_dict()},
        derivatives_data={},
        onchain_data={},
    )
    assert eng.absorption_mapper.get_zones(50000.0)["total_events"] == 0

    # 2) Payload compacto marca abs_q="UNCAL" e OMITE abs_cont para não induzir a IA
    ev = {
        "symbol": "BTCUSDT",
        "tipo_evento": "ANALYSIS_TRIGGER",
        "preco_fechamento": 50000.0,
        "epoch_ms": 1_700_000_000_000,
        "fluxo_continuo": {
            "order_flow": {"flow_imbalance": 0.8},
            "absorption_analysis": {"current_absorption": uncal.to_dict()},
        },
        "ml_features": {},
        "multi_tf": {},
    }
    flow_sec = build_compact_payload(ev)["flow"]
    assert flow_sec["abs_q"] == "UNCAL"
    assert "abs_cont" not in flow_sec

    # 3) Quando calibrado com baseline real, usable_for_decision=True, grava zona e emite abs_cont
    cal = an.analyze(
        80_000.0, 100_000.0, 0.8, 90.0, 10.0, "Neutra", 1,
        price_displacement_bps=0.2, reference_range_bps=15.0,
    )
    assert cal is not None
    assert cal.usable_for_decision is True
    assert cal.quality_status == "CALIBRATED"
    eng._compute_flow_analysis(
        flow_metrics={"order_flow": {"last_price": 50000.0}, "last_price": 50000.0},
        orderbook_data={},
        absorption_data={"current_absorption": cal.to_dict()},
        derivatives_data={},
        onchain_data={},
    )
    assert eng.absorption_mapper.get_zones(50000.0)["total_events"] == 1
    ev["fluxo_continuo"]["absorption_analysis"]["current_absorption"] = cal.to_dict()
    flow_cal = build_compact_payload(ev)["flow"]
    assert flow_cal["abs_q"] == "CAL"
    assert flow_cal["abs_cont"] > 0.5


def _probe_l2_config(extra_env: dict) -> subprocess.CompletedProcess:
    repo = Path(__file__).resolve().parents[2]
    env = os.environ.copy()
    env.pop("ENABLE_CONTINUOUS_L2", None)
    env["LOAD_DOTENV"] = "0"
    env["OBSERVATION_MODE"] = "0"
    env.update(extra_env)
    code = (
        "import json, sys\n"
        f"sys.path.insert(0, {str(repo)!r})\n"
        "import config\n"
        "from market_orchestrator import capabilities as cap\n"
        "names = ('CONTINUOUS_TRADES_WS', 'POINT_IN_TIME_L2_SNAPSHOT', "
        "'CONTINUOUS_L2', 'ORDER_CANCEL_TRACKING', 'QUEUE_REPLENISHMENT_TRACKING', "
        "'ICEBERG_DETECTION_SUPPORTED', 'SPOOFING_DETECTION_SUPPORTED', "
        "'HIDDEN_ORDERS_SUPPORTED')\n"
        "print(json.dumps({'flag': bool(getattr(config, 'ENABLE_CONTINUOUS_L2', None)), "
        "'cap': {n: bool(getattr(cap, n)) for n in names}}))\n"
    )
    return subprocess.run(
        [sys.executable, "-c", code],
        cwd=tempfile.gettempdir(),
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )


def test_enable_continuous_l2_default_false_opt_in_and_capabilities_unchanged():
    """Gate experimental: default False, opt-in explícito e capability contract imutável."""
    caps_off = {
        "CONTINUOUS_TRADES_WS": True,
        "POINT_IN_TIME_L2_SNAPSHOT": True,
        "CONTINUOUS_L2": False,
        "ORDER_CANCEL_TRACKING": False,
        "QUEUE_REPLENISHMENT_TRACKING": False,
        "ICEBERG_DETECTION_SUPPORTED": False,
        "SPOOFING_DETECTION_SUPPORTED": False,
        "HIDDEN_ORDERS_SUPPORTED": False,
    }

    proc_default = _probe_l2_config({})
    assert proc_default.returncode == 0, proc_default.stderr[-1000:]
    parsed_default = json.loads(proc_default.stdout.strip().splitlines()[-1])
    assert parsed_default["flag"] is False
    assert parsed_default["cap"] == caps_off

    proc_opt_in = _probe_l2_config({"ENABLE_CONTINUOUS_L2": "1"})
    assert proc_opt_in.returncode == 0, proc_opt_in.stderr[-1000:]
    parsed_opt_in = json.loads(proc_opt_in.stdout.strip().splitlines()[-1])
    assert parsed_opt_in["flag"] is True
    assert parsed_opt_in["cap"] == caps_off

    # Valor inválido falha fechado na importação (não liga por acidente).
    proc_bad = _probe_l2_config({"ENABLE_CONTINUOUS_L2": "talvez"})
    assert proc_bad.returncode != 0
    assert "ENABLE_CONTINUOUS_L2" in proc_bad.stderr


def _make_l2_snapshot(last_update_id: int, ts_ms: int, depth: int = 25) -> dict:
    return {
        "lastUpdateId": last_update_id,
        "E": ts_ms,
        "T": ts_ms,
        "bids": [[f"{50000.0 - i:.1f}", "2.0"] for i in range(depth)],
        "asks": [[f"{50001.0 + i:.1f}", "2.0"] for i in range(depth)],
    }


def test_recovery_after_stale_and_gap_restores_metrics_and_causal_consumers(monkeypatch):
    """Stale/gap nunca viram valores válidos; recuperação restaura quant, absorção e sweep."""
    from market_orchestrator import capabilities as cap

    t0 = 1_700_000_000_000
    svc = L2MicrostructureService(
        "BTCUSDT",
        max_depth=50,
        snapshot_limit=25,
        ofi_depths=(5, 10, 20),
        ofi_windows_sec=(1.0, 5.0),
        max_staleness_ms=5_000,
    )
    assert svc.apply_snapshot(_make_l2_snapshot(1000, t0), snapshot_limit=25) is True
    assert svc.on_depth_update(
        {
            "e": "depthUpdate", "E": t0 + 100, "T": t0 + 100, "s": "BTCUSDT",
            "U": 999, "u": 1001, "pu": 998,
            "b": [["50000.0", "1.5"]],
            "a": [["50001.0", "6.0"]],
        },
        received_at_ms=t0 + 100,
    ) is True
    assert svc.on_depth_update(
        {
            "e": "depthUpdate", "E": t0 + 200, "T": t0 + 200, "s": "BTCUSDT",
            "U": 1002, "u": 1003, "pu": 1001,
            "b": [["50000.0", "1.0"], ["49999.0", "1.2"]],
            "a": [["50001.0", "9.0"], ["50002.0", "5.0"]],
        },
        received_at_ms=t0 + 200,
    ) is True
    p_ok = svc.get_metrics_payload(now_ms=t0 + 250, local_now_ms=t0 + 250, **_live_clock())
    assert p_ok["is_synchronized"] is True
    assert p_ok["fresh_for_decision"] is True
    # Capability default False: payload fresco é experimental e NÃO elegível.
    assert cap.CONTINUOUS_L2 is False
    assert p_ok["decision_eligible"] is False
    assert p_ok["classification"] == "EXPERIMENTAL_NON_ELIGIBLE"
    assert p_ok["eligibility_reason"] == "CAPABILITY_CONTINUOUS_L2_FALSE"
    assert extract_validated_l2_ofi(p_ok, depth=10, window="5s") is None
    ofi_experimental = extract_validated_l2_ofi(
        p_ok, depth=10, window="5s", allow_experimental=True
    )
    assert ofi_experimental is not None and ofi_experimental < 0

    # Habilita a capability apenas para exercitar o caminho elegível do contrato.
    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    p_ok_elig = svc.get_metrics_payload(now_ms=t0 + 250, local_now_ms=t0 + 250, **_live_clock())
    assert p_ok_elig["decision_eligible"] is True
    assert p_ok_elig["classification"] == "DECISION_ELIGIBLE"
    ofi_ok = extract_validated_l2_ofi(p_ok_elig, depth=10, window="5s")
    assert ofi_ok is not None and ofi_ok < 0

    # 1) STALE: livro vencido não expõe microprice/OFI mesmo com capability True
    p_stale = svc.get_metrics_payload(now_ms=t0 + 5_251, local_now_ms=t0 + 5_251, **_live_clock())
    assert p_stale["fresh_for_decision"] is False
    assert p_stale["unavailable_reason"] == "L2_BOOK_STALE"
    assert p_stale["microprice"] is None
    assert p_stale["ofi_l2"] is None
    assert p_stale["decision_eligible"] is False
    assert p_stale["eligibility_reason"] == "L2_BOOK_STALE"
    assert extract_validated_l2_ofi(p_stale, depth=10, window="5s") is None
    compact_stale = build_compact_payload(
        {"symbol": "BTCUSDT", "l2_microstructure": p_stale}
    )
    assert compact_stale["ob"]["l2_unavail"] == "L2_BOOK_STALE"
    assert compact_stale["ob"]["l2_eligible"] is False
    assert "microprice" not in compact_stale["ob"]
    assert "ofi_l2_t10" not in compact_stale["ob"]

    # 2) GAP: quebra de sequência bloqueia e invalida imediatamente
    assert svc.on_depth_update(
        {
            "e": "depthUpdate", "E": t0 + 6_000, "T": t0 + 6_000, "s": "BTCUSDT",
            "U": 2000, "u": 2001, "pu": 1999, "b": [], "a": [],
        },
        received_at_ms=t0 + 6_000,
    ) is False
    assert svc.sync_manager.state == SyncState.RESYNCING
    p_gap = svc.get_metrics_payload(now_ms=t0 + 6_100, local_now_ms=t0 + 6_100, **_live_clock())
    assert p_gap["is_synchronized"] is False
    assert p_gap["fresh_for_decision"] is False
    assert p_gap["unavailable_reason"] == "L2_STATE_RESYNCING"
    assert p_gap["decision_eligible"] is False
    assert p_gap["eligibility_reason"] == "L2_STATE_RESYNCING"
    assert extract_validated_l2_ofi(p_gap, depth=10, window="5s") is None
    compact_gap = build_compact_payload(
        {"symbol": "BTCUSDT", "l2_microstructure": p_gap}
    )
    assert compact_gap["ob"]["l2_sync_state"] == "RESYNCING"
    assert compact_gap["ob"]["l2_unavail"] == "L2_STATE_RESYNCING"
    assert compact_gap["ob"]["l2_eligible"] is False
    assert "microprice" not in compact_gap["ob"]

    # 3) RECUPERAÇÃO: nova época + snapshot + bridge restauram estado válido
    svc.on_reconnect()
    assert svc.sync_manager.state == SyncState.BUFFERING
    assert svc.on_depth_update(
        {
            "e": "depthUpdate", "E": t0 + 7_000, "T": t0 + 7_000, "s": "BTCUSDT",
            "U": 4999, "u": 5001, "pu": 4998,
            "b": [["50000.0", "1.5"]],
            "a": [["50001.0", "7.0"]],
        },
        received_at_ms=t0 + 7_000,
    ) is True
    assert svc.apply_snapshot(
        _make_l2_snapshot(5000, t0 + 6_900), snapshot_limit=25
    ) is True
    p_rec = svc.get_metrics_payload(now_ms=t0 + 7_100, local_now_ms=t0 + 7_100, **_live_clock())
    assert p_rec["is_synchronized"] is True
    assert p_rec["fresh_for_decision"] is True
    assert p_rec["decision_eligible"] is True
    assert p_rec["classification"] == "DECISION_ELIGIBLE"
    assert p_rec["microprice"] is not None
    ofi_rec = extract_validated_l2_ofi(p_rec, depth=10, window="5s")
    assert ofi_rec is not None and ofi_rec <= -0.15

    compact_rec = build_compact_payload(
        {"symbol": "BTCUSDT", "l2_microstructure": p_rec}
    )
    assert compact_rec["ob"]["l2_sync_state"] == "SYNCHRONIZED"
    assert compact_rec["ob"]["l2_eligible"] is True
    assert "microprice" in compact_rec["ob"]
    assert compact_rec["ob"]["ofi_l2_t10"] == pytest.approx(round(ofi_rec, 4))

    # 4) Consumidor quantitativo (absorção): só recebe evidência L2 válida com gate explícito
    an = AbsorptionAnalyzer()
    abs_kwargs = dict(
        delta_usd=80_000.0,
        total_volume_usd=100_000.0,
        flow_imbalance=0.8,
        buy_pct=90.0,
        sell_pct=10.0,
        absorption_label="Neutra",
        window_min=1,
        price_displacement_bps=0.2,
        reference_range_bps=15.0,
    )
    abs_sem_l2 = an.analyze(**abs_kwargs)
    abs_rec_no_gate = an.analyze(**abs_kwargs, l2_ofi_normalized=ofi_rec)
    assert abs_sem_l2 is not None and abs_rec_no_gate is not None
    assert abs_sem_l2.l2_defense_score is None
    assert abs_rec_no_gate.l2_defense_score is None
    assert abs_rec_no_gate.l2_evidence_used is False
    assert abs_rec_no_gate.l2_evidence_status == "IGNORED_NOT_ELIGIBLE"
    assert abs_rec_no_gate.index == abs_sem_l2.index
    abs_rec = an.analyze(
        **abs_kwargs, l2_ofi_normalized=ofi_rec, l2_decision_eligible=True
    )
    assert abs_rec is not None
    assert abs_rec.usable_for_decision is True
    assert abs_rec.l2_evidence_used is True
    assert abs_rec.l2_evidence_status == "USED"
    assert abs_rec.l2_defense_score is not None
    assert abs_rec.l2_defense_score > 0

    # 5) Sweep: OFI recuperado é condição causal para FLOW_CONFIRMED; sem ele fica price-action
    base_candles = [
        {"open_time": 1000, "high": 102, "low": 98, "close": 100, "volume": 20, "buy_volume": 10, "sell_volume": 10},
        {"open_time": 2000, "high": 105, "low": 99, "close": 103, "volume": 20, "buy_volume": 10, "sell_volume": 10},
        {"open_time": 3000, "high": 110, "low": 100, "close": 104, "volume": 20, "buy_volume": 10, "sell_volume": 10},
        {"open_time": 4000, "high": 106, "low": 99, "close": 101, "volume": 20, "buy_volume": 10, "sell_volume": 10},
        {"open_time": 5000, "high": 104, "low": 98, "close": 100, "volume": 20, "buy_volume": 10, "sell_volume": 10},
        {"open_time": 6000, "high": 105, "low": 99, "close": 102, "volume": 20, "buy_volume": 10, "sell_volume": 10},
    ]
    sweep_candle = {
        "open_time": 7000, "high": 113.0, "low": 102.0, "close": 104.0,
        "volume": 10.0, "buy_volume": 6.0, "sell_volume": 4.0,
    }
    sweep_sem_l2 = MarketStructureDetector(left_bars=2, right_bars=2).analyze_candles(
        base_candles + [dict(sweep_candle)]
    )
    assert sweep_sem_l2.active_sweep is not None
    assert sweep_sem_l2.active_sweep.confirmation_status == SweepConfirmationStatus.PRICE_ACTION_ONLY.value
    assert "l2_ofi_reversal_confirmed" not in sweep_sem_l2.active_sweep.confirmation_reasons

    sweep_rec_no_gate = MarketStructureDetector(left_bars=2, right_bars=2).analyze_candles(
        base_candles + [dict(sweep_candle, ofi_normalized=ofi_rec)]
    )
    assert sweep_rec_no_gate.active_sweep is not None
    assert sweep_rec_no_gate.active_sweep.confirmation_status == SweepConfirmationStatus.PRICE_ACTION_ONLY.value
    assert "l2_ofi_reversal_confirmed" not in sweep_rec_no_gate.active_sweep.confirmation_reasons

    sweep_rec = MarketStructureDetector(left_bars=2, right_bars=2).analyze_candles(
        base_candles
        + [dict(sweep_candle, ofi_normalized=ofi_rec, l2_decision_eligible=True)]
    )
    assert sweep_rec.active_sweep is not None
    assert sweep_rec.active_sweep.confirmation_status == SweepConfirmationStatus.FLOW_CONFIRMED.value
    assert "l2_ofi_reversal_confirmed" in sweep_rec.active_sweep.confirmation_reasons


def test_sweep_without_baseline_and_pending_follow_through_in_compact_payload():
    """ITEM 3: Sweep sem baseline de volume não confirma por fluxo, e follow-through fica PEND sem lookahead."""
    # Primeiros 6 candles SEM volume (ausência de baseline histórico) + 7º candle varrendo topo com volume
    candles = [
        {"open_time": 1000, "high": 102, "low": 98, "close": 100},
        {"open_time": 2000, "high": 105, "low": 99, "close": 103},
        {"open_time": 3000, "high": 110, "low": 100, "close": 104},
        {"open_time": 4000, "high": 106, "low": 99, "close": 101},
        {"open_time": 5000, "high": 104, "low": 98, "close": 100},
        {"open_time": 6000, "high": 105, "low": 99, "close": 102},
        # Sem baseline anterior e agressão 50/50 -> permanece PRICE_ACTION_ONLY com no_volume_baseline
        {
            "open_time": 7000,
            "high": 113.0,
            "low": 102.0,
            "close": 104.0,
            "volume": 250.0,
            "buy_volume": 125.0,
            "sell_volume": 125.0,
        },
    ]
    ms_res = MarketStructureDetector(left_bars=2, right_bars=2).analyze_candles(candles)
    assert ms_res.active_sweep is not None
    assert ms_res.active_sweep.confirmation_status == SweepConfirmationStatus.PRICE_ACTION_ONLY.value
    assert "no_volume_baseline" in ms_res.active_sweep.confirmation_reasons
    assert ms_res.active_sweep.follow_through_confirmed is None

    ev = {
        "symbol": "BTCUSDT",
        "tipo_evento": "ANALYSIS_TRIGGER",
        "preco_fechamento": 104.0,
        "epoch_ms": 7000,
        "institutional_analytics": {"market_structure": ms_res.to_dict()},
        "ml_features": {},
        "multi_tf": {},
    }
    compact = build_compact_payload(ev)
    assert compact["ms"]["sw"] == "BUY_110"
    assert compact["ms"]["sw_conf"] == "PRICE_ACTION_ONLY"
    assert compact["ms"]["sw_ft"] == "PEND"
