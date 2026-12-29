# tests/unit/test_absorption_unified.py
"""Testes unitários para absorção baseada em esforço vs. resposta + L2 + persistência."""

import pytest

from flow_analyzer.absorption import AbsorptionAnalyzer
from flow_analyzer.effort_response import compute_effort_response
from market_orchestrator import capabilities as cap


def test_buy_aggression_without_displacement_is_buy_absorption(monkeypatch):
    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    er = compute_effort_response(
        buy_notional_usd=80_000.0,
        sell_notional_usd=20_000.0,
        open=50000.0,
        high=50005.0,
        low=49998.0,
        close=50001.0,  # ~0.2 bps
        window_duration_ms=60_000,
    )
    out = AbsorptionAnalyzer().analyze(
        delta_usd=60_000.0,
        total_volume_usd=100_000.0,
        flow_imbalance=0.6,
        buy_pct=80.0,
        sell_pct=20.0,
        absorption_label="Neutra",
        window_min=1,
        effort_response_metrics=er,
        reference_range_bps=10.0,
        l2_ofi_normalized=-0.6,  # ask sendo reposto/defendido
        l2_decision_eligible=True,
        consecutive_windows=2,
    )
    assert out is not None
    assert out.index_method == "effort_response_v2"
    assert out.event_type == "BUY_ABSORPTION"
    assert out.label == "Absorção de Compra"
    assert out.index >= 0.55
    assert out.l2_defense_score > 0
    assert out.l2_evidence_used is True
    assert out.l2_evidence_status == "USED"
    assert out.persistence_windows == 2


def test_l2_ofi_requires_explicit_decision_eligibility_and_capability(monkeypatch):
    er = compute_effort_response(
        buy_notional_usd=80_000.0,
        sell_notional_usd=20_000.0,
        open=50000.0,
        high=50005.0,
        low=49998.0,
        close=50001.0,
        window_duration_ms=60_000,
    )
    kwargs = dict(
        delta_usd=60_000.0,
        total_volume_usd=100_000.0,
        flow_imbalance=0.6,
        buy_pct=80.0,
        sell_pct=20.0,
        absorption_label="Neutra",
        window_min=1,
        effort_response_metrics=er,
        reference_range_bps=10.0,
        consecutive_windows=2,
    )
    an = AbsorptionAnalyzer()
    base = an.analyze(**kwargs)
    # Sem flag explícita: OFI escalar é ignorado (mesmo com capability True).
    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    no_flag = an.analyze(**kwargs, l2_ofi_normalized=-0.6)
    assert base is not None and no_flag is not None
    assert base.l2_defense_score is None
    assert no_flag.l2_defense_score is None
    assert no_flag.l2_evidence_used is False
    assert no_flag.l2_evidence_status == "IGNORED_NOT_ELIGIBLE"
    assert no_flag.index == base.index
    assert no_flag.classification == base.classification

    # Com flag, mas capability False: continua ignorado.
    monkeypatch.setattr(cap, "CONTINUOUS_L2", False)
    no_cap = an.analyze(
        **kwargs, l2_ofi_normalized=-0.6, l2_decision_eligible=True
    )
    assert no_cap is not None
    assert no_cap.l2_defense_score is None
    assert no_cap.l2_evidence_used is False
    assert no_cap.l2_evidence_status == "IGNORED_NOT_ELIGIBLE"
    assert no_cap.index == base.index

    # Contrato completo (flag + capability): evidência L2 aplicada.
    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    applied = an.analyze(
        **kwargs, l2_ofi_normalized=-0.6, l2_decision_eligible=True
    )
    assert applied is not None
    assert applied.l2_defense_score is not None and applied.l2_defense_score > 0
    assert applied.l2_evidence_used is True
    assert applied.l2_evidence_status == "USED"
    assert applied.index > base.index


def test_sell_aggression_without_displacement_is_sell_absorption():
    er = compute_effort_response(
        buy_notional_usd=15_000.0,
        sell_notional_usd=85_000.0,
        open=50000.0,
        high=50003.0,
        low=49997.0,
        close=50000.5,
        window_duration_ms=60_000,
    )
    out = AbsorptionAnalyzer().analyze(
        delta_usd=-70_000.0,
        total_volume_usd=100_000.0,
        flow_imbalance=-0.7,
        buy_pct=15.0,
        sell_pct=85.0,
        absorption_label="Neutra",
        window_min=1,
        effort_response_metrics=er,
        reference_range_bps=10.0,
    )
    assert out is not None
    assert out.event_type == "SELL_ABSORPTION"
    assert out.label == "Absorção de Venda"
    assert out.index >= 0.6


def test_aggression_with_aligned_displacement_is_directional_drive():
    # Preço subiu +30 bps acompanhando compra agressiva -> NÃO é absorção
    er = compute_effort_response(
        buy_notional_usd=80_000.0,
        sell_notional_usd=20_000.0,
        open=50000.0,
        high=50160.0,
        low=49995.0,
        close=50150.0,  # +30 bps
        window_duration_ms=60_000,
    )
    out = AbsorptionAnalyzer().analyze(
        delta_usd=60_000.0,
        total_volume_usd=100_000.0,
        flow_imbalance=0.6,
        buy_pct=80.0,
        sell_pct=20.0,
        absorption_label="Neutra",
        window_min=1,
        effort_response_metrics=er,
        reference_range_bps=10.0,
    )
    assert out is not None
    assert out.event_type == "DIRECTIONAL_DRIVE"
    assert out.index < 0.25


def test_low_effort_flat_price_is_low_volatility_not_absorption():
    er = compute_effort_response(
        buy_notional_usd=52_000.0,
        sell_notional_usd=48_000.0,
        open=50000.0,
        high=50002.0,
        low=49999.0,
        close=50000.0,
        window_duration_ms=60_000,
    )
    out = AbsorptionAnalyzer().analyze(
        delta_usd=4_000.0,
        total_volume_usd=100_000.0,
        flow_imbalance=0.04,
        buy_pct=52.0,
        sell_pct=48.0,
        absorption_label="Neutra",
        window_min=1,
        effort_response_metrics=er,
        reference_range_bps=10.0,
    )
    assert out is not None
    assert out.event_type == "LOW_VOLATILITY"
    assert out.classification == "NONE"


def test_exhaustion_detected_on_moderate_effort_and_strong_rejection():
    out = AbsorptionAnalyzer().analyze(
        delta_usd=35_000.0,
        total_volume_usd=100_000.0,
        flow_imbalance=0.35,
        buy_pct=67.5,
        sell_pct=32.5,
        absorption_label="Neutra",
        window_min=1,
        price_displacement_bps=-8.0,  # preço caiu forte contra compra moderada
        reference_range_bps=10.0,
    )
    assert out is not None
    assert out.event_type == "EXHAUSTION"


def test_insufficient_or_extreme_values():
    an = AbsorptionAnalyzer()
    assert an.analyze(0.0, 0.0, 0.0, 50.0, 50.0, "Neutra", 1) is None
    assert an.analyze(float("nan"), 1000.0, 0.1, 55.0, 45.0, "Neutra", 1) is None
    out = an.analyze(
        delta_usd=1e9,
        total_volume_usd=1e9,
        flow_imbalance=1.0,
        buy_pct=100.0,
        sell_pct=0.0,
        absorption_label="Neutra",
        window_min=1,
        price_displacement_bps=0.0,
        l2_ofi_normalized=-1.0,
        consecutive_windows=10,
    )
    assert out is not None
    assert 0.0 <= out.index <= 1.0
