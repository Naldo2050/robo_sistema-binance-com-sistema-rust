# tests/unit/test_market_structure_sweep_flow.py
"""Testes para Liquidity Sweep com fluxo, CVD, OFI L2, rejeição, follow-through e anti-lookahead."""

import pytest

from institutional.market_structure import (
    BOSType,
    MarketStructureDetector,
    SweepConfirmationStatus,
    SweepType,
)
from market_orchestrator import capabilities as cap


def _base_candles_with_swing_high(high_price: float = 110.0):
    """Cria 6 candles onde o índice 2 (h=110) fica confirmado no índice 4."""
    return [
        {"open_time": 1000, "high": 102, "low": 98, "close": 100},
        {"open_time": 2000, "high": 105, "low": 99, "close": 103},
        {"open_time": 3000, "high": high_price, "low": 100, "close": 104},  # swing high
        {"open_time": 4000, "high": 106, "low": 99, "close": 101},
        {"open_time": 5000, "high": 104, "low": 98, "close": 100},  # confirma swing high
        {"open_time": 6000, "high": 105, "low": 99, "close": 102},
    ]


def _base_candles_with_swing_low(low_price: float = 90.0):
    return [
        {"open_time": 1000, "high": 102, "low": 98, "close": 100},
        {"open_time": 2000, "high": 101, "low": 95, "close": 97},
        {"open_time": 3000, "high": 100, "low": low_price, "close": 96},  # swing low
        {"open_time": 4000, "high": 101, "low": 94, "close": 99},
        {"open_time": 5000, "high": 102, "low": 96, "close": 100},  # confirma swing low
        {"open_time": 6000, "high": 103, "low": 97, "close": 101},
    ]


def test_buy_side_sweep_price_action_only():
    candles = _base_candles_with_swing_high(110.0)
    candles.append({"open_time": 7000, "high": 113.0, "low": 102.0, "close": 104.0})
    det = MarketStructureDetector(left_bars=2, right_bars=2)
    res = det.analyze_candles(candles)
    assert res.active_sweep is not None
    assert res.active_sweep.type == SweepType.BUY_SIDE
    assert res.active_sweep.confirmation_status == SweepConfirmationStatus.PRICE_ACTION_ONLY.value
    assert res.active_sweep.rejection_ratio == pytest.approx((113.0 - 104.0) / (113.0 - 102.0), abs=1e-3)
    assert res.active_sweep.follow_through_confirmed is None


def test_buy_side_sweep_flow_confirmed_with_follow_through(monkeypatch):
    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    candles = _base_candles_with_swing_high(110.0)
    candles.append({
        "open_time": 7000,
        "high": 114.0,
        "low": 102.0,
        "close": 105.0,
        "volume": 500.0,
        "buy_volume": 200.0,
        "sell_volume": 300.0,
        "cvd_delta": -100.0,
        "ofi_normalized": -0.4,
        "l2_decision_eligible": True,
    })
    # Candle seguinte fechado confirma continuidade para baixo
    candles.append({"open_time": 8000, "high": 106.0, "low": 100.0, "close": 101.0})
    det = MarketStructureDetector(left_bars=2, right_bars=2)
    res = det.analyze_candles(candles)
    sw = res.active_sweep
    assert sw is not None
    assert sw.type == SweepType.BUY_SIDE
    assert sw.confirmation_status == SweepConfirmationStatus.FLOW_CONFIRMED.value
    assert sw.follow_through_confirmed is True
    assert "l2_ofi_reversal_confirmed" in sw.confirmation_reasons
    assert "cvd_rejection_alignment" in sw.confirmation_reasons


def test_sell_side_sweep_flow_confirmed(monkeypatch):
    monkeypatch.setattr(cap, "CONTINUOUS_L2", True)
    candles = _base_candles_with_swing_low(90.0)
    candles.append({
        "open_time": 7000,
        "high": 99.0,
        "low": 86.0,
        "close": 96.0,
        "volume": 400.0,
        "buy_volume": 260.0,
        "sell_volume": 140.0,
        "cvd_delta": 120.0,
        "ofi_normalized": 0.35,
        "l2_decision_eligible": True,
    })
    det = MarketStructureDetector(left_bars=2, right_bars=2)
    res = det.analyze_candles(candles)
    sw = res.active_sweep
    assert sw is not None
    assert sw.type == SweepType.SELL_SIDE
    assert sw.confirmation_status == SweepConfirmationStatus.FLOW_CONFIRMED.value
    assert "l2_ofi_reversal_confirmed" in sw.confirmation_reasons


def test_ofi_without_eligibility_marker_or_capability_is_ignored(monkeypatch):
    def _run(ofi_val, marker, capability):
        monkeypatch.setattr(cap, "CONTINUOUS_L2", capability)
        candles = _base_candles_with_swing_high(110.0)
        sweep_candle = {
            "open_time": 7000,
            "high": 114.0,
            "low": 102.0,
            "close": 105.0,
            "volume": 500.0,
            "buy_volume": 200.0,
            "sell_volume": 300.0,
            "cvd_delta": -100.0,
            "ofi_normalized": ofi_val,
        }
        if marker:
            sweep_candle["l2_decision_eligible"] = True
        candles.append(sweep_candle)
        return MarketStructureDetector(left_bars=2, right_bars=2).analyze_candles(candles).active_sweep

    # OFI presente, porém sem marcador explícito: não pode confirmar sweep.
    sw_no_marker = _run(-0.4, False, True)
    assert sw_no_marker is not None
    assert "l2_ofi_reversal_confirmed" not in sw_no_marker.confirmation_reasons
    assert sw_no_marker.confirmation_status != SweepConfirmationStatus.FLOW_CONFIRMED.value

    # Marcador presente, mas capability False: L2 experimental não decide.
    sw_cap_false = _run(-0.4, True, False)
    assert sw_cap_false is not None
    assert "l2_ofi_reversal_confirmed" not in sw_cap_false.confirmation_reasons
    assert sw_cap_false.confirmation_status != SweepConfirmationStatus.FLOW_CONFIRMED.value

    # Contrato completo: OFI confirmado.
    sw_ok = _run(-0.4, True, True)
    assert sw_ok is not None
    assert "l2_ofi_reversal_confirmed" in sw_ok.confirmation_reasons
    assert sw_ok.confirmation_status == SweepConfirmationStatus.FLOW_CONFIRMED.value


def test_breakout_with_close_above_is_bos_not_sweep():
    candles = _base_candles_with_swing_high(110.0)
    candles.append({"open_time": 7000, "high": 115.0, "low": 104.0, "close": 113.0})
    det = MarketStructureDetector(left_bars=2, right_bars=2)
    res = det.analyze_candles(candles)
    assert res.active_bos is not None
    assert res.active_bos.type == BOSType.BULLISH
    assert res.active_sweep is None


def test_zero_volume_sweep_is_insufficient_evidence():
    candles = _base_candles_with_swing_high(110.0)
    candles.append({"open_time": 7000, "high": 113.0, "low": 102.0, "close": 104.0, "volume": 0.0})
    det = MarketStructureDetector(left_bars=2, right_bars=2)
    res = det.analyze_candles(candles)
    assert res.active_sweep is not None
    assert res.active_sweep.confirmation_status == SweepConfirmationStatus.INSUFFICIENT_EVIDENCE.value


def test_no_lookahead_before_swing_confirmation():
    # Sem os 2 candles à direita do índice 2, o swing high não está confirmado ainda
    candles = [
        {"open_time": 1000, "high": 102, "low": 98, "close": 100},
        {"open_time": 2000, "high": 105, "low": 99, "close": 103},
        {"open_time": 3000, "high": 110, "low": 100, "close": 104},
        {"open_time": 4000, "high": 112, "low": 99, "close": 101},
    ]
    det = MarketStructureDetector(left_bars=2, right_bars=2)
    res = det.analyze_candles(candles)
    assert res.status == "INSUFFICIENT_DATA" or res.active_sweep is None


def test_buy_side_sweep_follow_through_false_when_next_candle_reclaims_level():
    candles = _base_candles_with_swing_high(110.0)
    # Candle do sweep (varre 110 e fecha abaixo)
    candles.append({
        "open_time": 7000,
        "high": 114.0,
        "low": 102.0,
        "close": 105.0,
        "volume": 500.0,
        "buy_volume": 200.0,
        "sell_volume": 300.0,
        "cvd_delta": -100.0,
    })
    # Candle seguinte fecha ACIMA do nível varrido (falha de rejeição/continuação pós-evento)
    candles.append({"open_time": 8000, "high": 115.0, "low": 106.0, "close": 113.0})
    det = MarketStructureDetector(left_bars=2, right_bars=2)
    res = det.analyze_candles(candles)
    sw = res.active_sweep
    assert sw is not None
    assert sw.type == SweepType.BUY_SIDE
    assert sw.follow_through_confirmed is False
    assert sw.confirmation_status != SweepConfirmationStatus.FLOW_CONFIRMED.value
