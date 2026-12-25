# tests/unit/test_alert_avg_volume_prior_windows.py
# -*- coding: utf-8 -*-
"""
Regressão para média de volume (avg_vol) nos alertas institucionais.

Garante que o fluxo signal_processor.process_signals -> _update_histories ->
_process_institutional_alerts calcule avg_vol apenas sobre janelas anteriores
(snapshot antes do append da janela atual), preservando o histórico atualizado.
"""

from __future__ import annotations

import threading
import types
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Dict, List

import pandas as pd
import pytest

import market_orchestrator.market_orchestrator as mo
from market_orchestrator.signals import signal_processor as sp


@dataclass
class _FlowAnalyzerStub:
    def update_volatility_context(self, atr_price: Any, price_volatility: float) -> None:
        return None


@dataclass
class _FeatureStoreStub:
    saved: List[Dict[str, Any]] = field(default_factory=list)

    def save_features(self, window_id: str, features: Dict[str, Any]) -> None:
        self.saved.append({"window_id": window_id, "features": features})


@dataclass
class _TimeManagerStub:
    def now_utc_iso(self, timespec: str = "seconds") -> str:
        return "2026-11-27T00:00:00+00:00"


class _PipelineStub:
    def __init__(self, enriched: Dict[str, Any], ml_payload: Dict[str, Any]):
        self.df = pd.DataFrame({"p": [60000.0, 60010.0, 60020.0]})
        self._features = {
            "ml_features": ml_payload,
            "enriched": enriched,
            "contextual": {},
        }

    def get_final_features(self) -> Dict[str, Any]:
        return self._features


class _BotSpyStub:
    def __init__(self, initial_volumes: List[float], maxlen: int = 100):
        self.symbol = "BTCUSDT"
        self.window_count = len(initial_volumes) + 1
        self.volume_history = deque(initial_volumes, maxlen=maxlen)
        self.delta_history = deque(maxlen=maxlen)
        self.close_price_history = deque(maxlen=maxlen)
        self.volatility_history = deque(maxlen=maxlen)
        self.pattern_ohlc_history = deque(maxlen=maxlen)
        self._history_lock = threading.Lock()
        self.flow_analyzer = _FlowAnalyzerStub()
        self.feature_store = _FeatureStoreStub()
        self.time_manager = _TimeManagerStub()
        self._alert_cooldown_sec = 30.0
        self._last_alert_ts: Dict[str, float] = {}

    def _log_liquidity_heatmap(self, flow_metrics: Dict[str, Any]) -> None:
        return None

    def _check_zone_touches(self, enriched: Dict[str, Any], signals: List[Dict[str, Any]]) -> None:
        return None

    def _log_ml_features(self, ml_payload: Dict[str, Any]) -> None:
        return None

    def _log_health_check(self) -> None:
        return None

    def _log_window_summary(
        self,
        enriched: Dict[str, Any],
        historical_profile: Dict[str, Any],
        macro_context: Dict[str, Any],
    ) -> None:
        return None

    def _update_histories(self, enriched: Dict[str, Any], ml_payload: Dict[str, Any]) -> None:
        return mo.EnhancedMarketBot._update_histories(self, enriched, ml_payload)

    def _process_institutional_alerts(self, enriched: Dict[str, Any], pipeline: Any, *args, **kwargs) -> None:
        return mo.EnhancedMarketBot._process_institutional_alerts(self, enriched, pipeline, *args, **kwargs)


def _run_window_via_signal_processor(
    monkeypatch,
    tmp_path,
    initial_volumes: List[float],
    current_volume: float,
    maxlen: int = 100,
):
    monkeypatch.setenv("MT5_SIGNALS_CSV_PATH", str(tmp_path / "signals_teste.csv"))
    monkeypatch.delenv("FORENSIC_CAPTURE", raising=False)

    captured: List[Dict[str, Any]] = []

    def spy_generate_alerts(
        price,
        support_resistance,
        current_volume,
        average_volume,
        current_volatility,
        recent_volatilities,
        volume_threshold=3.0,
        tolerance_pct=0.001,
    ):
        captured.append(
            {
                "current_volume": current_volume,
                "average_volume": average_volume,
            }
        )
        return []

    monkeypatch.setattr(sp, "recognize_patterns", None)
    monkeypatch.setattr(sp, "detect_support_resistance", None)
    monkeypatch.setattr(sp, "defense_zones", None)
    monkeypatch.setattr(mo, "detect_support_resistance", None)
    monkeypatch.setattr(mo, "defense_zones", None)
    monkeypatch.setattr(mo, "generate_alerts", spy_generate_alerts)

    bot = _BotSpyStub(initial_volumes=initial_volumes, maxlen=maxlen)
    enriched = {
        "volume_total": current_volume,
        "delta_fechamento": 1.5,
        "ohlc": {"open": 60000.0, "high": 60020.0, "low": 59990.0, "close": 60010.0},
    }
    ml_payload = {"price_features": {"volatility_5": 0.0005}}
    pipeline = _PipelineStub(enriched=enriched, ml_payload=ml_payload)
    signals = [
        {
            "tipo_evento": "Absorção",
            "is_signal": False,
            "delta": 1.5,
            "volume_total": current_volume,
            "resultado_da_batalha": "N/A",
        }
    ]

    sp.process_signals(
        bot=bot,
        signals=signals,
        pipeline=pipeline,
        flow_metrics={},
        historical_profile={},
        macro_context={},
        ob_event={},
        enriched=enriched,
        close_ms=1795741140000,
        total_buy_volume=current_volume * 0.6,
        total_sell_volume=current_volume * 0.4,
        valid_window_data=[],
    )

    assert len(captured) == 1
    return bot, captured[0]


def test_t1_avg_vol_uses_only_prior_17_windows(monkeypatch, tmp_path):
    """T1: 17 janelas anteriores de 39.03 + atual 407.464 -> media == media das 17 anteriores."""
    prior = [39.03] * 17
    _, call_info = _run_window_via_signal_processor(
        monkeypatch,
        tmp_path,
        initial_volumes=prior,
        current_volume=407.464,
    )
    expected_avg = sum(prior) / len(prior)
    assert call_info["current_volume"] == pytest.approx(407.464, rel=0, abs=1e-12)
    assert call_info["average_volume"] == pytest.approx(expected_avg, rel=0, abs=1e-12)


def test_t2_avg_vol_uses_all_maxlen_prior_windows_when_deque_full(monkeypatch, tmp_path):
    """T2: deque cheio (maxlen=100) -> media das 100 anteriores, sem evicted pela atual."""
    prior = [10.0] + [50.0] * 99
    assert len(prior) == 100
    bot, call_info = _run_window_via_signal_processor(
        monkeypatch,
        tmp_path,
        initial_volumes=prior,
        current_volume=500.0,
        maxlen=100,
    )
    expected_avg = sum(prior) / len(prior)  # 49.6
    assert expected_avg == pytest.approx(49.6, rel=0, abs=1e-12)
    assert call_info["average_volume"] == pytest.approx(expected_avg, rel=0, abs=1e-12)
    assert bot.volume_history[-1] == pytest.approx(500.0, rel=0, abs=1e-12)


def test_t3_avg_vol_fallback_when_no_prior_windows(monkeypatch, tmp_path):
    """T3: historico vazio antes da janela atual -> fallback = volume_total da atual."""
    _, call_info = _run_window_via_signal_processor(
        monkeypatch,
        tmp_path,
        initial_volumes=[],
        current_volume=123.45,
    )
    assert call_info["average_volume"] == pytest.approx(123.45, rel=0, abs=1e-12)


def test_t4_volume_history_still_appends_current_window(monkeypatch, tmp_path):
    """T4: a janela atual continua sendo adicionada normalmente ao volume_history."""
    initial = [20.0, 30.0, 40.0]
    bot, _ = _run_window_via_signal_processor(
        monkeypatch,
        tmp_path,
        initial_volumes=initial,
        current_volume=99.5,
        maxlen=100,
    )
    assert len(bot.volume_history) == len(initial) + 1
    assert bot.volume_history[-1] == 99.5
    assert list(bot.volume_history) == [20.0, 30.0, 40.0, 99.5]
