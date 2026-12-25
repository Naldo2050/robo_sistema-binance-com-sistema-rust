# tests/unit/test_quality_liquidity_freshness_regression.py
# -*- coding: utf-8 -*-
"""
ETAPA 3 — Auditoria de qualidade de liquidez, freshness, cache e fallback.

Cobre o padrão de falha da ETAPA 2 no eixo de LIQUIDEZ e no eixo de
FONTE DO ORDERBOOK (stale/cache/fallback/emergency):

  - qual.get("liq", "NORMAL")       -> dado ausente promovido a "NORMAL"
  - _resolve_liquidity (cap or 1.0) -> categoria desconhecida -> cap 1.0
  - orderbook_quality: data_source "stale"/"fallback_rest"/"circuit_open"/
    "external"/"unknown" eram colapsados para "live" (market_orchestrator)
  - enricher: orderbook_quality ausente -> default "live" (sem penalidade)
  - a fonte do orderbook não chegava ao resumo de qualidade da IA

Ajuste final (pós-audit): mapeamento estritamente fail-closed no
market_orchestrator — SOMENTE match exato com "live" produz "live";
origem desconhecida/não-mapeada cai no else -> tier "unknown". Default do
enricher: "unknown" (rótulo honesto de ausência) com MESMO peso -1.5 do
tier degradado ("cache" mantém -1.5 quando é origem real).

Casos (FASE 8):
  A  — liquidez NORMAL conhecida -> sem penalização
  B  — liquidez ruim (REDUCED/LOW) -> issue + cap conforme contrato
  C  — liquidez ausente -> FAIL-CLOSED (nunca NORMAL/confiança plena)
  D  — dado live/fresh -> não marcado como stale
  E  — dado stale -> não promovido a live
  F  — is_stale ausente no compressor v3 -> código legado, não ativo
  G  — cache disponível mas não usado != cache usado
  H  — stale fallback disponível mas não usado != stale usado
  I  — fallback REST usado -> degradado (não live)
  I2 — fonte desconhecida/nova -> FAIL-CLOSED (nunca live, tier degradado)
  J  — emergency mode -> propagado como emergency
  K  — caminho ativo = build_compact_payload (ai_runner)
  L  — fonte degradada chega ao summary da IA (qual.src)
  M  — fonte live -> sem issue de freshness no summary
  N  — enricher: ausência de orderbook_quality -> default "unknown" com
       o MESMO peso -1.5 do tier degradado (sem diferença de score vs "cache")
"""
from __future__ import annotations

import sys
import threading
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import market_orchestrator.market_orchestrator as mo
import market_orchestrator.ai.payload_builder_compact as bcp
from data_processing.data_handler import NY_TZ
from institutional.enricher import enrich_signal
from market_orchestrator.ai.payload_builder_compact import build_compact_payload
from market_orchestrator.ai.payload_sections.quality_summary import (
    build_quality_summary,
)

# ---------------------------------------------------------------------------
# HELPERS — RESUMO DE QUALIDADE
# ---------------------------------------------------------------------------


def _summary(qual: dict | None = None, ctx: dict | None = None) -> dict:
    return build_quality_summary({"qual": qual or {}, "ctx": ctx or {}})


def _event_base() -> dict:
    return {
        "tipo_evento": "ANALYSIS_TRIGGER",
        "epoch_ms": 1786142460000,
        "preco_fechamento": 64856.34,
        "fluxo_continuo": {},
        "orderbook_data": {},
        "ml_features": {},
        "multi_tf": {},
        "historical_vp": {},
        "derivatives": {},
        "market_context": {},
        "market_environment": {},
    }


def _event_full_healthy() -> dict:
    """Evento completo: latência GOOD + calendário com liquidez NORMAL."""
    ev = _event_base()
    ev["institutional_analytics"] = {
        "quality": {
            "latency": {
                "latency_ms": 300,
                "latency_category": "GOOD",
                "data_freshness": "REAL_TIME",
                "is_acceptable": True,
                "is_stale": False,
            },
            "calendar": {
                "expected_liquidity": "NORMAL",
                "is_us_holiday": 0,
            },
        }
    }
    return ev


# ---------------------------------------------------------------------------
# HELPERS — CAMINHO REAL DO ORDERBOOK (mo._enrich_signal)
# ---------------------------------------------------------------------------


class _FakeTimeManager:
    tz_utc = timezone.utc

    def from_timestamp_ms(self, epoch_ms: int, tz) -> datetime:
        return datetime.fromtimestamp(epoch_ms / 1000.0, tz=tz)

    def now_utc_iso(self, timespec: str = "seconds") -> str:
        return datetime.now(self.tz_utc).isoformat(timespec=timespec)


@dataclass
class _LevelsStub:
    last_event: Optional[Dict[str, Any]] = None

    def add_from_event(self, evt: Dict[str, Any]) -> None:
        self.last_event = evt


@dataclass
class _EventSaverStub:
    saved_events: List[Dict[str, Any]] = field(default_factory=list)

    def save_event(self, evt: Dict[str, Any]) -> None:
        self.saved_events.append(evt)


@dataclass
class _EventBusStub:
    published: List[Dict[str, Any]] = field(default_factory=list)

    def publish(self, topic: str, evt: Dict[str, Any]) -> None:
        self.published.append({"topic": topic, "event": evt})


@dataclass
class _FakeBot:
    symbol: str = "BTCUSDT"
    window_count: int = 5
    time_manager: Any = field(default_factory=_FakeTimeManager)
    ny_tz = NY_TZ
    institutional_analytics: Any = None
    orderbook_fetch_failures: int = 0
    volume_history: deque = field(default_factory=lambda: deque(maxlen=100))
    volatility_history: deque = field(default_factory=lambda: deque(maxlen=100))
    levels: Any = field(default_factory=_LevelsStub)
    event_bus: Any = field(default_factory=_EventBusStub)
    event_saver: Any = field(default_factory=_EventSaverStub)
    _sent_triggers: set = field(default_factory=set)
    _ai_pool_lock: threading.Lock = field(default_factory=threading.Lock)

    def _validate_flow_metrics(self, flow_metrics: Dict[str, Any], valid_window_data: List[Dict[str, Any]]) -> bool:
        return True

    def _build_institutional_event(self, signal: Dict[str, Any]) -> Dict[str, Any]:
        return {"wrapped": signal.copy()}

    def _log_event(self, evt: Dict[str, Any]) -> None:
        pass


def _ob_event_with_source(source: str, *, has_cached: bool = False, has_stale: bool = False) -> dict:
    return {
        "is_valid": True,
        "orderbook_data": {
            "bid_depth_usd": 1000.0,
            "ask_depth_usd": 800.0,
            "imbalance": 0.2,
            "mid": 100.0,
            "spread": 0.5,
            "spread_percent": 0.005,
        },
        "spread_metrics": {
            "mid": 100.0,
            "spread": 0.5,
            "spread_percent": 0.005,
            "bid_depth_usd": 1000.0,
            "ask_depth_usd": 800.0,
        },
        "order_book_depth": {"L5": {"bids": 1000.0, "asks": 800.0, "imbalance": 0.2}},
        "spread_analysis": {"current_spread_bps": 50.0},
        "depth_metrics": {
            "bid_liquidity_top5": 1000.0,
            "ask_liquidity_top5": 800.0,
            "depth_imbalance": 0.2,
        },
        "market_impact_buy": {"100k": {"move_usd": 1.0, "bps": 10.0}},
        "market_impact_sell": {"100k": {"move_usd": 1.5, "bps": 15.0}},
        "data_quality": {
            "is_valid": True,
            "data_source": source,
            "age_seconds": 0.1,
        },
        "health_stats": {
            "has_cached_data": has_cached,
            "has_stale_data": has_stale,
            "cache_hits": 0,
            "stale_data_uses": 0,
            "cache_age_seconds": None if not has_cached else 0.2,
            "stale_age_seconds": None if not has_stale else 5.0,
        },
    }


def _eligible_continuity(close_ms: int) -> dict:
    from common.continuity_quality import STATUS_FULL, stamp_window_quality

    seg_id = f"BTCUSDT:fut_agg:e000001:{close_ms - 180_000}"
    return stamp_window_quality(
        connection_epoch=1,
        segment_id=seg_id,
        window_uid=f"{seg_id}:w{close_ms}",
        window_start_ms=close_ms - 60_000,
        window_end_ms=close_ms,
        closed_at_ms=close_ms,
        status=STATUS_FULL,
        quality_known=True,
        quality_reasons=[],
        coverage={
            "observed_trade_count": 10,
            "observed_agg_id_count": 10,
            "first_trade_id": 1,
            "last_trade_id": 10,
            "first_trade_ts": close_ms - 59_000,
            "last_trade_ts": close_ms - 10,
        },
        flow_checkpoint={
            "checkpoint_version": 1,
            "checkpoint_source": "close",
            "checkpoint_ms": close_ms,
            "connection_epoch": 1,
            "segment_id": seg_id,
            "cvd_total": 10.0,
            "cvd_since_segment_start": 10.0,
            "cvd_total_crosses_gap": False,
            "cvd_segment_crosses_gap": False,
            "cvd_reset_in_segment": False,
            "flow_window_integrity": {
                "1m": {"status": "FULL"},
                "5m": {"status": "FULL"},
                "15m": {"status": "FULL"},
            },
        },
        no_gap=True,
    ).to_dict()


def _enrich_signal_with_ob_source(source: str, *, has_cached: bool = False, has_stale: bool = False) -> dict:
    """Executa o caminho REAL de produção: mo._enrich_signal + event bus."""
    bot = _FakeBot()

    def _accept(sig: Dict[str, Any]) -> Dict[str, Any]:
        return {"validated": True}

    import market_orchestrator.market_orchestrator as _mo

    _orig_validator = None
    try:
        _orig_validator = _mo.validator.validate_and_clean
    except Exception:
        pass

    import market_orchestrator.market_orchestrator as _mo2
    monkey = pytest.MonkeyPatch()
    monkey.setattr(_mo2.validator, "validate_and_clean", _accept)
    monkey.setattr(_mo2, "adicionar_memoria_evento", lambda *a, **k: None)
    monkey.setattr(_mo2, "obter_memoria_eventos", lambda n=4: [])

    base = {
        "tipo_evento": "ABSORÇÃO",
        "resultado_da_batalha": "Demanda Forte",
        "descricao": "Evento de teste",
        "delta": 10.0,
        "volume_total": 100.0,
        "volume_compra": 70.0,
        "volume_venda": 30.0,
        "ativo": "BTCUSDT",
        "continuity": _eligible_continuity(1_700_000_000_000),
    }

    try:
        _mo2.EnhancedMarketBot._enrich_signal(
            bot,
            base,
            {"dummy": True},
            {"dummy_flow": True},
            total_buy_volume=70.0,
            total_sell_volume=30.0,
            macro_context={"market_context": {}, "market_environment": {}},
            close_ms=1_700_000_000_000,
            ml_payload={"price_features": {}, "volume_features": {}, "microstructure": {}},
            enriched_snapshot={"ohlc": {"close": 100.0}, "volume_total": 100.0, "delta_fechamento": 10.0},
            contextual_snapshot={},
            ob_event=_ob_event_with_source(source, has_cached=has_cached, has_stale=has_stale),
            valid_window_data=[{"p": 100.0, "q": 1.0, "T": 1234567890}],
            support_resistance={},
            defense_zones_data={},
        )
    finally:
        monkey.undo()
        if _orig_validator is not None:
            try:
                _mo.validator.validate_and_clean = _orig_validator
            except Exception:
                pass

    assert bot.event_bus.published, "nenhum evento publicado"
    return bot.event_bus.published[0]["event"]


# ---------------------------------------------------------------------------
# CASO A — LIQUIDEZ NORMAL CONHECIDA
# ---------------------------------------------------------------------------


def test_caso_a_normal_liquidity_not_penalized():
    s = _summary({"lat": "GOOD", "liq": "NORMAL"})
    assert s["reliable"] is True
    assert s["confidence_cap"] == 1.0
    assert s["issues"] == []


# ---------------------------------------------------------------------------
# CASO B — LIQUIDEZ RUIM (REDUCED canônico do produtor)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("liq,cap", [("REDUCED", 0.8), ("LOW", 0.7), ("VERY_LOW", 0.5)])
def test_caso_b_bad_liquidity_propagates_issue_and_cap(liq, cap):
    s = _summary({"lat": "GOOD", "liq": liq})
    assert s["confidence_cap"] == cap
    assert s["reliable"] is False
    assert any("liquidez" in i.lower() for i in s["issues"])


# ---------------------------------------------------------------------------
# CASO C — LIQUIDEZ AUSENTE -> FAIL-CLOSED
# ---------------------------------------------------------------------------


def test_caso_c_missing_liquidity_is_fail_closed():
    s = _summary({"lat": "GOOD"})
    assert s["confidence_cap"] < 1.0
    assert s["reliable"] is False
    assert any("liquidez desconhecida" in i.lower() for i in s["issues"])


def test_caso_c_missing_qual_flags_both_axes():
    s = _summary({})
    assert any("latência desconhecida" in i.lower() for i in s["issues"])
    assert any("liquidez desconhecida" in i.lower() for i in s["issues"])


def test_caso_c_builder_emits_explicit_normal_liquidity():
    # Reseta cache de ctx estático (padrão do repo — ver
    # test_latency_reliability_regression.py CASO D): outro teste pode
    # ter deixado _last_static_ctx preenchido e tornar o payload "cached".
    bcp._last_static_ctx = {}
    bcp._last_static_ts = 0
    payload = build_compact_payload(_event_full_healthy())
    assert payload["qual"]["liq"] == "NORMAL"
    assert payload["summary"]["quality"]["reliable"] is True
    assert payload["summary"]["quality"]["confidence_cap"] == 1.0


# ---------------------------------------------------------------------------
# CASO D — LIVE NÃO É STALE; G/H — DISPONIBILIDADE ≠ USO
# ---------------------------------------------------------------------------


def test_caso_d_live_source_keeps_live_quality_even_with_available_slots():
    evt = _enrich_signal_with_ob_source("live", has_cached=True, has_stale=True)
    assert evt["orderbook_quality"] == "live"
    assert evt["orderbook_data"]["data_source"] == "live"


# ---------------------------------------------------------------------------
# CASO E — STALE NÃO PODE SER PROMOVIDO A LIVE
# ---------------------------------------------------------------------------


def test_caso_e_stale_source_is_not_live():
    evt = _enrich_signal_with_ob_source("stale", has_stale=True)
    assert evt["orderbook_quality"] != "live"


# ---------------------------------------------------------------------------
# CASO F — COMPRESSOR v3 É LEGADO; CAMINHO ATIVO É build_compact_payload
# ---------------------------------------------------------------------------


def test_caso_k_active_payload_path_is_build_compact_payload():
    from market_orchestrator.ai.ai_runner import AIRunner

    runner = AIRunner.create()
    assert runner._payload_builder is build_compact_payload


def test_caso_f_compressor_v3_not_imported_by_production():
    # Prova em subprocesso com interpretador limpo: sys.modules é global e
    # qualquer outro teste pode importar o v3 (poluição de ordem).
    import subprocess
    import sys as _sys

    root = str(Path(__file__).resolve().parents[2])
    code = (
        "import market_orchestrator.ai.ai_runner; import sys; "
        "print('market_orchestrator.ai.payload_compressor_v3' in sys.modules)"
    )
    out = subprocess.run(
        [_sys.executable, "-c", code],
        cwd=root,
        capture_output=True,
        text=True,
    )
    assert out.returncode == 0, out.stderr
    assert out.stdout.strip() == "False"


# ---------------------------------------------------------------------------
# CASO I — FALLBACK REST / CIRCUIT OPEN -> DEGRADADO (não live)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("source", ["fallback_rest", "circuit_open", "unknown", "external"])
def test_caso_i_non_live_sources_are_not_labeled_live(source):
    evt = _enrich_signal_with_ob_source(source)
    assert evt["orderbook_quality"] != "live"


def test_caso_i2_unmapped_new_source_is_fail_closed():
    # Fonte desconhecida/futura: NÃO pode virar "live" (fail-closed estrito
    # do mapeamento: só match exato com "live" produz "live"). Deve cair na
    # tier degradada padrão E preservar a origem real no payload da IA.
    src = "weird_new_source_v2"
    evt = _enrich_signal_with_ob_source(src)
    assert evt["orderbook_quality"] != "live"
    assert evt["orderbook_quality"] == "unknown"
    assert evt["orderbook_data"]["data_source"] == src
    bcp._last_static_ctx = {}
    bcp._last_static_ts = 0
    payload = build_compact_payload(evt)
    assert payload["qual"].get("src") == src
    q = payload["summary"]["quality"]
    assert q["reliable"] is False
    assert q["confidence_cap"] <= 0.8


# ---------------------------------------------------------------------------
# CASO J — EMERGENCY
# ---------------------------------------------------------------------------


def test_caso_j_emergency_source_maps_to_emergency():
    evt = _enrich_signal_with_ob_source("emergency")
    assert evt["orderbook_quality"] == "emergency"


# ---------------------------------------------------------------------------
# SCORES — orderbook ausente não pode render reliability plena
# ---------------------------------------------------------------------------


def test_caso_k_missing_orderbook_quality_penalizes_reliability():
    ev = _event_base()
    ev.pop("orderbook_data", None)
    enrich_signal(ev)
    assert ev["reliability_score"] < 10.0


def test_caso_n_enricher_default_unknown_has_same_weight_as_cache():
    # Ausência total de orderbook_quality -> default "unknown" com o MESMO
    # peso -1.5 do tier degradado: score idêntico ao de "cache" (origem
    # real) e ao de "unknown" explícito — diferença apenas de rótulo.
    ev_cache = _event_base()
    ev_cache["orderbook_quality"] = "cache"
    enrich_signal(ev_cache)
    ev_unknown = _event_base()
    ev_unknown["orderbook_quality"] = "unknown"
    enrich_signal(ev_unknown)
    ev_missing = _event_base()
    enrich_signal(ev_missing)
    assert ev_cache["reliability_score"] == 8.5
    assert ev_unknown["reliability_score"] == 8.5
    assert ev_missing["reliability_score"] == 8.5


def test_caso_k2_live_orderbook_quality_keeps_full_reliability():
    ev = _event_base()
    ev["orderbook_quality"] = "live"
    enrich_signal(ev)
    assert ev["reliability_score"] == 10.0


# ---------------------------------------------------------------------------
# CASO L — FONTE DEGRADADA CHEGA AO SUMMARY DA IA
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "src,cap_expected,keyword",
    [
        ("stale", 0.8, "stale"),
        ("fallback_rest", 0.8, "fallback"),
        ("circuit_open", 0.8, "circuit"),
        ("cache", 0.9, "cache"),
        ("emergency", 0.5, "indisponível"),
        ("external", 0.8, "externa"),
        ("unknown", 0.8, "desconhecida"),
    ],
)
def test_caso_l_degraded_source_reaches_ai_summary(src, cap_expected, keyword):
    s = _summary({"lat": "GOOD", "liq": "NORMAL", "src": src})
    assert s["reliable"] is False
    assert s["confidence_cap"] <= cap_expected
    assert any(keyword in i.lower() for i in s["issues"])


def test_caso_l_builder_propagates_stale_source_into_qual():
    bcp._last_static_ctx = {}
    bcp._last_static_ts = 0
    ev = _event_full_healthy()
    ev["orderbook_data"] = {"data_source": "stale", "bid_depth_usd": 1000.0}
    payload = build_compact_payload(ev)
    assert payload["qual"].get("src") == "stale"
    q = payload["summary"]["quality"]
    assert q["reliable"] is False
    assert any("stale" in i.lower() for i in q["issues"])


# ---------------------------------------------------------------------------
# CASO M — FONTE LIVE: SEM ISSUE DE FRESHNESS
# ---------------------------------------------------------------------------


def test_caso_m_live_source_no_freshness_issue():
    s = _summary({"lat": "GOOD", "liq": "NORMAL", "src": "live"})
    assert s["reliable"] is True
    assert s["confidence_cap"] == 1.0
    assert not any("stale" in i.lower() or "fallback" in i.lower() for i in s["issues"])


# ---------------------------------------------------------------------------
# ORDERBOOK FRESHNESS PARA DECISAO (fresh_for_decision != is_valid)
# Contrato: validade estrutural do snapshot e separada de freshness; limite
# explicito ORDERBOOK_DECISION_MAX_AGE_SEC; idade desconhecida => fail-closed;
# book stale/ausente/invalido nunca alimenta features nem gera sinal/ordem.
# ---------------------------------------------------------------------------
import time as _time  # noqa: E402  # import após testes e sys.path.insert na linha 50
from unittest.mock import MagicMock  # noqa: E402  # import após testes e sys.path.insert na linha 50

import market_orchestrator.orderbook.orderbook_wrapper as obw  # noqa: E402  # import após testes e sys.path.insert na linha 50
from market_orchestrator.signals.signal_processor import process_signals  # noqa: E402  # import após testes e sys.path.insert na linha 50


@dataclass
class _ObBot:
    symbol: str = "BTCUSDT"
    market_symbol: str = "BTCUSDT"
    window_count: int = 3
    should_stop: bool = False
    is_cleaning_up: bool = False
    orderbook_analyzer: Any = None
    last_valid_orderbook: Optional[Dict[str, Any]] = None
    last_valid_orderbook_time: float = 0.0
    orderbook_fetch_failures: int = 0
    orderbook_emergency_mode: bool = True
    _orderbook_refresh_lock: Any = field(default_factory=threading.Lock)
    _orderbook_background_refresh: bool = False
    _orderbook_bg_min_interval: float = 999.0
    _last_async_ob_refresh: float = 0.0
    _orderbook_refresh_thread: Any = None
    orderbook_top_n: int = 20
    orderbook_limit: int = 100


def _live_event(exchange_ms: int, bid: float = 15000.0, ask: float = 16000.0) -> dict:
    return {
        "is_valid": True,
        "timestamps": {"exchange_ms": exchange_ms, "received_ms": exchange_ms + 10},
        "orderbook_data": {"bid_depth_usd": bid, "ask_depth_usd": ask},
        "data_quality": {"is_valid": True, "data_source": "live", "age_seconds": 0.0},
    }


def _seed_cache(bot: _ObBot, exchange_ms: int, age_s: float) -> None:
    bot.last_valid_orderbook = _live_event(exchange_ms, bid=18000.0, ask=19000.0)
    bot.last_valid_orderbook_time = _time.time() - age_s


def test_ob_fresh_live_fetch_is_fresh_for_decision(monkeypatch):
    bot = _ObBot()
    close_ms = int(_time.time() * 1000)
    evt = _live_event(close_ms + 120)
    monkeypatch.setattr(obw, "run_orderbook_analyze", lambda *_a, **_k: evt)
    out = obw.fetch_orderbook_with_retry(bot, close_ms=close_ms, timeout_sec=1.5)
    assert out["source"] == "live_sync"
    assert out["fresh_for_decision"] is True
    assert out["stale_reason"] is None
    assert out["age_at_consume_ms"] is not None
    assert out["orderbook_freshness"]["decision_max_age_ms"] == 15_000
    assert out["data_quality"]["fresh_for_decision"] is True


def test_ob_fresh_cache_within_decision_limit_is_allowed(monkeypatch):
    bot = _ObBot()
    close_ms = int(_time.time() * 1000)
    _seed_cache(bot, close_ms - 2500, 2.5)
    monkeypatch.setattr(obw, "run_orderbook_analyze", lambda *_a, **_k: None)
    out = obw.fetch_orderbook_with_retry(bot, close_ms=close_ms, timeout_sec=1.5)
    assert out["source"] == "cache_bg"
    assert out["fresh_for_decision"] is True
    assert out["stale_reason"] is None
    assert 2000 <= out["age_at_consume_ms"] <= 15_000
    assert out["is_valid"] is True


def test_ob_stale_cache_is_valid_structurally_but_not_fresh(monkeypatch):
    bot = _ObBot()
    close_ms = int(_time.time() * 1000)
    # 61s < ORDERBOOK_FALLBACK_MAX_AGE (retencao) mas >> limite de decisao
    _seed_cache(bot, close_ms - 61_000, 61.0)
    monkeypatch.setattr(obw, "run_orderbook_analyze", lambda *_a, **_k: None)
    out = obw.fetch_orderbook_with_retry(bot, close_ms=close_ms, timeout_sec=1.5)
    assert out["is_valid"] is True  # validade estrutural preservada
    assert out["fresh_for_decision"] is False
    assert out["stale_reason"] == "ORDERBOOK_CACHE_STALE"
    assert out["age_at_consume_ms"] >= 61_000
    assert out["orderbook_freshness"]["is_structurally_valid"] is True


def test_ob_rejected_fetch_with_stale_cache_reproduces_w0020_w0021(monkeypatch):
    bot = _ObBot()
    close_ms = int(_time.time() * 1000)
    _seed_cache(bot, close_ms - 59_000, 61.2)
    rejected = _live_event(close_ms + 3387, bid=50000.0, ask=55000.0)
    monkeypatch.setattr(obw, "run_orderbook_analyze", lambda *_a, **_k: rejected)
    out = obw.fetch_orderbook_with_retry(bot, close_ms=close_ms, timeout_sec=1.5)
    assert out["source"] == "cache_bg"
    assert out["orderbook_data"]["bid_depth_usd"] == 18000.0  # nao o rejeitado
    assert out["fresh_for_decision"] is False
    assert out["stale_reason"] == "FETCH_OFFSET_EXCEEDED_CACHE_STALE"


def test_ob_legacy_captured_cache_bg_event_is_stale_in_replay():
    # Forma exata do ob_event capturado em W0021 (sem campos novos).
    legacy = {
        "is_valid": True,
        "source": "cache_bg",
        "cache_age_ms": 58473,
        "snapshot_offset_ms": 58473,
        "timestamps": {"exchange_ms": 1797507121527},
        "orderbook_data": {"bid_depth_usd": 18000.0, "ask_depth_usd": 19000.0},
        "data_quality": {"is_valid": True, "data_source": "cache", "age_seconds": 61.16},
    }
    res = obw.evaluate_orderbook_freshness(legacy, close_ms=1797507180000)
    assert res["fresh_for_decision"] is False
    assert res["stale_reason"] == "ORDERBOOK_CACHE_STALE"
    assert res["age_at_consume_ms"] >= 61_000
    live_legacy = {
        "is_valid": True,
        "source": "live_sync",
        "timestamps": {"exchange_ms": 1797507060763},
        "orderbook_data": {"bid_depth_usd": 15000.0, "ask_depth_usd": 16000.0},
        "data_quality": {"is_valid": True, "data_source": "live", "age_seconds": 0.0},
    }
    res_ok = obw.evaluate_orderbook_freshness(live_legacy, close_ms=1797507060000)
    assert res_ok["fresh_for_decision"] is True


@pytest.mark.parametrize("emergency_mode", [True, False])
def test_ob_absent_cache_never_fabricates_neutral_depth(monkeypatch, emergency_mode):
    bot = _ObBot(orderbook_emergency_mode=emergency_mode)
    close_ms = int(_time.time() * 1000)
    monkeypatch.setattr(obw, "run_orderbook_analyze", lambda *_a, **_k: None)
    out = obw.fetch_orderbook_with_retry(bot, close_ms=close_ms, timeout_sec=1.5)
    assert out["fresh_for_decision"] is False
    assert out["stale_reason"] in ("ORDERBOOK_UNAVAILABLE", "ORDERBOOK_INVALID")
    assert out["orderbook_data"] == {}
    assert out["spread_metrics"] == {}
    assert "1000.0" not in repr(out.get("orderbook_data")) + repr(out.get("spread_metrics"))
    assert out["age_at_consume_ms"] is None


def test_ob_unknown_age_is_fail_closed():
    no_ts = {
        "is_valid": True,
        "source": "live_sync",
        "orderbook_data": {"bid_depth_usd": 15000.0, "ask_depth_usd": 16000.0},
    }
    res = obw.evaluate_orderbook_freshness(no_ts, close_ms=1_700_000_000_000)
    assert res["fresh_for_decision"] is False
    assert res["stale_reason"] == "ORDERBOOK_AGE_UNKNOWN"
    assert res["age_at_consume_ms"] is None
    bad_ts = dict(no_ts, timestamps={"exchange_ms": None})
    assert obw.evaluate_orderbook_freshness(bad_ts, close_ms=1_700_000_000_000)[
        "stale_reason"
    ] == "ORDERBOOK_AGE_UNKNOWN"
    assert obw.evaluate_orderbook_freshness(None)["fresh_for_decision"] is False
    assert obw.evaluate_orderbook_freshness({})["stale_reason"] == "ORDERBOOK_UNAVAILABLE"


def test_ob_decision_limit_is_explicit_and_independent_of_fetch_offset_sla():
    import config as _cfg

    assert obw.get_orderbook_decision_max_age_ms() == int(
        _cfg.ORDERBOOK_DECISION_MAX_AGE_SEC * 1000
    )
    assert obw.get_orderbook_decision_max_age_ms() != int(
        _cfg.ORDERBOOK_SYNC_TIMEOUT_SEC * 1000
    )
    assert obw.get_orderbook_decision_max_age_ms() < int(
        _cfg.ORDERBOOK_FALLBACK_MAX_AGE * 1000
    )
    ev = _live_event(1_700_000_000_000)
    ok = obw.evaluate_orderbook_freshness(
        ev, close_ms=1_700_000_000_000, consumed_at_ms=1_700_000_014_000
    )
    bad = obw.evaluate_orderbook_freshness(
        ev, close_ms=1_700_000_000_000, consumed_at_ms=1_700_000_016_000
    )
    assert ok["fresh_for_decision"] is True
    assert bad["fresh_for_decision"] is False


def _stale_freshness() -> dict:
    return {
        "consumed": True,
        "source": "cache_bg",
        "is_structurally_valid": True,
        "age_at_consume_ms": 61_908,
        "decision_max_age_ms": 15_000,
        "fresh_for_decision": False,
        "stale_reason": "FETCH_OFFSET_EXCEEDED_CACHE_STALE",
    }


def _run_process_signals(orderbook_freshness, ob_event):
    close_ms = 1_700_000_000_000
    bot = MagicMock()
    bot.symbol = "BTCUSDT"
    bot.window_count = 7
    bot.time_manager.now_utc_iso.return_value = "2026-12-17T00:00:00+00:00"
    bot.pattern_ohlc_history = []
    pipeline = MagicMock()
    pipeline.get_final_features.return_value = {
        "ml_features": {},
        "enriched": {"ohlc": {"close": 100.0}},
        "contextual": {},
    }
    pipeline.df = None
    signals = [
        {
            "tipo_evento": "Absorção",
            "resultado_da_batalha": "Absorção de Venda",
            "is_signal": True,
            "delta": 3.0,
            "volume_total": 10.0,
        }
    ]
    process_signals(
        bot,
        signals,
        pipeline,
        {},
        {},
        {"mtf_trends": {}},
        ob_event,
        {"ohlc": {"close": 100.0}, "volume_total": 10.0},
        close_ms,
        6.5,
        3.5,
        [{"p": 100.0, "q": 1.0, "T": close_ms - 10}],
        continuity_quality=_eligible_continuity(close_ms),
        orderbook_freshness=orderbook_freshness,
    )
    return bot, signals


def test_stale_book_blocks_signal_keeps_trade_continuity_full_and_hides_book():
    stale_book = _live_event(1_699_999_940_000, bid=18000.0, ask=19000.0)
    bot, signals = _run_process_signals(_stale_freshness(), stale_book)
    for sig in signals:
        assert sig["continuity"]["status"] == "FULL"  # trades continuam FULL
        assert sig["continuity"]["decision_eligible"] is True
        assert sig["decision_eligible"] is False
        assert sig["publish_disposition"] == "AUDIT_ONLY"
        assert sig["orderbook_freshness"]["fresh_for_decision"] is False
        assert sig["orderbook_freshness"]["stale_reason"].endswith("CACHE_STALE")
    # book stale nao vaza para o enriquecimento do sinal
    assert bot._enrich_signal.called
    for call in bot._enrich_signal.call_args_list:
        assert call.args[10] == {}
    bot._process_institutional_alerts.assert_not_called()


def test_stale_book_gate_publishes_only_signal_audit_never_signal():
    bot = _FakeBot()
    close_ms = 1_700_000_000_000
    stale = _stale_freshness()
    base = {
        "tipo_evento": "ABSORÇÃO",
        "resultado_da_batalha": "Demanda Forte",
        "descricao": "Evento de teste",
        "delta": 10.0,
        "volume_total": 100.0,
        "volume_compra": 70.0,
        "volume_venda": 30.0,
        "ativo": "BTCUSDT",
        "continuity": _eligible_continuity(close_ms),
        "orderbook_freshness": stale,
    }
    mo.EnhancedMarketBot._enrich_signal(
        bot, base, {}, {}, 70.0, 30.0, {}, close_ms, {}, {}, {}, {}, [], {}, {}
    )
    topics = [p["topic"] for p in bot.event_bus.published]
    assert topics == ["signal_audit"]
    audit = bot.event_bus.published[0]["event"]
    assert audit["decision_eligible"] is False
    assert audit["publish_disposition"] == "AUDIT_ONLY"
    assert "ORDERBOOK_STALE" in audit["gate_reason"]
    assert audit["continuity"]["status"] == "FULL"
    assert audit["orderbook_freshness"]["fresh_for_decision"] is False


def test_book_independent_path_is_preserved_when_book_not_consumed():
    # Sem book consumido (orderbook_freshness=None, ob_event={}): comportamento
    # original preservado; elegibilidade depende apenas da continuidade.
    bot, signals = _run_process_signals(None, {})
    for sig in signals:
        assert sig["decision_eligible"] is True
        assert sig.get("publish_disposition") != "AUDIT_ONLY"
        assert "orderbook_freshness" not in sig
    bot._process_institutional_alerts.assert_called_once()
    # e com book fresco o caminho continua elegivel
    fresh = dict(_stale_freshness(), fresh_for_decision=True, stale_reason=None, age_at_consume_ms=700)
    bot2, signals2 = _run_process_signals(fresh, _live_event(1_700_000_000_500))
    for sig in signals2:
        assert sig["decision_eligible"] is True
        assert sig["orderbook_freshness"]["fresh_for_decision"] is True
    bot2._process_institutional_alerts.assert_called_once()
