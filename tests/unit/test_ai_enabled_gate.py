# tests/unit/test_ai_enabled_gate.py
# -*- coding: utf-8 -*-
"""Contrato de AI_ENABLED: opt-in explícito, fail-closed e sem rede.

Cobre:
  a) AI_ENABLED=false + GROQ_API_KEY fictícia: sem analyzer/thread/probe.
  b) AI_ENABLED=false + chave ausente: permanece desativado.
  c) AI_ENABLED=true + chave ausente: indisponível, sem exceção/rede.
  d) AI_ENABLED=true + chave fictícia: somente fluxo mockado prossegue.
  e) flag inválida: erro explícito de configuração (fail-closed).
"""

from __future__ import annotations

import os
import subprocess
import sys
import threading
from pathlib import Path
from unittest.mock import MagicMock

import pytest

import config
from market_orchestrator.ai import ai_runner
from market_orchestrator.ai.ai_runner import (
    initialize_ai_async,
    run_ai_analysis_threaded,
)
from market_orchestrator.market_orchestrator import EnhancedMarketBot

ROOT = Path(__file__).resolve().parents[2]


class _ImmediateThread:
    """Executa o target no mesmo thread, tornando o teste determinístico."""

    def __init__(self, target, daemon=False):
        self._target = target
        self.daemon = daemon

    def start(self):
        self._target()


class _FakeML:
    def predict(self, _payload):
        return {"status": "hybrid_disabled"}


class _FakeRunner:
    def __init__(self, analyzer):
        self.analyzer = analyzer
        self.created = 0

    def create_analyzer(self, **_kwargs):
        self.created += 1
        return self.analyzer


class _FakeBot:
    def __init__(self):
        self.symbol = "BTCUSDT"
        self.should_stop = False
        self.slog = MagicMock()
        self.tracer = MagicMock()
        self._ai_init_lock = threading.Lock()
        self._ai_pool_lock = threading.Lock()
        self.ai_initialization_attempted = False
        self.ai_analyzer = None
        self.ai_runner = None
        self.ai_test_passed = False
        self.ai_thread_pool = []
        self.max_ai_threads = 3
        self.health_monitor = None
        self.ml_engine = None
        self.feature_calc = None
        self.event_saver = MagicMock()


def _install_immediate_threads(monkeypatch):
    monkeypatch.setattr(ai_runner.threading, "Thread", _ImmediateThread)
    monkeypatch.setattr(
        "ml.inference_engine.MLInferenceEngine",
        _FakeML,
    )


@pytest.mark.parametrize("has_key", [True, False])
def test_disabled_never_creates_analyzer_or_thread(monkeypatch, has_key):
    """Caso (a)/(b): flag false vence a presença da chave."""
    monkeypatch.setattr(config, "AI_ENABLED", False)
    monkeypatch.setattr(config, "GROQ_API_KEY", "fake-key" if has_key else None)
    bot = _FakeBot()
    runner = MagicMock()
    bot.ai_runner = runner
    thread_factory = MagicMock()
    monkeypatch.setattr(ai_runner.threading, "Thread", thread_factory)

    initialize_ai_async(bot)

    thread_factory.assert_not_called()
    runner.create_analyzer.assert_not_called()
    assert bot.ai_analyzer is None
    assert bot.ai_test_passed is False
    assert bot.ai_initialization_attempted is False


@pytest.mark.parametrize("has_key", [True, False])
def test_disabled_blocks_direct_execution(monkeypatch, has_key):
    """Defesa no ponto de execução: chamada direta também respeita a flag."""
    monkeypatch.setattr(config, "AI_ENABLED", False)
    monkeypatch.setattr(config, "GROQ_API_KEY", "fake-key" if has_key else None)
    bot = _FakeBot()
    bot.ai_analyzer = MagicMock()
    bot.ai_test_passed = True
    thread_factory = MagicMock()
    monkeypatch.setattr(ai_runner.threading, "Thread", thread_factory)

    run_ai_analysis_threaded(bot, {"tipo_evento": "ABSORCAO"})

    thread_factory.assert_not_called()
    bot.ai_analyzer.analyze.assert_not_called()


def test_orchestrator_setup_is_not_reached_when_disabled(monkeypatch):
    """O gate do orquestrador ocorre antes de _setup_ai."""
    monkeypatch.setattr(config, "AI_ENABLED", False)
    monkeypatch.setattr(config, "GROQ_API_KEY", "fake-key")
    setup = MagicMock(side_effect=AssertionError("setup não deveria rodar"))
    monkeypatch.setattr(EnhancedMarketBot, "_setup_ai", setup)
    bot = object.__new__(EnhancedMarketBot)
    bot.ai_runner = None

    EnhancedMarketBot._initialize_ai_async(bot)
    EnhancedMarketBot._run_ai_analysis_threaded(bot, {"tipo_evento": "ABSORCAO"})

    setup.assert_not_called()


def test_enabled_without_key_stays_unavailable_without_external_call(monkeypatch):
    """Caso (c): true + chave ausente não lança nem chama LLM."""
    monkeypatch.setattr(config, "AI_ENABLED", True)
    monkeypatch.setattr(config, "GROQ_API_KEY", None)
    _install_immediate_threads(monkeypatch)

    bot = _FakeBot()
    analyzer = MagicMock()
    runner = _FakeRunner(analyzer)
    bot.ai_runner = runner

    initialize_ai_async(bot)

    assert runner.created == 1
    assert bot.ai_analyzer is analyzer
    assert bot.ai_test_passed is False

    thread_factory = MagicMock()
    monkeypatch.setattr(ai_runner.threading, "Thread", thread_factory)
    run_ai_analysis_threaded(bot, {"tipo_evento": "ABSORCAO"})

    thread_factory.assert_not_called()
    analyzer.analyze.assert_not_called()


def test_enabled_with_fake_key_only_mocked_flow_proceeds(monkeypatch):
    """Caso (d): true + chave fictícia habilita apenas o fluxo mockado."""
    monkeypatch.setattr(config, "AI_ENABLED", True)
    monkeypatch.setattr(config, "GROQ_API_KEY", "fake-key-for-test")
    _install_immediate_threads(monkeypatch)

    bot = _FakeBot()
    analyzer = MagicMock()
    runner = _FakeRunner(analyzer)
    bot.ai_runner = runner

    initialize_ai_async(bot)

    assert runner.created == 1
    assert bot.ai_analyzer is analyzer
    assert bot.ai_test_passed is True

    # O worker é apenas agendado (thread mockada); nenhuma chamada real ocorre.
    monkeypatch.setattr(
        "market_orchestrator.ai.ai_runner._ai_throttler",
        type("_Allow", (), {"should_call_ai": lambda *a, **k: True})(),
    )
    monkeypatch.setattr(
        "market_orchestrator.ai.ai_runner.create_chart_signal_from_event",
        MagicMock(side_effect=RuntimeError("sem exportação neste teste")),
    )
    thread_factory = MagicMock()
    monkeypatch.setattr(ai_runner.threading, "Thread", thread_factory)

    run_ai_analysis_threaded(bot, {"tipo_evento": "ABSORCAO"})

    thread_factory.assert_called_once()
    analyzer.analyze.assert_not_called()


def _run_config_subprocess(env_overrides):
    env = os.environ.copy()
    # Encoding determinístico: outros testes da suíte podem alterar o locale
    # do processo, e o stderr do filho contém acento ("inválido").
    env.update(
        {"LOAD_DOTENV": "0", "BOT_TEST_MODE": "1", "PYTHONIOENCODING": "utf-8"}
    )
    env.pop("AI_ENABLED", None)
    env.pop("GROQ_API_KEY", None)
    env.update(env_overrides)
    return subprocess.run(
        [sys.executable, "-c", "import config; print(config.AI_ENABLED)"],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=60,
    )


def test_invalid_flag_is_explicit_config_error():
    """Caso (e): valor inválido falha na importação, sem virar True."""
    proc = _run_config_subprocess({"AI_ENABLED": "talvez"})

    assert proc.returncode != 0
    assert "AI_ENABLED" in proc.stderr
    assert "inválido" in proc.stderr


def test_missing_flag_defaults_to_false():
    """Ausência da flag não liga a IA por acidente."""
    proc = _run_config_subprocess({})

    assert proc.returncode == 0, proc.stderr
    assert proc.stdout.strip() == "False"
