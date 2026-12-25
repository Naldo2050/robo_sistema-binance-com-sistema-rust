"""Testes unitários para a auditoria de status do backend nativo Rust."""

import logging
from unittest.mock import MagicMock, patch

from common.backend_status import get_native_backend_status, log_native_backend_status


def test_native_backend_status_both_active(monkeypatch):
    """Cenário 1: ambos os módulos nativos carregados com sucesso."""
    monkeypatch.setattr("orderbook_analyzer.core._rust_microstructure", lambda *a, **k: {})
    monkeypatch.setattr("market_analysis.liquidity_heatmap._rust_heatmap_groups", lambda *a, **k: {})
    monkeypatch.setattr("importlib.metadata.version", lambda name: "0.1.1")

    res = get_native_backend_status()
    assert res["status"] == "ATIVO"
    assert res["orderbook_microstructure"] is True
    assert res["liquidity_heatmap"] is True
    assert res["version"] == "0.1.1"

    with patch("common.backend_status.logger.info") as mock_info:
        logged = log_native_backend_status()
        assert logged["status"] == "ATIVO"
        mock_info.assert_called_once()
        assert "ATIVO" in mock_info.call_args[0][0]


def test_native_backend_status_both_none(monkeypatch):
    """Cenário 2: ambos os módulos nativos ausentes (fallback Python puro total)."""
    monkeypatch.setattr("orderbook_analyzer.core._rust_microstructure", None)
    monkeypatch.setattr("market_analysis.liquidity_heatmap._rust_heatmap_groups", None)

    res = get_native_backend_status()
    assert res["status"] == "AUSENTE"
    assert res["orderbook_microstructure"] is False
    assert res["liquidity_heatmap"] is False

    with patch("common.backend_status.logger.warning") as mock_warn:
        logged = log_native_backend_status()
        assert logged["status"] == "AUSENTE"
        mock_warn.assert_called_once()
        assert "AUSENTE" in mock_warn.call_args[0][0]


def test_native_backend_status_only_orderbook_active(monkeypatch):
    """Cenário 3: apenas orderbook ativo, heatmap em fallback Python puro."""
    monkeypatch.setattr("orderbook_analyzer.core._rust_microstructure", lambda *a, **k: {})
    monkeypatch.setattr("market_analysis.liquidity_heatmap._rust_heatmap_groups", None)
    monkeypatch.setattr("importlib.metadata.version", lambda name: "0.1.1")

    res = get_native_backend_status()
    assert res["status"] == "PARCIAL"
    assert res["orderbook_microstructure"] is True
    assert res["liquidity_heatmap"] is False

    with patch("common.backend_status.logger.warning") as mock_warn:
        logged = log_native_backend_status()
        assert logged["status"] == "PARCIAL"
        mock_warn.assert_called_once()
        assert "PARCIAL" in mock_warn.call_args[0][0]


def test_native_backend_status_only_heatmap_active(monkeypatch):
    """Cenário 4: apenas heatmap ativo, orderbook em fallback Python puro."""
    monkeypatch.setattr("orderbook_analyzer.core._rust_microstructure", None)
    monkeypatch.setattr("market_analysis.liquidity_heatmap._rust_heatmap_groups", lambda *a, **k: {})
    monkeypatch.setattr("importlib.metadata.version", lambda name: "0.1.1")

    res = get_native_backend_status()
    assert res["status"] == "PARCIAL"
    assert res["orderbook_microstructure"] is False
    assert res["liquidity_heatmap"] is True

    with patch("common.backend_status.logger.warning") as mock_warn:
        logged = log_native_backend_status()
        assert logged["status"] == "PARCIAL"
        mock_warn.assert_called_once()
        assert "PARCIAL" in mock_warn.call_args[0][0]


def test_native_backend_status_handles_unexpected_exception(monkeypatch):
    """Cenário 5: falha defensiva durante inspeção nunca derruba o robô."""
    def _exploding_status():
        raise RuntimeError("Falha inesperada no runtime")

    monkeypatch.setattr("common.backend_status.get_native_backend_status", _exploding_status)

    # Nunca deve lançar exceção
    res = log_native_backend_status()
    assert res["status"] == "AUSENTE"
    assert res["orderbook_microstructure"] is False
    assert res["liquidity_heatmap"] is False
    assert "error" in res
