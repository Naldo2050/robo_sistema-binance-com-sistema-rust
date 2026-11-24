"""Status e auditoria em runtime dos módulos nativos compilados em Rust."""

from __future__ import annotations

import importlib.metadata
import logging
from typing import Any, Dict

logger = logging.getLogger(__name__)


def get_native_backend_status() -> Dict[str, Any]:
    """
    Inspeciona defensivamente se as extensões nativas em Rust estão carregadas
    ou se os módulos estão operando com fallback em Python puro.

    Nomes reais de fallback auditados:
      - orderbook_analyzer.core._rust_microstructure
      - market_analysis.liquidity_heatmap._rust_heatmap_groups
    """
    try:
        import orderbook_analyzer.core as ob_core
        import market_analysis.liquidity_heatmap as hm_mod

        ob_active = getattr(ob_core, "_rust_microstructure", None) is not None
        hm_active = getattr(hm_mod, "_rust_heatmap_groups", None) is not None

        pkg_version = None
        for dist_name in ("robo-sistema-binance-native", "robo_sistema_binance_native"):
            try:
                pkg_version = importlib.metadata.version(dist_name)
                break
            except Exception:
                continue

        if ob_active and hm_active:
            status = "ATIVO"
        elif ob_active or hm_active:
            status = "PARCIAL"
        else:
            status = "AUSENTE"

        return {
            "status": status,
            "orderbook_microstructure": ob_active,
            "liquidity_heatmap": hm_active,
            "version": pkg_version,
        }
    except Exception as exc:
        return {
            "status": "AUSENTE",
            "orderbook_microstructure": False,
            "liquidity_heatmap": False,
            "version": None,
            "error": str(exc),
        }


def log_native_backend_status() -> Dict[str, Any]:
    """
    Registra no startup do robô se as acelerações em Rust estão ativas.

    Classificação:
      - ATIVO: ambas as extensões (microstructure e heatmap) ativas em Rust.
      - PARCIAL: uma extensão ativa e outra em fallback Python.
      - AUSENTE: ambas extensões em fallback Python puro.

    Garantido fail-safe com tratamento total de exceções para nunca interromper o startup.
    """
    try:
        info = get_native_backend_status()
        status = info.get("status", "AUSENTE")
        ver = info.get("version") or "desconhecida"
        ob_active = info.get("orderbook_microstructure", False)
        hm_active = info.get("liquidity_heatmap", False)

        if status == "ATIVO":
            logger.info(
                "⚡ Backend nativo Rust ATIVO (versao=%s | orderbook_microstructure=%s, liquidity_heatmap=%s)",
                ver,
                ob_active,
                hm_active,
            )
        elif status == "PARCIAL":
            logger.warning(
                "⚠️ Backend nativo Rust PARCIAL (versao=%s | orderbook_microstructure=%s, liquidity_heatmap=%s)",
                ver,
                ob_active,
                hm_active,
            )
        else:
            logger.warning(
                "ℹ️ Backend nativo Rust AUSENTE (executando 100% em Python puro com fallbacks de orderbook e heatmap)"
            )
        return info
    except Exception as exc:
        logger.warning(
            "Falha defensiva ao inspecionar backend nativo Rust no startup: %s",
            exc,
        )
        return {
            "status": "AUSENTE",
            "orderbook_microstructure": False,
            "liquidity_heatmap": False,
            "version": None,
            "error": str(exc),
        }
