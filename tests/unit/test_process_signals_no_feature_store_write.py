"""Testes estruturais: as features de cada janela sao gravadas uma unica vez.

Defeito 4: process_signals (signal_processor.py) e process_window
(window_processor.py) gravavam a mesma janela no FeatureStore, gerando duas
linhas por janela no Parquet. Estes testes leem o codigo-fonte com ast; nao
executam o robo nem tocam em Parquet ou banco.
"""

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SIGNAL_PROCESSOR = ROOT / "market_orchestrator" / "signals" / "signal_processor.py"
WINDOW_PROCESSOR = ROOT / "market_orchestrator" / "windows" / "window_processor.py"


def _save_features_calls(path):
    text = path.read_text(encoding="utf-8", errors="replace").lstrip("\ufeff")
    tree = ast.parse(text)
    lines = []
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "save_features"
        ):
            lines.append(node.lineno)
    return lines


def test_process_signals_does_not_persist_features():
    assert _save_features_calls(SIGNAL_PROCESSOR) == []


def test_window_processor_persists_features_exactly_once():
    assert len(_save_features_calls(WINDOW_PROCESSOR)) == 1