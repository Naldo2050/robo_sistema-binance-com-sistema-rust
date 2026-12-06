"""Defeito 5: marca de qualidade das features gravada junto da linha do Parquet.

Sem rede e sem gravar Parquet. Dados de Parquet/banco NAO sao para treinar ML/IA.
"""
import ast
from pathlib import Path

import pytest

WP_PATH = (
    Path(__file__).resolve().parents[2]
    / "market_orchestrator" / "windows" / "window_processor.py"
)

KEYS_OK = {
    "_warmup_ready": False,
    "_ml_usable": True,
    "_features_real_count": 6,
    "_features_default_list": ["rsi", "volume_ratio", "bb_width"],
    "_history_count": 8,
    "_min_history_needed": 21,
}

QUALITY_FIELDS = (
    "warmup_ready", "ml_usable", "features_real_count",
    "default_features", "history_count", "min_history_needed",
)


def _fq(meta):
    from market_orchestrator.windows.window_processor import (
        _feature_quality_columns,
    )
    return _feature_quality_columns(meta)


def test_marks_present_are_copied_faithfully():
    meta = dict(KEYS_OK)
    q = _fq(meta)
    assert q["marked"] is True
    assert q["warmup_ready"] is False
    assert q["ml_usable"] is True
    assert q["features_real_count"] == 6
    assert q["default_features"] == ["rsi", "volume_ratio", "bb_width"]
    assert q["default_features"] is not meta["_features_default_list"]
    assert q["history_count"] == 8
    assert q["min_history_needed"] == 21
    assert meta == KEYS_OK


@pytest.mark.parametrize("meta", [None, {}, "x", []])
def test_absent_marks_become_none_and_not_marked(meta):
    q = _fq(meta)
    assert q["marked"] is False
    for k in QUALITY_FIELDS:
        assert q[k] is None


@pytest.mark.parametrize("bad", [
    {"_warmup_ready": True, "_ml_usable": True},
    {**KEYS_OK, "_warmup_ready": "yes"},
    {**KEYS_OK, "_features_real_count": True},
    {**KEYS_OK, "_features_default_list": None},
])
def test_partial_or_invalid_marks_are_not_marked(bad):
    q = _fq(bad)
    assert q["marked"] is False
    for k in QUALITY_FIELDS:
        assert q[k] is None


def test_featurestore_row_keeps_values_and_adds_quality(tmp_path):
    from data_processing.feature_store import FeatureStore
    from market_orchestrator.windows.window_processor import (
        _feature_quality_columns,
    )
    store = FeatureStore(base_dir=str(tmp_path / "features"))
    feats = {"rsi": 50.0, "volume_ratio": 1.0, "price_close": 100.0}
    row_in = {**feats, "feature_quality": _feature_quality_columns(dict(KEYS_OK))}
    store.save_features("BTCUSDT_1", row_in)
    assert len(store.buffer) == 1
    row = store.buffer[0]
    assert row["rsi"] == 50.0
    assert row["volume_ratio"] == 1.0
    assert row["price_close"] == 100.0
    assert row["feature_quality.marked"] is True
    assert row["feature_quality.warmup_ready"] is False
    assert "rsi" in row["feature_quality.default_features"]
    assert feats == {"rsi": 50.0, "volume_ratio": 1.0, "price_close": 100.0}
    store.buffer.clear()


def test_predict_input_is_not_modified_and_quality_added_once():
    text = WP_PATH.read_text(encoding="utf-8", errors="replace").lstrip("\ufeff")
    tree = ast.parse(text)
    pred = [
        n for n in ast.walk(tree)
        if isinstance(n, ast.Call)
        and getattr(n.func, "id", None) == "predict_up_probability"
    ]
    assert len(pred) >= 1
    for c in pred:
        assert isinstance(c.args[0], ast.Name)
        assert c.args[0].id == "enriched_features"
    for n in ast.walk(tree):
        if isinstance(n, ast.Assign):
            for t in n.targets:
                if (isinstance(t, ast.Subscript)
                        and isinstance(t.value, ast.Name)
                        and t.value.id == "enriched_features"):
                    pytest.fail("enriched_features nao pode receber chaves novas")
    qcalls = [
        n for n in ast.walk(tree)
        if isinstance(n, ast.Call)
        and getattr(n.func, "id", None) == "_feature_quality_columns"
    ]
    assert len(qcalls) == 1