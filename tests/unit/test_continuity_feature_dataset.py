"""Testes unitários e de contrato para FeatureStore e geração de datasets ML (Fase 6: T17)."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any, Dict, List

import pandas as pd

from common.continuity_quality import (
    COHORT_CLEAN,
    COHORT_CONTAMINATED,
    REASON_PARTIAL_RECONNECT,
    REASON_QUALITY_UNKNOWN,
    REASON_SHUTDOWN_PARTIAL,
    REASON_STREAM_GAP,
    REASON_WARMUP_INICIAL,
    REASON_WARMUP_RECONNECT,
    STATUS_FULL,
    STATUS_PARTIAL,
    STATUS_UNKNOWN,
    STATUS_WARMUP,
    ContinuityQuality,
    stamp_window_quality,
)
from data_processing.feature_store import FeatureStore
from ml.generate_dataset import DatasetGenerator
from paper_trading.ledger import PaperLedger


def _valid_checkpoint(close_ms: int, epoch: int, segment_id: str) -> Dict[str, Any]:
    return {
        "checkpoint_version": 1,
        "checkpoint_source": "close",
        "checkpoint_ms": close_ms,
        "connection_epoch": epoch,
        "segment_id": segment_id,
        "cvd_total": 10.0,
        "cvd_since_segment_start": 10.0,
        "cvd_total_crosses_gap": False,
        "cvd_segment_crosses_gap": False,
        "cvd_reset_in_segment": False,
        "last_cvd_reset_ms": None,
        "whale_buy_volume": 1.0,
        "whale_sell_volume": 0.0,
        "whale_delta": 1.0,
        "out_of_order_count": 0,
        "last_trade_ts": close_ms - 5,
        "flow_window_integrity": {
            "1m": {"status": "FULL"},
            "5m": {"status": "FULL"},
            "15m": {"status": "FULL"},
        },
    }


def _make_quality(
    idx: int,
    *,
    epoch: int = 1,
    status: str = STATUS_FULL,
    reasons: List[str] | None = None,
    warmup: Dict[str, Any] | None = None,
    partial: Dict[str, Any] | None = None,
    gap: Dict[str, Any] | None = None,
) -> ContinuityQuality:
    seg_start_ms = 1797172500000 + epoch * 1_000_000
    open_ms = seg_start_ms + idx * 60_000
    close_ms = open_ms + 60_000
    seg_id = f"BTCUSDT:fut_agg:e{epoch:06d}:{seg_start_ms}"
    win_uid = f"{seg_id}:w{close_ms}"
    return stamp_window_quality(
        connection_epoch=epoch,
        segment_id=seg_id,
        window_uid=win_uid,
        window_start_ms=open_ms,
        window_end_ms=close_ms,
        closed_at_ms=close_ms,
        status=status,
        quality_known=True,
        quality_reasons=reasons or [],
        warmup=warmup,
        partial=partial,
        gap=gap,
        coverage={
            "observed_trade_count": 100,
            "observed_agg_id_count": 100,
            "first_trade_id": 1000 + idx * 100,
            "last_trade_id": 1099 + idx * 100,
            "first_trade_ts": open_ms + 1,
            "last_trade_ts": close_ms - 1,
            "expected_trade_count": None,
            "coverage_ratio": None,
            "coverage_basis": "unknown",
        },
        flow_checkpoint=_valid_checkpoint(close_ms, epoch=epoch, segment_id=seg_id),
        no_gap=(gap is None and status == STATUS_FULL),
    )


def _record_window_quality_row(ledger: PaperLedger, q: ContinuityQuality) -> None:
    ledger.record_window_quality(
        {
            "window_uid": q.window_uid,
            "symbol": "BTCUSDT",
            "close_ms": q.window_end_ms,
            "open_ms": q.window_start_ms,
            "connection_epoch": q.connection_epoch,
            "segment_id": q.segment_id,
            "status": q.status,
            "quality_known": 1 if q.quality_known else 0,
            "quality_reasons_json": json.dumps(list(q.quality_reasons)),
            "decision_eligible": 1 if q.decision_eligible else 0,
            "warmup_json": json.dumps(q.warmup) if q.warmup else None,
            "partial_json": json.dumps(q.partial) if q.partial else None,
            "gap_json": json.dumps(q.gap) if q.gap else None,
            "coverage_json": json.dumps(q.coverage),
            "flow_checkpoint_json": json.dumps(q.flow_checkpoint),
            "quality_cohort": q.quality_cohort,
            "contamination_class_json": json.dumps(list(q.contamination_class)),
            "created_at_ms": q.closed_at_ms,
        }
    )


def test_t17_feature_store_columns_and_idempotency(tmp_path: Path) -> None:
    features_dir = tmp_path / "features"
    store = FeatureStore(base_dir=str(features_dir))

    q_full = _make_quality(1, epoch=1, status=STATUS_FULL)
    q_warm = _make_quality(
        2,
        epoch=1,
        status=STATUS_WARMUP,
        reasons=[REASON_WARMUP_INICIAL],
        warmup={"kind": "initial", "window_index": 1, "required_windows": 3},
    )

    store.save_features(str(q_full.window_end_ms), {"price_close": 100.0, "volume": 10.0}, continuity=q_full)
    # Chamada duplicada para a mesma window_uid com window_id alternativo não deve duplicar
    store.save_features(f"BTCUSDT_{q_full.window_end_ms}", {"price_close": 100.0, "volume": 10.0}, continuity=q_full)
    store.save_features(str(q_warm.window_end_ms), {"price_close": 101.0, "volume": 12.0}, continuity=q_warm)
    # Chamada legada sem continuity nem metadata -> fail-closed QUALITY_UNKNOWN
    store.save_features("legacy_no_quality", {"price_close": 102.0, "volume": 15.0})
    store.close()

    parquet_files = list(features_dir.rglob("*.parquet"))
    assert parquet_files
    df = pd.concat([pd.read_parquet(p) for p in parquet_files], ignore_index=True)
    assert len(df) == 3  # idempotência: não duplicou q_full

    required_cols = {
        "window_uid",
        "window_id",
        "connection_epoch",
        "segment_id",
        "quality_status",
        "quality_reasons",
        "decision_eligible",
        "quality_cohort",
        "contamination_class",
    }
    assert required_cols.issubset(set(df.columns))

    by_uid = {row["window_uid"]: row for row in df.to_dict(orient="records")}
    assert by_uid[q_full.window_uid]["quality_status"] == STATUS_FULL
    assert bool(by_uid[q_full.window_uid]["decision_eligible"]) is True
    assert by_uid[q_full.window_uid]["quality_cohort"] == COHORT_CLEAN

    assert by_uid[q_warm.window_uid]["quality_status"] == STATUS_WARMUP
    assert bool(by_uid[q_warm.window_uid]["decision_eligible"]) is False
    assert by_uid[q_warm.window_uid]["quality_cohort"] == COHORT_CONTAMINATED
    assert REASON_WARMUP_INICIAL in json.loads(by_uid[q_warm.window_uid]["quality_reasons"])

    assert by_uid["legacy_no_quality"]["quality_status"] == STATUS_UNKNOWN
    assert bool(by_uid["legacy_no_quality"]["decision_eligible"]) is False
    assert by_uid["legacy_no_quality"]["quality_cohort"] == COHORT_CONTAMINATED
    assert REASON_QUALITY_UNKNOWN in json.loads(by_uid["legacy_no_quality"]["quality_reasons"])


def test_t17_generate_dataset_clean_vs_contaminated_and_unknown_join(tmp_path: Path) -> None:
    features_dir = tmp_path / "features"
    output_dir = tmp_path / "datasets"
    db_path = tmp_path / "ledger.db"

    ledger = PaperLedger(db_path=str(db_path))
    store = FeatureStore(base_dir=str(features_dir))

    # 5 FULL limpas + 8 contaminadas com window_uids distintos (espelhando estrutura da Captura B)
    clean_qualities = [_make_quality(7 + i, epoch=2, status=STATUS_FULL) for i in range(5)]
    contam_qualities = [
        _make_quality(
            1,
            epoch=1,
            status=STATUS_WARMUP,
            reasons=[REASON_WARMUP_INICIAL],
            warmup={"kind": "initial", "window_index": 1, "required_windows": 3},
        ),
        _make_quality(
            2,
            epoch=1,
            status=STATUS_WARMUP,
            reasons=[REASON_WARMUP_INICIAL],
            warmup={"kind": "initial", "window_index": 2, "required_windows": 3},
        ),
        _make_quality(
            3,
            epoch=1,
            status=STATUS_PARTIAL,
            reasons=[REASON_PARTIAL_RECONNECT],
            partial={"kinds": ["PARTIAL_RECONNECT"], "reason": "reconnect"},
        ),
        _make_quality(
            4,
            epoch=2,
            status=STATUS_PARTIAL,
            reasons=[REASON_STREAM_GAP, REASON_WARMUP_RECONNECT],
            warmup={"kind": "reconnect", "window_index": 1, "required_windows": 3},
            partial={"kinds": ["PARTIAL_RECONNECT"], "reason": "reconnect_gap"},
            gap={"incident_id": "inc-1", "agg_id_gap_count": 11, "trade_seq_gap_count": 51},
        ),
        _make_quality(
            5,
            epoch=2,
            status=STATUS_WARMUP,
            reasons=[REASON_WARMUP_RECONNECT],
            warmup={"kind": "reconnect", "window_index": 2, "required_windows": 3},
        ),
        _make_quality(
            6,
            epoch=2,
            status=STATUS_WARMUP,
            reasons=[REASON_WARMUP_RECONNECT],
            warmup={"kind": "reconnect", "window_index": 3, "required_windows": 3},
        ),
        _make_quality(
            12,
            epoch=2,
            status=STATUS_PARTIAL,
            reasons=[REASON_SHUTDOWN_PARTIAL],
            partial={"kinds": ["SHUTDOWN_PARTIAL"], "reason": "shutdown"},
        ),
        # 8a linha: registro presente no FeatureStore mas ausente na tabela window_quality -> QUALITY_UNKNOWN
    ]

    for idx, q in enumerate(clean_qualities):
        _record_window_quality_row(ledger, q)
        store.save_features(
            str(q.window_end_ms),
            {"price_close": 100.0 + idx, "volume": 10.0 + idx},
            continuity=q,
        )

    for idx, q in enumerate(contam_qualities):
        _record_window_quality_row(ledger, q)
        store.save_features(
            str(q.window_end_ms),
            {"price_close": 200.0 + idx, "volume": 20.0 + idx},
            continuity=q,
        )

    # Órfã sem join em window_quality (mesmo tendo metadata otimista no parquet -> join manda e vira UNKNOWN!)
    orphan_uid = "BTCUSDT:fut_agg:e000001:1797173500000:w1797173560000"
    store.save_features(
        "1797173560000",
        {"price_close": 300.0, "volume": 30.0},
        metadata={
            "window_uid": orphan_uid,
            "connection_epoch": 1,
            "segment_id": "BTCUSDT:fut_agg:e000001:1797173500000",
            "quality_status": "FULL",
            "quality_reasons": "",
            "decision_eligible": True,
            "quality_cohort": "CLEAN",
        },
    )
    store.close()
    ledger.close()

    generator = DatasetGenerator(
        horizon_minutes=15,
        output_dir=output_dir,
        features_dir=features_dir,
        db_path=db_path,
        ledger_db_path=db_path,
    )
    clean_path = generator.generate()
    assert clean_path is not None and clean_path.exists()
    assert generator.last_contaminated_path is not None and generator.last_contaminated_path.exists()

    df_clean = pd.read_parquet(clean_path)
    df_contam = pd.read_parquet(generator.last_contaminated_path)

    assert len(df_clean) == 5
    assert len(df_contam) == 8
    assert (df_clean["decision_eligible"] == True).all()  # noqa: E712
    assert (df_clean["quality_cohort"] == COHORT_CLEAN).all()
    assert set(df_clean["window_uid"]) == {q.window_uid for q in clean_qualities}

    assert set(df_contam["quality_cohort"]) == {COHORT_CONTAMINATED}
    assert orphan_uid in set(df_contam["window_uid"])
    assert orphan_uid not in set(df_clean["window_uid"])
    orphan_row = df_contam[df_contam["window_uid"] == orphan_uid].iloc[0]
    assert orphan_row["quality_status"] == STATUS_UNKNOWN
    assert REASON_QUALITY_UNKNOWN in json.loads(orphan_row["quality_reasons"])

    assert generator.last_quality_report["total"] == 13
    assert generator.last_quality_report["clean"] == 5
    assert generator.last_quality_report["contaminated"] == 8
    assert generator.last_quality_report["unknown"] == 1

    # Originais não foram apagados
    assert len(list(features_dir.rglob("*.parquet"))) >= 1
    conn = sqlite3.connect(str(db_path))
    wq_count = conn.execute("SELECT COUNT(*) FROM window_quality").fetchone()[0]
    conn.close()
    assert wq_count == 12


def test_t17_strict_join_fails_on_mass_missing_quality(tmp_path: Path) -> None:
    import pytest

    features_dir = tmp_path / "features"
    output_dir = tmp_path / "datasets"
    db_path = tmp_path / "ledger.db"

    ledger = PaperLedger(db_path=str(db_path))
    q_only = _make_quality(1, epoch=1, status=STATUS_FULL)
    _record_window_quality_row(ledger, q_only)
    ledger.close()

    store = FeatureStore(base_dir=str(features_dir))
    store.save_features(str(q_only.window_end_ms), {"price_close": 100.0}, continuity=q_only)
    store.save_features("orphan_1", {"price_close": 101.0})
    store.save_features("orphan_2", {"price_close": 102.0})
    store.close()

    gen = DatasetGenerator(
        horizon_minutes=1,
        output_dir=output_dir,
        features_dir=features_dir,
        ledger_db_path=db_path,
        strict_quality_join=True,
    )
    with pytest.raises(RuntimeError, match="Join com window_quality ausente em massa"):
        gen.generate()
