"""Testes unitários puros do contrato de continuidade/qualidade (Fase 1: T10, T11 puro)."""

from __future__ import annotations

from dataclasses import FrozenInstanceError

import pytest

from common.continuity_quality import (
    COHORT_CLEAN,
    COHORT_CONTAMINATED,
    REASON_CVD_RESET,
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
    canonical_sort_reasons,
    is_decision_eligible,
    legacy_unknown,
    max_status,
    stamp_window_quality,
)


def _valid_checkpoint(close_ms: int, epoch: int = 1, segment_id: str = "BTCUSDT:fut_agg:e000001:1797172560000") -> dict:
    return {
        "checkpoint_version": 1,
        "checkpoint_source": "close",
        "checkpoint_ms": close_ms,
        "connection_epoch": epoch,
        "segment_id": segment_id,
        "cvd_total": 12.5,
        "cvd_since_segment_start": 12.5,
        "cvd_total_crosses_gap": False,
        "cvd_segment_crosses_gap": False,
        "cvd_reset_in_segment": False,
        "last_cvd_reset_ms": None,
        "whale_buy_volume": 4.0,
        "whale_sell_volume": 0.0,
        "whale_delta": 4.0,
        "out_of_order_count": 0,
        "last_trade_ts": close_ms - 10,
        "flow_window_integrity": {
            "1m": {"status": "FULL"},
            "5m": {"status": "FULL"},
            "15m": {"status": "FULL"},
        },
    }


def _build_full_quality(
    *,
    epoch: int = 1,
    seg_start_ms: int = 1797172560000,
    open_ms: int = 1797172560000,
    close_ms: int = 1797172620000,
) -> ContinuityQuality:
    seg_id = f"BTCUSDT:fut_agg:e{epoch:06d}:{seg_start_ms}"
    win_uid = f"{seg_id}:w{close_ms}"
    return stamp_window_quality(
        connection_epoch=epoch,
        segment_id=seg_id,
        window_uid=win_uid,
        window_start_ms=open_ms,
        window_end_ms=close_ms,
        closed_at_ms=close_ms,
        status=STATUS_FULL,
        quality_known=True,
        quality_reasons=[],
        warmup=None,
        partial=None,
        gap=None,
        coverage={
            "observed_trade_count": 579,
            "observed_agg_id_count": 579,
            "first_trade_id": 1000,
            "last_trade_id": 1578,
            "first_trade_ts": open_ms + 5,
            "last_trade_ts": close_ms - 6,
            "expected_trade_count": None,
            "coverage_ratio": None,
            "coverage_basis": "unknown",
        },
        flow_checkpoint=_valid_checkpoint(close_ms, epoch=epoch, segment_id=seg_id),
        no_gap=True,
    )


class TestT10MissingMetadataFailsClosed:
    """T10 — Metadado ausente/inválido falha fechado para UNKNOWN."""

    @pytest.mark.parametrize(
        "payload",
        [
            None,
            {},
            [],
            "invalid",
            {"status": "FULL"},
            {"status": "FULL", "decision_eligible": True},
            {
                "schema_version": 1,
                "status": "FULL",
                "quality_known": True,
                "quality_reasons": [],
                "decision_eligible": True,
                "connection_epoch": 1,
                # falta segment_id / window_uid / flow_checkpoint / gap
            },
            {
                "schema_version": 999,
                "status": "FULL",
                "quality_known": True,
                "quality_reasons": [],
                "decision_eligible": True,
            },
            {
                "schema_version": 1,
                "status": "FULL",
                "quality_known": True,
                "quality_reasons": ["MOTIVO_INVENTADO_NAO_CONHECIDO"],
                "decision_eligible": False,
            },
        ],
    )
    def test_from_dict_fails_closed_without_exception(self, payload) -> None:
        q = ContinuityQuality.from_dict(payload, context="test_t10")
        assert q.status == STATUS_UNKNOWN
        assert q.quality_known is False
        assert q.decision_eligible is False
        assert is_decision_eligible(q) is False
        assert is_decision_eligible(payload) is False
        assert REASON_QUALITY_UNKNOWN in q.quality_reasons
        assert q.quality_cohort == COHORT_CONTAMINATED
        assert "QUALITY_UNKNOWN" in q.contamination_class
        # Nunca fabricar coverage_ratio = 1.0 ou 0.0
        assert q.coverage["coverage_ratio"] is None
        assert q.coverage["expected_trade_count"] is None
        if payload is not None:
            assert q.raw_continuity_json is not None

    def test_full_without_flow_checkpoint_or_wrong_checkpoint_ms_fails_closed(self) -> None:
        valid = _build_full_quality().to_dict()
        assert ContinuityQuality.from_dict(valid).decision_eligible is True

        no_cp = dict(valid)
        no_cp["flow_checkpoint"] = None
        q_no_cp = ContinuityQuality.from_dict(no_cp)
        assert q_no_cp.status == STATUS_UNKNOWN
        assert q_no_cp.decision_eligible is False

        bad_cp_ms = dict(valid)
        bad_cp = dict(valid["flow_checkpoint"])
        bad_cp["checkpoint_ms"] = valid["window_end_ms"] - 1
        bad_cp_ms["flow_checkpoint"] = bad_cp
        q_bad_ms = ContinuityQuality.from_dict(bad_cp_ms)
        assert q_bad_ms.status == STATUS_UNKNOWN
        assert q_bad_ms.decision_eligible is False

    def test_full_with_missing_gap_key_and_no_gap_false_fails_closed(self) -> None:
        valid = _build_full_quality().to_dict()
        del valid["gap"]
        valid["no_gap"] = False
        q = ContinuityQuality.from_dict(valid)
        assert q.status == STATUS_UNKNOWN
        assert q.decision_eligible is False

    def test_legacy_unknown_does_not_fabricate_coverage(self) -> None:
        q = legacy_unknown("1797172620000")
        assert q.status == STATUS_UNKNOWN
        assert q.quality_known is False
        assert q.decision_eligible is False
        assert q.coverage["coverage_ratio"] is None
        assert q.quality_cohort == COHORT_CONTAMINATED


class TestT11ImmutableCloseStampPure:
    """T11 (parte pura) — Qualidade imutável por época/segmento e UIDs distintos no mesmo close_ms."""

    def test_two_epochs_same_close_ms_have_distinct_uids_and_immutable_stamps(self) -> None:
        close_ms = 1797172680000
        open_ms = 1797172620000

        seg1 = "BTCUSDT:fut_agg:e000001:1797172409532"
        uid1 = f"{seg1}:w{close_ms}"
        q_pre = stamp_window_quality(
            connection_epoch=1,
            segment_id=seg1,
            window_uid=uid1,
            window_start_ms=open_ms,
            window_end_ms=close_ms,
            closed_at_ms=1797172649240,
            status=STATUS_PARTIAL,
            quality_known=True,
            quality_reasons=[REASON_PARTIAL_RECONNECT],
            partial={
                "kinds": ["RECONNECT"],
                "coverage_start_ms": 1797172620010,
                "coverage_end_ms": 1797172649240,
                "expected_start_ms": open_ms,
                "expected_end_ms": close_ms,
            },
            gap=None,
        )

        seg2 = "BTCUSDT:fut_agg:e000002:1797172651548"
        uid2 = f"{seg2}:w{close_ms}"
        q_post = stamp_window_quality(
            connection_epoch=2,
            segment_id=seg2,
            window_uid=uid2,
            window_start_ms=open_ms,
            window_end_ms=close_ms,
            closed_at_ms=close_ms,
            status=STATUS_PARTIAL,
            quality_known=True,
            quality_reasons=[REASON_STREAM_GAP, REASON_PARTIAL_RECONNECT, REASON_WARMUP_RECONNECT],
            warmup={"kind": "RECONNECT", "index": 1, "required": 3, "started_at_ms": 1797172651548},
            partial={
                "kinds": ["RECONNECT", "STREAM_GAP"],
                "coverage_start_ms": 1797172651548,
                "coverage_end_ms": 1797172679961,
                "expected_start_ms": open_ms,
                "expected_end_ms": close_ms,
            },
            gap={
                "incident_id": "gap:BTCUSDT:fut_agg:3623903562:3623903572",
                "status": "CLOSED",
                "gap_start_ms": 1797172649240,
                "gap_end_ms": 1797172651548,
                "duration_ms": 2308,
                "agg_id_gap_count": 11,
                "trade_seq_gap_count": 51,
            },
        )

        assert q_pre.window_uid != q_post.window_uid
        assert q_pre.connection_epoch == 1
        assert q_post.connection_epoch == 2
        assert q_pre.quality_reasons == (REASON_PARTIAL_RECONNECT,)
        # Ordem canônica determinística: WARMUP_RECONNECT antes de PARTIAL_RECONNECT antes de STREAM_GAP
        assert q_post.quality_reasons == (
            REASON_WARMUP_RECONNECT,
            REASON_PARTIAL_RECONNECT,
            REASON_STREAM_GAP,
        )
        assert q_pre.decision_eligible is False
        assert q_post.decision_eligible is False

        with pytest.raises(FrozenInstanceError):
            q_pre.connection_epoch = 2  # type: ignore[misc]

        # Round-trip determinístico preserva época 1 e motivos exatos
        rebuilt_pre = ContinuityQuality.from_dict(q_pre.to_dict())
        assert rebuilt_pre.connection_epoch == 1
        assert rebuilt_pre.window_uid == uid1
        assert rebuilt_pre.quality_reasons == (REASON_PARTIAL_RECONNECT,)

    def test_status_precedence_and_canonical_reason_order(self) -> None:
        assert max_status([STATUS_FULL, STATUS_WARMUP]) == STATUS_WARMUP
        assert max_status([STATUS_WARMUP, STATUS_PARTIAL]) == STATUS_PARTIAL
        assert max_status([STATUS_PARTIAL, STATUS_UNKNOWN]) == STATUS_UNKNOWN

        ordered = canonical_sort_reasons(
            [
                REASON_STREAM_GAP,
                REASON_WARMUP_INICIAL,
                REASON_QUALITY_UNKNOWN,
                REASON_SHUTDOWN_PARTIAL,
                REASON_CVD_RESET,
                REASON_STREAM_GAP,
            ]
        )
        assert ordered == (
            REASON_QUALITY_UNKNOWN,
            REASON_WARMUP_INICIAL,
            REASON_SHUTDOWN_PARTIAL,
            REASON_STREAM_GAP,
            REASON_CVD_RESET,
        )

    def test_clean_vs_total_cvd_eligibility(self) -> None:
        q = _build_full_quality(epoch=2, seg_start_ms=1797172651548)
        assert q.decision_eligible is True
        assert q.quality_cohort == COHORT_CLEAN
        assert q.to_dict()["flow_data_quality"] == "complete"

        # Quando cvd_total_crosses_gap=True, intra-segmento é elegível após warmup, mas CVD total não
        d = q.to_dict()
        d["flow_checkpoint"]["cvd_total_crosses_gap"] = True
        q_after_gap = ContinuityQuality.from_dict(d)
        assert q_after_gap.decision_eligible is True
        assert is_decision_eligible(q_after_gap, require_continuous_total_cvd=False) is True
        assert is_decision_eligible(q_after_gap, require_continuous_total_cvd=True) is False
