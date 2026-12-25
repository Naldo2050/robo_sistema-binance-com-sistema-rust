"""Testes unitários do ContinuityTracker, TradeDeduplicator e CVD checkpoint (Fase 2: T05-T09, T12)."""

from __future__ import annotations

import os
from typing import Any, Dict, List

import pytest

from common.continuity_quality import (
    COHORT_CLEAN,
    COHORT_CONTAMINATED,
    REASON_CVD_RESET,
    REASON_INVALID_TRADE_ID,
    REASON_MISSING_TRADE_ID,
    REASON_QUALITY_UNKNOWN,
    REASON_STREAM_GAP,
    STATUS_FULL,
    STATUS_PARTIAL,
    STATUS_UNKNOWN,
    is_decision_eligible,
)
from flow_analyzer.core import FlowAnalyzer
from market_orchestrator.connection.continuity_tracker import ContinuityTracker
from market_orchestrator.trade_dedup import TradeDeduplicator, TradeDedupOutcome
from market_orchestrator.windows.window_envelope import WindowEnvelope, build_envelope


def _cp_for(tracker: ContinuityTracker, close_ms: int, *, cvd_total: float = 0.0, cvd_seg: float = 0.0) -> Dict[str, Any]:
    flags = tracker.flow_gap_flags(close_ms=close_ms)
    return {
        "checkpoint_version": 1,
        "checkpoint_source": "close",
        "checkpoint_ms": close_ms,
        "connection_epoch": tracker.connection_epoch,
        "segment_id": tracker.segment_id,
        "cvd_total": cvd_total,
        "cvd_since_segment_start": cvd_seg,
        "cvd_total_crosses_gap": flags["cvd_total_crosses_gap"],
        "cvd_segment_crosses_gap": flags["cvd_segment_crosses_gap"],
        "cvd_reset_in_segment": False,
        "last_cvd_reset_ms": None,
        "whale_buy_volume": 0.0,
        "whale_sell_volume": 0.0,
        "whale_delta": 0.0,
        "out_of_order_count": 0,
        "last_trade_ts": tracker.last_accepted_ts,
        "flow_window_integrity": {
            "1m": {"status": "FULL"},
            "5m": {"status": "FULL"},
            "15m": {"status": "FULL"},
        },
    }


def _feed(
    tracker: ContinuityTracker,
    dedup: TradeDeduplicator,
    raw_audit: List[Dict[str, Any]],
    msg: Dict[str, Any],
) -> bool:
    """Simula o pipeline de ingresso: auditoria bruta -> dedup -> tracker."""
    raw_audit.append(dict(msg))
    decision = dedup.check_and_record("BTCUSDT", "fut_agg", msg.get("a"))
    if not decision.outcome.is_accepted:
        return False
    tracker.observe_accepted_trade(
        agg_id=msg.get("a"),
        first_trade_id=msg.get("f"),
        last_trade_id=msg.get("l"),
        ts_ms=msg.get("T"),
        dedup_outcome=decision.outcome,
    )
    return True


class TestT05AggTradeIdGapWithoutForensicCapture:
    """T05 — Lacuna por aggTrade ID (`a`), sem FORENSIC_CAPTURE."""

    def test_detects_11_agg_ids_gap_with_forensic_capture_disabled(self, monkeypatch) -> None:
        monkeypatch.setenv("FORENSIC_CAPTURE", "0")
        assert os.environ["FORENSIC_CAPTURE"] == "0"

        tracker = ContinuityTracker(symbol="BTCUSDT", source="fut_agg", warmup_windows=0)
        dedup = TradeDeduplicator()
        raw_audit: List[Dict[str, Any]] = []

        open_ms = 1797172620000
        close_ms = 1797172680000
        tracker.on_open(at_ms=open_ms, first_open=True)

        trades = [
            {"a": 100, "f": 500, "l": 500, "T": open_ms},
            {"a": 101, "f": 501, "l": 501, "T": 1797172649240},
            {"a": 113, "f": 553, "l": 553, "T": 1797172651548},
        ]
        accepted = [t for t in trades if _feed(tracker, dedup, raw_audit, t)]
        assert len(raw_audit) == 3
        assert len(accepted) == 3

        quality = tracker.stamp_close(
            close_ms=close_ms,
            trades=accepted,
            flow_checkpoint=_cp_for(tracker, close_ms),
        )
        assert quality.status == STATUS_PARTIAL
        assert REASON_STREAM_GAP in quality.quality_reasons
        assert quality.decision_eligible is False
        assert quality.gap is not None
        assert quality.gap["agg_id_gap_count"] == 11
        assert quality.gap["first_missing_agg_id"] == 102
        assert quality.gap["last_missing_agg_id"] == 112
        assert quality.gap["duration_ms"] == 2308
        assert "agg_id" in quality.gap["detected_by"]


class TestT06RawTradeSeqGapDistinctFromAggId:
    """T06 — Lacuna por sequência bruta (`f`/`l`), sem confundir com `a`."""

    def test_consecutive_agg_id_with_51_raw_trade_seq_gap(self) -> None:
        tracker = ContinuityTracker(symbol="BTCUSDT", source="fut_agg", warmup_windows=0)
        open_ms = 1797172620000
        close_ms = 1797172680000
        tracker.on_open(at_ms=open_ms, first_open=True)

        t1 = {"a": 1000, "f": 1000, "l": 1000, "T": 1797172649240}
        t2 = {"a": 1001, "f": 1052, "l": 1052, "T": 1797172651548}
        tracker.observe_trade(t1)
        tracker.observe_trade(t2)

        q = tracker.stamp_close(
            close_ms=close_ms,
            trades=[t1, t2],
            flow_checkpoint=_cp_for(tracker, close_ms),
        )
        assert q.status == STATUS_PARTIAL
        assert REASON_STREAM_GAP in q.quality_reasons
        assert q.decision_eligible is False
        assert q.gap is not None
        assert q.gap["agg_id_gap_count"] == 0
        assert q.gap["trade_seq_gap_count"] == 51
        assert q.gap["first_missing_trade_seq"] == 1001
        assert q.gap["last_missing_trade_seq"] == 1051
        assert q.gap["duration_ms"] == 2308
        assert "trade_seq" in q.gap["detected_by"]

    def test_capture_b_exact_ids_report_11_agg_and_51_raw_trades(self) -> None:
        tracker = ContinuityTracker(symbol="BTCUSDT", source="fut_agg", warmup_windows=0)
        open_ms = 1797172620000
        close_ms = 1797172680000
        tracker.on_open(at_ms=open_ms, first_open=True)
        t_before = {"a": 3623903561, "f": 8513180025, "l": 8513180025, "T": 1797172649240}
        t_after = {"a": 3623903573, "f": 8513180077, "l": 8513180077, "T": 1797172651548}
        tracker.observe_trade(t_before)
        tracker.observe_trade(t_after)
        q = tracker.stamp_close(
            close_ms=close_ms,
            trades=[t_before, t_after],
            flow_checkpoint=_cp_for(tracker, close_ms),
        )
        assert q.gap is not None
        assert q.gap["agg_id_gap_count"] == 11
        assert q.gap["trade_seq_gap_count"] == 51
        assert q.gap["duration_ms"] == 2308
        assert q.gap["detected_by"] == ["agg_id", "trade_seq"]

    def test_missing_f_l_marks_quality_unknown_without_assuming_zero(self) -> None:
        tracker = ContinuityTracker(symbol="BTCUSDT", source="fut_agg", warmup_windows=0)
        open_ms = 1797172620000
        close_ms = 1797172680000
        tracker.on_open(at_ms=open_ms, first_open=True)
        t1 = {"a": 100, "T": open_ms}
        t2 = {"a": 112, "T": open_ms + 1000}
        tracker.observe_trade(t1)
        tracker.observe_trade(t2)
        q = tracker.stamp_close(
            close_ms=close_ms,
            trades=[t1, t2],
            flow_checkpoint=_cp_for(tracker, close_ms),
        )
        assert q.status == STATUS_UNKNOWN
        assert q.quality_known is False
        assert q.decision_eligible is False
        assert q.gap is not None
        assert q.gap["agg_id_gap_count"] == 11
        assert q.gap["trade_seq_gap_count"] is None


class TestT07ExactDuplicatesAndPostReconnectOverlap:
    """T07 — Duplicado exato e sobreposição pós-reconnect."""

    def test_6000_unique_plus_100_duplicates_across_reconnect(self) -> None:
        tracker = ContinuityTracker(symbol="BTCUSDT", source="fut_agg", warmup_windows=0)
        dedup = TradeDeduplicator(max_ids_per_stream=20_000)
        raw_audit: List[Dict[str, Any]] = []

        open_ms = 1797090480000
        close_ms = 1797090540000
        tracker.on_open(at_ms=open_ms, first_open=True)

        accepted_trades: List[Dict[str, Any]] = []
        for i in range(6000):
            msg = {"a": 1_000_000 + i, "f": 2_000_000 + i, "l": 2_000_000 + i, "T": open_ms + (i * 5)}
            if _feed(tracker, dedup, raw_audit, msg):
                accepted_trades.append(msg)

        # Simula reconexão sem resetar TradeDeduplicator e repete os últimos 100 IDs
        tracker.on_close(at_ms=open_ms + 29_995, reason="ws_close")
        tracker.on_reconnect_scheduled(at_ms=open_ms + 29_996)
        tracker.on_open(at_ms=open_ms + 30_000, first_open=False)

        for i in range(5900, 6000):
            dup_msg = {"a": 1_000_000 + i, "f": 2_000_000 + i, "l": 2_000_000 + i, "T": open_ms + (i * 5)}
            if _feed(tracker, dedup, raw_audit, dup_msg):
                accepted_trades.append(dup_msg)

        # Mais um trade novo contíguo após o lote sobreposto
        next_msg = {"a": 1_000_000 + 6000, "f": 2_000_000 + 6000, "l": 2_000_000 + 6000, "T": open_ms + 30_000}
        assert _feed(tracker, dedup, raw_audit, next_msg) is True
        accepted_trades.append(next_msg)

        stats = dedup.stats()
        assert stats["accepted"] == 6001
        assert stats["accepted_with_id"] == 6001
        assert stats["duplicates"] == 100
        assert len(raw_audit) == 6101
        assert len(accepted_trades) == 6001
        assert tracker.incidents_snapshot() == []
        assert tracker.connection_epoch == 2
        assert tracker.segment_id == f"BTCUSDT:fut_agg:e000002:{open_ms + 30_000}"

        # Fechamento em janela subsequente limpa não é contaminado por duplicados
        next_close = close_ms + 60_000
        next_win_trade = {
            "a": 1_000_000 + 6001,
            "f": 2_000_000 + 6001,
            "l": 2_000_000 + 6001,
            "T": close_ms,
        }
        assert _feed(tracker, dedup, raw_audit, next_win_trade) is True
        q = tracker.stamp_close(
            close_ms=next_close,
            trades=[next_win_trade],
            flow_checkpoint=_cp_for(tracker, next_close),
        )
        assert q.gap is None
        assert REASON_STREAM_GAP not in q.quality_reasons

    def test_bounded_memory_across_multiple_reconnects(self) -> None:
        tracker = ContinuityTracker(
            symbol="BTCUSDT",
            source="fut_agg",
            warmup_windows=1,
            max_pending_ids=32,
            max_incidents=8,
        )
        dedup = TradeDeduplicator(max_ids_per_stream=64)
        raw_audit: List[Dict[str, Any]] = []

        ts = 1797172440000
        tracker.on_open(at_ms=ts, first_open=True)
        trade_id = 10
        for _r in range(20):
            for _ in range(10):
                trade_id += 1
                _feed(tracker, dedup, raw_audit, {"a": trade_id, "f": trade_id, "l": trade_id, "T": ts})
                ts += 100
            # Cria salto grande (maior que max_pending_ids) e fecha
            trade_id += 100
            _feed(tracker, dedup, raw_audit, {"a": trade_id, "f": trade_id, "l": trade_id, "T": ts})
            tracker.on_close(at_ms=ts)
            tracker.stamp_close(close_ms=ts + 1000, trades=[], flush_kind="RECONNECT")
            tracker.on_reconnect_scheduled(at_ms=ts + 1)
            tracker.on_open(at_ms=ts + 2, first_open=False)
            ts += 2000

        assert len(dedup.retained_ids("BTCUSDT", "fut_agg")) <= 64
        assert len(tracker.incidents_snapshot()) <= 8
        assert tracker.connection_epoch == 21


class TestT08OutOfOrderWithinReorderGrace:
    """T08 — Out-of-order dentro do grace de reordenação."""

    def test_out_of_order_within_grace_cancels_pending_gap_and_keeps_window_full(self) -> None:
        tracker = ContinuityTracker(
            symbol="BTCUSDT",
            source="fut_agg",
            warmup_windows=0,
            gap_reorder_grace_ms=5_000,
        )
        dedup = TradeDeduplicator()
        raw_audit: List[Dict[str, Any]] = []

        open_ms = 1797090480000
        close_ms = 1797090540000
        tracker.on_open(at_ms=open_ms, first_open=True)

        msgs = [
            {"a": 100, "f": 100, "l": 100, "T": open_ms},
            {"a": 102, "f": 102, "l": 102, "T": open_ms + 500},
            {"a": 101, "f": 101, "l": 101, "T": open_ms + 1500},  # chega em T+1s (< 5s grace)
            {"a": 103, "f": 103, "l": 103, "T": close_ms - 10},
        ]
        accepted = [m for m in msgs if _feed(tracker, dedup, raw_audit, m)]
        assert len(accepted) == 4
        assert dedup.stats()["accepted_out_of_order"] == 1
        assert tracker.max_seen_ids()["high_water_a"] == 103
        assert tracker.incidents_snapshot() == []

        q = tracker.stamp_close(
            close_ms=close_ms,
            trades=accepted,
            flow_checkpoint=_cp_for(tracker, close_ms),
        )
        assert q.status == STATUS_FULL
        assert q.decision_eligible is True
        assert q.gap is None
        assert q.quality_cohort == COHORT_CLEAN

    def test_unresolved_missing_id_until_close_promotes_to_incident(self) -> None:
        tracker = ContinuityTracker(
            symbol="BTCUSDT",
            source="fut_agg",
            warmup_windows=0,
            gap_reorder_grace_ms=5_000,
        )
        open_ms = 1797090480000
        close_ms = 1797090540000
        tracker.on_open(at_ms=open_ms, first_open=True)
        t1 = {"a": 100, "f": 100, "l": 100, "T": open_ms}
        t2 = {"a": 102, "f": 102, "l": 102, "T": open_ms + 500}
        tracker.observe_trade(t1)
        tracker.observe_trade(t2)

        q = tracker.stamp_close(
            close_ms=close_ms,
            trades=[t1, t2],
            flow_checkpoint=_cp_for(tracker, close_ms),
        )
        assert q.status == STATUS_PARTIAL
        assert REASON_STREAM_GAP in q.quality_reasons
        assert q.decision_eligible is False
        assert q.gap is not None
        assert q.gap["agg_id_gap_count"] == 1
        assert q.gap["first_missing_agg_id"] == 101
        assert q.gap["last_missing_agg_id"] == 101

    def test_capture_a_injected_out_of_order_ids_do_not_create_false_gap(self) -> None:
        tracker = ContinuityTracker(
            symbol="BTCUSDT",
            source="fut_agg",
            warmup_windows=0,
            gap_reorder_grace_ms=5_000,
        )
        dedup = TradeDeduplicator()
        raw_audit: List[Dict[str, Any]] = []
        open_ms = 1797090600000
        close_ms = 1797090660000
        tracker.on_open(at_ms=open_ms, first_open=True)

        seq = [
            {"a": 3622669220, "f": 8509855000, "l": 8509855000, "T": open_ms},
            {"a": 3622669222, "f": 8509855002, "l": 8509855002, "T": open_ms + 20},
            {"a": 3622669221, "f": 8509855001, "l": 8509855001, "T": open_ms + 25},
            {"a": 3622669223, "f": 8509855003, "l": 8509855003, "T": close_ms - 5},
        ]
        accepted = [m for m in seq if _feed(tracker, dedup, raw_audit, m)]
        q = tracker.stamp_close(
            close_ms=close_ms,
            trades=accepted,
            flow_checkpoint=_cp_for(tracker, close_ms),
        )
        assert q.status == STATUS_FULL
        assert q.decision_eligible is True
        assert q.gap is None


class TestT09MissingOrInvalidTradeIdFailsClosed:
    """T09 — ID ausente/inválido falha fechado."""

    @pytest.mark.parametrize(
        "bad_a,expected_reason,dedup_stat",
        [
            (None, REASON_MISSING_TRADE_ID, "missing_id"),
            ("abc", REASON_INVALID_TRADE_ID, "invalid_id"),
            (-1, REASON_INVALID_TRADE_ID, "invalid_id"),
        ],
    )
    def test_missing_or_invalid_id_marks_window_unknown(
        self, bad_a: Any, expected_reason: str, dedup_stat: str
    ) -> None:
        tracker = ContinuityTracker(symbol="BTCUSDT", source="fut_agg", warmup_windows=0)
        dedup = TradeDeduplicator()
        raw_audit: List[Dict[str, Any]] = []

        open_ms = 1797172560000
        close_ms = 1797172620000
        tracker.on_open(at_ms=open_ms, first_open=True)

        t_ok = {"a": 500, "f": 500, "l": 500, "T": open_ms}
        t_bad = {"a": bad_a, "f": 501, "l": 501, "T": open_ms + 1000}
        assert _feed(tracker, dedup, raw_audit, t_ok) is True
        dec = dedup.check_and_record("BTCUSDT", "fut_agg", bad_a)
        assert dec.outcome == TradeDedupOutcome.ACCEPTED_WITHOUT_ID
        raw_audit.append(dict(t_bad))
        tracker.observe_accepted_trade(
            agg_id=bad_a,
            first_trade_id=501,
            last_trade_id=501,
            ts_ms=open_ms + 1000,
            dedup_outcome=dec.outcome,
        )

        assert dedup.stats()[dedup_stat] == 1
        assert len(raw_audit) == 2

        q = tracker.stamp_close(
            close_ms=close_ms,
            trades=[t_ok, t_bad],
            flow_checkpoint=_cp_for(tracker, close_ms),
        )
        assert q.status == STATUS_UNKNOWN
        assert q.quality_known is False
        assert q.decision_eligible is False
        assert expected_reason in q.quality_reasons
        assert REASON_QUALITY_UNKNOWN in q.quality_reasons
        assert q.gap is None


class _FakeClock:
    def __init__(self, now_ms_val: int) -> None:
        self._now_ms = int(now_ms_val)

    @property
    def current_ms(self) -> int:
        return self._now_ms

    @current_ms.setter
    def current_ms(self, val: int) -> None:
        self._now_ms = int(val)

    def now_ms(self) -> int:
        return self._now_ms

    def now(self) -> int:
        return self._now_ms

    def format_timestamp(self, ts_ms: int) -> str:
        return str(ts_ms)


class TestT12CvdAndFlowCheckpointAcrossGap:
    """T12 — CVD/flow checkpoint através da lacuna e reset orgânico de 4h."""

    def test_cvd_preserved_across_gap_and_segment_delta_tracked(self) -> None:
        t0 = 1797172620000
        close_1 = 1797172680000
        clock = _FakeClock(t0)
        fa = FlowAnalyzer(time_manager=clock)
        tracker = ContinuityTracker(symbol="BTCUSDT", source="fut_agg", warmup_windows=0)

        tracker.on_open(at_ms=t0, first_open=True)

        # Buy 10 (m=False => buyer aggressor), Sell 4 (m=True => seller aggressor) => CVD = +6
        tr1 = {"a": 100, "f": 100, "l": 100, "T": t0, "p": "50000", "q": "10.0", "m": False}
        tr2 = {"a": 101, "f": 101, "l": 101, "T": t0 + 10_000, "p": "50000", "q": "4.0", "m": True}
        tracker.observe_trade(tr1)
        fa.begin_segment(tracker.segment_id, tracker.connection_epoch, at_ms=t0)
        fa.process_trade(tr1)
        clock.current_ms = t0 + 10_000
        tracker.observe_trade(tr2)
        fa.process_trade(tr2)
        assert float(fa.cvd) == pytest.approx(6.0)

        # Disconnect + reconnect com lacuna (101 -> 113) + Buy 3 => CVD total = 9, since_segment = 3
        tracker.on_close(at_ms=t0 + 29_240)
        tracker.on_reconnect_scheduled(at_ms=t0 + 29_500)
        tracker.on_open(at_ms=t0 + 31_500, first_open=False)

        tr3 = {"a": 113, "f": 153, "l": 153, "T": t0 + 31_548, "p": "50010", "q": "3.0", "m": False}
        clock.current_ms = t0 + 31_548
        tracker.observe_trade(tr3)
        # begin_segment ANTES de process_trade fixa segment_start_cvd = 6.0
        fa.begin_segment(tracker.segment_id, tracker.connection_epoch, at_ms=t0 + 31_548)
        fa.process_trade(tr3)

        clock.current_ms = close_1
        flags = tracker.flow_gap_flags(close_ms=close_1)
        cp = fa.capture_checkpoint(
            close_1,
            connection_epoch=tracker.connection_epoch,
            segment_id=tracker.segment_id,
            cvd_total_crosses_gap=flags["cvd_total_crosses_gap"],
            cvd_segment_crosses_gap=flags["cvd_segment_crosses_gap"],
        )
        assert cp["cvd_total"] == pytest.approx(9.0)
        assert cp["cvd_since_segment_start"] == pytest.approx(3.0)
        assert cp["cvd_total_crosses_gap"] is True
        assert cp["cvd_segment_crosses_gap"] is True
        assert cp["cvd_reset_in_segment"] is False
        assert cp["checkpoint_ms"] == close_1

        q_gap = tracker.stamp_close(close_ms=close_1, trades=[tr3], flow_checkpoint=cp)
        assert q_gap.decision_eligible is False
        assert REASON_STREAM_GAP in q_gap.quality_reasons

        # Janela seguinte contígua no mesmo segmento 2 (com histórico 15m completo e relógio fake)
        base_15m = close_1 - (15 * 60_000)
        clock2 = _FakeClock(base_15m)
        fa2 = FlowAnalyzer(time_manager=clock2)
        for step in range(0, 16 * 60_000, 30_000):
            clock2.current_ms = base_15m + step
            fa2.process_trade({"T": base_15m + step, "p": "50000", "q": "0.1", "m": False})
        fa2.begin_segment(tracker.segment_id, tracker.connection_epoch, at_ms=close_1)
        tr4 = {"a": 114, "f": 154, "l": 154, "T": close_1 + 1000, "p": "50020", "q": "2.0", "m": False}
        tr5 = {"a": 115, "f": 155, "l": 155, "T": close_1 + 59_990, "p": "50020", "q": "1.0", "m": False}
        clock2.current_ms = close_1 + 1000
        tracker.observe_trade(tr4)
        fa2.process_trade(tr4)
        clock2.current_ms = close_1 + 59_990
        tracker.observe_trade(tr5)
        fa2.process_trade(tr5)

        close_2 = close_1 + 60_000
        clock2.current_ms = close_2
        flags2 = tracker.flow_gap_flags(close_ms=close_2)
        assert flags2["cvd_total_crosses_gap"] is True
        assert flags2["cvd_segment_crosses_gap"] is False
        cp2 = fa2.capture_checkpoint(
            close_2,
            connection_epoch=tracker.connection_epoch,
            segment_id=tracker.segment_id,
            cvd_total_crosses_gap=flags2["cvd_total_crosses_gap"],
            cvd_segment_crosses_gap=flags2["cvd_segment_crosses_gap"],
        )
        q_clean_seg = tracker.stamp_close(close_ms=close_2, trades=[tr4, tr5], flow_checkpoint=cp2)
        assert q_clean_seg.status == STATUS_FULL
        assert q_clean_seg.decision_eligible is True
        assert is_decision_eligible(q_clean_seg, require_continuous_total_cvd=False) is True
        assert is_decision_eligible(q_clean_seg, require_continuous_total_cvd=True) is False

        env = build_envelope(
            symbol="BTCUSDT",
            source="fut_agg",
            close_ms=close_2,
            open_ms=close_1,
            trades=[tr4, tr5],
            quality=q_clean_seg,
            enqueue_seq=1,
        )
        assert isinstance(env, WindowEnvelope)
        assert env.trade_count == 2
        assert env.window_uid == q_clean_seg.window_uid

    def test_organic_4h_cvd_reset_sets_cvd_reset_without_stream_gap(self) -> None:
        fa = FlowAnalyzer()
        tracker = ContinuityTracker(symbol="BTCUSDT", source="fut_agg", warmup_windows=0)
        open_ms = 1797172800000
        close_ms = 1797172860000
        tracker.on_open(at_ms=open_ms, first_open=True)
        t1 = {"a": 200, "f": 200, "l": 200, "T": open_ms, "p": "50000", "q": "1.0", "m": False}
        tracker.observe_trade(t1)
        fa.begin_segment(tracker.segment_id, tracker.connection_epoch, at_ms=open_ms)
        fa.process_trade(t1)

        # Dispara reset orgânico de métricas
        fa._reset_metrics()
        t2 = {"a": 201, "f": 201, "l": 201, "T": close_ms - 5, "p": "50000", "q": "2.0", "m": False}
        tracker.observe_trade(t2)
        fa.process_trade(t2)

        cp = fa.capture_checkpoint(
            close_ms,
            connection_epoch=tracker.connection_epoch,
            segment_id=tracker.segment_id,
            cvd_total_crosses_gap=False,
            cvd_segment_crosses_gap=False,
        )
        assert cp["cvd_reset_in_segment"] is True
        assert cp["cvd_since_segment_start"] is None

        q = tracker.stamp_close(close_ms=close_ms, trades=[t1, t2], flow_checkpoint=cp)
        assert REASON_CVD_RESET in q.quality_reasons
        assert REASON_STREAM_GAP not in q.quality_reasons
        assert q.decision_eligible is False
        assert q.quality_cohort == COHORT_CONTAMINATED
