"""Testes unitários e de ordenação/fila de warmup, parciais e shutdown (Fase 3: T01-T04, T11)."""

from __future__ import annotations

import threading
from typing import Any, Dict, List

import pytest

import market_orchestrator.windows.window_processor as wp
from common.continuity_quality import (
    COHORT_CLEAN,
    COHORT_CONTAMINATED,
    REASON_PARTIAL_RECONNECT,
    REASON_PARTIAL_STARTUP,
    REASON_SHUTDOWN_PARTIAL,
    REASON_STREAM_GAP,
    REASON_WARMUP_INICIAL,
    REASON_WARMUP_RECONNECT,
    STATUS_FULL,
    STATUS_PARTIAL,
    STATUS_WARMUP,
    ContinuityQuality,
)
from market_orchestrator.continuity import (
    FLUSH_RECONNECT,
    FLUSH_SHUTDOWN,
    ContinuityTracker,
    WindowEnvelope,
    build_envelope,
)


def _full_cp(tracker: ContinuityTracker, close_ms: int, cvd_val: float = 10.0) -> Dict[str, Any]:
    flags = tracker.flow_gap_flags(close_ms=close_ms)
    return {
        "checkpoint_version": 1,
        "checkpoint_source": "close",
        "checkpoint_ms": close_ms,
        "connection_epoch": tracker.connection_epoch,
        "segment_id": tracker.segment_id,
        "cvd_total": cvd_val,
        "cvd_since_segment_start": cvd_val,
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


def _gen_window_trades(
    tracker: ContinuityTracker,
    *,
    start_id: int,
    count: int,
    first_ts: int,
    last_ts: int,
    qty: float = 1.0,
) -> List[Dict[str, Any]]:
    trades: List[Dict[str, Any]] = []
    step = max(1, (last_ts - first_ts) // max(1, count - 1)) if count > 1 else 0
    for idx in range(count):
        aid = start_id + idx
        ts = last_ts if idx == count - 1 else min(last_ts, first_ts + idx * step)
        tr = {"a": aid, "f": aid, "l": aid, "T": ts, "p": 47800.0, "q": qty, "m": False}
        tracker.observe_trade(tr)
        trades.append(tr)
    return trades


class TestT01InitialWarmupPreservedAndIneligible:
    """T01 — Warmup inicial preservado, auditável e inelegível."""

    def test_three_initial_warmup_windows_then_fourth_is_full(self) -> None:
        tracker = ContinuityTracker(
            symbol="BTCUSDT",
            source="fut_agg",
            warmup_initial_windows=3,
            warmup_reconnect_windows=3,
        )
        base_open = 1797172380000
        # Conecta no meio do primeiro minuto => janela 0 é PARTIAL_STARTUP + WARMUP_INICIAL
        first_trade_ts = base_open + 29_532
        tracker.on_open(at_ms=first_trade_ts, first_open=True)

        qualities: List[ContinuityQuality] = []
        next_id = 1000
        for w in range(4):
            w_open = base_open + w * 60_000
            w_close = w_open + 60_000
            t_start = first_trade_ts if w == 0 else w_open
            trades = _gen_window_trades(
                tracker,
                start_id=next_id,
                count=10,
                first_ts=t_start,
                last_ts=w_close - 10,
                qty=1.5,
            )
            next_id += 10
            q = tracker.stamp_close(
                close_ms=w_close,
                trades=trades,
                flow_checkpoint=_full_cp(tracker, w_close),
            )
            qualities.append(q)

        # Janelas 0, 1, 2: warmup INITIAL index 1, 2, 3
        assert qualities[0].status == STATUS_PARTIAL
        assert qualities[0].quality_reasons == (REASON_WARMUP_INICIAL, REASON_PARTIAL_STARTUP)
        assert qualities[1].status == STATUS_WARMUP
        assert qualities[1].quality_reasons == (REASON_WARMUP_INICIAL,)
        assert qualities[2].status == STATUS_WARMUP
        assert qualities[2].quality_reasons == (REASON_WARMUP_INICIAL,)

        for idx in range(3):
            q = qualities[idx]
            assert q.decision_eligible is False
            assert q.warmup is not None
            assert q.warmup["kind"] == "INITIAL"
            assert q.warmup["index"] == idx + 1
            assert q.warmup["required"] == 3
            assert q.coverage["observed_trade_count"] == 10
            assert q.coverage["observed_volume"] == pytest.approx(15.0)
            assert q.quality_cohort == COHORT_CONTAMINATED

        # Após fechar a 3ª janela, warmup_remaining zerou, mas a 3ª ainda é warmup
        assert tracker.snapshot()["warmup_remaining"] == 0

        # 4ª janela: FULL e elegível
        assert qualities[3].status == STATUS_FULL
        assert qualities[3].decision_eligible is True
        assert qualities[3].warmup is None
        assert qualities[3].quality_reasons == ()
        assert qualities[3].quality_cohort == COHORT_CLEAN


class TestT02ReconnectWarmupAndConsecutiveReconnects:
    """T02 — Warmup de reconexão preservado, inelegível, inclusive em 2 reconexões consecutivas."""

    def test_reconnect_without_id_gap_still_opens_new_epoch_and_three_warmup_windows(self) -> None:
        tracker = ContinuityTracker(
            symbol="BTCUSDT",
            source="fut_agg",
            warmup_initial_windows=0,
            warmup_reconnect_windows=3,
        )
        t0 = 1797172620000
        tracker.on_open(at_ms=t0, first_open=True)

        # Janela época 1 FULL
        tr_e1 = _gen_window_trades(tracker, start_id=100, count=5, first_ts=t0, last_ts=t0 + 59_990)
        q_e1 = tracker.stamp_close(close_ms=t0 + 60_000, trades=tr_e1, flow_checkpoint=_full_cp(tracker, t0 + 60_000))
        assert q_e1.status == STATUS_FULL
        assert q_e1.connection_epoch == 1

        # Reconexão SEM lacuna de IDs (next_id = 105 contíguo!) => novo segmento e warmup de 3 janelas
        disc_ts = t0 + 60_000
        tracker.on_close(at_ms=disc_ts)
        tracker.on_reconnect_scheduled(at_ms=disc_ts)
        tracker.on_open(at_ms=disc_ts, first_open=False)

        next_id = 105
        post_qualities: List[ContinuityQuality] = []
        for w in range(4):
            w_open = disc_ts + w * 60_000
            w_close = w_open + 60_000
            trs = _gen_window_trades(tracker, start_id=next_id, count=5, first_ts=w_open, last_ts=w_close - 5)
            next_id += 5
            post_qualities.append(
                tracker.stamp_close(close_ms=w_close, trades=trs, flow_checkpoint=_full_cp(tracker, w_close))
            )

        assert tracker.connection_epoch == 2
        assert post_qualities[0].segment_id != q_e1.segment_id
        for idx in range(3):
            pq = post_qualities[idx]
            assert pq.connection_epoch == 2
            assert pq.decision_eligible is False
            assert REASON_WARMUP_RECONNECT in pq.quality_reasons
            assert REASON_STREAM_GAP not in pq.quality_reasons
            assert pq.warmup is not None
            assert pq.warmup["kind"] == "RECONNECT"
            assert pq.warmup["index"] == idx + 1

        # 4ª janela pós-reconnect volta a ser FULL e elegível
        assert post_qualities[3].status == STATUS_FULL
        assert post_qualities[3].decision_eligible is True

    def test_two_consecutive_reconnects_reset_warmup_counter_and_increment_epochs(self) -> None:
        tracker = ContinuityTracker(
            symbol="BTCUSDT",
            source="fut_agg",
            warmup_initial_windows=0,
            warmup_reconnect_windows=3,
        )
        t0 = 1797172620000
        tracker.on_open(at_ms=t0, first_open=True)
        next_id = 1

        # Reconexão #1 -> época 2, fecha apenas 1 janela de warmup
        tracker.on_close(at_ms=t0)
        tracker.on_reconnect_scheduled(at_ms=t0)
        tracker.on_open(at_ms=t0, first_open=False)
        trs_1 = _gen_window_trades(tracker, start_id=next_id, count=4, first_ts=t0, last_ts=t0 + 59_990)
        next_id += 4
        q_r1_w1 = tracker.stamp_close(close_ms=t0 + 60_000, trades=trs_1, flow_checkpoint=_full_cp(tracker, t0 + 60_000))
        assert q_r1_w1.connection_epoch == 2
        assert q_r1_w1.warmup["index"] == 1
        assert tracker.snapshot()["warmup_remaining"] == 2

        # Reconexão #2 consecutiva durante o warmup da época 2 -> época 3 e recomeça 3 janelas de warmup!
        t_r2 = t0 + 60_000
        tracker.on_close(at_ms=t_r2)
        tracker.on_reconnect_scheduled(at_ms=t_r2)
        tracker.on_open(at_ms=t_r2, first_open=False)
        assert tracker.connection_epoch == 3
        assert tracker.snapshot()["warmup_remaining"] == 3

        e3_qualities: List[ContinuityQuality] = []
        for w in range(4):
            w_open = t_r2 + w * 60_000
            w_close = w_open + 60_000
            trs = _gen_window_trades(tracker, start_id=next_id, count=4, first_ts=w_open, last_ts=w_close - 5)
            next_id += 4
            e3_qualities.append(
                tracker.stamp_close(close_ms=w_close, trades=trs, flow_checkpoint=_full_cp(tracker, w_close))
            )

        assert [q.warmup["index"] for q in e3_qualities[:3]] == [1, 2, 3]
        assert all(not q.decision_eligible for q in e3_qualities[:3])
        assert e3_qualities[3].status == STATUS_FULL
        assert e3_qualities[3].decision_eligible is True
        assert e3_qualities[3].connection_epoch == 3


class TestT03PreAndPostReconnectPartials:
    """T03 — Parcial de reconexão pré e pós com mesmo close_ms e UIDs distintos."""

    def test_pre_and_post_reconnect_same_close_ms_have_distinct_uids_and_reasons(self) -> None:
        tracker = ContinuityTracker(
            symbol="BTCUSDT",
            source="fut_agg",
            warmup_initial_windows=0,
            warmup_reconnect_windows=3,
        )
        w_open = 1797172620000
        w_close = 1797172680000
        tracker.on_open(at_ms=1797172409532, first_open=True)
        # Segmento 1 já vinha ativo de janelas anteriores (como na captura B)
        tracker.observe_trade(
            {"a": 3623903357, "f": 3623903357, "l": 3623903357, "T": 1797172409532, "p": 47800.0, "q": 0.1, "m": False}
        )

        # Pré-disconnect: 204 trades até 1797172649240
        pre_trades = _gen_window_trades(
            tracker,
            start_id=3623903358,
            count=204,
            first_ts=w_open + 15,
            last_ts=1797172649240,
            qty=0.1,
        )
        q_pre = tracker.stamp_close(
            close_ms=w_close,
            trades=pre_trades,
            flow_checkpoint=_full_cp(tracker, w_close),
            flush_kind=FLUSH_RECONNECT,
        )
        tracker.on_close(at_ms=1797172649240, reason="ws_close")
        tracker.on_reconnect_scheduled(at_ms=1797172649500)
        tracker.on_open(at_ms=1797172651548, first_open=False)

        # Pós-reconnect com lacuna de 11 agg IDs: começa em 3623903573 (3623903561 + 12)
        post_trades = _gen_window_trades(
            tracker,
            start_id=3623903573,
            count=681,
            first_ts=1797172651548,
            last_ts=1797172679961,
            qty=0.2,
        )
        q_post = tracker.stamp_close(
            close_ms=w_close,
            trades=post_trades,
            flow_checkpoint=_full_cp(tracker, w_close),
        )

        assert q_pre.window_end_ms == w_close
        assert q_post.window_end_ms == w_close
        assert q_pre.window_uid != q_post.window_uid
        assert q_pre.connection_epoch == 1
        assert q_post.connection_epoch == 2
        assert q_pre.status == STATUS_PARTIAL
        assert q_pre.quality_reasons == (REASON_PARTIAL_RECONNECT,)
        assert q_pre.partial["coverage_end_ms"] == 1797172649240
        assert q_pre.decision_eligible is False

        assert q_post.status == STATUS_PARTIAL
        assert q_post.quality_reasons == (
            REASON_WARMUP_RECONNECT,
            REASON_PARTIAL_RECONNECT,
            REASON_STREAM_GAP,
        )
        assert q_post.decision_eligible is False
        assert q_post.gap["agg_id_gap_count"] == 11


class TestT04ShutdownPartialAndSummary:
    """T04 — Parcial de shutdown e ausência de CLEAN_STOP falso."""

    def test_shutdown_partial_sets_ineligible_and_records_coverage(self) -> None:
        tracker = ContinuityTracker(
            symbol="BTCUSDT",
            source="fut_agg",
            warmup_initial_windows=0,
            warmup_reconnect_windows=3,
        )
        w_open = 1797173040000
        w_close = 1797173100000
        tracker.on_open(at_ms=1797172651548, first_open=True)
        # Segmento já vinha ativo antes da janela 12 (como na captura B)
        tracker.observe_trade(
            {"a": 4999, "f": 4999, "l": 4999, "T": 1797172651548, "p": 47800.0, "q": 0.1, "m": False}
        )
        trades = _gen_window_trades(
            tracker,
            start_id=5000,
            count=427,
            first_ts=w_open + 12,
            last_ts=1797173071528,
            qty=0.138,
        )
        q_shut = tracker.stamp_close(
            close_ms=w_close,
            trades=trades,
            flow_checkpoint=_full_cp(tracker, w_close),
            flush_kind=FLUSH_SHUTDOWN,
        )
        tracker.on_shutdown(at_ms=1797173071528)

        assert q_shut.status == STATUS_PARTIAL
        assert q_shut.quality_reasons == (REASON_SHUTDOWN_PARTIAL,)
        assert q_shut.decision_eligible is False
        assert q_shut.partial is not None
        assert q_shut.partial["kinds"] == ["SHUTDOWN"]
        assert q_shut.partial["coverage_end_ms"] == 1797173071528
        assert q_shut.coverage["observed_trade_count"] == 427
        assert q_shut.coverage["observed_volume"] == pytest.approx(427 * 0.138, rel=1e-6)


class TestT11FastVsSlowWorkerDeterminism:
    """T11 — Worker rápido vs worker lento produzem exatamente a mesma classificação."""

    @pytest.mark.asyncio
    async def test_fast_and_slow_workers_produce_identical_window_classifications_across_reconnect(
        self, monkeypatch
    ) -> None:
        async def _run_scenario(queue_maxsize: int, worker_delay_ms: int, blocking: bool) -> List[Dict[str, Any]]:
            processed: List[Dict[str, Any]] = []
            lock = threading.Lock()

            def _capture_process(bot_arg, envelope: WindowEnvelope, cancel_event=None):
                # Verifica que mesmo se bot_arg.warming_up estiver True na época 2,
                # o envelope da época 1 mantém sua qualidade original!
                with lock:
                    processed.append(
                        {
                            "window_uid": envelope.window_uid,
                            "epoch": envelope.quality.connection_epoch,
                            "status": envelope.quality.status,
                            "reasons": list(envelope.quality.quality_reasons),
                            "eligible": envelope.quality.decision_eligible,
                            "cvd_checkpoint": envelope.quality.flow_checkpoint["cvd_total"],
                        }
                    )

            monkeypatch.setattr(wp, "process_window_snapshot", _capture_process)

            class _Bot:
                symbol = "BTCUSDT"
                warming_up = False
                warmup_windows_remaining = 0

            bot = _Bot()
            proc = wp.WindowProcessor(
                symbol="BTCUSDT",
                windows_minutes=[1],
                event_bus=None,
                time_manager=None,
                queue_maxsize=queue_maxsize,
                worker_delay_ms=worker_delay_ms,
            )
            await proc.start()

            tracker = ContinuityTracker(
                symbol="BTCUSDT",
                source="fut_agg",
                warmup_initial_windows=0,
                warmup_reconnect_windows=2,
            )
            t0 = 1797172560000
            tracker.on_open(at_ms=t0, first_open=True)

            # Janela 1: FULL na época 1 (cvd=12.0)
            tr1 = _gen_window_trades(tracker, start_id=1, count=5, first_ts=t0, last_ts=t0 + 59_990)
            q1 = tracker.stamp_close(close_ms=t0 + 60_000, trades=tr1, flow_checkpoint=_full_cp(tracker, t0 + 60_000, 12.0))
            env1 = build_envelope(symbol="BTCUSDT", source="fut_agg", close_ms=t0 + 60_000, open_ms=t0, trades=tr1, quality=q1, enqueue_seq=1)
            assert proc.submit_window(bot, env1, blocking=blocking, timeout=10.0) is True

            # Janela 2: Parcial pré-reconnect na época 1 (close_ms = t0+120_000, cvd=15.0)
            tr2 = _gen_window_trades(tracker, start_id=6, count=3, first_ts=t0 + 60_000, last_ts=t0 + 89_000)
            q2 = tracker.stamp_close(
                close_ms=t0 + 120_000,
                trades=tr2,
                flow_checkpoint=_full_cp(tracker, t0 + 120_000, 15.0),
                flush_kind=FLUSH_RECONNECT,
            )
            env2 = build_envelope(symbol="BTCUSDT", source="fut_agg", close_ms=t0 + 120_000, open_ms=t0 + 60_000, trades=tr2, quality=q2, enqueue_seq=2, flush_kind=FLUSH_RECONNECT)
            assert proc.submit_window(bot, env2, blocking=blocking, timeout=10.0) is True

            # Reconexão acontece ENQUANTO env1/env2 ainda estão na fila no worker lento!
            tracker.on_close(at_ms=t0 + 89_000)
            tracker.on_reconnect_scheduled(at_ms=t0 + 89_100)
            tracker.on_open(at_ms=t0 + 91_000, first_open=False)
            bot.warming_up = True
            bot.warmup_windows_remaining = 2

            # Janela 3: Pós-reconnect no mesmo close_ms = t0+120_000, época 2, com gap (6..8 -> 20) e cvd=25.0
            tr3 = _gen_window_trades(tracker, start_id=20, count=4, first_ts=t0 + 91_000, last_ts=t0 + 119_990)
            q3 = tracker.stamp_close(close_ms=t0 + 120_000, trades=tr3, flow_checkpoint=_full_cp(tracker, t0 + 120_000, 25.0))
            env3 = build_envelope(symbol="BTCUSDT", source="fut_agg", close_ms=t0 + 120_000, open_ms=t0 + 60_000, trades=tr3, quality=q3, enqueue_seq=3)
            assert proc.submit_window(bot, env3, blocking=blocking, timeout=10.0) is True

            await proc.stop()
            return processed

        fast_result = await _run_scenario(queue_maxsize=16, worker_delay_ms=0, blocking=False)
        slow_result = await _run_scenario(queue_maxsize=1, worker_delay_ms=80, blocking=True)

        assert len(fast_result) == 3
        assert fast_result == slow_result
        assert fast_result[0]["epoch"] == 1
        assert fast_result[0]["status"] == STATUS_FULL
        assert fast_result[0]["eligible"] is True
        assert fast_result[0]["cvd_checkpoint"] == 12.0
        assert fast_result[1]["epoch"] == 1
        assert fast_result[1]["reasons"] == [REASON_PARTIAL_RECONNECT]
        assert fast_result[2]["epoch"] == 2
        assert REASON_WARMUP_RECONNECT in fast_result[2]["reasons"]
        assert REASON_STREAM_GAP in fast_result[2]["reasons"]
