"""Testes de propagação e recuperação de lacuna por descarte de janela na fila."""

from __future__ import annotations

import threading
from typing import Any, Dict, List
from unittest.mock import MagicMock

from common.continuity_quality import (
    CRITICAL_FLOW_WINDOWS,
    REASON_QUEUE_DROP,
    STATUS_FULL,
    ContinuityQuality,
)
from market_orchestrator.continuity import ContinuityTracker
from market_orchestrator.market_orchestrator import EnhancedMarketBot


def _make_full_checkpoint(
    *,
    close_ms: int,
    connection_epoch: int,
    segment_id: str,
    cvd_total: float = 10.0,
) -> Dict[str, Any]:
    return {
        "checkpoint_version": 1,
        "checkpoint_source": "test",
        "checkpoint_ms": int(close_ms),
        "connection_epoch": int(connection_epoch),
        "segment_id": segment_id,
        "cvd_total": float(cvd_total),
        "cvd_since_segment_start": float(cvd_total),
        "cvd_total_crosses_gap": False,
        "cvd_segment_crosses_gap": False,
        "cvd_reset_in_segment": False,
        "last_cvd_reset_ms": None,
        "flow_window_integrity": {
            w: {
                "status": STATUS_FULL,
                "effective_coverage_pct": 100.0,
                "is_temporal_coverage_valid": True,
            }
            for w in CRITICAL_FLOW_WINDOWS
        },
    }


def _make_tracker_past_warmup(
    *,
    start_ms: int = 1_700_000_040_000,
    warmup_windows: int = 3,
) -> ContinuityTracker:
    tracker = ContinuityTracker(
        symbol="BTCUSDT",
        source="fut_agg",
        window_ms=60_000,
        warmup_windows=warmup_windows,
    )
    tracker.on_open(at_ms=start_ms, first_open=True)
    # Consome o warmup inicial com trades contíguos.
    agg_id = 1
    for i in range(warmup_windows):
        close_ms = start_ms + (i + 1) * 60_000
        trade = {"T": close_ms - 10_000, "a": agg_id, "f": agg_id, "l": agg_id, "q": "1.0", "p": "50000.0"}
        agg_id += 1
        tracker.observe_trade(trade)
        cp = _make_full_checkpoint(
            close_ms=close_ms,
            connection_epoch=tracker.connection_epoch,
            segment_id=tracker.segment_id or "",
            cvd_total=float(i + 1),
        )
        tracker.stamp_close(close_ms=close_ms, trades=[trade], flow_checkpoint=cp)
    return tracker


def _close_one_window(
    tracker: ContinuityTracker,
    *,
    close_ms: int,
    agg_id: int,
    cvd_total: float,
) -> ContinuityQuality:
    trade = {"T": close_ms - 10_000, "a": agg_id, "f": agg_id, "l": agg_id, "q": "1.0", "p": "50000.0"}
    tracker.observe_trade(trade)
    cp = _make_full_checkpoint(
        close_ms=close_ms,
        connection_epoch=tracker.connection_epoch,
        segment_id=tracker.segment_id or "",
        cvd_total=cvd_total,
    )
    return tracker.stamp_close(close_ms=close_ms, trades=[trade], flow_checkpoint=cp)


def _make_minimal_bot(tracker: ContinuityTracker) -> EnhancedMarketBot:
    bot = EnhancedMarketBot.__new__(EnhancedMarketBot)
    bot.symbol = "BTCUSDT"
    bot.continuity_tracker = tracker
    bot._enqueue_seq = 0
    bot._enqueue_lock = threading.Lock()
    bot._window_drops = []
    bot._persisted_drop_keys = set()
    bot._window_qualities = []
    bot._last_window_quality = None
    bot._final_partial_submitted = False
    bot._record_window_quality = lambda q: bot._window_qualities.append(q)
    bot._paper_ledger = lambda: None
    bot.window_processor = MagicMock()
    bot.window_processor.queue_block_timeouts_total = 0
    return bot


def test_dropped_window_marks_next_windows_and_preserves_cvd_gap_flags():
    """Janela N recusada pela fila marca N+1 com QUEUE_DROP, não-FULL e inelegível."""
    start_ms = 1_700_000_040_000
    tracker = _make_tracker_past_warmup(start_ms=start_ms, warmup_windows=3)
    bot = _make_minimal_bot(tracker)

    # Janela N: fechada normalmente, mas recusada pela fila cheia.
    close_n = start_ms + 4 * 60_000
    q_n = _close_one_window(tracker, close_ms=close_n, agg_id=4, cvd_total=4.0)
    assert q_n.status == STATUS_FULL
    assert q_n.decision_eligible is True

    bot.window_processor.submit_window.return_value = False
    accepted = bot._emit_closed_window(
        quality=q_n,
        close_ms=close_n,
        open_ms=close_n - 60_000,
        window_snapshot=[{"T": close_n - 10_000, "a": 4, "q": "1.0", "p": "50000.0"}],
        enqueue_seq=4,
        flush_kind=None,
        blocking=False,
    )
    assert accepted is False
    assert len(bot._window_drops) == 1

    # Janela N+1: fechada normalmente após o descarte de N.
    close_n1 = close_n + 60_000
    q_n1 = _close_one_window(tracker, close_ms=close_n1, agg_id=5, cvd_total=5.0)
    assert REASON_QUEUE_DROP in q_n1.quality_reasons
    assert q_n1.status != STATUS_FULL
    assert q_n1.decision_eligible is False
    # Os trades foram ingeridos normalmente; CVD não é marcado como incompleto.
    assert q_n1.flow_checkpoint is not None
    assert q_n1.flow_checkpoint["cvd_total_crosses_gap"] is False
    assert q_n1.flow_checkpoint["cvd_segment_crosses_gap"] is False


def test_queue_drop_recovery_expires_after_warmup_window_count():
    """A marcação QUEUE_DROP dura warmup_reconnect_required (3) janelas e depois expira."""
    start_ms = 1_700_000_040_000
    tracker = _make_tracker_past_warmup(start_ms=start_ms, warmup_windows=3)
    bot = _make_minimal_bot(tracker)

    close_n = start_ms + 4 * 60_000
    q_n = _close_one_window(tracker, close_ms=close_n, agg_id=4, cvd_total=4.0)
    bot.window_processor.submit_window.return_value = False
    assert bot._emit_closed_window(
        quality=q_n,
        close_ms=close_n,
        open_ms=close_n - 60_000,
        window_snapshot=[{"T": close_n - 10_000, "a": 4, "q": "1.0", "p": "50000.0"}],
        enqueue_seq=4,
        flush_kind=None,
        blocking=False,
    ) is False

    affected: List[ContinuityQuality] = []
    for offset in range(1, 4):
        q = _close_one_window(
            tracker,
            close_ms=close_n + offset * 60_000,
            agg_id=4 + offset,
            cvd_total=float(4 + offset),
        )
        affected.append(q)
        assert REASON_QUEUE_DROP in q.quality_reasons
        assert q.status != STATUS_FULL
        assert q.decision_eligible is False

    # Janela N+4: após 3 janelas de recuperação, volta ao estado FULL e elegível.
    q_recovered = _close_one_window(
        tracker,
        close_ms=close_n + 4 * 60_000,
        agg_id=8,
        cvd_total=8.0,
    )
    assert REASON_QUEUE_DROP not in q_recovered.quality_reasons
    assert q_recovered.status == STATUS_FULL
    assert q_recovered.decision_eligible is True


def test_two_consecutive_queue_drops_renew_recovery_window():
    """Dois descartes seguidos renovam o prazo de recuperação para 3 novas janelas."""
    start_ms = 1_700_000_040_000
    tracker = _make_tracker_past_warmup(start_ms=start_ms, warmup_windows=3)
    bot = _make_minimal_bot(tracker)
    bot.window_processor.submit_window.return_value = False

    close_n = start_ms + 4 * 60_000
    q_n = _close_one_window(tracker, close_ms=close_n, agg_id=4, cvd_total=4.0)
    assert bot._emit_closed_window(
        quality=q_n,
        close_ms=close_n,
        open_ms=close_n - 60_000,
        window_snapshot=[{"T": close_n - 10_000, "a": 4, "q": "1.0", "p": "50000.0"}],
        enqueue_seq=4,
        flush_kind=None,
        blocking=False,
    ) is False

    # N+1 consumida (ainda restariam 2) e também recusada na fila -> renova para 3.
    close_n1 = close_n + 60_000
    q_n1 = _close_one_window(tracker, close_ms=close_n1, agg_id=5, cvd_total=5.0)
    assert REASON_QUEUE_DROP in q_n1.quality_reasons
    assert bot._emit_closed_window(
        quality=q_n1,
        close_ms=close_n1,
        open_ms=close_n1 - 60_000,
        window_snapshot=[{"T": close_n1 - 10_000, "a": 5, "q": "1.0", "p": "50000.0"}],
        enqueue_seq=5,
        flush_kind=None,
        blocking=False,
    ) is False

    # N+2, N+3 e N+4 devem continuar marcadas.
    for offset in range(1, 4):
        q = _close_one_window(
            tracker,
            close_ms=close_n1 + offset * 60_000,
            agg_id=5 + offset,
            cvd_total=float(5 + offset),
        )
        assert REASON_QUEUE_DROP in q.quality_reasons
        assert q.status != STATUS_FULL
        assert q.decision_eligible is False

    # Somente N+5 recupera.
    q_recovered = _close_one_window(
        tracker,
        close_ms=close_n1 + 4 * 60_000,
        agg_id=9,
        cvd_total=9.0,
    )
    assert REASON_QUEUE_DROP not in q_recovered.quality_reasons
    assert q_recovered.status == STATUS_FULL
    assert q_recovered.decision_eligible is True


def test_no_queue_drop_keeps_normal_behavior():
    """Sem descarte, janelas pós-warmup seguem FULL e elegíveis."""
    start_ms = 1_700_000_040_000
    tracker = _make_tracker_past_warmup(start_ms=start_ms, warmup_windows=3)
    bot = _make_minimal_bot(tracker)
    bot.window_processor.submit_window.return_value = True

    for offset in range(4, 7):
        close_ms = start_ms + offset * 60_000
        q = _close_one_window(tracker, close_ms=close_ms, agg_id=offset, cvd_total=float(offset))
        accepted = bot._emit_closed_window(
            quality=q,
            close_ms=close_ms,
            open_ms=close_ms - 60_000,
            window_snapshot=[{"T": close_ms - 10_000, "a": offset, "q": "1.0", "p": "50000.0"}],
            enqueue_seq=offset,
            flush_kind=None,
            blocking=False,
        )
        assert accepted is True
        assert REASON_QUEUE_DROP not in q.quality_reasons
        assert q.status == STATUS_FULL
        assert q.decision_eligible is True
    assert bot._window_drops == []
