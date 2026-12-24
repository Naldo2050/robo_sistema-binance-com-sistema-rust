# tests/unit/test_trade_dedup.py
# -*- coding: utf-8 -*-
"""Contrato unitário da deduplicação de trades (sem rede, sem I/O)."""

import threading

import pytest

from market_orchestrator.trade_dedup import (
    TradeDeduplicator,
    TradeDedupOutcome,
)

SYMBOL = "BTCUSDT"
SOURCE = "fut_agg"


def _dedup(max_ids: int = 64) -> TradeDeduplicator:
    return TradeDeduplicator(max_ids_per_stream=max_ids)


def test_first_trade_accepted():
    dedup = _dedup()
    decision = dedup.check_and_record(SYMBOL, SOURCE, 100)

    assert decision.outcome is TradeDedupOutcome.ACCEPTED
    assert decision.key == (SYMBOL, SOURCE, 100)
    assert dedup.retained_ids(SYMBOL, SOURCE) == (100,)
    assert dedup.stats()["accepted"] == 1
    assert dedup.stats()["duplicates"] == 0


def test_immediate_duplicate_rejected():
    dedup = _dedup()
    assert dedup.check_and_record(SYMBOL, SOURCE, 100).outcome is TradeDedupOutcome.ACCEPTED

    decision = dedup.check_and_record(SYMBOL, SOURCE, 100)

    assert decision.outcome is TradeDedupOutcome.DUPLICATE
    assert decision.key == (SYMBOL, SOURCE, 100)
    assert dedup.stats()["accepted"] == 1
    assert dedup.stats()["duplicates"] == 1


def test_non_consecutive_duplicate_rejected():
    dedup = _dedup()
    for trade_id in (1, 2, 3):
        assert dedup.check_and_record(SYMBOL, SOURCE, trade_id).outcome.is_accepted

    decision = dedup.check_and_record(SYMBOL, SOURCE, 2)

    assert decision.outcome is TradeDedupOutcome.DUPLICATE
    assert dedup.stats()["accepted"] == 3
    assert dedup.stats()["duplicates"] == 1


def test_same_id_in_other_symbol_is_accepted():
    dedup = _dedup()
    assert dedup.check_and_record("BTCUSDT", SOURCE, 7).outcome.is_accepted

    decision = dedup.check_and_record("ETHUSDT", SOURCE, 7)

    assert decision.outcome is TradeDedupOutcome.ACCEPTED
    assert dedup.retained_ids("BTCUSDT", SOURCE) == (7,)
    assert dedup.retained_ids("ETHUSDT", SOURCE) == (7,)


def test_same_id_in_other_source_is_accepted():
    dedup = _dedup()
    assert dedup.check_and_record(SYMBOL, "fut_agg", 7).outcome.is_accepted

    decision = dedup.check_and_record(SYMBOL, "spot_trade", 7)

    assert decision.outcome is TradeDedupOutcome.ACCEPTED
    assert dedup.stats()["streams"] == 2


def test_delayed_unique_id_within_window_is_accepted_out_of_order():
    dedup = _dedup()
    for trade_id in (10, 12, 11):
        decision = dedup.check_and_record(SYMBOL, SOURCE, trade_id)
        if trade_id == 11:
            assert decision.outcome is TradeDedupOutcome.ACCEPTED_OUT_OF_ORDER
        else:
            assert decision.outcome is TradeDedupOutcome.ACCEPTED

    assert dedup.retained_ids(SYMBOL, SOURCE) == (10, 12, 11)
    assert dedup.stats()["accepted_out_of_order"] == 1
    assert dedup.stats()["duplicates"] == 0


def test_eviction_is_fifo_and_deterministic():
    dedup = _dedup(max_ids=3)
    for trade_id in (1, 2, 3, 4):
        assert dedup.check_and_record(SYMBOL, SOURCE, trade_id).outcome.is_accepted

    # O ID mais antigo (1) saiu; 2,3,4 permanecem na ordem de aceitação.
    assert dedup.retained_ids(SYMBOL, SOURCE) == (2, 3, 4)
    assert dedup.evicted_max_id(SYMBOL, SOURCE) == 1
    assert dedup.stats()["retained_ids"] == 3


def test_duplicate_does_not_reorder_eviction():
    dedup = _dedup(max_ids=3)
    for trade_id in (1, 2, 3):
        dedup.check_and_record(SYMBOL, SOURCE, trade_id)
    dedup.check_and_record(SYMBOL, SOURCE, 1)  # duplicado: não move no FIFO

    assert dedup.check_and_record(SYMBOL, SOURCE, 4).outcome.is_accepted

    assert dedup.retained_ids(SYMBOL, SOURCE) == (2, 3, 4)
    assert dedup.evicted_max_id(SYMBOL, SOURCE) == 1


def test_id_below_evicted_high_watermark_is_rejected_with_metric():
    dedup = _dedup(max_ids=3)
    for trade_id in (1, 2, 3, 4, 5):
        assert dedup.check_and_record(SYMBOL, SOURCE, trade_id).outcome.is_accepted

    assert dedup.evicted_max_id(SYMBOL, SOURCE) == 2
    decision = dedup.check_and_record(SYMBOL, SOURCE, 2)

    assert decision.outcome is TradeDedupOutcome.REJECTED_OUT_OF_WINDOW
    assert decision.reason == "id_below_evicted_high_watermark"
    assert dedup.stats()["rejected_out_of_window"] == 1
    # Não confundir fora-da-janela com duplicado exato (este já saiu do set).
    assert dedup.stats()["duplicates"] == 0


def test_retained_id_after_eviction_is_still_duplicate():
    dedup = _dedup(max_ids=3)
    for trade_id in (10, 11, 12, 13):
        dedup.check_and_record(SYMBOL, SOURCE, trade_id)

    assert dedup.evicted_max_id(SYMBOL, SOURCE) == 10
    # 10 saiu; 11,12,13 permanecem na janela.
    assert dedup.retained_ids(SYMBOL, SOURCE) == (11, 12, 13)
    # Um ID ainda retido continua sendo duplicado.
    assert dedup.check_and_record(SYMBOL, SOURCE, 11).outcome is TradeDedupOutcome.DUPLICATE


def test_missing_and_invalid_ids_are_accepted_without_fabrication():
    dedup = _dedup()

    missing = dedup.check_and_record(SYMBOL, SOURCE, None)
    blank = dedup.check_and_record(SYMBOL, SOURCE, "   ")
    invalid = dedup.check_and_record(SYMBOL, SOURCE, "not-a-number")
    boolean = dedup.check_and_record(SYMBOL, SOURCE, True)
    negative = dedup.check_and_record(SYMBOL, SOURCE, -5)

    for decision in (missing, blank):
        assert decision.outcome is TradeDedupOutcome.ACCEPTED_WITHOUT_ID
        assert decision.key is None
        assert decision.reason == "missing_trade_id"
    for decision in (invalid, boolean, negative):
        assert decision.outcome is TradeDedupOutcome.ACCEPTED_WITHOUT_ID
        assert decision.key is None
        assert decision.reason == "invalid_trade_id"

    stats = dedup.stats()
    assert stats["accepted"] == 5
    assert stats["missing_id"] == 2
    assert stats["invalid_id"] == 3
    assert stats["retained_ids"] == 0
    assert dedup.retained_ids(SYMBOL, SOURCE) == ()


def test_numeric_string_id_is_normalized_and_deduplicated():
    dedup = _dedup()
    assert dedup.check_and_record(SYMBOL, SOURCE, "42").outcome.is_accepted

    decision = dedup.check_and_record(SYMBOL, SOURCE, 42)

    assert decision.outcome is TradeDedupOutcome.DUPLICATE
    assert dedup.retained_ids(SYMBOL, SOURCE) == (42,)


def test_reset_simulates_new_process():
    dedup = _dedup()
    dedup.check_and_record(SYMBOL, SOURCE, 1)
    assert dedup.check_and_record(SYMBOL, SOURCE, 1).outcome is TradeDedupOutcome.DUPLICATE

    dedup.reset()

    assert dedup.check_and_record(SYMBOL, SOURCE, 1).outcome is TradeDedupOutcome.ACCEPTED
    stats = dedup.stats()
    assert stats["accepted"] == 1
    assert stats["duplicates"] == 0
    assert stats["retained_ids"] == 1


def test_concurrent_same_id_is_accepted_exactly_once():
    dedup = _dedup()
    barrier = threading.Barrier(8)
    outcomes = []
    lock = threading.Lock()

    def worker():
        barrier.wait()
        decision = dedup.check_and_record(SYMBOL, SOURCE, 999)
        with lock:
            outcomes.append(decision.outcome)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=5.0)

    assert not any(thread.is_alive() for thread in threads)
    assert outcomes.count(TradeDedupOutcome.ACCEPTED) == 1
    assert outcomes.count(TradeDedupOutcome.DUPLICATE) == 7
    assert dedup.stats()["accepted"] == 1
    assert dedup.stats()["duplicates"] == 7


def test_invalid_limits_and_namespace_validation():
    with pytest.raises(TypeError):
        TradeDeduplicator(max_ids_per_stream=True)
    with pytest.raises(ValueError):
        TradeDeduplicator(max_ids_per_stream=0)

    dedup = _dedup()
    with pytest.raises(ValueError):
        dedup.check_and_record("", SOURCE, 1)
    with pytest.raises(ValueError):
        dedup.check_and_record(SYMBOL, "", 1)
