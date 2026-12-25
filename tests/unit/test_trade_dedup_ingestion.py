# tests/unit/test_trade_dedup_ingestion.py
# -*- coding: utf-8 -*-
"""Integração hermética da dedup de trades no on_message (sem rede)."""

import atexit
import contextlib
import json
import time
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock, patch

from flow_analyzer.core import FlowAnalyzer
from market_orchestrator.market_orchestrator import EnhancedMarketBot
from market_orchestrator.trade_dedup import TradeDeduplicator

_PATCHES = [
    "market_orchestrator.market_orchestrator.RobustConnectionManager",
    "market_orchestrator.market_orchestrator.AsyncTradeBuffer",
    "market_orchestrator.market_orchestrator.ContextCollector",
    "market_orchestrator.market_orchestrator.FlowAnalyzer",
    "market_orchestrator.market_orchestrator.EventSaver",
    "market_orchestrator.market_orchestrator.OrderBookAnalyzer",
    "market_orchestrator.market_orchestrator.FeatureStore",
]


class InlineTradeBuffer:
    """Buffer síncrono de teste: executa o processor na chamada."""

    def __init__(self) -> None:
        self.trades = []
        self.accepting = True

    def add_trade_sync(self, trade, processor):
        if not self.accepting:
            return False
        self.trades.append(trade)
        processor(trade)
        return True

    async def stop(self, timeout_ms=None):
        self.accepting = False


@contextlib.contextmanager
def _hermetic_bot(symbol="BTCUSDT", dump_path=None):
    patches = [patch(target) for target in _PATCHES]
    patches.append(
        patch.object(EnhancedMarketBot, "_initialize_ai_async", return_value=None)
    )
    for patcher in patches:
        patcher.start()
    bot = None
    try:
        bot = EnhancedMarketBot(
            stream_url="wss://test.stream/ws",
            symbol=symbol,
            window_size_minutes=1,
            vol_factor_exh=2.0,
            history_size=10,
            delta_std_dev_factor=2.0,
            context_sma_period=10,
            liquidity_flow_alert_percentage=0.1,
            wall_std_dev_factor=2.0,
            dump_raw_trades=str(dump_path) if dump_path is not None else None,
        )
        bot.trades_buffer = InlineTradeBuffer()
        bot.flow_analyzer = FlowAnalyzer()
        yield bot
    finally:
        if bot is not None:
            try:
                bot.trades_buffer.accepting = False
            except Exception:
                pass
            try:
                if bot._raw_trades_file is not None:
                    with bot._raw_trades_lock:
                        bot._raw_trades_file.flush()
                        bot._raw_trades_file.close()
                        bot._raw_trades_file = None
            except Exception:
                pass
            try:
                bot._cleanup_handler()
            except Exception:
                pass
            try:
                atexit.unregister(bot._cleanup_handler)
            except Exception:
                pass
        for patcher in patches:
            patcher.stop()


def _agg(
    trade_id,
    *,
    p="100.0",
    q="1.0",
    T=None,
    m=False,
    symbol="BTCUSDT",
    source="fut_agg",
):
    if T is None:
        T = int(time.time() * 1000)
    if source == "fut_agg":
        payload = {
            "e": "aggTrade",
            "E": T,
            "s": symbol,
            "a": trade_id,
            "p": p,
            "q": q,
            "f": 1,
            "l": 1,
            "T": T,
            "m": m,
        }
    else:
        payload = {
            "e": "trade",
            "E": T,
            "s": symbol,
            "t": trade_id,
            "p": p,
            "q": q,
            "T": T,
            "m": m,
        }
    return json.dumps(payload)


def _send(bot, message):
    bot.on_message(None, message)


def test_duplicate_is_counted_once_in_cvd_volume_and_heatmap():
    T = int(time.time() * 1000)
    with _hermetic_bot() as bot:
        _send(bot, _agg(1, p="100.0", q="2.0", m=False, T=T))
        _send(bot, _agg(2, p="100.0", q="0.5", m=True, T=T))
        _send(bot, _agg(1, p="100.0", q="2.0", m=False, T=T))

        analyzer = bot.flow_analyzer
        assert len(bot.trades_buffer.trades) == 2
        assert [t["trade_id"] for t in bot.trades_buffer.trades] == [1, 2]
        assert len(bot.window_data) == 2

        assert len(analyzer.flow_trades) == 2
        assert sum(t["qty"] for t in analyzer.flow_trades) == 2.5
        assert analyzer.cvd == Decimal("1.5")

        heatmap = analyzer.liquidity_heatmap
        assert heatmap is not None
        assert len(heatmap.price_levels) == 2
        assert sum(heatmap.volume_levels) == 2.5

        stats = bot.trade_deduplicator.stats()
        assert stats["accepted"] == 2
        assert stats["duplicates"] == 1


def test_non_consecutive_duplicates_do_not_reach_flow_analyzer():
    T = int(time.time() * 1000)
    with _hermetic_bot() as bot:
        seen = []
        original = bot.flow_analyzer.process_trade
        bot.flow_analyzer.process_trade = lambda trade: (
            seen.append(trade["trade_id"]),
            original(trade),
        )

        for trade_id in (1, 2, 1, 3, 2):
            _send(bot, _agg(trade_id, T=T))

        assert seen == [1, 2, 3]
        assert [t["trade_id"] for t in bot.trades_buffer.trades] == [1, 2, 3]
        assert len(bot.window_data) == 3
        assert bot.trade_deduplicator.stats()["duplicates"] == 2


def test_same_id_in_different_symbol_is_accepted():
    T = int(time.time() * 1000)
    with _hermetic_bot(symbol="BTCUSDT") as btc_bot:
        with _hermetic_bot(symbol="ETHUSDT") as eth_bot:
            _send(btc_bot, _agg(7, T=T, symbol="BTCUSDT"))
            _send(eth_bot, _agg(7, T=T, symbol="ETHUSDT"))

            assert len(btc_bot.trades_buffer.trades) == 1
            assert len(eth_bot.trades_buffer.trades) == 1
            assert btc_bot.trade_deduplicator.stats()["duplicates"] == 0
            assert eth_bot.trade_deduplicator.stats()["duplicates"] == 0


def test_reconnect_overlap_is_deduplicated_in_all_consumers():
    T = int(time.time() * 1000)
    with _hermetic_bot() as bot:
        for trade_id in (1, 2, 3):
            _send(bot, _agg(trade_id, q="1.0", T=T))

        bot._on_reconnect()

        # Lote sobreposto: 3 já foi processado; 4 é novo.
        _send(bot, _agg(3, q="1.0", T=T))
        _send(bot, _agg(4, q="1.0", T=T))

        analyzer = bot.flow_analyzer
        assert [t["trade_id"] for t in bot.trades_buffer.trades] == [1, 2, 3, 4]
        assert len(analyzer.flow_trades) == 4
        assert analyzer.cvd == Decimal("4.0")
        assert len(analyzer.liquidity_heatmap.price_levels) == 4
        assert len(bot.window_data) == 1  # reconexão limpou; só o 4 entrou

        stats = bot.trade_deduplicator.stats()
        assert stats["accepted"] == 4
        assert stats["duplicates"] == 1


def test_id_outside_retention_window_is_rejected_with_metric():
    T = int(time.time() * 1000)
    with _hermetic_bot() as bot:
        bot.trade_deduplicator = TradeDeduplicator(max_ids_per_stream=2)

        for trade_id in (1, 2, 3):
            _send(bot, _agg(trade_id, T=T, q="1.0"))
        _send(bot, _agg(1, T=T, q="1.0"))

        assert [t["trade_id"] for t in bot.trades_buffer.trades] == [1, 2, 3]
        assert len(bot.flow_analyzer.flow_trades) == 3
        assert len(bot.flow_analyzer.liquidity_heatmap.price_levels) == 3
        stats = bot.trade_deduplicator.stats()
        assert stats["rejected_out_of_window"] == 1
        assert stats["duplicates"] == 0


def test_missing_and_invalid_ids_are_accepted_without_dedup_claim():
    T = int(time.time() * 1000)
    with _hermetic_bot() as bot:
        missing = json.dumps({
            "s": "BTCUSDT",
            "p": "100.0",
            "q": "1.0",
            "T": T,
            "m": False,
        })
        _send(bot, missing)
        _send(bot, _agg("not-a-number", T=T))

        assert len(bot.trades_buffer.trades) == 2
        assert len(bot.flow_analyzer.flow_trades) == 2
        stats = bot.trade_deduplicator.stats()
        assert stats["missing_id"] == 1
        assert stats["invalid_id"] == 1
        assert stats["accepted"] == 2


def test_duplicate_does_not_mutate_ingestion_price_state():
    T = int(time.time() * 1000)
    with _hermetic_bot() as bot:
        _send(bot, _agg(1, p="100.0", q="1.0", T=T))
        _send(bot, _agg(1, p="999.0", q="1.0", T=T))

        assert bot._last_price == 100.0
        assert len(bot.trades_buffer.trades) == 1


def test_window_snapshot_contains_only_accepted_trades():
    T = int(time.time() * 1000)
    with _hermetic_bot() as bot:
        bot.window_processor = MagicMock()
        bot.window_processor.submit_window.return_value = True

        _send(bot, _agg(1, T=T))
        _send(bot, _agg(1, T=T))
        _send(bot, _agg(2, T=T))

        bot._process_window()

        assert bot.window_processor.submit_window.call_count == 1
        snapshot = bot.window_processor.submit_window.call_args.args[1]
        assert [t["trade_id"] for t in snapshot] == [1, 2]
        assert bot.window_data == []


def test_raw_audit_keeps_duplicates(tmp_path):
    T = int(time.time() * 1000)
    dump_file = tmp_path / "raw_trades.jsonl"
    with _hermetic_bot(dump_path=dump_file) as bot:
        _send(bot, _agg(1, T=T))
        _send(bot, _agg(1, T=T))
        _send(bot, _agg(2, T=T))

        with bot._raw_trades_lock:
            bot._raw_trades_file.flush()
        lines = [
            json.loads(line)
            for line in Path(dump_file).read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]

        assert [row["trade_id"] for row in lines] == [1, 1, 2]
        assert len(bot.trades_buffer.trades) == 2
        assert bot.trade_deduplicator.stats()["duplicates"] == 1
