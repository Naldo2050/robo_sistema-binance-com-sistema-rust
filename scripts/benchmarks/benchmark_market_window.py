"""Compara os backends do mapa de liquidez em uma reprodução local de janelas."""

import argparse
import asyncio
import json
import logging
import os
import socket
from collections import defaultdict
from statistics import median
from time import perf_counter
from types import SimpleNamespace
from unittest.mock import patch


def make_messages(fixture, window_ms):
    from tests.golden.conftest import gen_trades, load_fixture

    spec = load_fixture(fixture)
    start = spec["trades"]["t0_ms"]
    spec["trades"]["t0_ms"] = start - start % window_ms
    return [
        (
            trade["T"],
            json.dumps(
                {
                    "data": {
                        "e": "aggTrade",
                        "a": index,
                        "p": str(trade["p"]),
                        "q": str(trade["q"]),
                        "m": trade["m"],
                        "T": trade["T"],
                    },
                }
            ),
        )
        for index, trade in enumerate(gen_trades(spec))
    ]


def replay(messages, window_ms, rust_groups):
    from core.state_manager import StateManager
    from data_pipeline.pipeline import DataPipeline
    from flow_analyzer.core import FlowAnalyzer
    from market_analysis import liquidity_heatmap
    from market_orchestrator.market_orchestrator import EnhancedMarketBot
    from market_orchestrator.windows import window_processor
    from ml import model_inference
    from orderbook_analyzer import OrderBookAnalyzer
    from orderbook_core.metrics import OrderBookMetrics
    from tests.golden.conftest import FakeClock
    from tests.golden.test_gw_system import GoldenBot, _CtxStub, _macro_ctx

    StateManager._instance = None
    DataPipeline._shared_adaptive_thresholds.clear()
    clock = FakeClock(messages[0][0])
    bot = GoldenBot(
        time_manager=clock,
        flow_analyzer=FlowAnalyzer(time_manager=clock),
        context_collector=_CtxStub(_macro_ctx({})),
    )
    bot.window_end_ms = None
    bot._next_boundary_ms = lambda ts: (ts // window_ms + 1) * window_ms
    bot._last_trade_ts_ms = None
    bot._last_price = None
    bot._raw_trades_file = None
    bot._first_trade_logged = True
    bot.shadow_runtime = None

    analyzer = OrderBookAnalyzer(
        symbol=bot.symbol,
        time_manager=clock,
        metrics=OrderBookMetrics.build_default(enabled=False),
    )
    bids = [(65_000.0 - i * 0.1, 0.05 + (i % 5) * 0.01) for i in range(50)]
    asks = [(65_000.1 + i * 0.1, 0.06 + (i % 7) * 0.01) for i in range(50)]
    times = defaultdict(float)
    cluster_snapshots = []

    def buffer_trade(trade, callback):
        callback(trade)
        return True

    def close_window():
        started = perf_counter()
        bot.recorded = None
        window_processor.process_window_snapshot(bot, bot.window_data, bot.window_end_ms)
        if bot.recorded is None:
            raise RuntimeError("A janela do benchmark não produziu sinais")
        cluster_snapshots.append(bot.recorded["flow_metrics"]["liquidity_heatmap"])
        times["janelas"] += perf_counter() - started

    original_update = liquidity_heatmap.LiquidityHeatmap._update_clusters

    def update_clusters(heatmap):
        started = perf_counter()
        original_update(heatmap)
        times["agrupamento"] += perf_counter() - started

    bot.trades_buffer = SimpleNamespace(add_trade_sync=buffer_trade)
    bot._process_window = close_window
    with asyncio.Runner() as runner:

        def analyze_book(_bot, close_ms):
            started = perf_counter()
            event = runner.run(
                analyzer.analyze(
                    current_snapshot={"E": close_ms, "bids": bids, "asks": asks},
                    event_epoch_ms=close_ms,
                )
            )
            if not event["is_valid"]:
                raise RuntimeError("O snapshot sintético do livro foi rejeitado")
            times["livro de ofertas"] += perf_counter() - started
            return event

        with (
            patch.object(liquidity_heatmap, "_now_ms", clock.now_ms),
            patch.object(liquidity_heatmap, "_rust_heatmap_groups", rust_groups),
            patch.object(liquidity_heatmap.LiquidityHeatmap, "_update_clusters", update_clusters),
            patch.object(window_processor, "fetch_orderbook_with_retry", analyze_book),
            patch.object(model_inference, "predict_up_probability", return_value=0.62),
        ):
            started = perf_counter()
            for timestamp, message in messages:
                clock._now = timestamp
                EnhancedMarketBot.on_message(bot, None, message)
            clock._now = bot.window_end_ms
            close_window()
            times["total"] = perf_counter() - started
            times["ingestão"] = times["total"] - times["janelas"]

    expected_windows = (messages[-1][0] - messages[0][0]) // window_ms + 1
    if len(cluster_snapshots) != expected_windows or times["agrupamento"] <= 0:
        raise RuntimeError("O benchmark não executou todos os caminhos esperados")
    return times, cluster_snapshots


def deny_network(*args, **kwargs):
    raise AssertionError("O benchmark usa dados locais")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=int, default=5)
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("--runs deve ser positivo")

    from robo_sistema_binance_native import liquidity_heatmap_groups

    with (
        patch.dict(os.environ, {"LOAD_DOTENV": "0", "BOT_TEST_MODE": "1", "FORENSIC_CAPTURE": "0"}),
        patch.object(socket, "getaddrinfo", deny_network),
        patch.object(socket, "create_connection", deny_network),
    ):
        from config import WINDOW_SIZE_MINUTES

        logging.disable(logging.CRITICAL)
        window_ms = WINDOW_SIZE_MINUTES * 60_000
        warmup = make_messages("gw1_balanced.json", window_ms)
        messages = make_messages("gw5_high_activity.json", window_ms)
        backends = (("Python", None), ("Rust", liquidity_heatmap_groups))
        samples = {name: defaultdict(list) for name, _ in backends}
        for _, kernel in backends:
            replay(warmup, window_ms, kernel)

        for trial in range(args.runs):
            snapshots = {}
            ordered_backends = backends if trial % 2 == 0 else reversed(backends)
            for name, kernel in ordered_backends:
                elapsed, snapshots[name] = replay(messages, window_ms, kernel)
                for stage, seconds in elapsed.items():
                    samples[name][stage].append(seconds * 1_000)
            if snapshots["Python"] != snapshots["Rust"]:
                raise RuntimeError("Divergência nas métricas do mapa de liquidez")

    print(f"{len(messages)} trades | {len(snapshots['Rust'])} janelas | {args.runs} repetições")
    print("Medianas em ms (cada etapa inclui as chamadas que executa)")
    for stage in ("agrupamento", "ingestão", "livro de ofertas", "janelas", "total"):
        python = median(samples["Python"][stage])
        rust = median(samples["Rust"][stage])
        print(f"{stage:18s}  Python {python:8.2f}  Rust {rust:8.2f}  {python / rust:.2f}x")


if __name__ == "__main__":
    main()
