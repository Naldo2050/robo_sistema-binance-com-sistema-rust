"""Compara os backends do mapa de liquidez em uma reprodução local de janelas."""

import argparse
import asyncio
import csv
import io
import json
import logging
import os
import socket
from collections import Counter, defaultdict
from datetime import datetime, timezone
from itertools import chain
from math import ceil
from pathlib import Path
from statistics import median
from time import perf_counter
from types import SimpleNamespace
from unittest.mock import patch
from zipfile import ZipFile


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


def replay(messages, window_ms, rust_groups, *, latencies=None, events=None):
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
    bot._ooo_trades_count = 0
    bot._last_ooo_log_ts = 0.0
    bot._ooo_log_interval_sec = 1.0
    bot._last_price = None
    bot._raw_trades_file = None
    bot._first_trade_logged = True
    bot.shadow_runtime = None

    analyzer = OrderBookAnalyzer(
        symbol=bot.symbol,
        time_manager=clock,
        metrics=OrderBookMetrics.build_default(enabled=False),
    )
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
        elapsed = perf_counter() - started
        times["janelas"] += elapsed
        if latencies is not None:
            latencies["fechamento"].append(elapsed)
        if events is not None:
            events.append({key: value for key, value in bot.recorded.items() if key != "pipeline"})
        cluster_snapshots.append(bot.recorded["flow_metrics"]["liquidity_heatmap"])

    original_update = liquidity_heatmap.LiquidityHeatmap._update_clusters

    def update_clusters(heatmap):
        started = perf_counter()
        original_update(heatmap)
        elapsed = perf_counter() - started
        times["agrupamento"] += elapsed
        if latencies is not None and len(heatmap.price_levels) >= heatmap.min_trades_per_cluster:
            latencies["mapa"].append(elapsed)

    bot.trades_buffer = SimpleNamespace(add_trade_sync=buffer_trade)
    bot._process_window = close_window
    with asyncio.Runner() as runner:

        def analyze_book(_bot, close_ms):
            started = perf_counter()
            price = bot.window_data[-1]["p"]
            bids = [(price - i * 0.1, 0.05 + (i % 5) * 0.01) for i in range(50)]
            asks = [(price + 0.1 + i * 0.1, 0.06 + (i % 7) * 0.01) for i in range(50)]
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
                clock._now = max(clock.now_ms(), timestamp)
                if latencies is None:
                    EnhancedMarketBot.on_message(bot, None, message)
                    continue
                completed_windows = times["janelas"]
                trade_started = perf_counter()
                EnhancedMarketBot.on_message(bot, None, message)
                window_elapsed = times["janelas"] - completed_windows
                latencies["trade"].append(perf_counter() - trade_started - window_elapsed)
            clock._now = bot.window_end_ms
            close_window()
            times["total"] = perf_counter() - started
            times["ingestão"] = times["total"] - times["janelas"]

    expected_windows = len({timestamp // window_ms for timestamp, _ in messages})
    if len(cluster_snapshots) != expected_windows or times["agrupamento"] <= 0:
        raise RuntimeError("O benchmark não executou todos os caminhos esperados")
    return times, cluster_snapshots


def archive_rows(path):
    with ZipFile(path) as archive:
        files = [entry for entry in archive.namelist() if entry.endswith(".csv")]
        if len(files) != 1:
            raise ValueError("O ZIP precisa conter um CSV de aggTrades da Binance Futures")
        with archive.open(files[0]) as file:
            rows = csv.reader(io.TextIOWrapper(file, encoding="utf-8"))
            first = next(rows, None)
            if not first:
                raise ValueError("CSV de aggTrades vazio")
            if first[0].isdigit():
                yield from chain([first], rows)
            elif first[:7] == [
                "agg_trade_id",
                "price",
                "quantity",
                "first_trade_id",
                "last_trade_id",
                "transact_time",
                "is_buyer_maker",
            ]:
                yield from rows
            else:
                raise ValueError("Colunas inesperadas para aggTrades da Binance Futures")


def percentile(values, fraction):
    ordered = sorted(values)
    return ordered[ceil(len(ordered) * fraction) - 1]


def archive_cases(path, window_ms, window_count):
    counts = Counter(int(row[5]) // window_ms for row in archive_rows(path))
    if not counts:
        raise ValueError("CSV de aggTrades sem trades")
    blocks = [
        (sum(counts[minute] for minute in range(start, start + window_count)), start)
        for start in range(min(counts), max(counts) - window_count + 2, window_count)
        if all(counts[minute] >= 3 for minute in range(start, start + window_count))
    ]
    if len(blocks) < 2:
        raise ValueError("O arquivo precisa conter pelo menos dois blocos completos")
    ranked = sorted(blocks)
    _, normal = percentile(ranked, 0.50)
    _, peak = percentile(ranked, 0.95)
    cases = {"típico": [], "pico": []}
    selected = {
        minute: case
        for case, first in (("típico", normal), ("pico", peak))
        for minute in range(first, first + window_count)
    }
    for row in archive_rows(path):
        timestamp = int(row[5])
        case = selected.get(timestamp // window_ms)
        if case is not None:
            trade = {
                "e": "aggTrade",
                "a": int(row[0]),
                "p": row[1],
                "q": row[2],
                "T": timestamp,
                "m": row[6].lower() == "true",
            }
            cases[case].append((timestamp, json.dumps(trade)))
    return cases


# Campos medidos pelo relógio da execução, presentes também dentro de raw_event.
TIMING_FIELDS = {
    ("data_quality", "processing_time_ms"),
    ("observability", "processing_times_ms"),
    ("observability", "circuit_breaker", "time_in_state_ms"),
    ("price_targets", "timestamp"),
    ("health_stats", "cache_age_seconds"),
    ("health_stats", "stale_age_seconds"),
}


def event_content(value, path=()):
    if isinstance(value, dict):
        return {
            key: event_content(item, (*path, key))
            for key, item in value.items()
            if path[-2:] + (key,) not in TIMING_FIELDS and path[-1:] + (key,) not in TIMING_FIELDS
        }
    if isinstance(value, (list, tuple)):
        return [event_content(item, path) for item in value]
    return value


def compare_case(messages, window_ms, backends, runs):
    totals = {name: [] for name, _ in backends}
    latencies = {name: defaultdict(list) for name, _ in backends}
    for trial in range(runs):
        captures = {}
        ordered = backends if trial % 2 == 0 else reversed(backends)
        for name, kernel in ordered:
            events = []
            elapsed, _ = replay(
                messages, window_ms, kernel, latencies=latencies[name], events=events
            )
            totals[name].append(elapsed["total"] * 1_000)
            captures[name] = [event_content(event) for event in events]
        left, right = (captures[name] for name, _ in backends)
        for a, b in zip(left, right, strict=True):
            if a != b:
                different = [key for key in a if a[key] != b[key]]
                raise RuntimeError(f"Divergência no evento da janela {a['close_ms']}: {different}")

    print(
        f"{len(messages)} trades | {len(left)} janelas | {runs} repetições | "
        f"{sum(len(event['signals']) for event in left)} sinais por reprodução",
        flush=True,
    )
    print(f"Conteúdo de mercado idêntico em {len(left) * runs} pares de eventos", flush=True)
    for name, _ in backends:
        print(f"{name}: mediana do replay {median(totals[name]):.2f} ms")
        for stage in ("mapa", "trade", "fechamento"):
            values = latencies[name][stage]
            print(
                f"  {stage:12s} n={len(values):6d} "
                f"p50={median(values) * 1_000:.3f} ms "
                f"p95={percentile(values, 0.95) * 1_000:.3f} ms"
            )


def deny_network(*args, **kwargs):
    raise AssertionError("O benchmark usa dados locais")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--archive", type=Path, help="ZIP local de aggTrades BTCUSDT Futures")
    parser.add_argument("--windows", type=int, default=8, help="Janelas por bloco do arquivo")
    args = parser.parse_args()
    if args.runs < 1 or args.windows < 1:
        parser.error("--runs e --windows devem ser positivos")

    from robo_sistema_binance_native import liquidity_heatmap_groups

    with (
        patch.dict(os.environ, {"LOAD_DOTENV": "0", "BOT_TEST_MODE": "1", "FORENSIC_CAPTURE": "0"}),
        patch.object(socket, "getaddrinfo", deny_network),
        patch.object(socket, "create_connection", deny_network),
    ):
        from config import WINDOW_SIZE_MINUTES
        from market_analysis.liquidity_heatmap import _rust_heatmap_groups

        logging.disable(logging.CRITICAL)
        window_ms = WINDOW_SIZE_MINUTES * 60_000
        warmup = make_messages("gw1_balanced.json", window_ms)
        if args.archive:
            if _rust_heatmap_groups is liquidity_heatmap_groups:
                parser.error("--archive requer a extensão Rust com suporte a buffers")
            backends = (
                ("Rust listas", liquidity_heatmap_groups),
                ("Rust buffers", _rust_heatmap_groups),
            )
            cases = archive_cases(args.archive, window_ms, args.windows)
        else:
            backends = (("Python", None), ("Rust", _rust_heatmap_groups))
            cases = {"sintético": make_messages("gw5_high_activity.json", window_ms)}

        for _, kernel in backends:
            replay(warmup, window_ms, kernel)
        for case, messages in cases.items():
            first = datetime.fromtimestamp(messages[0][0] / 1000, timezone.utc)
            print(f"{case} ({first.isoformat(timespec='seconds')})", flush=True)
            compare_case(messages, window_ms, backends, args.runs)


if __name__ == "__main__":
    main()
