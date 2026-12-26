"""Testes unitários offline focados para instrumentação por fence real do gate same_loop_integrity."""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any, Dict, List
from unittest.mock import MagicMock, patch

import pytest

from scripts.diagnostics.engineering_wrapper import (
    SameLoopObserver,
    evaluate_same_loop_gate,
    evaluate_same_loop_gate_details,
    install_hooks,
)
from trading.trade_buffer import AsyncTradeBuffer, BufferCutoffFence


def _valid_pass_summary(**overrides: Any) -> Dict[str, Any]:
    base: Dict[str, Any] = {
        "hooks_installed": True,
        "accepted": 100,
        "processed": 100,
        "duplicates": 0,
        "drops": 0,
        "processor_errors": 0,
        "remaining_buffer_at_end": 0,
        "remaining_in_flight_at_end": 0,
        "mass_balance_ok": True,
        "fences_opened": 3,
        "fences_released": 3,
        "remaining_fences": 0,
        "active_fences_at_end": 0,
        "unassociated_fences_count": 0,
        "untracked_fence_releases": 0,
        "invalid_seq_inspections": 0,
        "fences_without_sync_check": 0,
        "unmatched_sync_checks": 0,
        "pre_cutoff_in_flight_max": 0,
        "pre_cutoff_queued_max": 0,
        "pre_cutoff_pending_max": 0,
        "pre_cutoff_pending_fences_count": 0,
        "pre_cutoff_shutdown_drops_total": 0,
        "post_cutoff_in_flight_max": 12,
        "post_cutoff_queued_max": 49,
        "post_cutoff_pending_max": 61,
        "in_flight_total_at_release_max": 12,
        "in_flight_max": 0,
        "window_snapshots_observed": 3,
        "in_flight_post_window_snapshot_max": 338,
        "checkpoints_count": 3,
        "sync_checks_observed": 3,
        "sync_incomplete": 0,
        "drain_checks_observed": 1,
        "queue_block_timeouts_total": 0,
        "drain_timeout": 0,
    }
    base.update(overrides)
    return base


def _recent_aligned_base_ms(windows_back: int = 12) -> int:
    now_aligned = (int(time.time() * 1000) // 60_000) * 60_000
    return now_aligned - windows_back * 60_000


def _agg_json(agg_id: int, ts_ms: int, qty: float = 0.5, price: float = 50000.0) -> str:
    return json.dumps(
        {
            "e": "aggTrade",
            "E": ts_ms,
            "s": "BTCUSDT",
            "a": agg_id,
            "p": f"{price:.2f}",
            "q": f"{qty:.4f}",
            "f": agg_id,
            "l": agg_id,
            "T": ts_ms,
            "m": False,
        }
    )


class _HermeticBotContext:
    """Contexto hermético offline (zero rede) para testar EnhancedMarketBot + SameLoopObserver."""

    def __init__(self, *, batch_size: int = 25, interval_ms: int = 2) -> None:
        self.batch_size = batch_size
        self.interval_ms = interval_ms
        self.bot: Any = None
        self.envelopes: List[Any] = []
        self._patches: List[Any] = []

    async def __aenter__(self) -> "_HermeticBotContext":
        import config
        from market_orchestrator.market_orchestrator import EnhancedMarketBot

        targets = [
            "market_orchestrator.market_orchestrator.RobustConnectionManager",
            "market_orchestrator.market_orchestrator.ContextCollector",
            "market_orchestrator.market_orchestrator.EventSaver",
            "market_orchestrator.market_orchestrator.OrderBookAnalyzer",
            "market_orchestrator.market_orchestrator.OnchainUpdater",
            "market_orchestrator.market_orchestrator.CrossAssetUpdater",
            "market_orchestrator.market_orchestrator.FeatureStore",
            "market_orchestrator.market_orchestrator.HealthMonitor",
        ]
        self._patches = [patch(t) for t in targets]
        self._patches.append(
            patch.object(EnhancedMarketBot, "_initialize_ai_async", return_value=None)
        )
        self._patches.append(
            patch.dict("os.environ", {"PAPER_SHADOW_ENABLED": "0"}, clear=False)
        )
        self._patches.append(patch.object(config, "WARMUP_INITIAL_WINDOWS", 0, create=True))
        self._patches.append(patch.object(config, "WARMUP_WINDOWS", 0, create=True))
        for p in self._patches:
            p.start()

        bot = EnhancedMarketBot(
            stream_url="wss://test.stream/ws",
            symbol="BTCUSDT",
            window_size_minutes=1,
            vol_factor_exh=2.0,
            history_size=10,
            delta_std_dev_factor=2.0,
            context_sma_period=10,
            liquidity_flow_alert_percentage=0.1,
            wall_std_dev_factor=2.0,
        )
        bot.warmup_windows_required = 0
        bot.continuity_tracker.warmup_initial_required = 0
        bot.continuity_tracker.warmup_reconnect_required = 0
        bot.continuity_tracker._warmup_remaining = 0
        bot.trades_buffer = AsyncTradeBuffer(
            max_size=2000,
            processing_batch_size=self.batch_size,
            processing_interval_ms=self.interval_ms,
            drain_timeout_ms=2000.0,
        )
        bot.continuity_tracker.critical_flow_windows = ("1m",)

        envelopes = self.envelopes
        wp_mock = MagicMock()
        wp_mock.submit_window.side_effect = lambda _b, env, blocking=False, timeout=None: (
            envelopes.append(env) or True
        )
        wp_mock.queue_block_timeouts_total = 0
        wp_mock._queue.qsize.return_value = 0

        async def _noop_stop() -> None:
            return None

        wp_mock.stop = _noop_stop
        bot.window_processor = wp_mock
        bot.connection_manager.disconnect = _noop_stop

        await bot.trades_buffer.start()
        bot.on_open(None)
        self.bot = bot
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        try:
            if self.bot is not None and not self.bot._is_shutdown:
                await self.bot.shutdown()
        finally:
            for p in reversed(self._patches):
                try:
                    p.stop()
                except Exception:
                    pass


@pytest.fixture
def hooked_observer():
    observer = SameLoopObserver()
    uninstall = install_hooks(observer)
    try:
        yield observer
    finally:
        uninstall()


@pytest.mark.asyncio
async def test_pre_cutoff_inflight_at_fence_release_fails_even_if_global_mass_balances_at_end(
    hooked_observer: SameLoopObserver,
):
    """Pendência real seq <= cutoff_seq em voo na liberação da fence reprova o gate (FAIL)."""
    buf = AsyncTradeBuffer(max_size=500, processing_batch_size=10, processing_interval_ms=2)
    entered = asyncio.Event()
    release_trade = asyncio.Event()

    async def slow_processor(trade: Dict[str, Any]) -> None:
        if trade["id"] == 1:
            entered.set()
            await release_trade.wait()

    await buf.start()
    try:
        assert buf.add_trade_sync({"id": 1}, slow_processor) is True
        assert buf.add_trade_sync({"id": 2}, slow_processor) is True
        await asyncio.wait_for(entered.wait(), timeout=1.0)

        fence = buf.open_cutoff_fence()
        assert fence.cutoff_seq == 2
        hooked_observer.associate_fence_close_ms(fence, close_ms=60_000, buffer=buf)
        # Mesmo se o chamador alegasse coherent=True, a liberação com seq <= cutoff em voo deve reprovar.
        hooked_observer.observe_flow_checkpoint(
            close_ms=60_000,
            coherent=True,
            checkpoint={"checkpoint_version": 1},
        )

        # Trade pós-cutoff (seq=3 > 2) chega antes da liberação
        assert buf.add_trade_sync({"id": 3}, lambda _t: None) is True

        # Libera prematuramente com seq=1..2 ainda em voo!
        buf.release_cutoff_fence(fence)

        # Depois libera o trade retido para que o balanço final feche 3/3 sem drops
        release_trade.set()
        assert await buf.wait_for_processed_async(timeout_ms=1000.0) is True
    finally:
        release_trade.set()
        await buf.stop()

    summary = hooked_observer.build_summary()
    assert summary["accepted"] == 3
    assert summary["processed"] == 3
    assert summary["mass_balance_ok"] is True
    assert summary["pre_cutoff_in_flight_max"] >= 1
    assert summary["pre_cutoff_pending_max"] >= 1
    assert summary["post_cutoff_queued_max"] == 1
    assert summary["gate_status"] == "FAIL"
    assert "pre_cutoff_in_flight_nonzero" in summary["gate_reasons"]
    cp = hooked_observer.checkpoints[0]
    assert cp["fence_id"] == fence.fence_id
    assert cp["cutoff_seq"] == 2
    assert cp["close_ms"] == 60_000
    assert 1 in cp["pre_cutoff_seqs_sample"]


@pytest.mark.asyncio
async def test_pre_cutoff_queued_at_fence_release_fails(hooked_observer: SameLoopObserver):
    """Item seq <= cutoff_seq ainda na fila (_buffer) na liberação da fence reprova (FAIL)."""
    buf = AsyncTradeBuffer(max_size=500, processing_batch_size=1, processing_interval_ms=2)
    entered = asyncio.Event()
    release_first = asyncio.Event()

    async def gated_proc(trade: Dict[str, Any]) -> None:
        if trade["id"] == 1:
            entered.set()
            await release_first.wait()

    await buf.start()
    try:
        assert buf.add_trade_sync({"id": 1}, gated_proc) is True
        await asyncio.wait_for(entered.wait(), timeout=1.0)
        # seq=2 fica na fila enquanto seq=1 segura o worker (batch_size=1)
        assert buf.add_trade_sync({"id": 2}, gated_proc) is True

        fence = buf.open_cutoff_fence()
        assert fence.cutoff_seq == 2
        hooked_observer.associate_fence_close_ms(fence, close_ms=120_000, buffer=buf)
        hooked_observer.observe_flow_checkpoint(
            close_ms=120_000,
            coherent=True,
            checkpoint={"checkpoint_version": 1},
        )

        buf.release_cutoff_fence(fence)
        release_first.set()
        assert await buf.wait_for_processed_async(timeout_ms=1000.0) is True
    finally:
        release_first.set()
        await buf.stop()

    summary = hooked_observer.build_summary()
    assert summary["pre_cutoff_queued_max"] == 1
    assert summary["gate_status"] == "FAIL"
    assert "pre_cutoff_queued_nonzero" in summary["gate_reasons"]


@pytest.mark.asyncio
async def test_post_cutoff_trades_queued_and_inflight_during_window_snapshot_pass(
    hooked_observer: SameLoopObserver,
):
    """Reproduz o cenário idx=42: trades pós-cutoff na fila na liberação e em voo durante
    process_window_snapshot NÃO causam falso FAIL e process_window_snapshot não conta como fence."""
    import market_orchestrator.windows.window_processor as wp_mod

    base_ms = _recent_aligned_base_ms(12)
    async with _HermeticBotContext(batch_size=25, interval_ms=2) as ctx:
        bot = ctx.bot
        orig_pt = bot.flow_analyzer.process_trade

        hold_post_cutoff = asyncio.Event()
        post_cutoff_in_flight = asyncio.Event()

        async def selective_hold_pt(trade: Dict[str, Any]) -> None:
            orig_pt(trade)
            # Retém apenas um trade da SEGUNDA janela (seq > cutoff da primeira janela)
            if int(trade["a"]) == 27:
                post_cutoff_in_flight.set()
                await hold_post_cutoff.wait()

        bot.flow_analyzer.process_trade = selective_hold_pt

        # 25 trades na janela 1 [base_ms, base_ms + 60_000)
        for i in range(25):
            ts = base_ms + int(i * (59_800 / 24))
            bot.on_message(None, _agg_json(i + 1, ts))

        # Trade 26 cruza a fronteira -> abre fence real (cutoff_seq=25), drena 1..25,
        # mantém trade 26 (seq=26 > 25) atrás da fence até sua liberação.
        bot.on_message(None, _agg_json(26, base_ms + 60_010))
        assert await bot.wait_for_pending_window_closes(timeout_s=3.0) is True
        assert len(ctx.envelopes) == 1

        # Agora envia trades pós-cutoff (27..35) que entram em voo DEPOIS da liberação da fence 1,
        # exatamente enquanto process_window_snapshot da janela 1 é executado!
        for aid in range(27, 36):
            bot.on_message(None, _agg_json(aid, base_ms + 60_010 + (aid - 26) * 2000))

        await asyncio.wait_for(post_cutoff_in_flight.wait(), timeout=2.0)
        assert bot.trades_buffer._in_flight_count > 0

        # Simula a chamada do worker de WindowProcessor.process_window_snapshot com trades pós-cutoff em voo
        with patch.object(wp_mod, "fetch_orderbook_with_retry", return_value={}):
            # Mesmo se process_window_snapshot rodar várias vezes enquanto há trades pós-cutoff em voo,
            # observe_window_snapshot_complete registra telemetria separada sem abrir/fechar fence!
            hooked_observer.observe_window_snapshot_complete(
                bot=bot, close_ms=base_ms + 60_000
            )
            hooked_observer.observe_window_snapshot_complete(
                bot=bot, close_ms=base_ms + 60_000
            )

        assert hooked_observer.in_flight_post_window_snapshot_max > 0
        # Apenas 1 fence real foi aberta e liberada até aqui (a da janela 1), apesar de 2 snapshots observados
        assert hooked_observer.fences_opened == 1
        assert hooked_observer.fences_released == 1

        hold_post_cutoff.set()
        assert await bot.trades_buffer.wait_for_processed_async(timeout_ms=2000.0) is True

    # __aexit__ executou bot.shutdown(), fechando a parcial final com a 2ª fence real e parando o buffer
    summary = hooked_observer.build_summary()
    assert summary["fences_opened"] == 2
    assert summary["fences_released"] == 2
    assert summary["remaining_fences"] == 0
    assert summary["active_fences_at_end"] == 0
    assert summary["pre_cutoff_in_flight_max"] == 0
    assert summary["pre_cutoff_queued_max"] == 0
    assert summary["pre_cutoff_pending_max"] == 0
    assert summary["post_cutoff_queued_max"] >= 1
    assert summary["in_flight_post_window_snapshot_max"] >= 1
    assert summary["unassociated_fences_count"] == 0
    assert summary["mass_balance_ok"] is True
    assert summary["gate_status"] == "PASS"
    assert summary["gate_reasons"] == []


@pytest.mark.asyncio
async def test_multiple_overlapping_real_fences_counted_and_associated_correctly(
    hooked_observer: SameLoopObserver,
):
    """Múltiplas fences reais simultâneas associam cutoff_seq <-> close_ms sem colisão."""
    base_ms = _recent_aligned_base_ms(12)
    async with _HermeticBotContext(batch_size=10, interval_ms=2) as ctx:
        bot = ctx.bot
        orig_pt = bot.flow_analyzer.process_trade
        entered_first = asyncio.Event()
        release_first = asyncio.Event()

        async def hold_trade_1(trade: Dict[str, Any]) -> None:
            orig_pt(trade)
            if int(trade["a"]) == 1:
                entered_first.set()
                await release_first.wait()

        bot.flow_analyzer.process_trade = hold_trade_1

        # Janela 1: 20 trades (seq 1..20), worker retido no trade 1
        for i in range(20):
            bot.on_message(None, _agg_json(i + 1, base_ms + i * 2500))
        await asyncio.wait_for(entered_first.wait(), timeout=2.0)

        # Cruza fronteira 1 (base_ms + 60_000): abre fence 1 (cutoff_seq=20)
        bot.on_message(None, _agg_json(21, base_ms + 60_010))
        for i in range(1, 20):
            bot.on_message(None, _agg_json(21 + i, base_ms + 60_010 + i * 2500))

        # Cruza fronteira 2 (base_ms + 120_000) ENQUANTO fence 1 ainda está aberta: abre fence 2 (cutoff_seq=40)
        bot.on_message(None, _agg_json(41, base_ms + 120_010))
        assert hooked_observer.fences_opened == 2
        assert hooked_observer.fences_released == 0

        # Libera worker -> drena fence 1, depois fence 2
        release_first.set()
        assert await bot.wait_for_pending_window_closes(timeout_s=3.0) is True
        assert await bot.trades_buffer.wait_for_processed_async(timeout_ms=2000.0) is True

    # No shutdown, trade 41 gera a 3ª fence real (parcial de shutdown em base_ms + 180_000)
    summary = hooked_observer.build_summary()
    assert summary["fences_opened"] == 3
    assert summary["fences_released"] == 3
    assert summary["remaining_fences"] == 0
    assert summary["checkpoints_count"] == 3
    assert [cp["cutoff_seq"] for cp in hooked_observer.checkpoints] == [20, 40, 41]
    assert [cp["close_ms"] for cp in hooked_observer.checkpoints] == [
        base_ms + 60_000,
        base_ms + 120_000,
        base_ms + 180_000,
    ]
    assert all(cp["close_ms_associated"] is True for cp in hooked_observer.checkpoints)
    assert all(cp["pending_pre_cutoff"] == 0 for cp in hooked_observer.checkpoints)
    # Na liberação da fence 1 (cutoff=20), os trades 21..41 (21 trades) estavam retidos como pós-cutoff
    assert hooked_observer.checkpoints[0]["queued_post_cutoff"] == 21
    assert hooked_observer.checkpoints[1]["queued_post_cutoff"] == 1
    assert summary["gate_status"] == "PASS"


@pytest.mark.asyncio
async def test_unreleased_fence_fails_even_after_buffer_stop(hooked_observer: SameLoopObserver):
    """Fence real aberta e nunca liberada por release_cutoff_fence reprova o gate (FAIL)."""
    buf = AsyncTradeBuffer(max_size=100, processing_batch_size=10, processing_interval_ms=2)
    await buf.start()
    assert buf.add_trade_sync({"id": 1}, lambda _t: None) is True
    assert await buf.wait_for_processed_async(timeout_ms=1000.0) is True

    fence = buf.open_cutoff_fence()
    hooked_observer.associate_fence_close_ms(fence, close_ms=60_000, buffer=buf)
    hooked_observer.observe_flow_checkpoint(
        close_ms=60_000,
        coherent=True,
        checkpoint={"checkpoint_version": 1},
    )
    # Intencionalmente NÃO chama buf.release_cutoff_fence(fence)
    await buf.stop()

    summary = hooked_observer.build_summary()
    assert summary["fences_opened"] == 1
    assert summary["fences_released"] == 0
    assert summary["remaining_fences"] == 1
    assert summary["gate_status"] == "FAIL"
    assert "remaining_fences_nonzero" in summary["gate_reasons"]


@pytest.mark.asyncio
async def test_unassociated_or_conflicting_close_ms_and_untracked_fence_are_not_instrumented(
    hooked_observer: SameLoopObserver,
):
    """Fence sem close_ms, com conflito de close_ms ou liberada sem abertura rastreada -> NOT_INSTRUMENTED."""
    buf = AsyncTradeBuffer(max_size=100, processing_batch_size=10, processing_interval_ms=2)
    await buf.start()
    assert buf.add_trade_sync({"id": 1}, lambda _t: None) is True
    assert await buf.wait_for_processed_async(timeout_ms=1000.0) is True

    # 1) Fence liberada sem close_ms associado
    fence_no_cms = buf.open_cutoff_fence()
    buf.release_cutoff_fence(fence_no_cms)
    await buf.stop()

    summary1 = hooked_observer.build_summary()
    assert summary1["unassociated_fences_count"] == 1
    assert summary1["gate_status"] == "NOT_INSTRUMENTED"
    assert "unassociated_or_ambiguous_fence_close_ms" in summary1["gate_reasons"]

    # 2) Conflito de close_ms na mesma fence
    obs2 = SameLoopObserver()
    buf2 = AsyncTradeBuffer(max_size=100, processing_batch_size=10, processing_interval_ms=2)
    f2 = BufferCutoffFence(fence_id=1, cutoff_seq=0)
    obs2.hooks_installed = True
    obs2.observe_fence_open(tb=buf2, fence=f2, tentative_close_ms=60_000)
    obs2.associate_fence_close_ms(f2, close_ms=120_000, buffer=buf2, tentative=False)
    f2.released = True
    obs2.record_fence_release(
        tb=buf2,
        fence=f2,
        pre_release_snap={
            "seq_inspection_valid": True,
            "in_flight_pre_cutoff": 0,
            "in_flight_post_cutoff": 0,
            "queued_pre_cutoff": 0,
            "queued_post_cutoff": 0,
            "shutdown_drops_since_open": 0,
        },
        released_confirmed=True,
        buf_stats=buf2.get_stats(),
    )
    obs2.observe_buffer_drain(before_stats=buf2.get_stats(), after_stats=buf2.get_stats())
    s2 = obs2.build_summary()
    assert s2["unassociated_fences_count"] == 1
    assert s2["gate_status"] == "NOT_INSTRUMENTED"

    # 3) Fence liberada sem ter sido vista em open_cutoff_fence
    obs3 = SameLoopObserver()
    obs3.hooks_installed = True
    f_untracked = BufferCutoffFence(fence_id=99, cutoff_seq=0, released=True)
    obs3.record_fence_release(
        tb=buf2,
        fence=f_untracked,
        pre_release_snap={
            "seq_inspection_valid": True,
            "in_flight_pre_cutoff": 0,
            "in_flight_post_cutoff": 0,
            "queued_pre_cutoff": 0,
            "queued_post_cutoff": 0,
            "shutdown_drops_since_open": 0,
        },
        released_confirmed=True,
        buf_stats=buf2.get_stats(),
    )
    obs3.observe_buffer_drain(before_stats=buf2.get_stats(), after_stats=buf2.get_stats())
    s3 = obs3.build_summary()
    assert s3["untracked_fence_releases"] == 1
    assert s3["gate_status"] == "NOT_INSTRUMENTED"


def test_evaluate_same_loop_gate_baseline_pass_and_explicit_failures():
    """Valida PASS nominal (com pós-cutoff > 0) e FAIL para cada condição de falha."""
    assert evaluate_same_loop_gate(_valid_pass_summary()) == "PASS"

    for bad_overrides, expected_reason in (
        ({"pre_cutoff_in_flight_max": 1}, "pre_cutoff_in_flight_nonzero"),
        ({"pre_cutoff_queued_max": 2}, "pre_cutoff_queued_nonzero"),
        ({"pre_cutoff_pending_max": 1}, "pre_cutoff_pending_nonzero"),
        ({"pre_cutoff_shutdown_drops_total": 1}, "pre_cutoff_shutdown_drops_nonzero"),
        ({"remaining_fences": 1}, "remaining_fences_nonzero"),
        ({"fences_released": 2}, "fences_opened_released_mismatch"),
        ({"active_fences_at_end": 1}, "active_fences_at_end_nonzero"),
        ({"sync_incomplete": 1}, "sync_incomplete_nonzero"),
        ({"drain_timeout": 1}, "drain_timeout_nonzero"),
        ({"mass_balance_ok": False}, "mass_balance_failed"),
        ({"processed": 99}, "accepted_processed_mismatch"),
        ({"drops": 1}, "drops_nonzero"),
        ({"processor_errors": 1}, "processor_errors_nonzero"),
    ):
        status, reasons = evaluate_same_loop_gate_details(_valid_pass_summary(**bad_overrides))
        assert status == "FAIL", f"Esperado FAIL para {bad_overrides}, obteve {status} ({reasons})"
        assert expected_reason in reasons


@pytest.mark.parametrize(
    "missing_field",
    [
        "hooks_installed",
        "accepted",
        "processed",
        "drops",
        "processor_errors",
        "remaining_buffer_at_end",
        "remaining_in_flight_at_end",
        "mass_balance_ok",
        "fences_opened",
        "fences_released",
        "remaining_fences",
        "active_fences_at_end",
        "unassociated_fences_count",
        "untracked_fence_releases",
        "invalid_seq_inspections",
        "fences_without_sync_check",
        "unmatched_sync_checks",
        "pre_cutoff_in_flight_max",
        "pre_cutoff_queued_max",
        "pre_cutoff_pending_max",
        "pre_cutoff_pending_fences_count",
        "pre_cutoff_shutdown_drops_total",
        "post_cutoff_in_flight_max",
        "post_cutoff_queued_max",
        "post_cutoff_pending_max",
        "checkpoints_count",
        "sync_checks_observed",
        "sync_incomplete",
        "drain_checks_observed",
        "drain_timeout",
    ],
)
def test_missing_or_boolean_spoofed_fields_never_become_pass(missing_field: str):
    """Qualquer campo obrigatório ausente, None ou adulterado com bool nunca vira PASS."""
    s_missing = _valid_pass_summary()
    s_missing.pop(missing_field, None)
    assert evaluate_same_loop_gate(s_missing) == "NOT_INSTRUMENTED"

    s_none = _valid_pass_summary(**{missing_field: None})
    assert evaluate_same_loop_gate(s_none) == "NOT_INSTRUMENTED"

    if missing_field not in ("hooks_installed", "mass_balance_ok"):
        # Em Python isinstance(False, int) é True; _is_strict_int deve rejeitar bool!
        s_bool = _valid_pass_summary(**{missing_field: False})
        assert evaluate_same_loop_gate(s_bool) == "NOT_INSTRUMENTED"


def test_zero_fences_or_incomplete_associations_produce_not_instrumented():
    """Sessão sem fences observadas ou com sync não pareado retorna NOT_INSTRUMENTED."""
    assert (
        evaluate_same_loop_gate(
            _valid_pass_summary(fences_opened=0, fences_released=0, checkpoints_count=0)
        )
        == "NOT_INSTRUMENTED"
    )
    assert (
        evaluate_same_loop_gate(_valid_pass_summary(fences_without_sync_check=1))
        == "NOT_INSTRUMENTED"
    )
    assert (
        evaluate_same_loop_gate(_valid_pass_summary(unmatched_sync_checks=1))
        == "NOT_INSTRUMENTED"
    )
    assert (
        evaluate_same_loop_gate(_valid_pass_summary(invalid_seq_inspections=1))
        == "NOT_INSTRUMENTED"
    )
    assert evaluate_same_loop_gate(None) == "NOT_INSTRUMENTED"  # type: ignore[arg-type]
