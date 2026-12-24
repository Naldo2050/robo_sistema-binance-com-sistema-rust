"""Testes unitários do gate de paper trading, posições abertas e ordens pendentes (Fase 4: T13, T14, T15)."""

from __future__ import annotations

from typing import Any, Dict, List

from common.continuity_quality import (
    REASON_PARTIAL_RECONNECT,
    REASON_SHUTDOWN_PARTIAL,
    REASON_STREAM_GAP,
    REASON_WARMUP_INICIAL,
    STATUS_FULL,
    STATUS_PARTIAL,
    STATUS_WARMUP,
    stamp_window_quality,
)
from paper_trading.config import parse_shadow_config
from paper_trading.contracts import PaperOrder
from paper_trading.execution_sink import ExecutionSink, SubmitStatus, TradeStatus
from paper_trading.executor import ExecutorConfig, PaperExecutor
from paper_trading.ledger import PaperLedger
from paper_trading.positions import PositionConfig, PositionManager
from paper_trading.shadow_runtime import ShadowPaperRuntime


def _make_runtime(clock_fn, ledger=None) -> ShadowPaperRuntime:
    res = parse_shadow_config(
        {
            "PAPER_SHADOW_ENABLED": "1",
            "PAPER_COHORT_ID": "OBS_RECONNECT_20261212",
            "PAPER_MODE": "FOLLOW_SIGNAL",
            "PAPER_SYMBOL": "BTCUSDT",
            "PAPER_TIMEFRAME": "1m",
            "PAPER_NOTIONAL_USDT": "1000.0",
            "PAPER_HORIZON_S": "120",
            "PAPER_ORDER_TTL_MS": "5000",
            "PAPER_MAKER_FEE_BPS": "2.0",
            "PAPER_TAKER_FEE_BPS": "5.0",
            "PAPER_ENTRY_SLIPPAGE_BPS": "1.0",
            "PAPER_EXIT_SLIPPAGE_BPS": "1.0",
            "PAPER_COST_SOURCE": "test_continuity",
            "PAPER_COST_EFFECTIVE_AT": "2026-12-13T00:00:00Z",
            "PAPER_STRATEGY_VERSION": "c3_shadow_v1.0.0",
        }
    )
    assert res.is_valid and res.config is not None
    rt = ShadowPaperRuntime(config=res.config, ledger=ledger, clock_ms=clock_fn)
    rt.start()
    return rt


def _continuity_payload(
    *,
    close_ms: int,
    epoch: int = 1,
    seg_start_ms: int | None = None,
    status: str = STATUS_FULL,
    reasons: List[str] | None = None,
    warmup: Dict[str, Any] | None = None,
    partial: Dict[str, Any] | None = None,
    gap: Dict[str, Any] | None = None,
) -> Dict[str, Any]:
    s_start = seg_start_ms if seg_start_ms is not None else (close_ms - 60_000)
    seg = f"BTCUSDT:fut_agg:e{epoch:06d}:{s_start}"
    uid = f"{seg}:w{close_ms}"
    return stamp_window_quality(
        connection_epoch=epoch,
        segment_id=seg,
        window_uid=uid,
        window_start_ms=close_ms - 60_000,
        window_end_ms=close_ms,
        closed_at_ms=close_ms if partial is None else (close_ms - 10_000),
        status=status,
        quality_known=True,
        quality_reasons=reasons or [],
        warmup=warmup,
        partial=partial,
        gap=gap,
        no_gap=gap is None,
        flow_checkpoint={
            "checkpoint_version": 1,
            "checkpoint_source": "close",
            "checkpoint_ms": close_ms,
            "connection_epoch": epoch,
            "segment_id": seg,
            "cvd_total": 10.0,
            "cvd_since_segment_start": 10.0,
            "cvd_total_crosses_gap": gap is not None,
            "cvd_segment_crosses_gap": gap is not None,
            "cvd_reset_in_segment": False,
            "flow_window_integrity": {
                "1m": {"status": "FULL"},
                "5m": {"status": "FULL"},
                "15m": {"status": "FULL"},
            },
        },
    ).to_dict()


class TestT13IneligibleSignalNeverSubmitsPaperOrder:
    """T13 — Sinal direcional inelegível nunca gera ordem paper (gate de qualidade, não de relógio)."""

    def test_directional_short_blocked_on_warmup_partial_gap_shutdown_and_missing_continuity(
        self, tmp_path
    ) -> None:
        clock = {"now": 1797172680000}
        ledger = PaperLedger(str(tmp_path / "t13.db"))
        try:
            rt = _make_runtime(lambda: clock["now"], ledger=ledger)

            def _short_sig(cont: Any, ts_ms: int) -> Dict[str, Any]:
                clock["now"] = ts_ms
                ev: Dict[str, Any] = {
                    "tipo_evento": "Absorção",
                    "resultado_da_batalha": "Absorção de Compra",  # SHORT direcional!
                    "symbol": "BTCUSDT",
                    "epoch_ms": ts_ms,
                    "preco_fechamento": 47898.0,
                }
                if cont is not None:
                    ev["continuity"] = cont
                return ev

            # 1) Warmup inicial
            r_warm = rt.on_signal(
                _short_sig(
                    _continuity_payload(
                        close_ms=1797172560000,
                        status=STATUS_WARMUP,
                        reasons=[REASON_WARMUP_INICIAL],
                        warmup={"kind": "INITIAL", "index": 3, "required": 3},
                    ),
                    1797172560000,
                )
            )
            assert r_warm.status == "SKIPPED"
            assert "SKIPPED_WARMUP" in (r_warm.skip_reason or "")

            # 2) Parcial com STREAM_GAP
            r_gap = rt.on_signal(
                _short_sig(
                    _continuity_payload(
                        close_ms=1797172680000,
                        status=STATUS_PARTIAL,
                        reasons=[REASON_PARTIAL_RECONNECT, REASON_STREAM_GAP],
                        partial={"kinds": ["RECONNECT", "STREAM_GAP"]},
                        gap={"incident_id": "gap:BTCUSDT:fut_agg:3623903562:3623903572", "agg_id_gap_count": 11},
                    ),
                    1797172680000,
                )
            )
            assert r_gap.status == "SKIPPED"
            assert "SKIPPED_CONTAMINATED" in (r_gap.skip_reason or "")

            # 3) Parcial de shutdown (sem violação causal: clock_ms == epoch_ms!)
            r_shut = rt.on_signal(
                _short_sig(
                    _continuity_payload(
                        close_ms=1797173100000,
                        status=STATUS_PARTIAL,
                        reasons=[REASON_SHUTDOWN_PARTIAL],
                        partial={"kinds": ["SHUTDOWN"]},
                    ),
                    1797173100000,
                )
            )
            assert r_shut.status == "SKIPPED"
            assert "SKIPPED_CONTAMINATED" in (r_shut.skip_reason or "")

            # 4) Sem continuity -> SKIPPED_QUALITY_UNKNOWN
            r_missing = rt.on_signal(_short_sig(None, 1797173160000))
            assert r_missing.status == "SKIPPED"
            assert "SKIPPED_QUALITY_UNKNOWN" in (r_missing.skip_reason or "")

            assert len(rt.execution_sink.executor.pending_orders) == 0
            assert rt.get_counters()["orders_submitted"] == 0

            # 5) Sinal direcional elegível -> ORDER_SUBMITTED
            r_ok = rt.on_signal(
                _short_sig(
                    _continuity_payload(close_ms=1797173220000, status=STATUS_FULL),
                    1797173220000,
                )
            )
            assert r_ok.status == "ORDER_SUBMITTED"
            assert rt.get_counters()["orders_submitted"] == 1
            ledger.flush()
            obs_rows = ledger.get_signal_observations()
            statuses = [row["status"] for row in obs_rows]
            assert "SKIPPED_WARMUP" in statuses
            assert "SKIPPED_CONTAMINATED" in statuses
            assert "SKIPPED_QUALITY_UNKNOWN" in statuses
            assert "DECISION_CREATED" in statuses
        finally:
            ledger.close()


class TestT14OpenPositionAcrossGapBecomesDataGapContaminated:
    """T14 — Posição aberta atravessando lacuna fecha com DATA_GAP e CONTAMINATED."""

    def test_capture_b_window3_short_closes_at_first_post_gap_tick_as_data_gap(self) -> None:
        clock = {"now": 1797172620000}
        rt = _make_runtime(lambda: clock["now"])

        # Janela 3 FULL (close 1797172620000, época 1): abre SHORT
        sig_w3 = {
            "tipo_evento": "Absorção",
            "resultado_da_batalha": "Absorção de Compra",
            "symbol": "BTCUSDT",
            "epoch_ms": 1797172620000,
            "preco_fechamento": 47883.2,
            "continuity": _continuity_payload(
                close_ms=1797172620000,
                epoch=1,
                seg_start_ms=1797172409532,
                status=STATUS_FULL,
            ),
        }
        res_sig = rt.on_signal(sig_w3)
        assert res_sig.status == "ORDER_SUBMITTED"

        # Fill do SHORT em 1797172621158 (época 1, sem gap)
        clock["now"] = 1797172621158
        fill_res = rt.on_market_trade(
            {
                "p": 47883.2,
                "q": 0.5,
                "T": 1797172621158,
                "T_raw": 1797172621158,
                "m": False,
                "source": "fut_agg",
                "trade_id": 3623903358,
                "continuity_tick": {
                    "connection_epoch": 1,
                    "segment_id": "BTCUSDT:fut_agg:e000001:1797172409532",
                    "stream_gap": False,
                    "incident_ids": [],
                },
            }
        )
        assert fill_res.fills_count == 1
        assert len(rt.execution_sink.executor.position_manager.open_positions) == 1

        # Último tick antes da desconexão em 1797172649240
        clock["now"] = 1797172649240
        pre_gap_res = rt.on_market_trade(
            {
                "p": 47898.0,
                "q": 0.2,
                "T": 1797172649240,
                "T_raw": 1797172649240,
                "m": False,
                "source": "fut_agg",
                "trade_id": 3623903561,
                "continuity_tick": {
                    "connection_epoch": 1,
                    "segment_id": "BTCUSDT:fut_agg:e000001:1797172409532",
                    "stream_gap": False,
                    "incident_ids": [],
                },
            }
        )
        assert pre_gap_res.closed_trades_count == 0

        # Primeiro tick pós-gap em 1797172651548 (lacuna de 2.308 ms, 11 IDs agg, época 2)
        clock["now"] = 1797172651548
        inc_id = "gap:BTCUSDT:fut_agg:3623903562:3623903572"
        sink_res = rt.execution_sink.on_market_trade(
            {
                "p": 47905.0,
                "q": 0.4,
                "T": 1797172651548,
                "T_raw": 1797172651548,
                "m": False,
                "source": "fut_agg",
                "trade_id": 3623903573,
                "continuity_tick": {
                    "connection_epoch": 2,
                    "segment_id": "BTCUSDT:fut_agg:e000002:1797172651548",
                    "is_first_after_open": True,
                    "stream_gap": True,
                    "incident_ids": [inc_id],
                    "gap": {
                        "incident_id": inc_id,
                        "agg_id_gap_count": 11,
                        "trade_seq_gap_count": 51,
                        "duration_ms": 2308,
                    },
                },
            }
        )
        assert sink_res.status == TradeStatus.ACCEPTED
        assert sink_res.events is not None
        assert len(sink_res.events.closed_trades) == 1
        closed = sink_res.events.closed_trades[0]
        assert closed.exit_reason == "DATA_GAP"
        assert closed.data_gap is True
        assert closed.quality_cohort == "CONTAMINATED"
        assert "STREAM_GAP" in closed.contamination_class
        assert inc_id in closed.crossed_incident_ids
        assert closed.closed_ts_ms == 1797172651548
        assert closed.net_pnl_usdt is not None  # PnL observável preservado!

    def test_no_ticks_past_horizon_plus_grace_becomes_unknown_data_gap_contaminated(self) -> None:
        pm = PositionManager(config=PositionConfig(horizon_grace_ms=5_000))
        from tests.unit.paper_trading.test_position_exits import create_sample_position

        pos = create_sample_position(side="SHORT", horizon_s=120)
        pm.add_position(pos)
        expired = pm.check_expired_positions(current_ts_ms=1_000 + 125_001)
        assert len(expired) == 1
        assert expired[0].exit_reason == "UNKNOWN_DATA_GAP"
        assert expired[0].data_gap is True
        assert expired[0].quality_cohort == "CONTAMINATED"


class TestT15PendingOrderAcrossGapIsRejected:
    """T15 — Ordem pendente atravessando lacuna ou reconexão é rejeitada com DATA_GAP."""

    def test_pending_order_rejected_with_data_gap_without_fill_or_position(self) -> None:
        executor = PaperExecutor(config=ExecutorConfig(order_ttl_ms=10_000))
        sink = ExecutionSink(symbol="BTCUSDT", executor=executor)

        order = PaperOrder(
            order_id="ord_pre_gap",
            decision_id="dec_pre_gap",
            cohort_id="OBS_RECONNECT_20261212",
            decision_provider="signal_follow",
            symbol="BTCUSDT",
            side="LONG",
            reference_price=47883.2,
            notional_usdt=1000.0,
            signal_timestamp=1797172649000,
            decision_timestamp=1797172649100,
            available_at=1797172650000,  # disponível depois do início do gap
            expires_at=1797172659100,
            horizon_s=120,
            connection_epoch=1,
            segment_id="BTCUSDT:fut_agg:e000001:1797172409532",
            decision_eligible=True,
        )
        sub = sink.submit_order(order)
        assert sub.status == SubmitStatus.ACCEPTED
        assert len(executor.pending_orders) == 1

        # Primeiro tick pós-gap (T >= available_at, mas com stream_gap=True!)
        inc_id = "gap:BTCUSDT:fut_agg:3623903562:3623903572"
        res = sink.on_market_trade(
            {
                "p": 47905.0,
                "q": 0.4,
                "T": 1797172651548,
                "T_raw": 1797172651548,
                "m": False,
                "source": "fut_agg",
                "trade_id": 3623903573,
                "continuity_tick": {
                    "connection_epoch": 2,
                    "segment_id": "BTCUSDT:fut_agg:e000002:1797172651548",
                    "stream_gap": True,
                    "gap": {"incident_id": inc_id},
                    "incident_ids": [],  # testa também fallback seguro de gap.incident_id string!
                },
            }
        )
        assert res.status == TradeStatus.ACCEPTED
        assert res.events is not None
        assert res.events.fills == []
        assert res.events.opened_positions == []
        assert len(res.events.rejections) == 1
        rej = res.events.rejections[0]
        assert rej.reason == "DATA_GAP"
        assert inc_id in rej.details
        assert len(executor.pending_orders) == 0
        assert len(executor.position_manager.open_positions) == 0
