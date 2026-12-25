"""Testes unitários de migração SQLite, quarentena e separação de coortes no ledger/scorecard (Fase 5: T16)."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from paper_trading.contracts import ClosedTrade
from paper_trading.ledger import PaperLedger
from paper_trading.scorecard import group_by, scorecard, scorecard_by_quality_cohort


def _make_trade(
    *,
    trade_id: str,
    side: str,
    net_pnl_bps: float,
    net_pnl_usdt: float,
    trade_win: bool,
    exit_reason: str = "HORIZON_EXPIRY",
    data_gap: bool = False,
    quality_cohort: str = "CLEAN",
    contamination_class: tuple[str, ...] = (),
    crossed_incident_ids: tuple[str, ...] = (),
    entry_window_uid: str = "BTCUSDT:fut_agg:e000002:1797172651548:w1797172860000",
) -> ClosedTrade:
    return ClosedTrade(
        trade_id=trade_id,
        decision_id=f"dec_{trade_id}",
        cohort_id="OBS_RECONNECT_20261212",
        decision_provider="signal_follow",
        symbol="BTCUSDT",
        side=side,  # type: ignore[arg-type]
        entry_price=47897.9,
        exit_price=47920.0 if trade_win else 47870.0,
        quantity=0.02,
        notional_usdt=1000.0,
        opened_ts_ms=1797172861000,
        closed_ts_ms=1797172981000,
        exit_reason=exit_reason,  # type: ignore[arg-type]
        trade_direction_profitable=trade_win,
        prediction_direction_correct=trade_win,
        trade_win=trade_win,
        gross_pnl_bps=net_pnl_bps + 12.0,
        net_pnl_bps=net_pnl_bps,
        fees_bps=10.0,
        slippage_bps=2.0,
        funding_bps=0.0,
        gross_pnl_usdt=net_pnl_usdt + 1.2,
        fees_usdt=1.0,
        slippage_usdt=0.2,
        funding_usdt=0.0,
        net_pnl_usdt=net_pnl_usdt,
        pnl_R=1.0 if trade_win else -1.0,
        costs_complete=True,
        data_gap=data_gap,
        mae_bps=15.0,
        mfe_bps=35.0,
        ticks_count=120,
        quality_cohort=quality_cohort,
        contamination_class=contamination_class,
        crossed_incident_ids=crossed_incident_ids,
        entry_window_uid=entry_window_uid,
    )


class TestT16LedgerMigrationAndCohortSeparation:
    """T16 — Quarentena e separação de coortes no ledger e scorecard."""

    def test_capture_b_cohorts_persisted_and_separated_in_scorecard(self) -> None:
        ledger = PaperLedger(":memory:")
        try:
            # Simula os 3 trades da captura B:
            # - Janela 3 SHORT atravessa gap (CONTAMINATED, mesmo se tivesse lucro alto!)
            # - Janela 8 LONG (CLEAN, win)
            # - Janela 10 LONG (CLEAN, loss)
            tr_w3_contaminated_profit = _make_trade(
                trade_id="tr_w3_short",
                side="SHORT",
                net_pnl_bps=250.0,
                net_pnl_usdt=25.0,
                trade_win=True,
                exit_reason="DATA_GAP",
                data_gap=True,
                quality_cohort="CONTAMINATED",
                contamination_class=("STREAM_GAP",),
                crossed_incident_ids=("gap:BTCUSDT:fut_agg:3623903562:3623903572",),
                entry_window_uid="BTCUSDT:fut_agg:e000001:1797172409532:w1797172620000",
            )
            tr_w8_clean_win = _make_trade(
                trade_id="tr_w8_long",
                side="LONG",
                net_pnl_bps=40.0,
                net_pnl_usdt=4.0,
                trade_win=True,
            )
            tr_w10_clean_loss = _make_trade(
                trade_id="tr_w10_long",
                side="LONG",
                net_pnl_bps=-20.0,
                net_pnl_usdt=-2.0,
                trade_win=False,
            )

            ledger.record_closed_trade(tr_w3_contaminated_profit)
            ledger.record_closed_trade(tr_w8_clean_win)
            ledger.record_closed_trade(tr_w10_clean_loss)
            ledger.record_window_quality(
                {
                    "window_uid": "BTCUSDT:fut_agg:e000002:1797172651548:w1797172680000",
                    "window_start_ms": 1797172620000,
                    "window_end_ms": 1797172680000,
                    "closed_at_ms": 1797172680000,
                    "connection_epoch": 2,
                    "segment_id": "BTCUSDT:fut_agg:e000002:1797172651548",
                    "status": "PARTIAL",
                    "quality_known": True,
                    "quality_reasons": ["WARMUP_RECONNECT", "PARTIAL_RECONNECT", "STREAM_GAP"],
                    "decision_eligible": False,
                    "quality_cohort": "CONTAMINATED",
                    "contamination_class": ["WARMUP", "PARTIAL_RECONNECT", "STREAM_GAP"],
                    "coverage": {"observed_trade_count": 681, "coverage_ratio": None},
                }
            )
            ledger.record_continuity_incident(
                {
                    "incident_id": "gap:BTCUSDT:fut_agg:3623903562:3623903572",
                    "status": "CLOSED",
                    "gap_start_ms": 1797172649240,
                    "gap_end_ms": 1797172651548,
                    "duration_ms": 2308,
                    "agg_id_gap_count": 11,
                    "trade_seq_gap_count": 51,
                    "detected_by": ["agg_id", "trade_seq"],
                }
            )
            ledger.flush()

            persisted = ledger.get_closed_trades(cohort_id="OBS_RECONNECT_20261212")
            # Nada foi apagado; cohort_id preservado!
            assert len(persisted) == 3
            assert all(t.cohort_id == "OBS_RECONNECT_20261212" for t in persisted)

            by_id = {t.trade_id: t for t in persisted}
            assert by_id["tr_w3_short"].quality_cohort == "CONTAMINATED"
            assert by_id["tr_w3_short"].data_gap is True
            assert by_id["tr_w3_short"].exit_reason == "DATA_GAP"
            assert by_id["tr_w3_short"].contamination_class == ("STREAM_GAP",)
            assert by_id["tr_w3_short"].crossed_incident_ids == (
                "gap:BTCUSDT:fut_agg:3623903562:3623903572",
            )

            # Scorecard default conta SOMENTE os 2 CLEAN (exclui o lucro contaminado!)
            clean_metrics = scorecard(persisted)
            assert clean_metrics.total_trades == 2
            assert clean_metrics.wins == 1
            assert clean_metrics.losses == 1
            assert clean_metrics.win_rate == pytest.approx(0.50)
            assert clean_metrics.expectancy_bps == pytest.approx(10.0)
            assert clean_metrics.contaminated_trades_excluded == 1
            assert dict(clean_metrics.contaminated_by_class) == {"STREAM_GAP": 1}

            # Simetria lucro/prejuízo: prejuízo contaminado também é excluído da coorte CLEAN
            tr_cont_loss = _make_trade(
                trade_id="tr_cont_loss",
                side="SHORT",
                net_pnl_bps=-300.0,
                net_pnl_usdt=-30.0,
                trade_win=False,
                exit_reason="DATA_GAP",
                data_gap=True,
                quality_cohort="CONTAMINATED",
                contamination_class=("STREAM_GAP",),
            )
            clean_with_loss = scorecard([*persisted, tr_cont_loss])
            assert clean_with_loss.total_trades == 2
            assert clean_with_loss.contaminated_trades_excluded == 2
            assert clean_with_loss.expectancy_bps == pytest.approx(10.0)

            # Relatório separado por coorte de qualidade
            sep = scorecard_by_quality_cohort(persisted)
            assert sep["clean_count"] == 2
            assert sep["contaminated_count"] == 1
            assert sep["contaminated"].total_trades == 1

            grouped = group_by(persisted, "quality_cohort")
            assert len(grouped["CLEAN"]) == 2
            assert len(grouped["CONTAMINATED"]) == 1

            wq = ledger.get_window_qualities()
            assert len(wq) == 1
            assert wq[0]["coverage"]["coverage_ratio"] is None
            inc = ledger.get_continuity_incidents()
            assert len(inc) == 1
            assert inc[0]["agg_id_gap_count"] == 11
            assert inc[0]["trade_seq_gap_count"] == 51
        finally:
            ledger.close()

    def test_additive_migration_on_legacy_sqlite_marks_old_rows_contaminated(
        self, tmp_path: Path
    ) -> None:
        db_file = tmp_path / "legacy.db"
        # Cria banco antigo SEM colunas de continuidade
        conn = sqlite3.connect(str(db_file))
        conn.execute(
            """
            CREATE TABLE closed_trades (
                trade_id TEXT PRIMARY KEY,
                decision_id TEXT NOT NULL,
                cohort_id TEXT NOT NULL,
                decision_provider TEXT NOT NULL,
                symbol TEXT NOT NULL,
                side TEXT NOT NULL,
                entry_price REAL NOT NULL,
                exit_price REAL NOT NULL,
                quantity REAL NOT NULL,
                notional_usdt REAL NOT NULL,
                opened_ts_ms INTEGER NOT NULL,
                closed_ts_ms INTEGER NOT NULL,
                exit_reason TEXT NOT NULL,
                trade_direction_profitable INTEGER,
                prediction_direction_correct INTEGER,
                trade_win INTEGER,
                gross_pnl_bps REAL,
                net_pnl_bps REAL,
                fees_bps REAL NOT NULL,
                slippage_bps REAL NOT NULL,
                funding_bps REAL,
                gross_pnl_usdt REAL,
                fees_usdt REAL NOT NULL,
                slippage_usdt REAL NOT NULL,
                funding_usdt REAL,
                net_pnl_usdt REAL,
                pnl_R REAL,
                costs_complete INTEGER NOT NULL,
                data_gap INTEGER NOT NULL,
                mae_bps REAL NOT NULL,
                mfe_bps REAL NOT NULL,
                ticks_count INTEGER NOT NULL,
                context_json TEXT
            )
            """
        )
        conn.execute(
            """
            INSERT INTO closed_trades VALUES (
                'legacy_1', 'dec_1', 'LEGACY_COHORT', 'flow_v1', 'BTCUSDT', 'LONG',
                100.0, 101.0, 1.0, 100.0, 1000, 2000, 'HORIZON_EXPIRY',
                1, 1, 1, 100.0, 90.0, 8.0, 2.0, 0.0, 1.0, 0.08, 0.02, 0.0, 0.9, 1.0,
                1, 0, 5.0, 105.0, 10, '{}'
            )
            """
        )
        conn.commit()
        conn.close()

        # Abre duas vezes para provar idempotência da migração
        ledger1 = PaperLedger(str(db_file))
        trades1 = ledger1.get_closed_trades()
        ledger1.close()

        ledger2 = PaperLedger(str(db_file))
        trades2 = ledger2.get_closed_trades()
        ledger2.close()

        assert len(trades1) == 1
        assert len(trades2) == 1
        # Dado legado sem carimbo NÃO é rotulado CLEAN!
        assert trades2[0].quality_cohort == "CONTAMINATED"
        assert scorecard(trades2).total_trades == 0
        assert scorecard(trades2).contaminated_trades_excluded == 1
