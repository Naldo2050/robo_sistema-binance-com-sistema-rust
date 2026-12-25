"""Testes unitários do gate de publicação de sinais, EventMemory, OutcomeTracker e LevelRegistry (Fase 4: T13)."""

from __future__ import annotations

from typing import Any, Dict, List

import events.event_memory as em
from common.continuity_quality import (
    REASON_PARTIAL_RECONNECT,
    REASON_STREAM_GAP,
    REASON_WARMUP_INICIAL,
    STATUS_FULL,
    STATUS_PARTIAL,
    STATUS_WARMUP,
    stamp_window_quality,
)
from market_analysis.levels_registry import LevelRegistry
from trading.outcome_tracker import OutcomeTracker


def _make_quality(
    *,
    close_ms: int,
    status: str = STATUS_FULL,
    reasons: List[str] | None = None,
    warmup: Dict[str, Any] | None = None,
    partial: Dict[str, Any] | None = None,
    gap: Dict[str, Any] | None = None,
    epoch: int = 1,
) -> Dict[str, Any]:
    seg = f"BTCUSDT:fut_agg:e{epoch:06d}:{close_ms - 60_000}"
    uid = f"{seg}:w{close_ms}"
    return stamp_window_quality(
        connection_epoch=epoch,
        segment_id=seg,
        window_uid=uid,
        window_start_ms=close_ms - 60_000,
        window_end_ms=close_ms,
        closed_at_ms=close_ms if partial is None else close_ms - 5_000,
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
            "cvd_total": 5.0,
            "cvd_since_segment_start": 5.0,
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


class TestT13SignalMemoryAndOutcomeIsolation:
    """Garante que eventos contaminados não entram na memória limpa nem nas probabilidades históricas."""

    def test_event_memory_separates_clean_and_contaminated_events(self, monkeypatch) -> None:
        monkeypatch.setattr(em, "_get_outcome_tracker", lambda: None)
        em._event_memory.clear()
        em._contaminated_event_memory.clear()

        clean_ev = {
            "tipo_evento": "Absorção",
            "resultado_da_batalha": "Absorção de Venda",
            "timestamp": "2026-12-13 09:41:00",
            "continuity": _make_quality(close_ms=1797172860000, status=STATUS_FULL),
        }
        warmup_ev = {
            "tipo_evento": "Absorção",
            "resultado_da_batalha": "Absorção de Venda",
            "timestamp": "2026-12-13 09:36:00",
            "continuity": _make_quality(
                close_ms=1797172560000,
                status=STATUS_WARMUP,
                reasons=[REASON_WARMUP_INICIAL],
                warmup={"kind": "INITIAL", "index": 3, "required": 3, "started_at_ms": 1797172409532},
            ),
        }

        em.adicionar_memoria_evento(clean_ev)
        em.adicionar_memoria_evento(warmup_ev)

        clean_list = em.obter_memoria_eventos(10)
        cont_list = em.obter_memoria_eventos_contaminados(10)
        assert len(clean_list) == 1
        assert clean_list[0]["timestamp"] == "2026-12-13 09:41:00"
        assert len(cont_list) == 1
        assert cont_list[0]["timestamp"] == "2026-12-13 09:36:00"

    def test_outcome_tracker_persists_cohort_and_excludes_contaminated_from_probabilities(self, tmp_path) -> None:
        db_file = tmp_path / "outcomes.db"
        tracker = OutcomeTracker(db_path=str(db_file))

        base_ms = 1797172800000  # múltiplo de 60_000
        # Registra 3 sinais CLEAN com alta em 15m e 3 sinais CONTAMINATED com queda em 15m
        for i in range(3):
            sig_ms = base_ms + i * 60_000
            tracker.register_signal(
                {
                    "epoch_ms": sig_ms,
                    "tipo_evento": "Absorção",
                    "resultado_da_batalha": "Absorção de Venda",
                    "preco_fechamento": 100.0,
                    "symbol": "BTCUSDT",
                    "continuity": _make_quality(close_ms=sig_ms, status=STATUS_FULL),
                }
            )
            tracker.evaluate_pending_outcomes(102.0, sig_ms + 15 * 60_000)

        for i in range(3, 6):
            sig_ms = base_ms + i * 60_000
            tracker.register_signal(
                {
                    "epoch_ms": sig_ms,
                    "tipo_evento": "Absorção",
                    "resultado_da_batalha": "Absorção de Venda",
                    "preco_fechamento": 100.0,
                    "symbol": "BTCUSDT",
                    "continuity": _make_quality(
                        close_ms=sig_ms,
                        status=STATUS_PARTIAL,
                        reasons=[REASON_PARTIAL_RECONNECT, REASON_STREAM_GAP],
                        partial={"kinds": ["RECONNECT", "STREAM_GAP"]},
                        gap={"incident_id": "gap:1", "agg_id_gap_count": 11},
                    ),
                }
            )
            tracker.evaluate_pending_outcomes(95.0, sig_ms + 15 * 60_000)

        prob = tracker.get_historical_probability(
            event_type="Absorção",
            battle_result="Absorção de Venda",
            window="15m",
            min_samples=3,
        )
        assert prob["status"] == "ok"
        assert prob["samples"] == 3  # somente os 3 CLEAN entram!
        assert prob["win_rate"] == 100.0

    def test_level_registry_tags_segment_epoch_and_warmup(self, tmp_path) -> None:
        reg = LevelRegistry("BTCUSDT", base_dir=str(tmp_path))
        reg.add_from_event(
            {
                "tipo_evento": "Absorção",
                "resultado_da_batalha": "Absorção de Compra",
                "poc_price": 47883.2,
                "preco_fechamento": 47883.2,
                "continuity": _make_quality(
                    close_ms=1797172560000,
                    status=STATUS_WARMUP,
                    reasons=[REASON_WARMUP_INICIAL],
                    warmup={"kind": "INITIAL", "index": 3, "required": 3},
                    epoch=1,
                ),
            }
        )
        assert len(reg.zones) == 1
        assert reg.zones[0].source_connection_epoch == 1
        assert reg.zones[0].created_in_warmup is True
        assert reg.zones[0].source_segment_id is not None
