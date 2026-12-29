# tests/unit/test_l2_microstructure.py
"""Testes unitários e exemplos numéricos para Microprice e OFI Multinível L2 (rank-based)."""

import pytest

from orderbook_core.microstructure import (
    L2MicrostructureTracker,
    compute_level_ofi_delta,
    compute_microprice,
)


class TestMicroprice:
    def test_balanced_book_equals_mid_price(self):
        pt = compute_microprice(50000.0, 2.0, 50010.0, 2.0, timestamp_ms=1000)
        assert pt is not None
        assert pt.mid_price == pytest.approx(50005.0)
        assert pt.microprice == pytest.approx(50005.0)
        assert pt.deviation_usd == pytest.approx(0.0)
        assert pt.deviation_bps == pytest.approx(0.0)

    def test_imbalanced_book_shifts_toward_thin_side(self):
        # Muito bid (9.0) vs pouco ask (1.0) -> microprice perto do ask
        pt = compute_microprice(50000.0, 9.0, 50010.0, 1.0, timestamp_ms=1000)
        assert pt is not None
        expected = (50000.0 * 1.0 + 50010.0 * 9.0) / 10.0
        assert pt.microprice == pytest.approx(expected)
        assert pt.microprice > pt.mid_price
        assert pt.deviation_usd == pytest.approx(4.0)
        expected_bps = (4.0 / 50005.0) * 10000.0
        assert pt.deviation_bps == pytest.approx(expected_bps)

    def test_zero_quantities_and_zero_denominator(self):
        assert compute_microprice(50000.0, 0.0, 50010.0, 0.0) is None
        pt_ask_only = compute_microprice(50000.0, 0.0, 50010.0, 5.0)
        assert pt_ask_only is not None
        assert pt_ask_only.microprice == pytest.approx(50000.0)

    def test_invalid_and_unsynchronized_rejected(self):
        assert compute_microprice(50000.0, 1.0, 50000.0, 1.0) is None  # crossed/equal
        assert compute_microprice(50010.0, 1.0, 50000.0, 1.0) is None  # crossed
        assert compute_microprice(float("nan"), 1.0, 50000.0, 1.0) is None
        assert compute_microprice(50000.0, -1.0, 50010.0, 1.0) is None
        assert compute_microprice(50000.0, 1.0, 50010.0, 1.0, is_synchronized=False) is None


class TestOFIMultilevel:
    def test_numerical_queue_increase_and_decrease_at_same_prices(self):
        """Exemplo numérico 1: aumento de fila no bid (+3) e redução de fila no ask (-2) nos mesmos preços."""
        prev_b = [(50000.0, 2.0), (49999.0, 3.0)]
        prev_a = [(50001.0, 4.0), (50002.0, 3.0)]
        curr_b = [(50000.0, 5.0), (49999.0, 2.0)]  # rank 0: +3.0, rank 1: -1.0 => sum e_bid = +2.0
        curr_a = [(50001.0, 2.0), (50002.0, 4.0)]  # rank 0: -2.0, rank 1: +1.0 => sum e_ask = -1.0
        res = compute_level_ofi_delta(
            prev_b, prev_a, curr_b, curr_a, levels=2, distance_weight_alpha=0.5, require_full_depth=True
        )
        assert res["is_valid"] is True
        # Rank 0 (w=1.0): ofi_0 = (+3.0) - (-2.0) = +5.0
        # Rank 1 (w=1/1.5=2/3): ofi_1 = (-1.0) - (+1.0) = -2.0
        assert res["bid_queue_delta"] == pytest.approx(2.0)
        assert res["ask_queue_delta"] == pytest.approx(-1.0)
        assert res["ofi_raw"] == pytest.approx(3.0)
        assert res["ofi_weighted"] == pytest.approx(5.0 * 1.0 + (-2.0) * (1.0 / 1.5))

    def test_same_price_ask_increase_is_bearish(self):
        prev_b = [(50000.0, 4.0)]
        prev_a = [(50001.0, 1.0)]
        curr_b = [(50000.0, 2.0)]  # -2.0
        curr_a = [(50001.0, 5.0)]  # +4.0
        res = compute_level_ofi_delta(prev_b, prev_a, curr_b, curr_a, levels=1, require_full_depth=True)
        assert res["is_valid"] is True
        assert res["ofi_raw"] == pytest.approx(-6.0)
        assert res["ofi_normalized"] < 0

    def test_numerical_best_bid_ask_price_change_and_level_shift(self):
        """Exemplo numérico 2: novo melhor bid (+0.5 tick) desloca ranks 0..2 (semântica rank-based)."""
        prev_b = [(100.0, 10.0), (99.0, 20.0), (98.0, 30.0)]
        prev_a = [(101.0, 10.0), (102.0, 20.0), (103.0, 30.0)]
        # Entra novo melhor bid 100.5 com qty 5.0 -> ranks passam a ser (100.5,5), (100.0,10), (99.0,20)
        # No ask, o nível 101.0 é consumido/cancelado -> ranks passam a ser (102.0,20), (103.0,30), (104.0,15)
        curr_b = [(100.5, 5.0), (100.0, 10.0), (99.0, 20.0)]
        curr_a = [(102.0, 20.0), (103.0, 30.0), (104.0, 15.0)]

        res = compute_level_ofi_delta(
            prev_b, prev_a, curr_b, curr_a, levels=3, distance_weight_alpha=0.0, require_full_depth=True
        )
        assert res["is_valid"] is True
        assert res["semantics"] == "rank_based_l2_queue_ofi"
        # Rank-based: cada rank i teve cb > pb (+cq) no bid e ca > pa (-qa_prev) no ask:
        # e_bid = 5 + 10 + 20 = +35.0; e_ask = -10 - 20 - 30 = -60.0 => OFI = 35 - (-60) = +95.0
        assert res["bid_queue_delta"] == pytest.approx(35.0)
        assert res["ask_queue_delta"] == pytest.approx(-60.0)
        assert res["ofi_raw"] == pytest.approx(95.0)

    def test_distance_weighting_top_levels_stronger(self):
        prev_b = [(50000.0 - i, 1.0) for i in range(10)]
        prev_a = [(50001.0 + i, 1.0) for i in range(10)]
        curr_b_top = list(prev_b)
        curr_b_top[0] = (50000.0, 3.0)  # +2 no nível 0
        curr_b_deep = list(prev_b)
        curr_b_deep[9] = (49991.0, 3.0)  # +2 no nível 9

        r_top = compute_level_ofi_delta(prev_b, prev_a, curr_b_top, prev_a, levels=10, distance_weight_alpha=0.5)
        r_deep = compute_level_ofi_delta(prev_b, prev_a, curr_b_deep, prev_a, levels=10, distance_weight_alpha=0.5)
        assert r_top["ofi_raw"] == pytest.approx(r_deep["ofi_raw"])
        assert r_top["ofi_weighted"] > r_deep["ofi_weighted"]

    def test_insufficient_levels_or_window_never_published_as_valid(self):
        """Com apenas 5 níveis disponíveis, Top 5 é válido, mas Top 10 e Top 20 ficam indisponíveis."""
        tracker = L2MicrostructureTracker(depths=(5, 10, 20), windows_sec=(1.0, 5.0))
        b0 = [(50000.0 - i, 2.0) for i in range(5)]
        a0 = [(50001.0 + i, 2.0) for i in range(5)]
        b1 = [(50000.0, 4.0)] + b0[1:]
        a1 = [(50001.0, 1.0)] + a0[1:]

        out = tracker.on_book_update(b0, a0, b1, a1, timestamp_ms=10_000, is_synchronized=True)
        assert out["status"] == "VALID"
        assert out["ofi"]["top_5"]["is_valid"] is True
        assert out["ofi"]["top_10"]["is_valid"] is False
        assert out["ofi"]["top_10"]["ofi_raw"] is None
        assert out["ofi"]["top_20"]["is_valid"] is False

        # Top 5 na janela 1s é válido; Top 10 e Top 20 retornam None (nunca válidos)
        win5 = tracker.get_ofi_window_metrics(levels=5, window_sec=1.0, now_ms=10_500)
        assert win5 is not None
        assert win5["is_valid"] is True
        assert win5["ofi_raw"] == pytest.approx(3.0)
        assert tracker.get_ofi_window_metrics(levels=10, window_sec=1.0, now_ms=10_500) is None
        assert tracker.get_ofi_window_metrics(levels=20, window_sec=1.0, now_ms=10_500) is None

        # Janela expirada -> None com motivo NO_SAMPLES_IN_WINDOW
        assert tracker.get_ofi_window_metrics(levels=5, window_sec=1.0, now_ms=20_000) is None
        ok_exp, reason_exp = tracker.explain_ofi_window_status(levels=5, window_sec=1.0, now_ms=20_000)
        assert ok_exp is False
        assert reason_exp == "NO_SAMPLES_IN_WINDOW"

        # Dessincronização bloqueia tudo
        tracker.mark_unsynchronized()
        snap = tracker.get_snapshot()
        assert snap["is_synchronized"] is False
        assert snap["microprice"] is None
        assert snap["ofi_l2"] is None
