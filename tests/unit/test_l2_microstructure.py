# tests/unit/test_l2_microstructure.py
"""Testes unitários para Microprice e OFI Multinível L2."""

import math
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
    def test_same_price_bid_increase_and_ask_decrease_are_bullish(self):
        prev_b = [(50000.0, 2.0), (49999.0, 3.0)]
        prev_a = [(50001.0, 4.0), (50002.0, 3.0)]
        curr_b = [(50000.0, 5.0), (49999.0, 3.0)]  # +3.0 no bid
        curr_a = [(50001.0, 2.0), (50002.0, 3.0)]  # -2.0 no ask
        res = compute_level_ofi_delta(prev_b, prev_a, curr_b, curr_a, levels=5)
        # e_bid = +3, e_ask = -2 => OFI = 3 - (-2) = +5
        assert res["ofi_raw"] == pytest.approx(5.0)
        assert res["ofi_normalized"] > 0

    def test_same_price_ask_increase_is_bearish(self):
        prev_b = [(50000.0, 4.0)]
        prev_a = [(50001.0, 1.0)]
        curr_b = [(50000.0, 2.0)]  # -2.0
        curr_a = [(50001.0, 5.0)]  # +4.0
        res = compute_level_ofi_delta(prev_b, prev_a, curr_b, curr_a, levels=5)
        assert res["ofi_raw"] == pytest.approx(-6.0)
        assert res["ofi_normalized"] < 0

    def test_best_price_step_up_and_down(self):
        # Melhor bid sobe -> +curr_bid_qty; melhor ask sobe (afasta) -> -prev_ask_qty
        prev_b = [(50000.0, 2.0)]
        prev_a = [(50001.0, 3.0)]
        curr_b = [(50000.5, 4.0)]
        curr_a = [(50002.0, 1.0)]
        res = compute_level_ofi_delta(prev_b, prev_a, curr_b, curr_a, levels=5)
        # e_bid = +4.0, e_ask = -3.0 => OFI = +7.0
        assert res["ofi_raw"] == pytest.approx(7.0)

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

    def test_tracker_windows_and_unsynced_guard(self):
        tracker = L2MicrostructureTracker(depths=(5, 10, 20), windows_sec=(1.0, 5.0))
        b0 = [(50000.0, 2.0)]
        a0 = [(50001.0, 2.0)]
        b1 = [(50000.0, 4.0)]
        a1 = [(50001.0, 1.0)]

        # Atualização válida
        out = tracker.on_book_update(b0, a0, b1, a1, timestamp_ms=10_000, is_synchronized=True)
        assert out["status"] == "VALID"
        assert out["microprice"] is not None

        win_1s = tracker.get_ofi_window_metrics(levels=10, window_sec=1.0, now_ms=10_500)
        assert win_1s is not None
        assert win_1s["ofi_raw"] == pytest.approx(3.0)
        assert win_1s["attribution_note"] == "depth_queue_change_only_not_execution_confirmed"

        # Janela expirada -> None
        assert tracker.get_ofi_window_metrics(levels=10, window_sec=1.0, now_ms=20_000) is None

        # Dessincronização bloqueia snapshot
        tracker.mark_unsynchronized()
        snap = tracker.get_snapshot()
        assert snap["is_synchronized"] is False
        assert snap["microprice"] is None
        assert snap["ofi_l2"] is None
